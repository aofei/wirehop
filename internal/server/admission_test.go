package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aofei/wirehop/internal/carrier"
	"github.com/aofei/wirehop/internal/netsetup"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/target"
	"github.com/aofei/wirehop/internal/wsheader"
	"github.com/coder/websocket"
)

// webSocketAdmissionRequest constructs a complete Upgrade for handler tests that stop before the connection is hijacked.
func webSocketAdmissionRequest(headers http.Header) *http.Request {
	request := httptest.NewRequest(http.MethodGet, "http://relay.example/_wirehop", nil)
	request.Header = headers
	setWebSocketUpgradeHeaders(headers)
	return request
}

func setWebSocketUpgradeHeaders(headers http.Header) {
	headers.Set("Connection", "Upgrade")
	headers.Set("Upgrade", "websocket")
	headers.Set("Sec-WebSocket-Version", "13")
	headers.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	headers.Set("Sec-WebSocket-Protocol", wsheader.Subprotocol)
}

func mutateAdmissionHello(t *testing.T, headers http.Header, mutate func([]byte)) {
	t.Helper()
	const prefix = "WireHop-HMAC "
	value, ok := strings.CutPrefix(headers.Get("Authorization"), prefix)
	if !ok {
		t.Fatal("missing admission scheme")
	}
	encoded, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		t.Fatal(err)
	}
	mutate(encoded)
	headers.Set("Authorization", prefix+base64.RawURLEncoding.EncodeToString(encoded))
}

func TestServerWebSocketUpgradeBeforeAdmission(t *testing.T) {
	target, stop := startSessionEchoTarget(t)
	defer stop()
	key := []byte("test-token")
	instance := newSessionTestServer(t, key, target, time.Hour)
	instance.config.MaxSessions = 1
	retained, err := instance.createSession(t.Context(), t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	defer retained.close()
	retained.mu.Lock()
	retained.confirmed = true
	retained.startDetachTimerLocked()
	retained.mu.Unlock()

	hello := protocol.ClientHello{
		Mode:        protocol.HelloCreate,
		UnixSeconds: time.Now().Unix(),
		Nonce:       protocol.Nonce{1},
		LaneID:      1,
		Generation:  1,
		PathGroupID: 1,
		Target:      target,
	}
	headers, err := wsheader.Headers("/_wirehop", hello, key)
	if err != nil {
		t.Fatal(err)
	}
	remote := httptest.NewServer(instance.WebSocketHandler(t.Context()))
	defer remote.Close()
	url := "ws" + strings.TrimPrefix(remote.URL, "http") + "/_wirehop"
	for _, tt := range []struct {
		name   string
		host   string
		header string
		value  string
		status int
	}{
		{name: "MissingConnection", header: "Connection", status: http.StatusUpgradeRequired},
		{name: "MissingUpgrade", header: "Upgrade", status: http.StatusUpgradeRequired},
		{name: "NonASCIIUpgrade", header: "Upgrade", value: "webſocket", status: http.StatusUpgradeRequired},
		{name: "WrongVersion", header: "Sec-WebSocket-Version", value: "12", status: http.StatusBadRequest},
		{name: "MissingKey", header: "Sec-WebSocket-Key", status: http.StatusBadRequest},
		{name: "MalformedKey", header: "Sec-WebSocket-Key", value: strings.Repeat("!", 24), status: http.StatusBadRequest},
		{name: "OtherOrigin", header: "Origin", value: "https://other.example", status: http.StatusForbidden},
		{name: "OriginWithPath", header: "Origin", value: remote.URL + "/", status: http.StatusForbidden},
		{
			name: "MalformedHost", host: "relay.example]", header: "Origin", value: "https://relay.example]",
			status: http.StatusForbidden,
		},
		{name: "MissingProtocol", header: "Sec-WebSocket-Protocol", status: http.StatusBadRequest},
		{name: "WrongCase", header: "Sec-WebSocket-Protocol", value: "WireHop.v1", status: http.StatusBadRequest},
		{name: "Prefix", header: "Sec-WebSocket-Protocol", value: "wirehop.v10, other.v1", status: http.StatusBadRequest},
		{name: "MalformedOffer", header: "Sec-WebSocket-Protocol", value: "wirehop.v1, bad token", status: http.StatusBadRequest},
		{name: "DuplicateOffer", header: "Sec-WebSocket-Protocol", value: "other, wirehop.v1, other", status: http.StatusBadRequest},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, remote.URL+"/_wirehop", nil)
			if err != nil {
				t.Fatal(err)
			}
			request.Header = headers.Clone()
			if tt.host != "" {
				request.Host = tt.host
			}
			setWebSocketUpgradeHeaders(request.Header)
			request.Header.Del(tt.header)
			if tt.value != "" {
				request.Header.Set(tt.header, tt.value)
			}
			response, err := remote.Client().Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != tt.status || response.Header.Get("WireHop-Rejection") != "" {
				t.Fatalf("invalid upgrade returned HTTP %d, headers %v", response.StatusCode, response.Header)
			}
			if tt.status == http.StatusUpgradeRequired &&
				(response.Header.Get("Connection") != "Upgrade" || response.Header.Get("Upgrade") != "websocket") {
				t.Fatalf("missing upgrade instructions: %v", response.Header)
			}
			if tt.header == "Sec-WebSocket-Version" && response.Header.Get(tt.header) != "13" {
				t.Fatalf("missing supported version: %v", response.Header)
			}
			if retained.ctx.Err() != nil || instance.findSession(retained.id) != retained {
				t.Fatal("invalid upgrade evicted the detached session")
			}
		})
	}
	t.Run("DuplicateOfferOnJoin", func(t *testing.T) {
		join := protocol.ClientHello{
			Mode:        protocol.HelloJoin,
			UnixSeconds: time.Now().Unix(),
			Nonce:       protocol.Nonce{2},
			LaneID:      1,
			Generation:  1,
			PathGroupID: 1,
			SessionID:   retained.id,
		}
		headers, err := wsheader.Headers("/_wirehop", join, retained.secret[:])
		if err != nil {
			t.Fatal(err)
		}
		request := webSocketAdmissionRequest(headers)
		request.Header.Add("Sec-WebSocket-Protocol", wsheader.Subprotocol)
		response := httptest.NewRecorder()
		instance.WebSocketHandler(t.Context()).ServeHTTP(response, request)
		if response.Code != http.StatusBadRequest || response.Header().Get("WireHop-Rejection") != "" {
			t.Fatalf("malformed join upgrade returned HTTP %d, headers %v", response.Code, response.Header())
		}
		if err := retained.reserveJoinLane(join); err != nil {
			t.Fatalf("invalid upgrade consumed the join generation: %v", err)
		}
		retained.releaseLaneReservation()
	})
	// A valid retry with the original nonce must still succeed. The exact offer wins over a case-insensitive match.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	conn, upgrade, err := carrier.DialWebSocket(ctx, url, &websocket.DialOptions{
		HTTPHeader: headers, Subprotocols: []string{"WireHop.v1", "other.v1", wsheader.Subprotocol},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if got := upgrade.Header.Values("Sec-WebSocket-Protocol"); len(got) != 1 || got[0] != wsheader.Subprotocol {
		t.Fatalf("selected subprotocol = %q", got)
	}
	response, err := conn.ReadServerHello(ctx)
	if err != nil || response.Result != protocol.ServerSessionCreated || response.RequestNonce != hello.Nonce {
		t.Fatalf("creation after invalid upgrades = %v, %v", response.Result, err)
	}
	if err := protocol.VerifyServerHello(response, key); err != nil {
		t.Fatal(err)
	}
}

func TestServerWebSocketAuthenticationHasNoAdmissionSideEffects(t *testing.T) {
	for _, mode := range []struct {
		name string
		mode protocol.HelloMode
	}{
		{name: "Create", mode: protocol.HelloCreate},
		{name: "Join", mode: protocol.HelloJoin},
	} {
		t.Run(mode.name, func(t *testing.T) {
			for _, tt := range []struct {
				name    string
				path    string
				rawPath string
				mutate  func([]byte)
			}{
				{name: "Path", path: "/changed"},
				{name: "EscapedPath", path: "/_wirehop", rawPath: "/%5fwirehop"},
				{name: "Generation", mutate: func(b []byte) { b[30] = 2 }},
				{name: "Timestamp", mutate: func(b []byte) { b[16] ^= 1 }},
				{name: "Nonce", mutate: func(b []byte) { b[17] = 2 }},
				{name: "Tag", mutate: func(b []byte) { b[len(b)-1] ^= 1 }},
			} {
				t.Run(tt.name, func(t *testing.T) {
					endpoint := target.MustParse("127.0.0.1:51820")
					token := []byte("test-token")
					instance := newSessionTestServer(t, token, endpoint, time.Minute)
					now := time.Now().Unix()
					hello := protocol.ClientHello{
						Mode:        mode.mode,
						UnixSeconds: now,
						Nonce:       protocol.Nonce{1},
						LaneID:      1,
						Generation:  1,
						PathGroupID: 1,
					}
					key := token
					disposition := protocol.RejectSession
					var retained *serverSession
					if mode.mode == protocol.HelloCreate {
						hello.Target = endpoint
					} else {
						var err error
						retained, err = instance.createSession(t.Context(), t.Context(), endpoint)
						if err != nil {
							t.Fatal(err)
						}
						defer retained.close()
						hello.SessionID, key = retained.id, retained.secret[:]
						disposition = protocol.RejectLane
					}
					before := instance.Snapshot()
					headers, err := wsheader.Headers("/_wirehop", hello, key)
					if err != nil {
						t.Fatal(err)
					}
					request := webSocketAdmissionRequest(headers)
					if tt.mutate != nil {
						mutateAdmissionHello(t, headers, tt.mutate)
					} else {
						request.URL.Path, request.URL.RawPath = tt.path, tt.rawPath
					}
					writer := httptest.NewRecorder()
					instance.WebSocketHandler(t.Context()).ServeHTTP(writer, request)
					if writer.Code != http.StatusUnauthorized {
						t.Fatalf("HTTP status = %d, want 401", writer.Code)
					}
					if got := writer.Header().Get("WWW-Authenticate"); got != "WireHop-HMAC" {
						t.Fatalf("authentication challenge = %q", got)
					}
					reply, err := wsheader.ParseRejection(writer.Header())
					if err != nil {
						t.Fatal(err)
					}
					if err := protocol.VerifyServerHello(reply, key); err != nil {
						t.Fatal(err)
					}
					if reply.Rejection.Code != protocol.ErrorAuthentication || reply.Rejection.Disposition != disposition {
						t.Fatalf("rejection = %+v", reply)
					}
					if after := instance.Snapshot(); after != before {
						t.Fatalf("failed authentication changed resources: before %+v, after %+v", before, after)
					}
					if retained == nil {
						for _, nonce := range []protocol.Nonce{{1}, {2}} {
							if err := instance.replay.CheckAndStore(nonce, now, now+60); err != nil {
								t.Fatalf("failed authentication retained nonce: %v", err)
							}
						}
					}
					if retained != nil {
						if err := retained.reserveJoinLane(hello); err != nil {
							t.Fatalf("failed authentication reserved lane: %v", err)
						}
						retained.releaseLaneReservation()
					}
				})
			}
		})
	}
}

func TestServerWebSocketRejectsInvalidAuthorization(t *testing.T) {
	endpoint := target.MustParse("127.0.0.1:51820")
	instance := newSessionTestServer(t, []byte("test-token"), endpoint, time.Minute)
	hello := protocol.ClientHello{
		Mode:        protocol.HelloCreate,
		UnixSeconds: time.Now().Unix(),
		Nonce:       protocol.Nonce{1},
		LaneID:      1,
		Generation:  1,
		PathGroupID: 1,
		Target:      endpoint,
	}
	for _, tt := range []struct {
		name   string
		mutate func(http.Header)
	}{
		{name: "Bearer", mutate: func(h http.Header) { h.Set("Authorization", "Bearer test-token") }},
		{name: "Duplicate", mutate: func(h http.Header) { h.Add("Authorization", h.Get("Authorization")) }},
		{name: "Missing", mutate: func(h http.Header) { h.Del("Authorization") }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			headers, err := wsheader.Headers("/_wirehop", hello, []byte("test-token"))
			if err != nil {
				t.Fatal(err)
			}
			tt.mutate(headers)
			request := webSocketAdmissionRequest(headers)
			writer := httptest.NewRecorder()
			instance.WebSocketHandler(t.Context()).ServeHTTP(writer, request)
			if writer.Code != http.StatusBadRequest {
				t.Fatalf("HTTP status = %d, want 400", writer.Code)
			}
		})
	}
	if err := instance.replay.CheckAndStore(hello.Nonce, hello.UnixSeconds, hello.UnixSeconds+60); err != nil {
		t.Fatalf("malformed admission retained nonce: %v", err)
	}
}

func TestServerCandidateRetention(t *testing.T) {
	for _, transport := range []string{"Raw", "WebSocket"} {
		t.Run(transport, func(t *testing.T) {
			for _, behavior := range []string{"Abandoned", "UnconfirmedTimeout", "Confirmed"} {
				t.Run(behavior, func(t *testing.T) {
					endpoint := target.MustParse("127.0.0.1:51820")
					instance := newSessionTestServer(t, []byte("test-token"), endpoint, time.Minute)
					instance.config.HandshakeTimeout = 200 * time.Millisecond
					parent, cancel := context.WithCancel(t.Context())
					defer cancel()
					key := []byte("test-token")
					hello := protocol.ClientHello{
						Mode:        protocol.HelloCreate,
						UnixSeconds: time.Now().Unix(),
						Nonce:       protocol.Nonce{1},
						LaneID:      protocol.LaneID(1),
						Generation:  1,
						PathGroupID: protocol.PathGroupID(1),
						Target:      endpoint,
					}
					var connection carrier.Conn
					var response protocol.ServerHello
					var readErr error
					if transport == "Raw" {
						stream, peer := net.Pipe()
						defer peer.Close()
						finished := make(chan struct{})
						if !instance.beginAdmission() {
							t.Fatal("could not reserve test admission")
						}
						go func() {
							defer close(finished)
							release := sync.OnceFunc(instance.endAdmission)
							defer release()
							instance.serveConnection(parent, stream, release)
						}()
						defer func() {
							cancel()
							<-finished
						}()
						if err := protocol.SignClientHello(&hello, key); err != nil {
							t.Fatal(err)
						}
						if err := protocol.WriteClientHello(peer, hello); err != nil {
							t.Fatal(err)
						}
						response, readErr = protocol.ReadServerHello(peer)
						connection = carrier.NewStreamConn(peer)
					} else {
						httpServer := httptest.NewServer(instance.WebSocketHandler(parent))
						defer httpServer.Close()
						defer cancel()
						headers, err := wsheader.Headers("/_wirehop", hello, key)
						if err != nil {
							t.Fatal(err)
						}
						stream, _, err := carrier.DialWebSocket(parent, httpServer.URL+"/_wirehop", &websocket.DialOptions{
							HTTPHeader:   headers,
							Subprotocols: []string{wsheader.Subprotocol},
						})
						if err != nil {
							t.Fatal(err)
						}
						connection = stream
						response, readErr = stream.ReadServerHello(parent)
					}
					defer connection.Close()
					if readErr != nil {
						t.Fatal(readErr)
					}
					if err := protocol.VerifyServerHello(response, key); err != nil {
						t.Fatal(err)
					}
					if response.Result != protocol.ServerSessionCreated || response.RequestNonce != hello.Nonce ||
						response.PathGroupID != hello.PathGroupID {
						t.Fatal("creation response did not match the pending request")
					}
					session := instance.findSession(response.SessionID)
					if session == nil {
						t.Fatal("created session is absent")
					}
					if behavior == "Confirmed" {
						frame, err := protocol.MarshalClockSync(protocol.ClockSync{
							ClientSendMicros:    1,
							ClientReceiveMicros: response.SendMicros - response.ReceiveMicros + 1000,
						})
						if err != nil {
							t.Fatal(err)
						}
						if err := connection.WriteFrames(parent, []protocol.Frame{frame}); err != nil {
							t.Fatal(err)
						}
						deadline := time.Now().Add(time.Second)
						for {
							session.mu.Lock()
							confirmed := session.confirmed
							session.mu.Unlock()
							if confirmed {
								break
							}
							if time.Now().After(deadline) {
								t.Fatal("first clock sync did not confirm session")
							}
							time.Sleep(time.Millisecond)
						}
					}
					if behavior != "UnconfirmedTimeout" {
						connection.Close()
					}
					deadline := time.Now().Add(time.Second)
					for {
						snapshot := instance.Snapshot()
						if behavior == "Confirmed" && snapshot.Sessions == 1 && snapshot.Detached == 1 ||
							behavior != "Confirmed" && snapshot.Sessions == 0 && snapshot.CreatingSessions == 0 && snapshot.PendingAdmissions == 0 {
							break
						}
						if time.Now().After(deadline) {
							t.Fatalf("unexpected candidate resources: %+v", snapshot)
						}
						time.Sleep(time.Millisecond)
					}
				})
			}
		})
	}
}

func TestServerPreparationCancellation(t *testing.T) {
	for _, transport := range []string{"TCP", "TLS", "WS", "WSS"} {
		t.Run(transport, func(t *testing.T) {
			endpoint := target.MustParse("wg.example.com:51820")
			instance := newSessionTestServer(t, []byte("test-token"), endpoint, time.Minute)
			started := make(chan struct{})
			canceled := make(chan struct{})
			instance.config.Resolver = admissionResolver(func(ctx context.Context, _, _ string) ([]netip.Addr, error) {
				close(started)
				<-ctx.Done()
				close(canceled)
				return nil, ctx.Err()
			})
			parent, stop := context.WithCancel(t.Context())
			defer stop()
			finished := make(chan struct{})
			var disconnect func()
			if transport == "TCP" || transport == "TLS" {
				connection, peer := net.Pipe()
				if transport == "TLS" {
					temporary := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
					defer temporary.Close()
					roots := x509.NewCertPool()
					roots.AddCert(temporary.Certificate())
					connection = tls.Server(connection, temporary.TLS.Clone())
					peer = tls.Client(peer, &tls.Config{RootCAs: roots, ServerName: "example.com"})
				}
				defer peer.Close()
				if !instance.beginAdmission() {
					t.Fatal("could not reserve test admission")
				}
				go func() {
					defer close(finished)
					defer instance.endAdmission()
					instance.serveConnection(parent, connection, func() { t.Error("unexpected admission") })
				}()
				hello := protocol.ClientHello{
					Mode:        protocol.HelloCreate,
					UnixSeconds: time.Now().Unix(),
					Nonce:       protocol.Nonce{1},
					LaneID:      protocol.LaneID(1),
					Generation:  1,
					PathGroupID: protocol.PathGroupID(1),
					Target:      endpoint,
				}
				if err := protocol.SignClientHello(&hello, []byte("test-token")); err != nil {
					t.Fatal(err)
				}
				if err := protocol.WriteClientHello(peer, hello); err != nil {
					t.Fatal(err)
				}
				disconnect = func() { peer.Close() }
			} else {
				handler := instance.WebSocketHandler(parent)
				wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					defer close(finished)
					handler.ServeHTTP(w, r)
				})
				var httpServer *httptest.Server
				if transport == "WSS" {
					httpServer = httptest.NewTLSServer(wrapped)
				} else {
					httpServer = httptest.NewServer(wrapped)
				}
				defer httpServer.Close()
				defer stop()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				request, err := http.NewRequestWithContext(ctx, http.MethodGet, httpServer.URL+"/_wirehop", nil)
				if err != nil {
					t.Fatal(err)
				}
				request.Header, err = wsheader.Headers("/_wirehop", protocol.ClientHello{
					Mode:        protocol.HelloCreate,
					UnixSeconds: time.Now().Unix(),
					Nonce:       protocol.Nonce{1},
					LaneID:      protocol.LaneID(1),
					Generation:  1,
					PathGroupID: protocol.PathGroupID(1),
					Target:      endpoint,
				}, []byte("test-token"))
				if err != nil {
					t.Fatal(err)
				}
				setWebSocketUpgradeHeaders(request.Header)
				requestDone := make(chan struct{})
				go func() {
					defer close(requestDone)
					response, _ := httpServer.Client().Do(request)
					if response != nil {
						response.Body.Close()
					}
				}()
				disconnect = func() {
					cancel()
					<-requestDone
				}
			}
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("target resolution did not start")
			}
			disconnect()
			select {
			case <-canceled:
			case <-time.After(time.Second):
				t.Fatal("abandoned preparation did not cancel target resolution")
			}
			select {
			case <-finished:
			case <-time.After(time.Second):
				t.Fatal("abandoned admission did not return")
			}
			if snapshot := instance.Snapshot(); snapshot.Sessions != 0 || snapshot.CreatingSessions != 0 || snapshot.PendingAdmissions != 0 {
				t.Fatalf("abandoned request retained resources: %+v", snapshot)
			}
		})
	}
}

type admissionResolver func(context.Context, string, string) ([]netip.Addr, error)

func (f admissionResolver) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	return f(ctx, network, host)
}

func TestLaneAdmissionSessionGoneBeforeReservation(t *testing.T) {
	token := []byte("test-token")
	target, stop := startSessionEchoTarget(t)
	defer stop()
	instance := newSessionTestServer(t, token, target, time.Second)
	hello := protocol.ClientHello{
		Mode:        protocol.HelloCreate,
		UnixSeconds: time.Now().Unix(),
		Nonce:       protocol.Nonce{1},
		LaneID:      1,
		Generation:  1,
		PathGroupID: 1,
		Target:      target,
	}
	if err := protocol.SignClientHello(&hello, token); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stream, peer := net.Pipe()
	defer stream.Close()
	defer peer.Close()
	// The server interrupts its preparation read after creating the target and before reserving the first lane.
	conn := &admissionTestConnection{Conn: stream, onReadDeadline: cancel}
	admission := laneAdmission{server: instance, stream: conn, hello: hello}
	session, err := admission.reserveCreation(ctx)
	if session != nil || !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("reserveCreation() = %p, %v, want nil, %v", session, err, ErrSessionClosed)
	}
	reply, err := protocol.ParseServerHello(conn.output.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if err := protocol.VerifyServerHello(reply, token); err != nil {
		t.Fatal(err)
	}
	if reply.Result != protocol.ServerRejected || reply.RequestNonce != hello.Nonce ||
		reply.Rejection.Code != protocol.ErrorSessionNotFound || reply.Rejection.Disposition != protocol.SessionGone {
		t.Fatalf("unexpected provisional session rejection: %+v", reply)
	}
	if snapshot := instance.Snapshot(); snapshot.Sessions != 0 || snapshot.CreatingSessions != 0 {
		t.Fatalf("provisional session survived rejection: %+v", snapshot)
	}
}

func TestCreationDeadlineRequiresAuthorization(t *testing.T) {
	for _, transport := range []string{"Raw", "WebSocket"} {
		t.Run(transport, func(t *testing.T) {
			for _, test := range []struct {
				name    string
				token   string
				target  string
				allowed bool
			}{
				{name: "Authorized", token: "test-token", target: "wg.example.com:51820", allowed: true},
				{name: "WrongToken", token: "wrong-token", target: "wg.example.com:51820"},
				{name: "DeniedTarget", token: "test-token", target: "other.example.com:51820"},
			} {
				t.Run(test.name, func(t *testing.T) {
					instance := newSessionTestServer(t, []byte("test-token"), target.MustParse("wg.example.com:51820"), time.Second)
					resolver := &serverTestResolver{err: errors.New("test resolver failure")}
					instance.config.Resolver = resolver
					var deadline time.Time
					started := time.Now()
					requestedTarget := target.MustParse(test.target)
					hello := protocol.ClientHello{
						Mode:        protocol.HelloCreate,
						UnixSeconds: time.Now().Unix(),
						Nonce:       protocol.Nonce{1},
						LaneID:      protocol.LaneID(1),
						Generation:  1,
						PathGroupID: protocol.PathGroupID(1),
						Target:      requestedTarget,
					}
					if transport == "Raw" {
						if err := protocol.SignClientHello(&hello, []byte(test.token)); err != nil {
							t.Fatal(err)
						}
						stream, peer := net.Pipe()
						defer stream.Close()
						defer peer.Close()
						connection := &admissionTestConnection{Conn: stream}
						a := laneAdmission{server: instance, stream: connection, hello: hello}
						a.serve(t.Context(), func() { t.Error("unexpected admission") })
						deadline = connection.deadline
					} else {
						headers, err := wsheader.Headers("/_wirehop", hello, []byte(test.token))
						if err != nil {
							t.Fatal(err)
						}
						request := webSocketAdmissionRequest(headers)
						writer := &admissionTestWriter{ResponseRecorder: httptest.NewRecorder()}
						instance.WebSocketHandler(context.Background()).ServeHTTP(writer, request)
						deadline = writer.deadline
					}
					if test.allowed {
						if deadline.Before(started.Add(netsetup.ResolveTimeout)) || resolver.host != "wg.example.com." {
							t.Fatalf("authorized deadline = %v, resolved host = %q", deadline, resolver.host)
						}
					} else if !deadline.IsZero() || resolver.host != "" {
						t.Fatalf("rejected request extended deadline to %v or resolved %q", deadline, resolver.host)
					}
					if snapshot := instance.Snapshot(); snapshot.CreatingSessions != 0 || snapshot.PendingAdmissions != 0 {
						t.Fatalf("failed creation retained admission resources: %+v", snapshot)
					}
				})
			}
		})
	}
}

func TestServerWebSocketCreationFailuresBeforeResolution(t *testing.T) {
	for _, tt := range []struct {
		name        string
		now         int64
		deadlineErr error
		wantStatus  int
		wantCode    protocol.ErrorCode
	}{
		{
			name:       "ReplayExpiryOverflow",
			now:        math.MaxInt64,
			wantStatus: http.StatusUnauthorized,
			wantCode:   protocol.ErrorClockSkew,
		},
		{
			name:        "WriteDeadline",
			now:         1000,
			deadlineErr: context.DeadlineExceeded,
			wantStatus:  http.StatusServiceUnavailable,
			wantCode:    protocol.ErrorUnavailable,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			key := []byte("test-token")
			endpoint := target.MustParse("wg.example.com:51820")
			instance := newSessionTestServer(t, key, endpoint, time.Second)
			instance.config.WallClock = func() time.Time { return time.Unix(tt.now, 0) }
			resolver := &serverTestResolver{err: errors.New("unexpected lookup")}
			instance.config.Resolver = resolver
			hello := protocol.ClientHello{
				Mode:        protocol.HelloCreate,
				UnixSeconds: tt.now,
				Nonce:       protocol.Nonce{1},
				LaneID:      1,
				Generation:  1,
				PathGroupID: 1,
				Target:      endpoint,
			}
			headers, err := wsheader.Headers("/_wirehop", hello, key)
			if err != nil {
				t.Fatal(err)
			}
			request := webSocketAdmissionRequest(headers)
			writer := &admissionTestWriter{ResponseRecorder: httptest.NewRecorder(), deadlineErr: tt.deadlineErr}
			instance.WebSocketHandler(t.Context()).ServeHTTP(writer, request)
			if writer.Code != tt.wantStatus {
				t.Fatalf("HTTP status = %d, want %d", writer.Code, tt.wantStatus)
			}
			reply, err := wsheader.ParseRejection(writer.Header())
			if err != nil {
				t.Fatal(err)
			}
			if err := protocol.VerifyServerHello(reply, key); err != nil {
				t.Fatal(err)
			}
			if reply.RequestNonce != hello.Nonce || reply.Rejection.Code != tt.wantCode ||
				reply.Rejection.Disposition != protocol.RetryLane {
				t.Fatalf("unexpected rejection: %+v", reply)
			}
			if resolver.host != "" || instance.Snapshot() != (Snapshot{}) {
				t.Fatalf("failed admission resolved %q or retained resources: %+v", resolver.host, instance.Snapshot())
			}
		})
	}
}

func TestServerWebSocketAdmissionRejectsMalformedHello(t *testing.T) {
	now := time.Now().Unix()
	endpoint := target.MustParse("wg.example.com:51820")
	creation, err := wsheader.Headers("/_wirehop", protocol.ClientHello{
		Mode:        protocol.HelloCreate,
		UnixSeconds: now,
		Nonce:       protocol.Nonce{1},
		LaneID:      1,
		Generation:  1,
		PathGroupID: 1,
		Target:      endpoint,
	}, []byte("test-token"))
	if err != nil {
		t.Fatal(err)
	}
	join := protocol.ClientHello{
		Mode:        protocol.HelloJoin,
		UnixSeconds: now,
		Nonce:       protocol.Nonce{1},
		LaneID:      1,
		Generation:  1,
		PathGroupID: 1,
		SessionID:   protocol.SessionID{1},
	}
	joining, err := wsheader.Headers("/_wirehop", join, []byte{1})
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []struct {
		name    string
		headers http.Header
	}{
		{name: "Create", headers: creation},
		{name: "Join", headers: joining},
	} {
		t.Run(mode.name, func(t *testing.T) {
			for _, field := range []struct {
				name   string
				offset int
			}{
				{name: "Magic", offset: 0},
				{name: "Version", offset: 5},
				{name: "BodyLength", offset: 7},
				{name: "Mode", offset: 8},
				{name: "Nonce", offset: 17},
				{name: "Lane", offset: 29},
				{name: "Generation", offset: 30},
				{name: "PathGroup", offset: 31},
			} {
				t.Run(field.name, func(t *testing.T) {
					instance := newSessionTestServer(t, []byte("test-token"), endpoint, time.Second)
					resolver := &serverTestResolver{err: errors.New("test resolver failure")}
					instance.config.Resolver = resolver
					request := webSocketAdmissionRequest(mode.headers.Clone())
					mutateAdmissionHello(t, request.Header, func(b []byte) { b[field.offset] = 0 })
					response := httptest.NewRecorder()
					instance.WebSocketHandler(t.Context()).ServeHTTP(response, request)
					if response.Code != http.StatusBadRequest || response.Header().Get("WireHop-Rejection") != "" {
						t.Fatalf("malformed admission response = %d, headers %v", response.Code, response.Header())
					}
					if resolver.host != "" || instance.Snapshot() != (Snapshot{}) {
						t.Fatalf("malformed admission resolved %q or retained resources: %+v", resolver.host, instance.Snapshot())
					}
					if err := instance.replay.CheckAndStore(protocol.Nonce{1}, now, now+60); err != nil {
						t.Fatalf("malformed admission consumed creation nonce: %v", err)
					}
				})
			}
		})
	}
}

type admissionTestConnection struct {
	net.Conn
	output         bytes.Buffer
	deadline       time.Time
	onReadDeadline func()
}

func (c *admissionTestConnection) Write(p []byte) (int, error) {
	return c.output.Write(p)
}

func (c *admissionTestConnection) SetDeadline(deadline time.Time) error {
	c.deadline = deadline
	return nil
}

func (c *admissionTestConnection) SetReadDeadline(deadline time.Time) error {
	if c.onReadDeadline != nil {
		c.onReadDeadline()
	}
	return c.Conn.SetReadDeadline(deadline)
}

type admissionTestWriter struct {
	*httptest.ResponseRecorder
	deadline    time.Time
	deadlineErr error
}

func (w *admissionTestWriter) SetWriteDeadline(deadline time.Time) error {
	w.deadline = deadline
	return w.deadlineErr
}
