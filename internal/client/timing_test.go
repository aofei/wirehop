package client

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	neturl "net/url"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aofei/wirehop/internal/clockmap"
	"github.com/aofei/wirehop/internal/monotime"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/relay"
	"github.com/aofei/wirehop/internal/target"
	"github.com/aofei/wirehop/internal/wsheader"
)

func TestClientDialWebSocketRejection(t *testing.T) {
	for _, tt := range []struct {
		name     string
		response string
		status   int
	}{
		{
			name:     "Forbidden",
			response: "HTTP/1.1 403 Forbidden\r\nContent-Length: 1024\r\n\r\n",
			status:   http.StatusForbidden,
		},
		{
			name:     "Unavailable",
			response: "HTTP/1.1 503 Unavailable\r\nContent-Length: 1024\r\n\r\n",
			status:   http.StatusServiceUnavailable,
		},
		{
			name: "InvalidUpgrade",
			response: "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n" +
				"Sec-WebSocket-Accept: invalid\r\n\r\n",
			status: http.StatusSwitchingProtocols,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, peer := net.Pipe()
				defer client.Close()
				defer peer.Close()
				result := make(chan error, 1)
				go func() {
					if _, err := http.ReadRequest(bufio.NewReader(peer)); err != nil {
						result <- err
						return
					}
					_, err := io.WriteString(peer, tt.response)
					result <- err
				}()
				instance := &Client{config: Config{Clock: monotime.New(), HandshakeTimeout: time.Second}}
				url := testLaneSpec(t, "ws://relay.example/_wirehop").URL()
				prepared := &preparedWebSocketConnection{Conn: client, targetAddress: url.Address()}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				started := time.Now()
				connection, response, _, stop, _, err := instance.dialWebSocket(ctx, url, nil, prepared, time.Second)
				defer stop()
				if err := <-result; err != nil {
					t.Fatal(err)
				}
				if connection != nil || response == nil || response.StatusCode != tt.status || err == nil {
					t.Fatalf("dialWebSocket() = %v, %v, %v", connection, response, err)
				}
				if elapsed := time.Since(started); elapsed != 0 {
					t.Fatalf("rejection waited %v for the unused response body", elapsed)
				}
			})
		})
	}
}

func TestWebSocketAdmissionAfterUpgrade(t *testing.T) {
	for _, tt := range []struct {
		name        string
		extraHeader string
		message     string
		wantErr     error
		disposition protocol.ErrorDisposition
		wait        time.Duration
	}{
		{
			name: "DuplicateSubprotocol", extraHeader: "Sec-WebSocket-Protocol: other.v1\r\n",
			wantErr: ErrUnexpectedServerResponse, disposition: protocol.RejectLane,
		},
		{name: "MissingMessage", wantErr: context.DeadlineExceeded, disposition: protocol.RetryLane, wait: time.Second},
		{
			name: "MissingContinuation", message: "\x02\x04WHOR",
			wantErr: context.DeadlineExceeded, disposition: protocol.RetryLane, wait: time.Second,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, peer := net.Pipe()
				defer client.Close()
				defer peer.Close()
				result := make(chan error, 1)
				go func() {
					req, err := http.ReadRequest(bufio.NewReader(peer))
					if err != nil {
						result <- err
						return
					}
					accept := sha1.Sum([]byte(req.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
					_, err = io.WriteString(peer, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"+
						"Sec-WebSocket-Protocol: "+wsheader.Subprotocol+"\r\nSec-WebSocket-Accept: "+
						base64.StdEncoding.EncodeToString(accept[:])+"\r\n"+tt.extraHeader+"\r\n"+tt.message)
					result <- err
				}()
				attempt := admissionAttempt{
					hello: protocol.ClientHello{
						UnixSeconds: 1000, Nonce: protocol.Nonce{1}, LaneID: 1, Generation: 1, PathGroupID: 1,
					},
					authenticationClock: newAuthenticationClock(func() time.Time { return time.Unix(1000, 0) }),
				}
				instance := &Client{config: Config{
					Target:           target.MustParse("127.0.0.1:51820"),
					Token:            []byte("test-token"),
					Clock:            monotime.New(),
					HandshakeTimeout: time.Second,
				}}
				url := testLaneSpec(t, "ws://relay.example/_wirehop").URL()
				prepared := &preparedWebSocketConnection{Conn: client, targetAddress: url.Address()}
				started := time.Now()
				lane, credentials, err := instance.openPreparedCreation(t.Context(), url, attempt, prepared)
				if writeErr := <-result; writeErr != nil {
					t.Fatal(writeErr)
				}
				if !errors.Is(err, tt.wantErr) || classifyLaneFailure(err) != tt.disposition {
					t.Fatalf("admission error = %v (%v), want %v (%v)", err, classifyLaneFailure(err), tt.wantErr, tt.disposition)
				}
				// The extra creation budget for target resolution ends at the HTTP upgrade.
				if elapsed := time.Since(started); elapsed != tt.wait {
					t.Fatalf("waited %v for the server hello, want %v", elapsed, tt.wait)
				}
				if lane.connection != nil || credentials != (creationResult{}) {
					t.Fatal("incomplete server hello published a lane or credentials")
				}
				if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
					t.Fatalf("read after admission failure = %v, want EOF", err)
				}
			})
		})
	}
}

func TestAdmissionAttemptAccept(t *testing.T) {
	for _, tt := range []struct {
		name        string
		receive     uint64
		remote      uint64
		wantErr     error
		disposition protocol.ErrorDisposition
	}{
		{name: "MaximumUncertainty", receive: 10_000_001, remote: 1},
		{name: "MaximumTimestamp", receive: 10_000_001, remote: math.MaxInt64},
		{
			name: "ExcessUncertainty", receive: 10_000_003, remote: 1,
			wantErr: relay.ErrStaleClockSample, disposition: protocol.RetryLane,
		},
		{
			name: "TimestampOverflow", receive: 10_000_001, remote: math.MaxInt64 + 1,
			wantErr: clockmap.ErrTimestampOverflow, disposition: protocol.RejectLane,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			timing := clockmap.Sample{
				LocalSendMicros:     1,
				RemoteReceiveMicros: tt.remote,
				RemoteSendMicros:    tt.remote,
				LocalReceiveMicros:  tt.receive,
			}
			clock := newAuthenticationClock(func() time.Time { return time.Unix(1000, 0) })
			attempt := admissionAttempt{
				hello: protocol.ClientHello{
					Mode:        protocol.HelloCreate,
					Nonce:       protocol.Nonce{1},
					PathGroupID: 1,
				},
				key:                 []byte("test-token"),
				authenticationClock: clock,
			}
			response := protocol.ServerHello{
				Result:            protocol.ServerSessionCreated,
				ServerUnixSeconds: 5000,
				RequestNonce:      attempt.hello.Nonce,
				ReceiveMicros:     timing.RemoteReceiveMicros,
				SendMicros:        timing.RemoteSendMicros,
				SessionID:         protocol.SessionID{2},
				PathGroupID:       attempt.hello.PathGroupID,
				SessionSecret:     protocol.SessionSecret{3},
			}
			if err := protocol.SignServerHello(&response, attempt.key); err != nil {
				t.Fatal(err)
			}
			lane, _, err := attempt.accept(response, timing.LocalSendMicros, timing.LocalReceiveMicros)
			if tt.wantErr != nil {
				if got := clock.Unix(); got != 1000 {
					t.Fatalf("unusable sample updated the authentication clock to %d", got)
				}
				if !errors.Is(err, tt.wantErr) || classifyLaneFailure(err) != tt.disposition {
					t.Fatalf("admission = %v (%v), want %v (%v)", err, classifyLaneFailure(err), tt.wantErr, tt.disposition)
				}
			} else if err != nil || lane.timing != timing || lane.mapping.UncertaintyMicros != 5_000_000 {
				t.Fatalf("boundary admission = %+v, %v", lane, err)
			}
		})
	}
}

func TestClientPrepareSOCKSTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		left, right := net.Pipe()
		defer left.Close()
		defer right.Close()
		greeting := make(chan error, 1)
		go func() {
			var buffer [3]byte
			_, err := io.ReadFull(right, buffer[:])
			greeting <- err
		}()
		instance := &Client{config: Config{HandshakeTimeout: 100 * time.Millisecond}}
		proxyURL, err := neturl.Parse("socks5://127.0.0.1:1080")
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		connection, err := instance.prepareSOCKS(t.Context(), left, proxyURL, "relay.example:443")
		if connection != nil || err == nil || time.Since(started) != instance.config.HandshakeTimeout {
			t.Fatalf("stalled SOCKS preparation = %v, %v after %v", connection, err, time.Since(started))
		}
		if err := <-greeting; err != nil {
			t.Fatal(err)
		}
	})
}
