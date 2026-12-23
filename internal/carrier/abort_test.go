package carrier

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"testing"
	"time"

	"github.com/aofei/wirehop/internal/protocol"
	"github.com/coder/websocket"
)

// closeDeadlineConn models TLS installing a deadline before it writes its close notification.
type closeDeadlineConn struct {
	net.Conn
	onClose func()
}

func (c closeDeadlineConn) Close() error {
	if err := c.Conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	c.onClose()
	return c.Conn.Close()
}

func TestWebSocketConnPreservesTLSCloseDeadline(t *testing.T) {
	for _, role := range []string{"Client", "Server"} {
		t.Run(role, func(t *testing.T) {
			local, peer := net.Pipe()
			defer local.Close()
			defer peer.Close()
			deadline := new(webSocketDeadline)
			connection := WebSocketConn{networkConnection: local, deadline: deadline}
			if err := connection.setWriteDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			called := false
			transport := closeDeadlineConn{
				Conn: local,
				onClose: func() {
					called = true
					// An application write can finish just as the library closes the upgraded transport.
					if err := connection.setWriteDeadline(time.Time{}); !errors.Is(err, net.ErrClosed) {
						t.Errorf("deadline reset during close = %v, want net.ErrClosed", err)
					}
				},
			}
			var upgraded io.Closer
			if role == "Client" {
				upgraded = &webSocketResponseBody{ReadWriteCloser: transport, deadline: deadline}
			} else {
				upgraded = webSocketNetworkConn{Conn: transport, deadline: deadline}
			}
			if err := upgraded.Close(); err != nil {
				t.Fatal(err)
			}
			if !called {
				t.Fatal("upgraded transport was not closed")
			}
		})
	}
}

func TestWebSocketConnCloseGracefully(t *testing.T) {
	for _, tt := range []struct {
		name   string
		secure bool
		silent bool
	}{
		{name: "WS"},
		{name: "WSS", secure: true},
		{name: "SilentWS", silent: true},
		{name: "SilentWSS", secure: true, silent: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			closed := make(chan struct{})
			result := make(chan error, 1)
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				peer, err := AcceptWebSocket(w, r, nil)
				if err != nil {
					result <- err
					return
				}
				defer peer.Close()
				frame, err := peer.ReadFrame(ctx)
				if err != nil || frame.Type != protocol.FrameCloseSession {
					result <- errors.New("missing WireHop CloseSession before WebSocket close")
					return
				}
				if tt.silent {
					// Defer the library's automatic Close response until the local deadline expires.
					select {
					case <-ctx.Done():
					case <-closed:
					}
				}
				_, err = peer.ReadFrame(ctx)
				result <- err
			}))
			if tt.secure {
				server.StartTLS()
			} else {
				server.Start()
			}
			defer server.Close()
			socket := make(chan net.Conn, 1)
			dialCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
				GotConn: func(info httptrace.GotConnInfo) { socket <- info.Conn },
			})
			client, _, err := DialWebSocket(dialCtx, "ws"+strings.TrimPrefix(server.URL, "http"),
				&websocket.DialOptions{HTTPClient: server.Client()})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			client.SetNetworkConnection(<-socket)
			if err := client.WriteFrames(ctx, []protocol.Frame{{Type: protocol.FrameCloseSession}}); err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			err = client.CloseGracefully()
			close(closed)
			if tt.silent {
				if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
					t.Fatalf("silent close took %s, error %v", time.Since(start), err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if again := client.Close(); again != err {
				t.Fatalf("repeated close = %v, want %v", again, err)
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case err := <-result:
				if websocket.CloseStatus(err) != websocket.StatusNormalClosure {
					t.Fatalf("peer read = %v, want normal closure", err)
				}
			}
		})
	}
	t.Run("WSSFullSendBuffer", func(t *testing.T) {
		testTLSCloseWithFullSendBuffer(t, (*WebSocketConn).CloseGracefully, context.DeadlineExceeded)
	})
}

func testTLSCloseWithFullSendBuffer(t *testing.T, closeWebSocket func(*WebSocketConn) error, wantErr error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	release := make(chan struct{})
	accepted := make(chan error, 1)
	peerFinished := make(chan struct{})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(peerFinished)
		connection, err := AcceptWebSocket(w, r, nil)
		accepted <- err
		if err == nil {
			defer connection.Close()
			<-release
		}
	}))
	server.Config.ConnContext = func(ctx context.Context, connection net.Conn) context.Context {
		if err := connection.(*tls.Conn).NetConn().(*net.TCPConn).SetReadBuffer(4096); err != nil {
			t.Error(err)
		}
		return ctx
	}
	server.StartTLS()
	var raw *net.TCPConn
	var closeCarrier, closeOwner func() error
	var closeFinished chan struct{}
	peerObserved := false
	t.Cleanup(func() {
		if raw != nil {
			raw.Close()
		}
		if closeOwner != nil {
			closeOwner()
		}
		close(release)
		server.Close()
		if peerObserved {
			<-peerFinished
		}
		if closeFinished != nil {
			<-closeFinished
		}
	})
	if closeWebSocket != nil {
		sockets := make(chan *net.TCPConn, 1)
		transport := server.Client().Transport.(*http.Transport).Clone()
		transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			connection, err := (&net.Dialer{}).DialContext(ctx, network, address)
			if err == nil {
				sockets <- connection.(*net.TCPConn)
			}
			return connection, err
		}
		defer transport.CloseIdleConnections()
		connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), &websocket.DialOptions{
			HTTPClient: &http.Client{Transport: transport},
		})
		if err != nil {
			t.Fatal(err)
		}
		raw = <-sockets
		connection.SetNetworkConnection(raw)
		closeCarrier = func() error { return closeWebSocket(connection) }
		closeOwner = connection.Close
	} else {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		go func() {
			defer close(peerFinished)
			peer, err := listener.Accept()
			if err != nil {
				accepted <- err
				return
			}
			defer peer.Close()
			if err := peer.(*net.TCPConn).SetReadBuffer(4096); err != nil {
				accepted <- err
				return
			}
			secure := tls.Server(peer, server.TLS)
			err = secure.HandshakeContext(ctx)
			accepted <- err
			if err == nil {
				<-release
			}
		}()
		connection, err := (&tls.Dialer{Config: server.Client().Transport.(*http.Transport).TLSClientConfig}).
			DialContext(ctx, "tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		secure := connection.(*tls.Conn)
		raw = secure.NetConn().(*net.TCPConn)
		stream := NewStreamConn(secure)
		closeCarrier, closeOwner = stream.Abort, stream.Close
	}
	peerError := <-accepted
	peerObserved = true
	if peerError != nil {
		t.Fatal(peerError)
	}
	if err := ConfigureTCP(raw); err != nil {
		t.Fatal(err)
	}
	if err := raw.SetWriteBuffer(4096); err != nil {
		t.Fatal(err)
	}
	// Fill TCP directly so the completed TLS writer does not retain a prior write error.
	// A fresh deadline for each write distinguishes backpressure from time spent in successful writes.
	writeUntilBlocked := func(buffer []byte) int {
		written := 0
		for {
			if err := ctx.Err(); err != nil {
				t.Fatalf("fill TCP send buffer: %v", err)
			}
			if err := raw.SetWriteDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			n, err := raw.Write(buffer)
			written += n
			if err != nil {
				assertNetworkTimeout(t, err)
				return written
			}
		}
	}
	if writeUntilBlocked(make([]byte, 64*1024)) == 0 {
		t.Fatal("TCP send buffer accepted no bytes")
	}
	writeUntilBlocked([]byte{0})
	if err := raw.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	closeFinished = make(chan struct{})
	go func() {
		defer close(closeFinished)
		result <- closeCarrier()
	}()
	select {
	case <-ctx.Done():
		t.Fatalf("close did not complete: %v", ctx.Err())
	case err := <-result:
		if !errors.Is(err, wantErr) {
			t.Fatalf("close error = %v, want %v", err, wantErr)
		}
	case <-time.After(time.Second):
		t.Fatal("close waited for TLS close_notify with a full TCP send buffer")
	}
}
