package client

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	neturl "net/url"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aofei/wirehop/internal/clockmap"
	"github.com/aofei/wirehop/internal/monotime"
	"github.com/aofei/wirehop/internal/relay"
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

func TestCompleteAdmission(t *testing.T) {
	for _, tt := range []struct {
		name    string
		receive uint64
		wantErr bool
	}{
		{name: "MaximumUncertainty", receive: 10_000_001},
		{name: "ExcessUncertainty", receive: 10_000_003, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			timing := clockmap.Sample{
				LocalSendMicros:     1,
				RemoteReceiveMicros: 1,
				RemoteSendMicros:    1,
				LocalReceiveMicros:  tt.receive,
			}
			lane, err := completeAdmission(nil, timing)
			if tt.wantErr {
				if !errors.Is(err, relay.ErrStaleClockSample) || classifyLaneFailure(err) != failureRetry {
					t.Fatalf("uncertain admission = %v, want recoverable timing failure", err)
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
