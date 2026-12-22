package client

import (
	"net"
	"os"
	"testing"

	"github.com/aofei/wirehop/internal/protocol"
	"golang.org/x/sys/windows"
)

func TestClassifyLaneFailure(t *testing.T) {
	for _, tt := range []struct {
		name  string
		errno windows.Errno
		want  protocol.ErrorDisposition
	}{
		{name: "WinsockAccessDenied", errno: windows.WSAEACCES, want: protocol.RejectLane},
		{name: "NetworkAccessDenied", errno: windows.ERROR_NETWORK_ACCESS_DENIED, want: protocol.RejectLane},
		{name: "ConnectionRefused", errno: windows.WSAECONNREFUSED, want: protocol.RetryLane},
		{name: "ConnectionReset", errno: windows.WSAECONNRESET, want: protocol.RetryLane},
		{name: "ConnectionTimeout", errno: windows.WSAETIMEDOUT, want: protocol.RetryLane},
	} {
		t.Run(tt.name, func(t *testing.T) {
			socketError := &net.OpError{
				Op:  "dial",
				Net: "tcp",
				Err: os.NewSyscallError("connect", tt.errno),
			}
			want := tt.want
			for _, tt := range []struct {
				name string
				err  error
			}{
				{name: "Raw", err: tt.errno},
				{name: "Socket", err: socketError},
				{name: "TLSHandshake", err: &handshakeError{carrier: "TLS", cause: socketError}},
				{name: "WebSocketHandshake", err: &handshakeError{carrier: "WebSocket", cause: socketError}},
			} {
				t.Run(tt.name, func(t *testing.T) {
					if disposition := classifyLaneFailure(tt.err); disposition != want {
						t.Fatalf("socket failure disposition = %d, want %d", disposition, want)
					}
					if want == protocol.RejectLane && laneFailureEndsSession(tt.err, 1) {
						t.Fatal("a permission-denied lane ended a session with another available lane")
					}
					if want == protocol.RejectLane && !laneFailureEndsSession(tt.err, 0) {
						t.Fatal("the last permission-denied lane did not end the session")
					}
				})
			}
		})
	}
}
