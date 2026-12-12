package server

import (
	"net"
	"os"
	"testing"

	"golang.org/x/sys/windows"
)

func TestWindowsAcceptRecovery(t *testing.T) {
	for _, errno := range []windows.Errno{
		windows.WSAEMFILE, windows.WSAENOBUFS, windows.ERROR_NOT_ENOUGH_MEMORY,
		windows.WSAECONNRESET, windows.WSAECONNABORTED, windows.ERROR_CONNECTION_ABORTED, windows.WSAETIMEDOUT,
	} {
		cause := os.NewSyscallError("AcceptEx", errno)
		err := &net.OpError{Op: "accept", Net: "tcp", Err: cause}
		if !temporaryAcceptError(err) {
			t.Errorf("socket error %d stopped the listener", errno)
		}
		testWebSocketAcceptRecovery(t, cause)
	}
}
