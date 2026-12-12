package wsheader

import (
	"net/http"

	"github.com/aofei/wirehop/internal/protocol"
)

const (
	// headerRejection carries one authenticated binary admission rejection.
	headerRejection = "WireHop-Rejection"
)

// SetRejection encodes rejection into headers.
func SetRejection(headers http.Header, rejection protocol.ServerHello) error {
	if headers == nil || rejection.Result != protocol.ServerRejected {
		return ErrInvalid
	}
	encoded, err := protocol.MarshalServerHello(rejection)
	if err != nil {
		return err
	}
	headers.Set(headerRejection, headerEncoding.EncodeToString(encoded))
	return nil
}

// ParseRejection decodes one canonical rejection from headers.
func ParseRejection(headers http.Header) (protocol.ServerHello, error) {
	encoded, err := decodeHeader(headers, headerRejection, "", protocol.MaxServerHelloSize)
	if err != nil {
		return protocol.ServerHello{}, err
	}
	rejection, err := protocol.ParseServerHello(encoded)
	if err != nil || rejection.Result != protocol.ServerRejected {
		return protocol.ServerHello{}, ErrInvalid
	}
	return rejection, nil
}
