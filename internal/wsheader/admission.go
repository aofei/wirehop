// Package wsheader encodes and validates WireHop WebSocket admission headers.
package wsheader

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"net/http"
	"strings"

	"github.com/aofei/wirehop/internal/protocol"
)

// ErrInvalid indicates missing, duplicated, malformed, or inconsistent admission headers.
var ErrInvalid = errors.New("invalid WebSocket admission headers")

const (
	// Subprotocol is the WebSocket subprotocol for wire protocol version one.
	Subprotocol = "wirehop.v1"

	// MaxPathSize leaves room for bounded admission fields within the direct server's request-header budget.
	MaxPathSize = 8 * 1024

	// Scheme identifies the HTTP authentication scheme for a signed WireHop client hello.
	Scheme = "WireHop-HMAC"
)

// headerEncoding requires unpadded base64url and zero unused trailing bits.
var headerEncoding = base64.RawURLEncoding.Strict()

// Headers signs hello for an HTTP GET to path and returns its canonical admission header.
func Headers(path string, hello protocol.ClientHello, key []byte) (http.Header, error) {
	encoded, err := authenticate(http.MethodGet, path, hello, key)
	if err != nil {
		return nil, err
	}
	headers := make(http.Header)
	headers.Set("Authorization", Scheme+" "+headerEncoding.EncodeToString(encoded))
	return headers, nil
}

// Parse decodes one creation or join request without authenticating it.
func Parse(request *http.Request) (protocol.ClientHello, error) {
	if request == nil || request.Method != http.MethodGet || request.URL == nil ||
		request.URL.ForceQuery || request.URL.RawQuery != "" {
		return protocol.ClientHello{}, ErrInvalid
	}
	if path := request.URL.EscapedPath(); path == "" || len(path) > MaxPathSize {
		return protocol.ClientHello{}, ErrInvalid
	}
	encoded, err := decodeHeader(request.Header, "Authorization", Scheme, protocol.MaxClientHelloSize)
	if err != nil {
		return protocol.ClientHello{}, err
	}
	hello, err := protocol.ParseClientHello(encoded)
	if err != nil {
		return protocol.ClientHello{}, ErrInvalid
	}
	return hello, nil
}

// Verify authenticates a parsed hello against the received method and escaped path.
func Verify(request *http.Request, hello protocol.ClientHello, key []byte) error {
	encoded, err := authenticate(request.Method, request.URL.EscapedPath(), hello, key)
	if err != nil {
		return err
	}
	if !hmac.Equal(hello.AuthTag[:], encoded[len(encoded)-len(hello.AuthTag):]) {
		return protocol.ErrAuthenticationFailed
	}
	return nil
}

// authenticate returns the canonical binary hello with a tag bound to the HTTP endpoint.
func authenticate(method, path string, hello protocol.ClientHello, key []byte) ([]byte, error) {
	if len(key) == 0 {
		return nil, protocol.ErrMissingAuthKey
	}
	if method != http.MethodGet || path == "" || len(path) > MaxPathSize {
		return nil, ErrInvalid
	}
	encoded, err := protocol.MarshalClientHello(hello)
	if err != nil {
		return nil, ErrInvalid
	}
	unsigned := encoded[:len(encoded)-len(hello.AuthTag)]
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte{'W', 'H', 'O', 'W', byte(len(method))})
	mac.Write([]byte(method))
	mac.Write(binary.BigEndian.AppendUint16(nil, uint16(len(path))))
	mac.Write([]byte(path))
	mac.Write(unsigned)
	return mac.Sum(unsigned), nil
}

// decodeHeader decodes exactly one bounded, canonical admission field.
func decodeHeader(headers http.Header, name, scheme string, maximum int) ([]byte, error) {
	values := headers.Values(name)
	if len(values) != 1 {
		return nil, ErrInvalid
	}
	value := values[0]
	if scheme != "" {
		got, token, ok := strings.Cut(value, " ")
		if !ok || !strings.EqualFold(got, scheme) {
			return nil, ErrInvalid
		}
		value = strings.TrimLeft(token, " ")
	}
	// Strict base64 decoding still ignores carriage returns and newlines.
	if len(value) > headerEncoding.EncodedLen(maximum) || strings.ContainsAny(value, "\r\n") {
		return nil, ErrInvalid
	}
	encoded, err := headerEncoding.DecodeString(value)
	if err != nil {
		return nil, ErrInvalid
	}
	return encoded, nil
}
