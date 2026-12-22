package wsheader

import (
	"encoding/base64"
	"errors"
	"math"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/target"
)

func admissionHello(mode protocol.HelloMode) protocol.ClientHello {
	hello := protocol.ClientHello{
		Mode:        mode,
		UnixSeconds: 5,
		Nonce:       protocol.Nonce{4},
		LaneID:      1,
		Generation:  2,
		PathGroupID: 3,
	}
	if mode == protocol.HelloCreate {
		hello.Target = target.MustParse("wg.example.com:51820")
	} else {
		hello.SessionID = protocol.SessionID{7}
	}
	return hello
}

func TestHeaders(t *testing.T) {
	for _, tt := range []struct {
		name string
		mode protocol.HelloMode
	}{
		{name: "Create", mode: protocol.HelloCreate},
		{name: "Join", mode: protocol.HelloJoin},
	} {
		t.Run(tt.name, func(t *testing.T) {
			hello := admissionHello(tt.mode)
			key := []byte("secret token\x00\xff")
			for _, path := range []string{"/", "/_wirehop", "/a%2Fb", "/" + strings.Repeat("a", MaxPathSize-1)} {
				headers, err := Headers(path, hello, key)
				if err != nil {
					t.Fatal(err)
				}
				parsedURL, err := url.Parse("https://relay.example" + path)
				if err != nil {
					t.Fatal(err)
				}
				request := &http.Request{Method: http.MethodGet, URL: parsedURL, Header: headers}
				parsed, err := Parse(request)
				if err != nil {
					t.Fatal(err)
				}
				if err := Verify(request, parsed, key); err != nil {
					t.Fatal(err)
				}
				parsed.AuthTag = protocol.AuthTag{}
				if parsed != hello {
					t.Fatalf("Parse() = %+v, want %+v", parsed, hello)
				}
			}
			if _, err := Headers("/", hello, nil); !errors.Is(err, protocol.ErrMissingAuthKey) {
				t.Fatalf("missing key error = %v", err)
			}
			for _, path := range []string{"", "/" + strings.Repeat("a", MaxPathSize)} {
				if _, err := Headers(path, hello, key); !errors.Is(err, ErrInvalid) {
					t.Fatalf("invalid path error = %v", err)
				}
			}
			for _, mutate := range []func(*protocol.ClientHello){
				func(h *protocol.ClientHello) { h.Mode = 0 },
				func(h *protocol.ClientHello) { h.LaneID = 0 },
				func(h *protocol.ClientHello) { h.Generation = 0 },
				func(h *protocol.ClientHello) { h.PathGroupID = 0 },
				func(h *protocol.ClientHello) { h.Nonce = protocol.Nonce{} },
				func(h *protocol.ClientHello) { h.UnixSeconds = 0 },
				func(h *protocol.ClientHello) {
					h.Target = target.Endpoint{}
					h.SessionID = protocol.SessionID{}
				},
				func(h *protocol.ClientHello) {
					h.Target = target.MustParse("wg.example.com:51820")
					h.SessionID = protocol.SessionID{1}
				},
			} {
				invalid := hello
				mutate(&invalid)
				if _, err := Headers("/", invalid, key); !errors.Is(err, ErrInvalid) {
					t.Fatalf("invalid hello %+v error = %v", invalid, err)
				}
			}
		})
	}
}

func TestVerify(t *testing.T) {
	for _, mode := range []protocol.HelloMode{protocol.HelloCreate, protocol.HelloJoin} {
		hello := admissionHello(mode)
		key := []byte("test-token")
		headers, err := Headers("/_wirehop", hello, key)
		if err != nil {
			t.Fatal(err)
		}
		request := &http.Request{
			Method: http.MethodGet,
			URL:    &url.URL{Path: "/_wirehop"},
			Header: headers,
		}
		parsed, err := Parse(request)
		if err != nil {
			t.Fatal(err)
		}
		for _, tt := range []struct {
			name   string
			mutate func(*protocol.ClientHello)
		}{
			{name: "LaneID", mutate: func(h *protocol.ClientHello) { h.LaneID++ }},
			{name: "Generation", mutate: func(h *protocol.ClientHello) { h.Generation++ }},
			{name: "PathGroupID", mutate: func(h *protocol.ClientHello) { h.PathGroupID++ }},
			{name: "Nonce", mutate: func(h *protocol.ClientHello) { h.Nonce[0]++ }},
			{name: "Timestamp", mutate: func(h *protocol.ClientHello) { h.UnixSeconds++ }},
			{name: "AuthTag", mutate: func(h *protocol.ClientHello) { h.AuthTag[0]++ }},
			{
				name: "Destination",
				mutate: func(h *protocol.ClientHello) {
					if h.Mode == protocol.HelloCreate {
						h.Target = target.MustParse("other.example.com:51820")
					} else {
						h.SessionID[0]++
					}
				},
			},
			{
				name: "Operation",
				mutate: func(h *protocol.ClientHello) {
					if h.Mode == protocol.HelloCreate {
						h.Mode, h.Target, h.SessionID = protocol.HelloJoin, target.Endpoint{}, protocol.SessionID{7}
					} else {
						h.Mode, h.Target, h.SessionID = protocol.HelloCreate, target.MustParse("wg.example.com:51820"), protocol.SessionID{}
					}
				},
			},
		} {
			t.Run(tt.name+string(rune('0'+mode)), func(t *testing.T) {
				mutated := parsed
				tt.mutate(&mutated)
				if err := Verify(request, mutated, key); !errors.Is(err, protocol.ErrAuthenticationFailed) {
					t.Fatalf("Verify() error = %v", err)
				}
			})
		}
		if err := Verify(request, parsed, []byte("wrong-key")); !errors.Is(err, protocol.ErrAuthenticationFailed) {
			t.Fatalf("wrong key error = %v", err)
		}
		request.URL.Path = "/other"
		if err := Verify(request, parsed, key); !errors.Is(err, protocol.ErrAuthenticationFailed) {
			t.Fatalf("changed path error = %v", err)
		}
		request.URL.Path = "/_wirehop"
		if err := protocol.VerifyClientHello(parsed, key); !errors.Is(err, protocol.ErrAuthenticationFailed) {
			t.Fatalf("WebSocket tag accepted on raw stream: %v", err)
		}
		if err := protocol.SignClientHello(&parsed, key); err != nil {
			t.Fatal(err)
		}
		if err := Verify(request, parsed, key); !errors.Is(err, protocol.ErrAuthenticationFailed) {
			t.Fatalf("raw stream tag accepted on WebSocket: %v", err)
		}
	}
}

func TestHeadersWireLayout(t *testing.T) {
	// The vectors are calculated independently from the binary hello and WebSocket HMAC layouts.
	for _, tt := range []struct {
		name  string
		mode  protocol.HelloMode
		value string
	}{
		{
			name: "Create",
			mode: protocol.HelloCreate,
			value: "WireHop-HMAC V0hPUAABAEwBAAAAAAAAAAUEAAAAAAAAAAAAAAABAgN3Zy5l" +
				"eGFtcGxlLmNvbTo1MTgyMERKwEAY-AvD4Qs52qW_k46Wv9hyWKleQXr4V-p8g07_",
		},
		{
			name: "Join",
			mode: protocol.HelloJoin,
			value: "WireHop-HMAC V0hPUAABAEgCAAAAAAAAAAUEAAAAAAAAAAAAAAABAgMHAAAAAAAA" +
				"AAAAAAAAAAAApZ7L4iLX15UCQZfe1hJvzZ0ljKnr1Ff2npar_4AP8Og",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			headers, err := Headers("/_wirehop", admissionHello(tt.mode), []byte("test-token"))
			if err != nil {
				t.Fatal(err)
			}
			if len(headers) != 1 || len(headers.Values("Authorization")) != 1 || headers.Get("Authorization") != tt.value {
				t.Fatalf("unexpected admission headers: %v", headers)
			}
		})
	}
}

func TestHeadersMaximum(t *testing.T) {
	hello := admissionHello(protocol.HelloCreate)
	hello.Target = target.MustParse(strings.Join([]string{
		strings.Repeat("a", 63), strings.Repeat("b", 63), strings.Repeat("c", 63), strings.Repeat("d", 61),
	}, ".") + ":65535")
	hello.LaneID, hello.Generation, hello.PathGroupID = math.MaxUint64, math.MaxUint64, math.MaxUint64
	hello.UnixSeconds = math.MaxInt64
	key := []byte("token")
	headers, err := Headers("/", hello, key)
	if err != nil {
		t.Fatal(err)
	}
	if size := len(headers.Get("Authorization")); size != 480 {
		t.Fatalf("maximum authorization size = %d, want 480", size)
	}
	request := &http.Request{
		Method: http.MethodGet,
		URL:    &url.URL{Path: "/"},
		Header: headers,
	}
	parsed, err := Parse(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := Verify(request, parsed, key); err != nil {
		t.Fatal(err)
	}
	parsed.AuthTag = protocol.AuthTag{}
	if parsed != hello {
		t.Fatalf("Parse() = %+v, want %+v", parsed, hello)
	}
}

func TestParse(t *testing.T) {
	if _, err := Parse(nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil request error = %v", err)
	}
	headers, err := Headers("/_wirehop", admissionHello(protocol.HelloJoin), []byte("token"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name   string
		mutate func(*http.Request)
	}{
		{name: "MissingURL", mutate: func(r *http.Request) { r.URL = nil }},
		{name: "Method", mutate: func(r *http.Request) { r.Method = http.MethodPost }},
		{name: "EmptyPath", mutate: func(r *http.Request) { r.URL.Path = "" }},
		{name: "LongPath", mutate: func(r *http.Request) { r.URL.Path = "/" + strings.Repeat("a", MaxPathSize) }},
		{name: "EmptyQuery", mutate: func(r *http.Request) { r.URL.ForceQuery = true }},
		{name: "Query", mutate: func(r *http.Request) { r.URL.RawQuery = "a=1" }},
		{name: "Missing", mutate: func(r *http.Request) { r.Header.Del("Authorization") }},
		{name: "Duplicate", mutate: func(r *http.Request) { r.Header.Add("Authorization", headers.Get("Authorization")) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			request := &http.Request{
				Method: http.MethodGet,
				URL:    &url.URL{Path: "/_wirehop"},
				Header: headers.Clone(),
			}
			tt.mutate(request)
			if _, err := Parse(request); !errors.Is(err, ErrInvalid) {
				t.Fatalf("Parse() error = %v, want %v", err, ErrInvalid)
			}
		})
	}

	const authorizationPrefix = Scheme + " "
	valid := headers.Get("Authorization")
	token := strings.TrimPrefix(valid, authorizationPrefix)
	for _, tt := range []struct {
		name   string
		prefix string
	}{
		{name: "LowercaseScheme", prefix: "wirehop-hmac "},
		{name: "MultipleSpaces", prefix: "WireHop-HMAC   "},
		{name: "MixedCase", prefix: "WIREhop-Hmac  "},
	} {
		t.Run(tt.name, func(t *testing.T) {
			request := &http.Request{Method: http.MethodGet, URL: &url.URL{Path: "/_wirehop"}, Header: headers.Clone()}
			request.Header.Set("Authorization", tt.prefix+token)
			hello, err := Parse(request)
			if err != nil {
				t.Fatal(err)
			}
			if err := Verify(request, hello, []byte("token")); err != nil {
				t.Fatal(err)
			}
		})
	}

	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	last := strings.IndexByte(alphabet, valid[len(valid)-1])
	if last < 0 || last%4 != 0 {
		t.Fatal("join fixture must end with two unused bits")
	}
	for _, tt := range []struct {
		name  string
		value string
	}{
		{name: "Empty"},
		{name: "Scheme", value: "Bearer token"},
		{name: "EmptyHello", value: authorizationPrefix},
		{name: "MissingSpace", value: Scheme + token},
		{name: "Tab", value: Scheme + "\t" + token},
		{name: "EmbeddedSpace", value: valid[:32] + " " + valid[32:]},
		{name: "TrailingSpace", value: valid + " "},
		{name: "Padding", value: valid + "="},
		{name: "CarriageReturn", value: valid[:32] + "\r" + valid[32:]},
		{name: "LineFeed", value: valid[:32] + "\n" + valid[32:]},
		{name: "TrailingBits", value: valid[:len(valid)-1] + string(alphabet[last+1])},
		{name: "InvalidAlphabet", value: valid[:32] + "+" + valid[33:]},
		{name: "TruncatedHello", value: valid[:len(valid)-3]},
		{name: "BadMagic", value: authorizationPrefix + "A" + valid[len(authorizationPrefix)+1:]},
		{name: "TooLong", value: authorizationPrefix + strings.Repeat("A", 468)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			request := &http.Request{
				Method: http.MethodGet,
				URL:    &url.URL{Path: "/_wirehop"},
				Header: make(http.Header),
			}
			request.Header.Set("Authorization", tt.value)
			if _, err := Parse(request); !errors.Is(err, ErrInvalid) {
				t.Fatalf("Parse() error = %v, want %v", err, ErrInvalid)
			}
		})
	}
}

func FuzzParseAdmission(f *testing.F) {
	for _, mode := range []protocol.HelloMode{protocol.HelloCreate, protocol.HelloJoin} {
		headers, err := Headers("/_wirehop", admissionHello(mode), []byte("token"))
		if err != nil {
			f.Fatal(err)
		}
		value := headers.Get("Authorization")
		f.Add(value)
		f.Add(value + "\r\n")
		f.Add(value + "=")
	}
	f.Add("")
	f.Fuzz(func(t *testing.T, value string) {
		request := &http.Request{
			Method: http.MethodGet,
			URL:    &url.URL{Path: "/_wirehop"},
			Header: make(http.Header),
		}
		request.Header.Set("Authorization", value)
		parsed, err := Parse(request)
		if err != nil {
			return
		}
		encoded, err := protocol.MarshalClientHello(parsed)
		if err != nil || len(encoded) > protocol.MaxClientHelloSize {
			t.Fatalf("accepted hello cannot be bounded and re-encoded: %v", err)
		}
		scheme, token, ok := strings.Cut(value, " ")
		if !ok || !strings.EqualFold(scheme, Scheme) || strings.TrimLeft(token, " ") != base64.RawURLEncoding.EncodeToString(encoded) {
			t.Fatal("accepted noncanonical admission credential")
		}
	})
}
