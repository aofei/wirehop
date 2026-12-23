package wsheader

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func upgradeRequest() *http.Request {
	request := httptest.NewRequest(http.MethodGet, "http://relay.example/_wirehop", nil)
	header := request.Header
	header.Set("Connection", "keep-alive, UpGrAdE")
	header.Set("Upgrade", "WebSocket")
	header.Set("Sec-WebSocket-Version", "13")
	header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	header.Set("Origin", "https://RELAY.example")
	header.Set("Sec-WebSocket-Protocol", Subprotocol)
	return request
}

func TestPrepareUpgrade(t *testing.T) {
	request := upgradeRequest()
	header := request.Header
	if got, status := PrepareUpgrade(request, make(http.Header)); status != 0 || got != request {
		t.Fatalf("single offer returned a different request or status %d", status)
	}

	header.Set("Sec-WebSocket-Protocol", "other.v1, WireHop.v1")
	header.Add("Sec-WebSocket-Protocol", "other.v2,\t"+Subprotocol+" ")
	original := header.Clone()
	selected, status := PrepareUpgrade(request, make(http.Header))
	if status != 0 || selected == nil {
		t.Fatalf("multiple offers rejected with HTTP %d", status)
	}
	if values := selected.Header.Values("Sec-WebSocket-Protocol"); len(values) != 1 || values[0] != Subprotocol {
		t.Fatalf("selected offers = %q", values)
	}
	if !reflect.DeepEqual(request.Header, original) {
		t.Fatal("selection changed the caller's request")
	}

	for _, tt := range []struct {
		name   string
		status int
	}{
		{name: "Sec-WebSocket-Version", status: http.StatusBadRequest},
		{name: "Sec-WebSocket-Key", status: http.StatusBadRequest},
		{name: "Origin", status: http.StatusForbidden},
	} {
		t.Run(tt.name, func(t *testing.T) {
			duplicate := request.Clone(t.Context())
			duplicate.Header.Add(tt.name, header.Get(tt.name))
			if got, status := PrepareUpgrade(duplicate, make(http.Header)); got != nil || status != tt.status {
				t.Fatalf("duplicate field returned status %d, want %d", status, tt.status)
			}
		})
	}
}

func TestPrepareUpgradeSubprotocols(t *testing.T) {
	for _, tt := range []struct {
		name   string
		offers []string
		valid  bool
	}{
		{name: "TokenAlphabet", offers: []string{"AZaz09!#$%&'*+-.^_`|~, " + Subprotocol}, valid: true},
		{name: "EmptyListElements", offers: []string{", other, ,", "\t, " + Subprotocol + ", "}, valid: true},
		{name: "OnlyEmptyElements", offers: []string{" , ", "\t"}},
		{name: "DuplicateSelection", offers: []string{Subprotocol + ", " + Subprotocol}},
		{name: "DuplicateOther", offers: []string{"other, " + Subprotocol, "other"}},
		{name: "Space", offers: []string{"bad token, " + Subprotocol}},
		{name: "Quoted", offers: []string{Subprotocol, `"other"`}},
		{name: "Parameter", offers: []string{Subprotocol + ", other;q=1"}},
		{name: "NonASCII", offers: []string{Subprotocol + ", café"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			request := upgradeRequest()
			request.Header.Del(subprotocolHeader)
			for _, offer := range tt.offers {
				request.Header.Add(subprotocolHeader, offer)
			}
			got, status := PrepareUpgrade(request, make(http.Header))
			if tt.valid {
				if status != 0 || got == nil || !ValidSelection(got.Header) {
					t.Fatalf("valid offers %q failed selection with HTTP %d", tt.offers, status)
				}
			} else if got != nil || status != http.StatusBadRequest {
				t.Fatalf("invalid offers %q returned HTTP %d, want 400", tt.offers, status)
			}
		})
	}
}

func TestPrepareUpgradeOrigin(t *testing.T) {
	for _, tt := range []struct {
		name   string
		origin string
		host   string
		valid  bool
	}{
		{name: "IPv6", origin: "https://[2001:db8::1]:8443", host: "[2001:db8::1]:8443", valid: true},
		{name: "IPv6WithoutPort", origin: "https://[2001:db8::1]", host: "[2001:db8::1]", valid: true},
		{name: "BareIPv6", origin: "wss://2001:db8::1", host: "2001:db8::1"},
		{name: "ExtraPort", origin: "ws://relay.example:80:443", host: "relay.example:80:443"},
		{name: "StrayBracket", origin: "https://relay.example]", host: "relay.example]"},
		{name: "NonASCIIHost", origin: "https://hoſt.example", host: "host.example"},
		{name: "MissingScheme", origin: "//relay.example"},
		{name: "Empty"},
		{name: "Null", origin: "null"},
		{name: "Userinfo", origin: "https://user@relay.example"},
		{name: "Path", origin: "https://relay.example/"},
		{name: "Query", origin: "https://relay.example?x"},
		{name: "EmptyQuery", origin: "https://relay.example?"},
		{name: "Fragment", origin: "https://relay.example#x"},
		{name: "EmptyFragment", origin: "https://relay.example#"},
		{name: "OtherPort", origin: "https://relay.example:8443"},
		{name: "EmptyPort", origin: "https://relay.example:", host: "relay.example:"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			request := upgradeRequest()
			if tt.host != "" {
				request.Host = tt.host
			}
			request.Header.Set("Origin", tt.origin)
			got, status := PrepareUpgrade(request, make(http.Header))
			if tt.valid {
				if got != request || status != 0 {
					t.Fatalf("valid origin %q returned HTTP %d", tt.origin, status)
				}
			} else if got != nil || status != http.StatusForbidden {
				t.Fatalf("invalid origin %q returned HTTP %d, want 403", tt.origin, status)
			}
		})
	}
}
