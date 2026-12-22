package wsheader

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestPrepareUpgrade(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "http://relay.example/_wirehop", nil)
	header := request.Header
	header.Set("Connection", "keep-alive, UpGrAdE")
	header.Set("Upgrade", "WebSocket")
	header.Set("Sec-WebSocket-Version", "13")
	header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	header.Set("Origin", "https://RELAY.example")
	header.Set("Sec-WebSocket-Protocol", Subprotocol)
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
