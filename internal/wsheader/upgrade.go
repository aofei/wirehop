package wsheader

import (
	"encoding/base64"
	"net/http"
	"net/url"
	"strings"
)

// subprotocolHeader carries the client's offers or the server's single selection.
const subprotocolHeader = "Sec-WebSocket-Protocol"

// PrepareUpgrade checks the HTTP Upgrade fields after [Parse] validates the GET request. The WebSocket library checks
// them only when committing the upgrade, after admission could already have evicted a detached session or consumed a
// generation. Success returns a request restricted to the exact subprotocol and status zero. Failure sets the required
// response headers and returns a nil request and the HTTP error status.
func PrepareUpgrade(request *http.Request, response http.Header) (*http.Request, int) {
	header := request.Header
	if request.ProtoMajor != 1 || request.ProtoMinor != 1 ||
		!containsToken(header, "Connection", "Upgrade") || !containsToken(header, "Upgrade", "websocket") {
		response.Set("Connection", "Upgrade")
		response.Set("Upgrade", "websocket")
		return nil, http.StatusUpgradeRequired
	}
	if versions := header.Values("Sec-WebSocket-Version"); len(versions) != 1 || versions[0] != "13" {
		response.Set("Sec-WebSocket-Version", "13")
		return nil, http.StatusBadRequest
	}
	keys := header.Values("Sec-WebSocket-Key")
	if len(keys) != 1 || len(keys[0]) != base64.StdEncoding.EncodedLen(16) {
		return nil, http.StatusBadRequest
	}
	if decoded, err := base64.StdEncoding.DecodeString(keys[0]); err != nil || len(decoded) != 16 {
		return nil, http.StatusBadRequest
	}
	if origins := header.Values("Origin"); len(origins) > 0 {
		origin, err := url.Parse(origins[0])
		if len(origins) != 1 || err != nil || origin.Host == "" || !strings.EqualFold(origin.Host, request.Host) {
			return nil, http.StatusForbidden
		}
	}

	if ValidSelection(header) {
		return request, 0
	}
	if !containsToken(header, subprotocolHeader, Subprotocol) {
		return nil, http.StatusBadRequest
	}
	// The library echoes the first case-insensitive match. Select the exact offer even when another spelling precedes it.
	selected := request.Clone(request.Context())
	selected.Header.Set(subprotocolHeader, Subprotocol)
	return selected, 0
}

// ValidSelection reports whether the header selects only WireHop's exact subprotocol in a single field.
func ValidSelection(header http.Header) bool {
	values := header.Values(subprotocolHeader)
	return len(values) == 1 && values[0] == Subprotocol
}

// containsToken checks all comma-separated offers across repeated headers. WireHop requires its exact subprotocol name.
func containsToken(header http.Header, name, token string) bool {
	for _, value := range header.Values(name) {
		for field := range strings.SplitSeq(value, ",") {
			field = strings.Trim(field, " \t")
			if field == token || name != subprotocolHeader && strings.EqualFold(field, token) {
				return true
			}
		}
	}
	return false
}
