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
		!containsToken(header.Values("Connection"), "Upgrade") || !containsToken(header.Values("Upgrade"), "websocket") {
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
	origins := header.Values("Origin")
	if len(origins) > 1 || len(origins) == 1 && !validOrigin(origins[0], request.Host) {
		return nil, http.StatusForbidden
	}

	if ValidSelection(header) {
		return request, 0
	}
	if !validSubprotocolOffer(header.Values(subprotocolHeader)) {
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

// containsToken matches an HTTP Upgrade token across all field lines, ignoring ASCII case.
func containsToken(values []string, token string) bool {
	for _, value := range values {
		for field := range strings.SplitSeq(value, ",") {
			field = strings.Trim(field, " \t")
			if len(field) == len(token) && strings.EqualFold(field, token) {
				return true
			}
		}
	}
	return false
}

// validOrigin requires a scheme and the same host and port as the request.
func validOrigin(value, host string) bool {
	origin, err := url.Parse(value)
	if err != nil || origin.Scheme == "" || strings.HasSuffix(origin.Host, ":") {
		return false
	}
	// net/url permits extra colons for some schemes. Only a bracketed IP literal can contain them here.
	name := origin.Hostname()
	if name == "" || !strings.HasPrefix(origin.Host, "[") && strings.ContainsAny(name, ":[]") {
		return false
	}
	// Compare the entire suffix to exclude userinfo, paths and even empty query or fragment delimiters.
	_, authority, _ := strings.Cut(value, "://")
	return authority == origin.Host && len(authority) == len(host) && strings.EqualFold(authority, host)
}

// validSubprotocolOffer checks the complete case-sensitive list across all field lines.
func validSubprotocolOffer(values []string) bool {
	seen := make(map[string]bool)
	for _, value := range values {
		for token := range strings.SplitSeq(value, ",") {
			token = strings.Trim(token, " \t")
			if token == "" {
				continue // Ignore empty HTTP list elements per RFC 9110 Section 5.6.1.2.
			}
			if seen[token] || !validToken(token) {
				return false
			}
			seen[token] = true
		}
	}
	return seen[Subprotocol]
}

// validToken checks the HTTP token grammar in RFC 9110 Section 5.6.2.
func validToken(token string) bool {
	for _, c := range token {
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' {
			continue
		}
		if !strings.ContainsRune("!#$%&'*+-.^_`|~", c) {
			return false
		}
	}
	return token != ""
}
