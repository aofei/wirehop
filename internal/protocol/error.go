package protocol

import "fmt"

// ErrorCode identifies one machine-readable protocol, policy, or capacity failure.
type ErrorCode uint8

const (
	// ErrorMalformed identifies malformed handshake or frame input.
	ErrorMalformed ErrorCode = 1

	// ErrorUnsupportedVersion identifies an incompatible wire protocol version.
	ErrorUnsupportedVersion ErrorCode = 2

	// ErrorAuthentication identifies invalid authentication material.
	ErrorAuthentication ErrorCode = 3

	// ErrorReplay identifies a reused authenticated handshake nonce.
	ErrorReplay ErrorCode = 4

	// ErrorTargetDenied identifies a target outside server policy.
	ErrorTargetDenied ErrorCode = 5

	// ErrorSessionNotFound identifies an unknown or expired session.
	ErrorSessionNotFound ErrorCode = 6

	// ErrorStaleGeneration identifies a non-increasing lane connection generation.
	ErrorStaleGeneration ErrorCode = 7

	// ErrorLaneLimit identifies a per-session lane limit.
	ErrorLaneLimit ErrorCode = 8

	// ErrorSessionLimit identifies a server session limit.
	ErrorSessionLimit ErrorCode = 9

	// ErrorProtocolViolation identifies a violated admission or in-session rule, such as changing a lane's path group.
	ErrorProtocolViolation ErrorCode = 10

	// ErrorUnavailable identifies a temporary server or target failure.
	ErrorUnavailable ErrorCode = 11

	// ErrorRateLimited identifies a temporary admission or reconnect rate limit.
	ErrorRateLimited ErrorCode = 12

	// ErrorInternal identifies an unexpected server failure.
	ErrorInternal ErrorCode = 13

	// ErrorClockSkew identifies an authenticated timestamp outside the server's acceptance window.
	ErrorClockSkew ErrorCode = 14
)

// errorCodeNames gives each wire code its stable diagnostic name.
var errorCodeNames = [...]string{
	ErrorMalformed:          "malformed",
	ErrorUnsupportedVersion: "unsupported_version",
	ErrorAuthentication:     "authentication",
	ErrorReplay:             "replay",
	ErrorTargetDenied:       "target_denied",
	ErrorSessionNotFound:    "session_not_found",
	ErrorStaleGeneration:    "stale_generation",
	ErrorLaneLimit:          "lane_limit",
	ErrorSessionLimit:       "session_limit",
	ErrorProtocolViolation:  "protocol_violation",
	ErrorUnavailable:        "unavailable",
	ErrorRateLimited:        "rate_limited",
	ErrorInternal:           "internal",
	ErrorClockSkew:          "clock_skew",
}

// Valid reports whether the error code is defined by this protocol version.
func (c ErrorCode) Valid() bool {
	return c >= ErrorMalformed && c <= ErrorClockSkew
}

// String returns the stable diagnostic name or "unknown" for an undefined code.
func (c ErrorCode) String() string {
	if !c.Valid() {
		return "unknown"
	}
	return errorCodeNames[c]
}

// ErrorDisposition identifies the resource affected by a failure and how the client can recover.
type ErrorDisposition uint8

const (
	// RetryLane retries only the carrying lane with a new generation.
	RetryLane ErrorDisposition = 1

	// RejectLane permanently rejects the affected lane candidate.
	RejectLane ErrorDisposition = 2

	// RetrySession retries creation or replaces the session after backoff.
	RetrySession ErrorDisposition = 3

	// SessionGone indicates an absent session. A first join cannot invalidate a session held by another lane.
	SessionGone ErrorDisposition = 4

	// RejectSession rejects the session or the individual candidate during creation.
	RejectSession ErrorDisposition = 5
)

// dispositionNames gives each recovery decision its stable protocol name.
var dispositionNames = [...]string{
	RetryLane:     "RETRY_LANE",
	RejectLane:    "REJECT_LANE",
	RetrySession:  "RETRY_SESSION",
	SessionGone:   "SESSION_GONE",
	RejectSession: "REJECT_SESSION",
}

// Valid reports whether the disposition is defined by this protocol version.
func (d ErrorDisposition) Valid() bool {
	return d >= RetryLane && d <= RejectSession
}

// String returns the stable protocol name or "UNKNOWN" for an undefined disposition.
func (d ErrorDisposition) String() string {
	if !d.Valid() {
		return "UNKNOWN"
	}
	return dispositionNames[d]
}

// EndsSession reports whether an in-session error applies to the whole session.
func (d ErrorDisposition) EndsSession() bool {
	return d == RetrySession || d == SessionGone || d == RejectSession
}

const (
	// errorInfoHeaderSize includes the one-byte code and one-byte disposition.
	errorInfoHeaderSize = 2

	// MaxDiagnosticSize bounds the printable diagnostic in rejections and in-session errors.
	MaxDiagnosticSize = 512

	// maxErrorInfoSize bounds both a rejection suffix and an Error payload.
	maxErrorInfoSize = errorInfoHeaderSize + MaxDiagnosticSize
)

// ErrorInfo is the common payload of an admission rejection and an in-session Error.
// The request or carrying connection identifies the affected lane generation.
type ErrorInfo struct {
	Code        ErrorCode
	Disposition ErrorDisposition
	Diagnostic  string
}

// String identifies the failure without formatting the peer-controlled diagnostic.
func (e ErrorInfo) String() string {
	return fmt.Sprintf("%s (%d), disposition %s (%d)", e.Code, e.Code, e.Disposition, e.Disposition)
}

// AppendLogAttrs appends the same local names and numeric IDs on both peers. Diagnostic is never logged.
func (e ErrorInfo) AppendLogAttrs(attrs []any) []any {
	return append(attrs,
		"error_code", int(e.Code), "error_name", e.Code.String(),
		"disposition", e.Disposition.String(), "disposition_id", int(e.Disposition),
	)
}

// valid checks the common fields. Clock skew is further restricted to admission rejections.
func (e ErrorInfo) valid() bool {
	if !e.Code.Valid() || !e.Disposition.Valid() || len(e.Diagnostic) > MaxDiagnosticSize {
		return false
	}
	for index := range len(e.Diagnostic) {
		if e.Diagnostic[index] < 0x20 || e.Diagnostic[index] > 0x7e {
			return false
		}
	}
	return true
}

// appendTo appends validated error information without a diagnostic length prefix.
func (e ErrorInfo) appendTo(dst []byte) []byte {
	dst = append(dst, byte(e.Code), byte(e.Disposition))
	return append(dst, e.Diagnostic...)
}

// decodeErrorInfo reads a length-checked payload. The enclosing message validates the fields for its phase.
func decodeErrorInfo(payload []byte) ErrorInfo {
	return ErrorInfo{
		Code:        ErrorCode(payload[0]),
		Disposition: ErrorDisposition(payload[1]),
		Diagnostic:  string(payload[errorInfoHeaderSize:]),
	}
}
