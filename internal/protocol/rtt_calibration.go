package protocol

// MaxRTTCalibrationHoldMicros bounds the Data pause advertised by one Probe or Reply independently of liveness timeouts.
const MaxRTTCalibrationHoldMicros = 4_000_000

// MaxRTTCalibrationContentSize bounds a Reply with a full-width operation ID, two timestamps, and a four-byte hold.
const MaxRTTCalibrationContentSize = 35

// RTTCalibrationKind identifies a calibration request or a phase of the client-coordinated transaction.
type RTTCalibrationKind uint8

const (
	// RTTCalibrationRequest asks the client to consider a calibration without promising a pause.
	RTTCalibrationRequest RTTCalibrationKind = iota + 1

	// RTTCalibrationBegin requests parallel preparation of the session Data pause.
	RTTCalibrationBegin

	// RTTCalibrationReady reports completed server preparation or rejects the calibration.
	RTTCalibrationReady

	// RTTCalibrationProbe starts client timing after local proof and server readiness.
	RTTCalibrationProbe

	// RTTCalibrationReply returns server timestamps and a remaining pause promise. A zero hold rejects the probe.
	RTTCalibrationReply

	// RTTCalibrationResult completes the transaction with the client's reply-receive timestamp or a rejection.
	RTTCalibrationResult
)

// RTTCalibration carries one request or transaction phase. Only fields encoded for that kind may be nonzero. ProbeMicros
// is t1 in a Probe. ReceiveMicros and ReplyMicros are t2 and t3 in a Reply. ReceiveMicros is t4 in a Result.
type RTTCalibration struct {
	Kind          RTTCalibrationKind
	ID            uint64
	ProbeMicros   uint64
	ReceiveMicros uint64
	ReplyMicros   uint64
	HoldMicros    uint64

	// Accepted reports completed server preparation in Ready.
	Accepted bool

	// Valid reports a client-validated and applied timing sample in Result.
	Valid bool
}

// MarshalRTTCalibration returns one canonical calibration frame.
func MarshalRTTCalibration(value RTTCalibration) (Frame, error) {
	if value.Kind < RTTCalibrationRequest || value.Kind > RTTCalibrationResult ||
		(value.Kind == RTTCalibrationRequest) != (value.ID == 0) ||
		value.HoldMicros > MaxRTTCalibrationHoldMicros ||
		value.Kind != RTTCalibrationReady && value.Accepted ||
		value.Kind != RTTCalibrationResult && value.Valid {
		return Frame{}, ErrInvalidControlFrame
	}
	var payload []byte
	switch value.Kind {
	case RTTCalibrationRequest, RTTCalibrationBegin:
		if value.ProbeMicros != 0 || value.ReceiveMicros != 0 || value.ReplyMicros != 0 || value.HoldMicros != 0 {
			return Frame{}, ErrInvalidControlFrame
		}
		if value.Kind == RTTCalibrationRequest {
			payload = integerPayload(uint64(value.Kind))
		} else {
			payload = integerPayload(uint64(value.Kind), value.ID)
		}
	case RTTCalibrationReady:
		if value.ProbeMicros != 0 || value.ReceiveMicros != 0 || value.ReplyMicros != 0 || value.HoldMicros != 0 {
			return Frame{}, ErrInvalidControlFrame
		}
		var accepted uint64
		if value.Accepted {
			accepted = 1
		}
		payload = integerPayload(uint64(value.Kind), value.ID, accepted)
	case RTTCalibrationProbe:
		if value.ReceiveMicros != 0 || value.ReplyMicros != 0 || value.HoldMicros == 0 {
			return Frame{}, ErrInvalidControlFrame
		}
		payload = integerPayload(uint64(value.Kind), value.ID, value.ProbeMicros, value.HoldMicros)
	case RTTCalibrationReply:
		if value.ProbeMicros != 0 || value.ReplyMicros < value.ReceiveMicros {
			return Frame{}, ErrInvalidControlFrame
		}
		payload = integerPayload(uint64(value.Kind), value.ID, value.ReceiveMicros, value.ReplyMicros, value.HoldMicros)
	case RTTCalibrationResult:
		if value.ProbeMicros != 0 || value.ReplyMicros != 0 || value.HoldMicros != 0 || !value.Valid && value.ReceiveMicros != 0 {
			return Frame{}, ErrInvalidControlFrame
		}
		var valid uint64
		if value.Valid {
			valid = 1
		}
		payload = integerPayload(uint64(value.Kind), value.ID, valid, value.ReceiveMicros)
	}
	return Frame{Type: FrameRTTCalibration, Payload: payload}, nil
}

// ParseRTTCalibration parses exactly the fields of one phase and rejects noncanonical or unbounded values.
func ParseRTTCalibration(frame Frame) (RTTCalibration, error) {
	if frame.Type != FrameRTTCalibration || len(frame.Payload) > MaxRTTCalibrationContentSize {
		return RTTCalibration{}, ErrInvalidControlFrame
	}
	var kind uint64
	remaining, err := parseIntegers(frame.Payload, &kind)
	if err != nil || kind < uint64(RTTCalibrationRequest) || kind > uint64(RTTCalibrationResult) {
		return RTTCalibration{}, ErrInvalidControlFrame
	}
	value := RTTCalibration{Kind: RTTCalibrationKind(kind)}
	var accepted, valid uint64
	switch value.Kind {
	case RTTCalibrationRequest:
	case RTTCalibrationBegin:
		remaining, err = parseIntegers(remaining, &value.ID)
	case RTTCalibrationReady:
		remaining, err = parseIntegers(remaining, &value.ID, &accepted)
		value.Accepted = accepted == 1
	case RTTCalibrationProbe:
		remaining, err = parseIntegers(remaining, &value.ID, &value.ProbeMicros, &value.HoldMicros)
	case RTTCalibrationReply:
		remaining, err = parseIntegers(remaining, &value.ID, &value.ReceiveMicros, &value.ReplyMicros, &value.HoldMicros)
	case RTTCalibrationResult:
		remaining, err = parseIntegers(remaining, &value.ID, &valid, &value.ReceiveMicros)
		value.Valid = valid == 1
	}
	if err != nil || len(remaining) != 0 || accepted > 1 || valid > 1 ||
		(value.Kind == RTTCalibrationRequest) != (value.ID == 0) || value.HoldMicros > MaxRTTCalibrationHoldMicros ||
		value.Kind == RTTCalibrationProbe && value.HoldMicros == 0 ||
		value.Kind == RTTCalibrationReply && value.ReplyMicros < value.ReceiveMicros ||
		value.Kind == RTTCalibrationResult && !value.Valid && value.ReceiveMicros != 0 {
		return RTTCalibration{}, ErrInvalidControlFrame
	}
	return value, nil
}
