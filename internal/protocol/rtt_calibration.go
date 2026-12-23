package protocol

// MaxRTTCalibrationHoldMicros bounds the Data pause advertised by one Probe or Reply independently of liveness timeouts.
const MaxRTTCalibrationHoldMicros = 4_000_000

// MaxRTTCalibrationContentSize bounds a Reply with a full-width operation ID, two timestamps, and a four-byte hold.
const MaxRTTCalibrationContentSize = 35

// RTTCalibrationKind identifies a calibration hint or a phase of the client-coordinated transaction.
type RTTCalibrationKind uint8

const (
	// RTTCalibrationHint suggests calibration without starting a transaction or promising a pause.
	RTTCalibrationHint RTTCalibrationKind = 1

	// RTTCalibrationBegin requests parallel preparation of the session Data pause.
	RTTCalibrationBegin RTTCalibrationKind = 2

	// RTTCalibrationIncludeLane asks the client to enroll this generation in an existing operation.
	RTTCalibrationIncludeLane RTTCalibrationKind = 3

	// RTTCalibrationReady reports completed server preparation or declines this target.
	RTTCalibrationReady RTTCalibrationKind = 4

	// RTTCalibrationProbe starts client timing after local proof and server readiness.
	RTTCalibrationProbe RTTCalibrationKind = 5

	// RTTCalibrationReply returns server timestamps and a remaining pause promise. A zero hold rejects the probe.
	RTTCalibrationReply RTTCalibrationKind = 6

	// RTTCalibrationResult completes one target's exchange with the client's reply-receive timestamp or a rejection.
	RTTCalibrationResult RTTCalibrationKind = 7

	// RTTCalibrationCancel withdraws the entire operation over any current lane. The client can send it before
	// building a Probe and the server before building a positive Ready.
	RTTCalibrationCancel RTTCalibrationKind = 8
)

// RTTCalibration carries a hint or transaction phase. Only fields encoded for that kind may be nonzero.
// Probe carries t1, Reply carries t2 and t3, and Result carries t4.
type RTTCalibration struct {
	Kind               RTTCalibrationKind
	ID                 uint64
	ProbeSendMicros    uint64
	ProbeReceiveMicros uint64
	ReplySendMicros    uint64
	ReplyReceiveMicros uint64
	HoldMicros         uint64

	// Accepted reports completed server preparation in Ready.
	Accepted bool

	// Valid reports that the client applied the sample and still held prefix proof when it built Result.
	// When false, ReplyReceiveMicros must be zero and the server must discard the sample.
	Valid bool
}

// validFields checks the wire constraints shared by the encoder and decoder for a known kind.
func (v RTTCalibration) validFields() bool {
	if (v.Kind == RTTCalibrationHint) != (v.ID == 0) || v.HoldMicros > MaxRTTCalibrationHoldMicros {
		return false
	}
	switch v.Kind {
	case RTTCalibrationProbe:
		return v.HoldMicros != 0
	case RTTCalibrationReply:
		return v.ProbeReceiveMicros <= v.ReplySendMicros
	case RTTCalibrationResult:
		return v.Valid || v.ReplyReceiveMicros == 0
	}
	return true
}

// MarshalRTTCalibration returns one canonical calibration frame.
func MarshalRTTCalibration(value RTTCalibration) (Frame, error) {
	if value.Kind < RTTCalibrationHint || value.Kind > RTTCalibrationCancel || !value.validFields() ||
		value.Kind != RTTCalibrationReady && value.Accepted ||
		value.Kind != RTTCalibrationProbe && value.ProbeSendMicros != 0 ||
		value.Kind != RTTCalibrationReply && (value.ProbeReceiveMicros != 0 || value.ReplySendMicros != 0) ||
		value.Kind != RTTCalibrationResult && (value.Valid || value.ReplyReceiveMicros != 0) ||
		value.Kind != RTTCalibrationProbe && value.Kind != RTTCalibrationReply && value.HoldMicros != 0 {
		return Frame{}, ErrInvalidControlFrame
	}
	var payload []byte
	switch value.Kind {
	case RTTCalibrationHint:
		payload = integerPayload(uint64(value.Kind))
	case RTTCalibrationBegin, RTTCalibrationIncludeLane, RTTCalibrationCancel:
		payload = integerPayload(uint64(value.Kind), value.ID)
	case RTTCalibrationReady:
		var accepted uint64
		if value.Accepted {
			accepted = 1
		}
		payload = integerPayload(uint64(value.Kind), value.ID, accepted)
	case RTTCalibrationProbe:
		payload = integerPayload(uint64(value.Kind), value.ID, value.ProbeSendMicros, value.HoldMicros)
	case RTTCalibrationReply:
		payload = integerPayload(uint64(value.Kind), value.ID, value.ProbeReceiveMicros, value.ReplySendMicros, value.HoldMicros)
	case RTTCalibrationResult:
		var valid uint64
		if value.Valid {
			valid = 1
		}
		payload = integerPayload(uint64(value.Kind), value.ID, valid, value.ReplyReceiveMicros)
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
	if err != nil || kind < uint64(RTTCalibrationHint) || kind > uint64(RTTCalibrationCancel) {
		return RTTCalibration{}, ErrInvalidControlFrame
	}
	value := RTTCalibration{Kind: RTTCalibrationKind(kind)}
	var accepted, valid uint64
	switch value.Kind {
	case RTTCalibrationHint:
	case RTTCalibrationBegin, RTTCalibrationIncludeLane, RTTCalibrationCancel:
		remaining, err = parseIntegers(remaining, &value.ID)
	case RTTCalibrationReady:
		remaining, err = parseIntegers(remaining, &value.ID, &accepted)
		value.Accepted = accepted == 1
	case RTTCalibrationProbe:
		remaining, err = parseIntegers(remaining, &value.ID, &value.ProbeSendMicros, &value.HoldMicros)
	case RTTCalibrationReply:
		remaining, err = parseIntegers(remaining, &value.ID, &value.ProbeReceiveMicros, &value.ReplySendMicros, &value.HoldMicros)
	case RTTCalibrationResult:
		remaining, err = parseIntegers(remaining, &value.ID, &valid, &value.ReplyReceiveMicros)
		value.Valid = valid == 1
	}
	if err != nil || len(remaining) != 0 || accepted > 1 || valid > 1 || !value.validFields() {
		return RTTCalibration{}, ErrInvalidControlFrame
	}
	return value, nil
}
