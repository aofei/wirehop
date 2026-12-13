package protocol

// MaxMeasurementHoldMicros bounds the Data pause advertised by one Probe or Reply independently of liveness timeouts.
const MaxMeasurementHoldMicros = 4_000_000

// MaxMeasurementContentSize bounds a Reply with a full-width operation ID, two timestamps, and a four-byte hold.
const MaxMeasurementContentSize = 35

// MeasurementKind identifies a measurement request or a phase of the client-coordinated transaction.
type MeasurementKind uint8

const (
	// MeasurementRequest asks the client to consider a measurement without promising a pause.
	MeasurementRequest MeasurementKind = iota + 1

	// MeasurementBegin requests parallel preparation of the session Data pause.
	MeasurementBegin

	// MeasurementReady reports completed server preparation or rejects the measurement.
	MeasurementReady

	// MeasurementProbe starts client timing after local proof and server readiness.
	MeasurementProbe

	// MeasurementReply returns server timestamps and a remaining pause promise. A zero hold rejects the probe.
	MeasurementReply

	// MeasurementResult completes the transaction with the client's reply-receive timestamp or a rejection.
	MeasurementResult
)

// Measurement carries one request or transaction phase. Only fields encoded for that kind may be nonzero. ProbeMicros
// is t1 in a Probe. ReceiveMicros and ReplyMicros are t2 and t3 in a Reply. ReceiveMicros is t4 in a Result.
type Measurement struct {
	Kind          MeasurementKind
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

// MarshalMeasurement returns one canonical measurement frame.
func MarshalMeasurement(value Measurement) (Frame, error) {
	if value.Kind < MeasurementRequest || value.Kind > MeasurementResult ||
		(value.Kind == MeasurementRequest) != (value.ID == 0) ||
		value.HoldMicros > MaxMeasurementHoldMicros ||
		value.Kind != MeasurementReady && value.Accepted ||
		value.Kind != MeasurementResult && value.Valid {
		return Frame{}, ErrInvalidControlFrame
	}
	var payload []byte
	switch value.Kind {
	case MeasurementRequest, MeasurementBegin:
		if value.ProbeMicros != 0 || value.ReceiveMicros != 0 || value.ReplyMicros != 0 || value.HoldMicros != 0 {
			return Frame{}, ErrInvalidControlFrame
		}
		if value.Kind == MeasurementRequest {
			payload = integerPayload(0, uint64(value.Kind))
		} else {
			payload = integerPayload(0, uint64(value.Kind), value.ID)
		}
	case MeasurementReady:
		if value.ProbeMicros != 0 || value.ReceiveMicros != 0 || value.ReplyMicros != 0 || value.HoldMicros != 0 {
			return Frame{}, ErrInvalidControlFrame
		}
		var accepted uint64
		if value.Accepted {
			accepted = 1
		}
		payload = integerPayload(0, uint64(value.Kind), value.ID, accepted)
	case MeasurementProbe:
		if value.ReceiveMicros != 0 || value.ReplyMicros != 0 || value.HoldMicros == 0 {
			return Frame{}, ErrInvalidControlFrame
		}
		payload = integerPayload(0, uint64(value.Kind), value.ID, value.ProbeMicros, value.HoldMicros)
	case MeasurementReply:
		if value.ProbeMicros != 0 || value.ReplyMicros < value.ReceiveMicros {
			return Frame{}, ErrInvalidControlFrame
		}
		payload = integerPayload(0, uint64(value.Kind), value.ID, value.ReceiveMicros, value.ReplyMicros, value.HoldMicros)
	case MeasurementResult:
		if value.ProbeMicros != 0 || value.ReplyMicros != 0 || value.HoldMicros != 0 || !value.Valid && value.ReceiveMicros != 0 {
			return Frame{}, ErrInvalidControlFrame
		}
		var valid uint64
		if value.Valid {
			valid = 1
		}
		payload = integerPayload(0, uint64(value.Kind), value.ID, valid, value.ReceiveMicros)
	}
	return Frame{Type: FrameMeasurement, Payload: payload}, nil
}

// ParseMeasurement parses exactly the fields of one phase and rejects noncanonical or unbounded values.
func ParseMeasurement(frame Frame) (Measurement, error) {
	if frame.Type != FrameMeasurement || len(frame.Payload) > MaxMeasurementContentSize {
		return Measurement{}, ErrInvalidControlFrame
	}
	var kind uint64
	remaining, err := parseIntegers(frame.Payload, &kind)
	if err != nil || kind < uint64(MeasurementRequest) || kind > uint64(MeasurementResult) {
		return Measurement{}, ErrInvalidControlFrame
	}
	value := Measurement{Kind: MeasurementKind(kind)}
	var accepted, valid uint64
	switch value.Kind {
	case MeasurementRequest:
	case MeasurementBegin:
		remaining, err = parseIntegers(remaining, &value.ID)
	case MeasurementReady:
		remaining, err = parseIntegers(remaining, &value.ID, &accepted)
		value.Accepted = accepted == 1
	case MeasurementProbe:
		remaining, err = parseIntegers(remaining, &value.ID, &value.ProbeMicros, &value.HoldMicros)
	case MeasurementReply:
		remaining, err = parseIntegers(remaining, &value.ID, &value.ReceiveMicros, &value.ReplyMicros, &value.HoldMicros)
	case MeasurementResult:
		remaining, err = parseIntegers(remaining, &value.ID, &valid, &value.ReceiveMicros)
		value.Valid = valid == 1
	}
	if err != nil || len(remaining) != 0 || accepted > 1 || valid > 1 ||
		(value.Kind == MeasurementRequest) != (value.ID == 0) || value.HoldMicros > MaxMeasurementHoldMicros ||
		value.Kind == MeasurementProbe && value.HoldMicros == 0 ||
		value.Kind == MeasurementReply && value.ReplyMicros < value.ReceiveMicros ||
		value.Kind == MeasurementResult && !value.Valid && value.ReceiveMicros != 0 {
		return Measurement{}, ErrInvalidControlFrame
	}
	return value, nil
}
