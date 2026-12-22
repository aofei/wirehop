package protocol

import "errors"

// ErrInvalidControlFrame indicates malformed control-frame fields or length.
var ErrInvalidControlFrame = errors.New("invalid control frame")

// ClockSync carries the client's timestamps for the lane's admission exchange.
type ClockSync struct {
	ClientSendMicros    uint64
	ClientReceiveMicros uint64
}

// MarshalClockSync returns a clock synchronization frame.
func MarshalClockSync(sync ClockSync) (Frame, error) {
	if sync.ClientReceiveMicros < sync.ClientSendMicros {
		return Frame{}, ErrInvalidControlFrame
	}
	payload := integerPayload(sync.ClientSendMicros, sync.ClientReceiveMicros)
	return Frame{Type: FrameClockSync, Payload: payload}, nil
}

// ParseClockSync parses a clock synchronization frame.
func ParseClockSync(frame Frame) (ClockSync, error) {
	if frame.Type != FrameClockSync {
		return ClockSync{}, ErrInvalidControlFrame
	}
	var sync ClockSync
	remaining, err := parseIntegers(frame.Payload, &sync.ClientSendMicros, &sync.ClientReceiveMicros)
	if err != nil || len(remaining) != 0 || sync.ClientReceiveMicros < sync.ClientSendMicros {
		return ClockSync{}, ErrInvalidControlFrame
	}
	return sync, nil
}

// LaneProgress reports cumulative parsing progress for one lane generation and direction.
type LaneProgress struct {
	LaneID     LaneID
	Generation uint64

	// DataFrames counts parsed Data frames, including capacity probes.
	DataFrames uint64

	// PingID is the latest parsed Ping ID on the reported generation.
	PingID uint64

	// DelayMicros is the time from the newest reported parse progress to report construction by the carrier writer.
	DelayMicros uint64
}

// MarshalLaneProgress returns a cumulative lane progress report frame.
func MarshalLaneProgress(report LaneProgress) (Frame, error) {
	if report.LaneID.IsZero() || report.Generation == 0 {
		return Frame{}, ErrInvalidControlFrame
	}
	payload := integerPayload(uint64(report.LaneID), report.Generation, report.DataFrames, report.PingID, report.DelayMicros)
	return Frame{Type: FrameLaneProgress, Payload: payload}, nil
}

// ParseLaneProgress parses a cumulative lane progress report frame.
func ParseLaneProgress(frame Frame) (LaneProgress, error) {
	if frame.Type != FrameLaneProgress {
		return LaneProgress{}, ErrInvalidControlFrame
	}
	var report LaneProgress
	remaining, err := parseIntegers(frame.Payload, (*uint64)(&report.LaneID), &report.Generation, &report.DataFrames, &report.PingID, &report.DelayMicros)
	if err != nil || len(remaining) != 0 || report.LaneID.IsZero() || report.Generation == 0 {
		return LaneProgress{}, ErrInvalidControlFrame
	}
	return report, nil
}

// TimingPing requests one lane-local timing observation.
type TimingPing struct {
	ID uint64
}

// MarshalTimingPing returns a timing ping frame.
func MarshalTimingPing(ping TimingPing) (Frame, error) {
	if ping.ID == 0 {
		return Frame{}, ErrInvalidControlFrame
	}
	payload := integerPayload(ping.ID)
	return Frame{Type: FramePing, Payload: payload}, nil
}

// ParseTimingPing parses a timing ping frame.
func ParseTimingPing(frame Frame) (TimingPing, error) {
	if frame.Type != FramePing {
		return TimingPing{}, ErrInvalidControlFrame
	}
	var ping TimingPing
	remaining, err := parseIntegers(frame.Payload, &ping.ID)
	if err != nil || len(remaining) != 0 {
		return TimingPing{}, ErrInvalidControlFrame
	}
	if ping.ID == 0 {
		return TimingPing{}, ErrInvalidControlFrame
	}
	return ping, nil
}

// TimingPong responds with receiver timing for a prior ping.
type TimingPong struct {
	ID            uint64
	ReceiveMicros uint64
	SendMicros    uint64
}

// MarshalTimingPong returns a timing pong frame.
func MarshalTimingPong(pong TimingPong) (Frame, error) {
	if pong.ID == 0 || pong.ReceiveMicros > pong.SendMicros {
		return Frame{}, ErrInvalidControlFrame
	}
	payload := integerPayload(pong.ID, pong.ReceiveMicros, pong.SendMicros)
	return Frame{Type: FramePong, Payload: payload}, nil
}

// ParseTimingPong parses a timing pong frame.
func ParseTimingPong(frame Frame) (TimingPong, error) {
	if frame.Type != FramePong {
		return TimingPong{}, ErrInvalidControlFrame
	}
	var pong TimingPong
	remaining, err := parseIntegers(frame.Payload, &pong.ID, &pong.ReceiveMicros, &pong.SendMicros)
	if err != nil || len(remaining) != 0 {
		return TimingPong{}, ErrInvalidControlFrame
	}
	if pong.ID == 0 || pong.ReceiveMicros > pong.SendMicros {
		return TimingPong{}, ErrInvalidControlFrame
	}
	return pong, nil
}

// LaneGeneration identifies one stable lane and exact connection generation.
type LaneGeneration struct {
	LaneID     LaneID
	Generation uint64
}

// MarshalAbandonLane returns a generation-specific AbandonLane frame.
func MarshalAbandonLane(lane LaneGeneration) (Frame, error) {
	if lane.LaneID.IsZero() || lane.Generation == 0 {
		return Frame{}, ErrInvalidControlFrame
	}
	payload := integerPayload(uint64(lane.LaneID), lane.Generation)
	return Frame{Type: FrameAbandonLane, Payload: payload}, nil
}

// ParseAbandonLane parses a generation-specific AbandonLane frame.
func ParseAbandonLane(frame Frame) (LaneGeneration, error) {
	if frame.Type != FrameAbandonLane {
		return LaneGeneration{}, ErrInvalidControlFrame
	}
	var lane LaneGeneration
	remaining, err := parseIntegers(frame.Payload, (*uint64)(&lane.LaneID), &lane.Generation)
	if err != nil || len(remaining) != 0 {
		return LaneGeneration{}, ErrInvalidControlFrame
	}
	if lane.LaneID.IsZero() || lane.Generation == 0 {
		return LaneGeneration{}, ErrInvalidControlFrame
	}
	return lane, nil
}

// MarshalErrorFrame returns an in-session error. Clock skew can only reject an admission request.
func MarshalErrorFrame(value ErrorInfo) (Frame, error) {
	if !value.valid() || value.Code == ErrorClockSkew {
		return Frame{}, ErrInvalidControlFrame
	}
	payload := make([]byte, 0, errorInfoHeaderSize+len(value.Diagnostic))
	return Frame{Type: FrameError, Payload: value.appendTo(payload)}, nil
}

// ParseErrorFrame parses one in-session error on the carrying generation.
func ParseErrorFrame(frame Frame) (ErrorInfo, error) {
	if frame.Type != FrameError || len(frame.Payload) < errorInfoHeaderSize || len(frame.Payload) > maxErrorInfoSize {
		return ErrorInfo{}, ErrInvalidControlFrame
	}
	value := decodeErrorInfo(frame.Payload)
	if !value.valid() || value.Code == ErrorClockSkew {
		return ErrorInfo{}, ErrInvalidControlFrame
	}
	return value, nil
}
