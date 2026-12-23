package protocol

import (
	"bytes"
	"cmp"
	"encoding/hex"
	"errors"
	"math"
	"reflect"
	"testing"
)

func TestControlFrameWireLayout(t *testing.T) {
	for _, tt := range []struct {
		name    string
		value   any
		encoded string
	}{
		{
			name:    "ClockSync",
			value:   ClockSync{ClientSendMicros: 127, ClientReceiveMicros: 16384},
			encoded: "41007f808001",
		},
		{
			name: "LaneProgress",
			value: LaneProgress{
				LaneID:      testLaneID(1),
				Generation:  128,
				DataFrames:  127,
				PingID:      1,
				DelayMicros: 16383,
			},
			encoded: "73000180017f01ff7f",
		},
		{name: "Ping", value: TimingPing{ID: 128}, encoded: "24008001"},
		{
			name:    "Pong",
			value:   TimingPong{ID: 1, ReceiveMicros: 128, SendMicros: 16384},
			encoded: "6500018001808001",
		},
		{
			name:    "AbandonLane",
			value:   LaneGeneration{LaneID: testLaneID(1), Generation: 128},
			encoded: "3700018001",
		},
		{
			name: "LaneError",
			value: ErrorInfo{
				Code:        ErrorProtocolViolation,
				Disposition: RejectLane,
				Diagnostic:  "ok",
			},
			encoded: "49000a026f6b",
		},
		{
			name: "SessionError",
			value: ErrorInfo{
				Code:        ErrorAuthentication,
				Disposition: RejectSession,
				Diagnostic:  "bad",
			},
			encoded: "59000305626164",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			want, err := hex.DecodeString(tt.encoded)
			if err != nil {
				t.Fatal(err)
			}
			frames, err := ParseFrames(want)
			if err != nil || len(frames) != 1 {
				t.Fatalf("ParseFrames() = %v, %v for literal wire layout", frames, err)
			}
			var encoded Frame
			var parsed any
			var parseErr error
			switch value := tt.value.(type) {
			case ClockSync:
				encoded, err = MarshalClockSync(value)
				parsed, parseErr = ParseClockSync(frames[0])
			case LaneProgress:
				encoded, err = MarshalLaneProgress(value)
				parsed, parseErr = ParseLaneProgress(frames[0])
			case TimingPing:
				encoded, err = MarshalTimingPing(value)
				parsed, parseErr = ParseTimingPing(frames[0])
			case TimingPong:
				encoded, err = MarshalTimingPong(value)
				parsed, parseErr = ParseTimingPong(frames[0])
			case LaneGeneration:
				encoded, err = MarshalAbandonLane(value)
				parsed, parseErr = ParseAbandonLane(frames[0])
			case ErrorInfo:
				encoded, err = MarshalErrorFrame(value)
				parsed, parseErr = ParseErrorFrame(frames[0])
			default:
				t.Fatalf("unsupported fixture type %T", value)
			}
			if err != nil {
				t.Fatal(err)
			}
			if parseErr != nil || !reflect.DeepEqual(parsed, tt.value) {
				t.Fatalf("parsed literal wire layout = %#v, %v, want %#v", parsed, parseErr, tt.value)
			}
			got, err := MarshalFrame(encoded)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("encoded wire layout = %x, %v, want %x", got, err, want)
			}
		})
	}
}

func TestTimingFrames(t *testing.T) {
	ping := TimingPing{ID: 1}
	pingFrame, err := MarshalTimingPing(ping)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := ParseTimingPing(pingFrame); err != nil || got != ping {
		t.Fatalf("ParseTimingPing() = %#v, %v", got, err)
	}

	pong := TimingPong{ID: 1, ReceiveMicros: 150, SendMicros: 160}
	pongFrame, err := MarshalTimingPong(pong)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := ParseTimingPong(pongFrame); err != nil || got != pong {
		t.Fatalf("ParseTimingPong() = %#v, %v", got, err)
	}

	sync := ClockSync{ClientSendMicros: 100, ClientReceiveMicros: 220}
	syncFrame, err := MarshalClockSync(sync)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := ParseClockSync(syncFrame); err != nil || got != sync {
		t.Fatalf("ParseClockSync() = %#v, %v", got, err)
	}
}

func TestLaneProgress(t *testing.T) {
	report := LaneProgress{
		LaneID:      1,
		Generation:  2,
		DataFrames:  5,
		PingID:      7,
		DelayMicros: 25,
	}
	frame, err := MarshalLaneProgress(report)
	if err != nil {
		t.Fatal(err)
	}
	if len(frame.Payload) != 5 {
		t.Fatalf("lane progress report payload length = %d, want 5", len(frame.Payload))
	}
	if got, err := ParseLaneProgress(frame); err != nil || got != report {
		t.Fatalf("ParseLaneProgress() = %#v, %v", got, err)
	}
}

func TestAbandonLane(t *testing.T) {
	lane := LaneGeneration{LaneID: testLaneID(1), Generation: 2}
	abandonFrame, err := MarshalAbandonLane(lane)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := ParseAbandonLane(abandonFrame); err != nil || got != lane {
		t.Fatalf("ParseAbandonLane() = %#v, %v", got, err)
	}
}

func TestErrorIdentifiers(t *testing.T) {
	codes := [256]string{
		1: "malformed", 2: "unsupported_version", 3: "authentication", 4: "replay",
		5: "target_denied", 6: "session_not_found", 7: "stale_generation", 8: "lane_limit",
		9: "session_limit", 10: "protocol_violation", 11: "unavailable", 12: "rate_limited",
		13: "internal", 14: "clock_skew",
	}
	dispositions := [256]string{
		1: "RETRY_LANE", 2: "REJECT_LANE", 3: "RETRY_SESSION", 4: "SESSION_GONE", 5: "REJECT_SESSION",
	}
	for id := range 256 {
		code, disposition := ErrorCode(id), ErrorDisposition(id)
		if code.Valid() != (codes[id] != "") || code.String() != cmp.Or(codes[id], "unknown") {
			t.Errorf("unexpected code %d: valid=%t, name=%q", id, code.Valid(), code.String())
		}
		if disposition.Valid() != (dispositions[id] != "") || disposition.String() != cmp.Or(dispositions[id], "UNKNOWN") {
			t.Errorf("unexpected disposition %d: valid=%t, name=%q", id, disposition.Valid(), disposition.String())
		}
	}
}

func TestErrorInfoWireLayout(t *testing.T) {
	for _, tt := range []struct {
		name        string
		code        ErrorCode
		disposition ErrorDisposition
		want        []byte
	}{
		{name: "RetryLane", code: ErrorUnavailable, disposition: RetryLane, want: []byte{11, 1}},
		{name: "RejectLane", code: ErrorStaleGeneration, disposition: RejectLane, want: []byte{7, 2}},
		{name: "RetrySession", code: ErrorUnavailable, disposition: RetrySession, want: []byte{11, 3}},
		{name: "SessionGone", code: ErrorSessionNotFound, disposition: SessionGone, want: []byte{6, 4}},
		{name: "RejectSession", code: ErrorAuthentication, disposition: RejectSession, want: []byte{3, 5}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for _, diagnostic := range []string{"", " ~"} {
				info := ErrorInfo{Code: tt.code, Disposition: tt.disposition, Diagnostic: diagnostic}
				want := append(bytes.Clone(tt.want), diagnostic...)
				frame, err := MarshalErrorFrame(info)
				if err != nil || !bytes.Equal(frame.Payload, want) {
					t.Fatalf("Error payload = %x, %v, want %x", frame.Payload, err, want)
				}
				if got, err := ParseErrorFrame(frame); err != nil || got != info {
					t.Fatalf("ParseErrorFrame() = %+v, %v, want %+v", got, err, info)
				}
				hello := ServerHello{
					Result:            ServerRejected,
					ServerUnixSeconds: 1,
					RequestNonce:      testNonce(1),
					Rejection:         info,
				}
				encoded, err := MarshalServerHello(hello)
				if err != nil {
					t.Fatal(err)
				}
				if suffix := encoded[29 : len(encoded)-len(hello.AuthTag)]; !bytes.Equal(suffix, want) {
					t.Fatalf("rejection suffix = %x, want %x", suffix, want)
				}
				if got, err := ParseServerHello(encoded); err != nil || got != hello {
					t.Fatalf("ParseServerHello() = %+v, %v, want %+v", got, err, hello)
				}
			}
		})
	}
}

func TestControlFrameErrors(t *testing.T) {
	if _, err := MarshalClockSync(ClockSync{ClientSendMicros: 2, ClientReceiveMicros: 1}); !errors.Is(err, ErrInvalidControlFrame) {
		t.Fatal("MarshalClockSync() accepted reversed timestamps")
	}
	if _, err := ParseClockSync(Frame{Type: FrameClockSync, Payload: []byte{2, 1}}); !errors.Is(err, ErrInvalidControlFrame) {
		t.Fatal("ParseClockSync() accepted reversed timestamps")
	}
	if _, err := ParseClockSync(Frame{Type: FrameClockSync, Payload: []byte{1, 2, 3, 4}}); !errors.Is(err, ErrInvalidControlFrame) {
		t.Fatal("ParseClockSync() accepted server timestamps")
	}
	if _, err := MarshalTimingPing(TimingPing{}); err == nil {
		t.Fatal("MarshalTimingPing() succeeded with zero ID")
	}
	if _, err := MarshalTimingPong(TimingPong{ID: 1, ReceiveMicros: 2, SendMicros: 1}); err == nil {
		t.Fatal("MarshalTimingPong() succeeded with reversed timestamps")
	}
	if _, err := MarshalTimingPong(TimingPong{}); err == nil {
		t.Fatal("MarshalTimingPong() succeeded with zero ID")
	}
	if _, err := ParseTimingPing(Frame{Type: FramePing, Payload: []byte{0}}); err == nil {
		t.Fatal("ParseTimingPing() accepted zero ID")
	}
	if _, err := ParseTimingPong(Frame{Type: FramePong, Payload: []byte{0, 1, 2}}); err == nil {
		t.Fatal("ParseTimingPong() accepted zero ID")
	}
	if _, err := MarshalLaneProgress(LaneProgress{}); err == nil {
		t.Fatal("MarshalLaneProgress() succeeded without lane generation")
	}
	if _, err := MarshalErrorFrame(ErrorInfo{
		Code:        ErrorAuthentication,
		Disposition: RejectSession,
		Diagnostic:  "line one\nline two",
	}); !errors.Is(err, ErrInvalidControlFrame) {
		t.Fatalf("MarshalErrorFrame() error = %v for control-byte diagnostic", err)
	}
	if _, err := MarshalErrorFrame(ErrorInfo{
		Code:        ErrorClockSkew,
		Disposition: RetryLane,
	}); !errors.Is(err, ErrInvalidControlFrame) {
		t.Fatalf("MarshalErrorFrame() error = %v for admission-only clock skew", err)
	}
	frame := Frame{Type: FrameError, Payload: []byte{byte(ErrorClockSkew), byte(RetryLane)}}
	if _, err := ParseErrorFrame(frame); !errors.Is(err, ErrInvalidControlFrame) {
		t.Fatalf("ParseErrorFrame() error = %v for admission-only clock skew", err)
	}
}

func FuzzParseControlFrame(f *testing.F) {
	add := func(frame Frame, err error) {
		if err != nil {
			f.Fatal(err)
		}
		f.Add(uint8(frame.Type), frame.Payload)
	}
	add(MarshalClockSync(ClockSync{ClientSendMicros: 1, ClientReceiveMicros: 4}))
	add(MarshalLaneProgress(LaneProgress{LaneID: testLaneID(1), Generation: 1}))
	add(MarshalTimingPing(TimingPing{ID: 1}))
	add(MarshalTimingPong(TimingPong{ID: 1, ReceiveMicros: 3, SendMicros: 4}))
	add(MarshalAbandonLane(LaneGeneration{LaneID: testLaneID(1), Generation: 1}))
	add(MarshalErrorFrame(ErrorInfo{
		Code:        ErrorAuthentication,
		Disposition: RejectSession,
	}))
	f.Fuzz(func(t *testing.T, frameType uint8, payload []byte) {
		frame := Frame{Type: FrameType(frameType), Payload: payload}
		var err error
		valid := false
		var encoded Frame
		switch frame.Type {
		case FrameClockSync:
			var value ClockSync
			if value, err = ParseClockSync(frame); err == nil {
				valid = true
				encoded, err = MarshalClockSync(value)
			}
		case FrameLaneProgress:
			var value LaneProgress
			if value, err = ParseLaneProgress(frame); err == nil {
				valid = true
				encoded, err = MarshalLaneProgress(value)
			}
		case FramePing:
			var value TimingPing
			if value, err = ParseTimingPing(frame); err == nil {
				valid = true
				encoded, err = MarshalTimingPing(value)
			}
		case FramePong:
			var value TimingPong
			if value, err = ParseTimingPong(frame); err == nil {
				valid = true
				encoded, err = MarshalTimingPong(value)
			}
		case FrameAbandonLane:
			var value LaneGeneration
			if value, err = ParseAbandonLane(frame); err == nil {
				valid = true
				encoded, err = MarshalAbandonLane(value)
			}
		case FrameError:
			var value ErrorInfo
			if value, err = ParseErrorFrame(frame); err == nil {
				valid = true
				encoded, err = MarshalErrorFrame(value)
			}
		}
		if valid && (err != nil || !bytes.Equal(encoded.Payload, payload)) {
			t.Fatalf("parsed control frame cannot be marshaled: %v", err)
		}
	})
}

func TestControlIntegerBoundaries(t *testing.T) {
	maximum := uint64(math.MaxUint64)
	for _, tt := range []struct {
		name    string
		marshal func() (Frame, error)
		parse   func(Frame) error
		size    int
	}{
		{
			name:    "Ping",
			marshal: func() (Frame, error) { return MarshalTimingPing(TimingPing{ID: maximum}) },
			parse:   func(f Frame) error { _, err := ParseTimingPing(f); return err },
			size:    10,
		},
		{
			name: "Pong",
			marshal: func() (Frame, error) {
				return MarshalTimingPong(TimingPong{ID: maximum, ReceiveMicros: maximum, SendMicros: maximum})
			},
			parse: func(f Frame) error { _, err := ParseTimingPong(f); return err },
			size:  30,
		},
		{
			name: "ClockSync",
			marshal: func() (Frame, error) {
				return MarshalClockSync(ClockSync{ClientSendMicros: maximum, ClientReceiveMicros: maximum})
			},
			parse: func(f Frame) error { _, err := ParseClockSync(f); return err },
			size:  20,
		},
		{
			name: "LaneProgress",
			marshal: func() (Frame, error) {
				return MarshalLaneProgress(LaneProgress{
					LaneID:      LaneID(maximum),
					Generation:  maximum,
					DataFrames:  maximum,
					PingID:      maximum,
					DelayMicros: maximum,
				})
			},
			parse: func(f Frame) error { _, err := ParseLaneProgress(f); return err },
			size:  50,
		},
		{
			name: "AbandonLane",
			marshal: func() (Frame, error) {
				return MarshalAbandonLane(LaneGeneration{LaneID: LaneID(maximum), Generation: maximum})
			},
			parse: func(f Frame) error { _, err := ParseAbandonLane(f); return err },
			size:  20,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			frame, err := tt.marshal()
			if err != nil {
				t.Fatal(err)
			}
			before := bytes.Clone(frame.Payload)
			if len(frame.Payload) != tt.size || tt.parse(frame) != nil || !bytes.Equal(before, frame.Payload) {
				t.Fatal("full-width frame changed size, failed parsing, or mutated its input")
			}
			if tt.parse(Frame{Type: FrameData, Payload: frame.Payload}) == nil {
				t.Fatal("accepted a control payload with the wrong frame type")
			}
			for cut := 0; cut < len(frame.Payload); cut++ {
				short := Frame{Type: frame.Type, Payload: frame.Payload[:cut]}
				if tt.parse(short) == nil {
					t.Fatalf("accepted truncated payload at %d", cut)
				}
			}
			trailing := Frame{Type: frame.Type, Payload: append(bytes.Clone(frame.Payload), 0)}
			if tt.parse(trailing) == nil {
				t.Fatal("accepted trailing content")
			}
			nonminimal := append([]byte{0x81, 0}, frame.Payload[10:]...)
			if tt.parse(Frame{Type: frame.Type, Payload: nonminimal}) == nil {
				t.Fatal("accepted nonminimal integer")
			}
		})
	}
}

func TestErrorFrameCanonicalFields(t *testing.T) {
	info := ErrorInfo{
		Code:        ErrorProtocolViolation,
		Disposition: RejectLane,
		Diagnostic:  string(bytes.Repeat([]byte{'a'}, MaxDiagnosticSize)),
	}
	frame, err := MarshalErrorFrame(info)
	if err != nil || len(frame.Payload) != 514 {
		t.Fatalf("maximum error: %d bytes, error %v", len(frame.Payload), err)
	}
	if got, err := ParseErrorFrame(frame); err != nil || got != info {
		t.Fatalf("maximum error: %+v, %v", got, err)
	}
	info.Diagnostic += "a"
	if _, err := MarshalErrorFrame(info); !errors.Is(err, ErrInvalidControlFrame) {
		t.Fatalf("oversized diagnostic: %v", err)
	}
	for _, payload := range [][]byte{
		nil, {10}, {0, 2}, {15, 2}, {0x8a, 0, 2}, {10, 0}, {10, 6}, {10, 2, 0x1f}, {10, 2, 0x7f},
		append(bytes.Clone(frame.Payload), 'a'),
	} {
		if _, err := ParseErrorFrame(Frame{Type: FrameError, Payload: payload}); !errors.Is(err, ErrInvalidControlFrame) {
			t.Fatalf("invalid Error payload %x: %v", payload, err)
		}
	}
}

func TestCloseSessionWireLayout(t *testing.T) {
	encoded, err := MarshalFrame(Frame{Type: FrameCloseSession})
	if err != nil || !bytes.Equal(encoded, []byte{0x08, 0}) {
		t.Fatalf("CloseSession = %x, %v", encoded, err)
	}
	if _, err := MarshalFrame(Frame{Type: FrameCloseSession, Payload: []byte{1}}); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("nonempty CloseSession: %v", err)
	}
}
