package protocol

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"testing"
)

func TestRTTCalibrationWireLayout(t *testing.T) {
	for _, test := range []struct {
		name    string
		value   RTTCalibration
		encoded string
	}{
		{name: "Hint", value: RTTCalibration{Kind: RTTCalibrationHint}, encoded: "160001"},
		{name: "Begin", value: RTTCalibration{Kind: RTTCalibrationBegin, ID: 128}, encoded: "3600028001"},
		{name: "IncludeLane", value: RTTCalibration{Kind: RTTCalibrationIncludeLane, ID: 128}, encoded: "3600038001"},
		{name: "Ready", value: RTTCalibration{Kind: RTTCalibrationReady, ID: 1, Accepted: true}, encoded: "3600040101"},
		{name: "RejectedReady", value: RTTCalibration{Kind: RTTCalibrationReady, ID: 1}, encoded: "3600040100"},
		{name: "Probe", value: RTTCalibration{Kind: RTTCalibrationProbe, ID: 1, ProbeSendMicros: 127, HoldMicros: 128}, encoded: "560005017f8001"},
		{
			name: "Reply",
			value: RTTCalibration{
				Kind:               RTTCalibrationReply,
				ID:                 1,
				ProbeReceiveMicros: 128,
				ReplySendMicros:    16384,
				HoldMicros:         16384,
			},
			encoded: "a60006018001808001808001",
		},
		{
			name: "RejectedReply",
			value: RTTCalibration{
				Kind:               RTTCalibrationReply,
				ID:                 1,
				ProbeReceiveMicros: 128,
				ReplySendMicros:    16384,
			},
			encoded: "86000601800180800100",
		},
		{
			name:    "ZeroReplyTimestamps",
			value:   RTTCalibration{Kind: RTTCalibrationReply, ID: 1, HoldMicros: 1},
			encoded: "56000601000001",
		},
		{name: "Result", value: RTTCalibration{Kind: RTTCalibrationResult, ID: 128, ReplyReceiveMicros: 16384, Valid: true}, encoded: "760007800101808001"},
		{name: "ZeroResultTimestamp", value: RTTCalibration{Kind: RTTCalibrationResult, ID: 1, Valid: true}, encoded: "460007010100"},
		{name: "RejectedResult", value: RTTCalibration{Kind: RTTCalibrationResult, ID: 1}, encoded: "460007010000"},
		{name: "Cancel", value: RTTCalibration{Kind: RTTCalibrationCancel, ID: 128}, encoded: "3600088001"},
	} {
		t.Run(test.name, func(t *testing.T) {
			literal, err := hex.DecodeString(test.encoded)
			if err != nil {
				t.Fatal(err)
			}
			frames, err := ParseFrames(literal)
			if err != nil || len(frames) != 1 {
				t.Fatalf("literal framing: %v, %v", frames, err)
			}
			value, err := ParseRTTCalibration(frames[0])
			if err != nil || value != test.value {
				t.Fatalf("literal calibration = %+v, %v", value, err)
			}
			frame, err := MarshalRTTCalibration(test.value)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := MarshalFrame(frame)
			if err != nil || !bytes.Equal(encoded, literal) {
				t.Fatalf("calibration encoding = %x, %v, want %x", encoded, err, literal)
			}
			for index := range len(frame.Payload) {
				if _, err := ParseRTTCalibration(Frame{Type: FrameRTTCalibration, Payload: frame.Payload[:index]}); err == nil {
					t.Fatalf("accepted truncated phase at byte %d", index)
				}
			}
			if _, err := ParseRTTCalibration(Frame{Type: FrameRTTCalibration, Payload: append(bytes.Clone(frame.Payload), 0)}); err == nil {
				t.Fatal("accepted trailing phase fields")
			}
		})
	}
}

func TestRTTCalibrationValidation(t *testing.T) {
	for _, value := range []RTTCalibration{
		{}, {Kind: 9, ID: 1}, {Kind: RTTCalibrationHint, ID: 1}, {Kind: RTTCalibrationBegin},
		{Kind: RTTCalibrationIncludeLane}, {Kind: RTTCalibrationCancel},
		{Kind: RTTCalibrationIncludeLane, ID: 1, HoldMicros: 1},
		{Kind: RTTCalibrationCancel, ID: 1, ProbeReceiveMicros: 1},
		{Kind: RTTCalibrationProbe, ID: 1},
		{Kind: RTTCalibrationProbe, ID: 1, HoldMicros: MaxRTTCalibrationHoldMicros + 1},
		{Kind: RTTCalibrationReply, ID: 1, ProbeReceiveMicros: 2, ReplySendMicros: 1},
		{Kind: RTTCalibrationResult, ID: 1, ReplyReceiveMicros: 1},
		{Kind: RTTCalibrationBegin, ID: 1, HoldMicros: 1},
		{Kind: RTTCalibrationHint, ProbeSendMicros: 1},
		{Kind: RTTCalibrationHint, Accepted: true},
		{Kind: RTTCalibrationHint, Valid: true},
		{Kind: RTTCalibrationBegin, ID: 1, Accepted: true},
		{Kind: RTTCalibrationBegin, ID: 1, Valid: true},
		{Kind: RTTCalibrationReady, ID: 1, Valid: true},
		{Kind: RTTCalibrationReady, ID: 1, Accepted: true, Valid: true},
		{Kind: RTTCalibrationProbe, ID: 1, HoldMicros: 1, Valid: true},
		{Kind: RTTCalibrationProbe, ID: 1, HoldMicros: 1, Accepted: true},
		{Kind: RTTCalibrationProbe, ID: 1, HoldMicros: 1, ReplyReceiveMicros: 1},
		{Kind: RTTCalibrationReply, ID: 1, Valid: true},
		{Kind: RTTCalibrationReply, ID: 1, Accepted: true},
		{Kind: RTTCalibrationReply, ID: 1, ProbeSendMicros: 1},
		{Kind: RTTCalibrationReply, ID: 1, ReplyReceiveMicros: 1},
		{Kind: RTTCalibrationResult, ID: 1, Accepted: true},
		{Kind: RTTCalibrationResult, ID: 1, Accepted: true, Valid: true},
		{Kind: RTTCalibrationResult, ID: 1, ProbeReceiveMicros: 1, Valid: true},
		{Kind: RTTCalibrationResult, ID: 1, ReplySendMicros: 1, Valid: true},
	} {
		if _, err := MarshalRTTCalibration(value); !errors.Is(err, ErrInvalidControlFrame) {
			t.Fatalf("accepted invalid calibration %+v: %v", value, err)
		}
	}
	for _, payload := range [][]byte{
		{0}, {9}, {0x81, 0}, {2, 0}, {2, 0x81, 0}, {2, 0x80}, {2, 1, 1, 1, 1},
		{3, 0}, {3, 0x81, 0}, {4, 1, 2}, {4, 1, 0x81, 0}, {5, 1, 0, 0},
		{6, 1, 2, 1, 1}, {6, 1, 0, 2, 1, 1}, {7, 1, 2, 0}, {7, 1, 0x81, 0, 0},
		{7, 1, 0, 1}, {8, 0}, {8, 0x80}, {8, 0x81, 0},
	} {
		if _, err := ParseRTTCalibration(Frame{Type: FrameRTTCalibration, Payload: payload}); !errors.Is(err, ErrInvalidControlFrame) {
			t.Fatalf("accepted invalid calibration %x: %v", payload, err)
		}
	}
	if _, err := ParseRTTCalibration(Frame{Type: FramePing, Payload: []byte{1}}); err == nil {
		t.Fatal("accepted a different frame type")
	}
}

func TestRTTCalibrationContentBounds(t *testing.T) {
	for _, tt := range []struct {
		name  string
		value RTTCalibration
		size  int
	}{
		{name: "Hint", value: RTTCalibration{Kind: RTTCalibrationHint}, size: 1},
		{name: "Begin", value: RTTCalibration{Kind: RTTCalibrationBegin, ID: math.MaxUint64}, size: 11},
		{name: "IncludeLane", value: RTTCalibration{Kind: RTTCalibrationIncludeLane, ID: math.MaxUint64}, size: 11},
		{name: "Ready", value: RTTCalibration{Kind: RTTCalibrationReady, ID: math.MaxUint64, Accepted: true}, size: 12},
		{
			name: "Probe",
			value: RTTCalibration{
				Kind:            RTTCalibrationProbe,
				ID:              math.MaxUint64,
				ProbeSendMicros: math.MaxUint64,
				HoldMicros:      MaxRTTCalibrationHoldMicros,
			},
			size: 25,
		},
		{
			name: "Reply",
			value: RTTCalibration{
				Kind:               RTTCalibrationReply,
				ID:                 math.MaxUint64,
				ProbeReceiveMicros: math.MaxUint64,
				ReplySendMicros:    math.MaxUint64,
				HoldMicros:         MaxRTTCalibrationHoldMicros,
			},
			size: 35,
		},
		{
			name: "Result",
			value: RTTCalibration{
				Kind:               RTTCalibrationResult,
				ID:                 math.MaxUint64,
				ReplyReceiveMicros: math.MaxUint64,
				Valid:              true,
			},
			size: 22,
		},
		{name: "Cancel", value: RTTCalibration{Kind: RTTCalibrationCancel, ID: math.MaxUint64}, size: 11},
	} {
		t.Run(tt.name, func(t *testing.T) {
			frame, err := MarshalRTTCalibration(tt.value)
			if err != nil {
				t.Fatal(err)
			}
			if len(frame.Payload) != tt.size {
				t.Fatalf("maximum phase content = %d, want %d", len(frame.Payload), tt.size)
			}
			if encoded, err := MarshalFrame(frame); err != nil || len(encoded) != tt.size+2 {
				t.Fatalf("maximum encoded phase = %d, %v, want %d", len(encoded), err, tt.size+2)
			}
			parsed, err := ParseRTTCalibration(frame)
			if err != nil || parsed != tt.value {
				t.Fatal("maximum full-width calibration failed to round trip")
			}
			if tt.value.Kind != RTTCalibrationReply {
				return
			}
			frame.Payload = append(frame.Payload, 0)
			if _, err := ParseRTTCalibration(frame); !errors.Is(err, ErrInvalidControlFrame) {
				t.Fatalf("oversized calibration parse error = %v", err)
			}
			if _, err := MarshalFrame(frame); !errors.Is(err, ErrFrameTooLarge) {
				t.Fatalf("oversized calibration encoding error = %v", err)
			}
		})
	}
}

func FuzzParseRTTCalibration(f *testing.F) {
	for _, payload := range [][]byte{
		{1}, {2, 1}, {3, 1}, {4, 1, 1}, {4, 1, 0}, {5, 1, 0, 1},
		{6, 1, 0, 0, 1}, {6, 1, 0, 0, 0}, {7, 1, 1, 0}, {7, 1, 0, 0}, {8, 1},
	} {
		f.Add(payload)
	}
	f.Fuzz(func(t *testing.T, payload []byte) {
		value, err := ParseRTTCalibration(Frame{Type: FrameRTTCalibration, Payload: payload})
		if err != nil {
			return
		}
		frame, err := MarshalRTTCalibration(value)
		if err != nil || !bytes.Equal(frame.Payload, payload) {
			t.Fatalf("noncanonical accepted phase %x: %+v, %v", payload, value, err)
		}
	})
}
