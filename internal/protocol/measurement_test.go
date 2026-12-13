package protocol

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"testing"
)

func TestMeasurementWireLayout(t *testing.T) {
	for _, test := range []struct {
		name    string
		value   Measurement
		encoded string
	}{
		{name: "Request", value: Measurement{Kind: MeasurementRequest}, encoded: "180001"},
		{name: "Begin", value: Measurement{Kind: MeasurementBegin, ID: 128}, encoded: "3800028001"},
		{name: "Ready", value: Measurement{Kind: MeasurementReady, ID: 1, Accepted: true}, encoded: "3800030101"},
		{name: "RejectedReady", value: Measurement{Kind: MeasurementReady, ID: 1}, encoded: "3800030100"},
		{name: "Probe", value: Measurement{Kind: MeasurementProbe, ID: 1, ProbeMicros: 127, HoldMicros: 128}, encoded: "580004017f8001"},
		{
			name: "Reply",
			value: Measurement{
				Kind:          MeasurementReply,
				ID:            1,
				ReceiveMicros: 128,
				ReplyMicros:   16384,
				HoldMicros:    16384,
			},
			encoded: "a80005018001808001808001",
		},
		{
			name: "RejectedReply",
			value: Measurement{
				Kind:          MeasurementReply,
				ID:            1,
				ReceiveMicros: 128,
				ReplyMicros:   16384,
			},
			encoded: "88000501800180800100",
		},
		{
			name:    "ZeroReplyTimestamps",
			value:   Measurement{Kind: MeasurementReply, ID: 1, HoldMicros: 1},
			encoded: "58000501000001",
		},
		{name: "Result", value: Measurement{Kind: MeasurementResult, ID: 128, ReceiveMicros: 16384, Valid: true}, encoded: "780006800101808001"},
		{name: "ZeroResultTimestamp", value: Measurement{Kind: MeasurementResult, ID: 1, Valid: true}, encoded: "480006010100"},
		{name: "RejectedResult", value: Measurement{Kind: MeasurementResult, ID: 1}, encoded: "480006010000"},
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
			value, err := ParseMeasurement(frames[0])
			if err != nil || value != test.value {
				t.Fatalf("literal measurement = %+v, %v", value, err)
			}
			frame, err := MarshalMeasurement(test.value)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := MarshalFrame(frame)
			if err != nil || !bytes.Equal(encoded, literal) {
				t.Fatalf("measurement encoding = %x, %v, want %x", encoded, err, literal)
			}
			for index := range len(frame.Payload) {
				if _, err := ParseMeasurement(Frame{Type: FrameMeasurement, Payload: frame.Payload[:index]}); err == nil {
					t.Fatalf("accepted truncated phase at byte %d", index)
				}
			}
			if _, err := ParseMeasurement(Frame{Type: FrameMeasurement, Payload: append(bytes.Clone(frame.Payload), 0)}); err == nil {
				t.Fatal("accepted trailing phase fields")
			}
		})
	}
}

func TestMeasurementValidation(t *testing.T) {
	for _, value := range []Measurement{
		{}, {Kind: 7, ID: 1}, {Kind: MeasurementBegin}, {Kind: MeasurementRequest, ID: 1},
		{Kind: MeasurementProbe, ID: 1},
		{Kind: MeasurementProbe, ID: 1, HoldMicros: MaxMeasurementHoldMicros + 1},
		{Kind: MeasurementReply, ID: 1, ReceiveMicros: 2, ReplyMicros: 1},
		{Kind: MeasurementResult, ID: 1, ReceiveMicros: 1},
		{Kind: MeasurementBegin, ID: 1, HoldMicros: 1},
		{Kind: MeasurementRequest, ProbeMicros: 1},
		{Kind: MeasurementRequest, Accepted: true},
		{Kind: MeasurementRequest, Valid: true},
		{Kind: MeasurementBegin, ID: 1, Accepted: true},
		{Kind: MeasurementBegin, ID: 1, Valid: true},
		{Kind: MeasurementReady, ID: 1, Valid: true},
		{Kind: MeasurementReady, ID: 1, Accepted: true, Valid: true},
		{Kind: MeasurementProbe, ID: 1, HoldMicros: 1, Valid: true},
		{Kind: MeasurementProbe, ID: 1, HoldMicros: 1, Accepted: true},
		{Kind: MeasurementReply, ID: 1, Valid: true},
		{Kind: MeasurementReply, ID: 1, Accepted: true},
		{Kind: MeasurementReply, ID: 1, ProbeMicros: 1},
		{Kind: MeasurementResult, ID: 1, Accepted: true},
		{Kind: MeasurementResult, ID: 1, Accepted: true, Valid: true},
	} {
		if _, err := MarshalMeasurement(value); !errors.Is(err, ErrInvalidControlFrame) {
			t.Fatalf("accepted invalid measurement %+v: %v", value, err)
		}
	}
	for _, payload := range [][]byte{
		{0}, {7}, {2, 0}, {2, 0x81, 0}, {2, 0x80}, {3, 1, 2}, {3, 1, 0x81, 0},
		{6, 1, 2, 0}, {6, 1, 0x81, 0, 0}, {6, 1, 0, 1},
		{4, 1, 0, 0}, {5, 1, 2, 1, 1}, {5, 1, 0, 2, 1, 1}, {0x81, 0}, {2, 1, 1, 1, 1},
	} {
		if _, err := ParseMeasurement(Frame{Type: FrameMeasurement, Payload: payload}); !errors.Is(err, ErrInvalidControlFrame) {
			t.Fatalf("accepted invalid measurement %x: %v", payload, err)
		}
	}
	if _, err := ParseMeasurement(Frame{Type: FramePing, Payload: []byte{1}}); err == nil {
		t.Fatal("accepted a different frame type")
	}
}

func TestMeasurementContentBounds(t *testing.T) {
	for _, tt := range []struct {
		name  string
		value Measurement
		size  int
	}{
		{name: "Request", value: Measurement{Kind: MeasurementRequest}, size: 1},
		{name: "Begin", value: Measurement{Kind: MeasurementBegin, ID: math.MaxUint64}, size: 11},
		{name: "Ready", value: Measurement{Kind: MeasurementReady, ID: math.MaxUint64, Accepted: true}, size: 12},
		{
			name: "Probe",
			value: Measurement{
				Kind:        MeasurementProbe,
				ID:          math.MaxUint64,
				ProbeMicros: math.MaxUint64,
				HoldMicros:  MaxMeasurementHoldMicros,
			},
			size: 25,
		},
		{
			name: "Reply",
			value: Measurement{
				Kind:          MeasurementReply,
				ID:            math.MaxUint64,
				ReceiveMicros: math.MaxUint64,
				ReplyMicros:   math.MaxUint64,
				HoldMicros:    MaxMeasurementHoldMicros,
			},
			size: 35,
		},
		{
			name: "Result",
			value: Measurement{
				Kind:          MeasurementResult,
				ID:            math.MaxUint64,
				ReceiveMicros: math.MaxUint64,
				Valid:         true,
			},
			size: 22,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			frame, err := MarshalMeasurement(tt.value)
			if err != nil {
				t.Fatal(err)
			}
			if len(frame.Payload) != tt.size {
				t.Fatalf("maximum phase content = %d, want %d", len(frame.Payload), tt.size)
			}
			if encoded, err := MarshalFrame(frame); err != nil || len(encoded) != tt.size+2 {
				t.Fatalf("maximum encoded phase = %d, %v, want %d", len(encoded), err, tt.size+2)
			}
			parsed, err := ParseMeasurement(frame)
			if err != nil || parsed != tt.value {
				t.Fatal("maximum full-width measurement failed to round trip")
			}
			if tt.value.Kind != MeasurementReply {
				return
			}
			frame.Payload = append(frame.Payload, 0)
			if _, err := ParseMeasurement(frame); !errors.Is(err, ErrInvalidControlFrame) {
				t.Fatalf("oversized measurement parse error = %v", err)
			}
			if _, err := MarshalFrame(frame); !errors.Is(err, ErrFrameTooLarge) {
				t.Fatalf("oversized measurement encoding error = %v", err)
			}
		})
	}
}

func FuzzParseMeasurement(f *testing.F) {
	for _, payload := range [][]byte{
		{1}, {2, 1}, {3, 1, 1}, {3, 1, 0}, {4, 1, 0, 1}, {5, 1, 0, 0, 1}, {5, 1, 0, 0, 0}, {6, 1, 1, 0}, {6, 1, 0, 0},
	} {
		f.Add(payload)
	}
	f.Fuzz(func(t *testing.T, payload []byte) {
		value, err := ParseMeasurement(Frame{Type: FrameMeasurement, Payload: payload})
		if err != nil {
			return
		}
		frame, err := MarshalMeasurement(value)
		if err != nil || !bytes.Equal(frame.Payload, payload) {
			t.Fatalf("noncanonical accepted phase %x: %+v, %v", payload, value, err)
		}
	})
}
