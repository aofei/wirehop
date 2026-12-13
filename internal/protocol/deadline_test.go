package protocol

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"
)

func TestDataDeadlineResolution(t *testing.T) {
	for _, micros := range []uint64{1, 999, 1000, 1001, 127000, 127001, 128000, math.MaxUint64 - math.MaxUint64%1000} {
		frame, err := MarshalData(Data{
			PacketID:       1,
			DeadlineMicros: micros,
			Payload:        make([]byte, 32),
		})
		if err != nil {
			t.Fatal(err)
		}
		got, err := ConsumeData(frame)
		if err != nil || got.DeadlineMicros < micros || got.DeadlineMicros-micros >= 1000 || got.DeadlineMicros%1000 != 0 {
			t.Fatalf("deadline %d encoded as %d, error %v", micros, got.DeadlineMicros, err)
		}
	}
	if _, err := MarshalData(Data{
		PacketID:       1,
		DeadlineMicros: math.MaxUint64,
		Payload:        make([]byte, 32),
	}); !errors.Is(err, ErrInvalidDataFrame) {
		t.Fatal(err)
	}
	payload := make([]byte, 9+32)
	payload[0], payload[1] = 0x71, 1
	binary.LittleEndian.PutUint64(payload[2:], math.MaxUint64/1000+1)
	if _, err := ConsumeData(Frame{Type: FrameData, Payload: payload}); !errors.Is(err, ErrInvalidDataFrame) {
		t.Fatal(err)
	}
}
