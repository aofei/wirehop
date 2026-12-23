package protocol

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"reflect"
	"strconv"
	"testing"
	"testing/iotest"
)

func TestFrameTypeWireLayout(t *testing.T) {
	for _, tt := range []struct {
		name      string
		frameType FrameType
		id        byte
	}{
		{name: "ClockSync", frameType: FrameClockSync, id: 1},
		{name: "Data", frameType: FrameData, id: 2},
		{name: "LaneProgress", frameType: FrameLaneProgress, id: 3},
		{name: "Ping", frameType: FramePing, id: 4},
		{name: "Pong", frameType: FramePong, id: 5},
		{name: "RTTCalibration", frameType: FrameRTTCalibration, id: 6},
		{name: "AbandonLane", frameType: FrameAbandonLane, id: 7},
		{name: "CloseSession", frameType: FrameCloseSession, id: 8},
		{name: "Error", frameType: FrameError, id: 9},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if byte(tt.frameType) != tt.id {
				t.Fatalf("frame type = %d, want %d", tt.frameType, tt.id)
			}
			encoded, err := MarshalFrame(Frame{Type: tt.frameType})
			if err != nil || !bytes.Equal(encoded, []byte{tt.id, 0}) {
				t.Fatalf("empty frame = %x, %v, want %02x00", encoded, err, tt.id)
			}
		})
	}
}

func TestFrameTypeValid(t *testing.T) {
	for value := range 256 {
		want := value >= 1 && value <= 9
		if got := FrameType(value).Valid(); got != want {
			t.Fatalf("FrameType(%d).Valid() = %t, want %t", value, got, want)
		}
	}
}

func TestFrameRoundTrip(t *testing.T) {
	want := Frame{Type: FrameLaneProgress, Payload: []byte{1, 2, 3, 4, 5}}
	encoded, err := MarshalFrame(want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded, []byte{0x53, 0, 1, 2, 3, 4, 5}) {
		t.Fatalf("MarshalFrame() = %v", encoded)
	}

	got, err := ReadFrame(bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ReadFrame() = %#v, want %#v", got, want)
	}

	frames, err := ParseFrames(append(append([]byte{}, encoded...), encoded...))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(frames, []Frame{want, want}) {
		t.Fatalf("ParseFrames() = %#v", frames)
	}

	empty, err := MarshalFrame(Frame{Type: FramePing})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(empty, []byte{byte(FramePing), 0}) {
		t.Fatalf("empty MarshalFrame() = %v", empty)
	}
}

func TestAppendFrame(t *testing.T) {
	destination := []byte{9}
	encoded, err := AppendFrame(destination, Frame{Type: FrameClockSync, Payload: []byte{1, 2}})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded, []byte{9, 0x21, 0, 1, 2}) {
		t.Fatalf("AppendFrame() = %v", encoded)
	}
}

func TestReadBufferedFrameStorage(t *testing.T) {
	const capacity = 32 * 1024
	for _, size := range []int{capacity - 3, capacity - 2, capacity - 1, capacity, capacity + 1, MaxFrameContentSize} {
		t.Run("Payload"+strconv.Itoa(size), func(t *testing.T) {
			payload := bytes.Repeat([]byte{0xa5}, size)
			encoded, err := MarshalFrame(Frame{Type: FrameData, Payload: payload})
			if err != nil {
				t.Fatal(err)
			}
			encoded, err = AppendFrame(encoded, Frame{Type: FramePing, Payload: []byte{1}})
			if err != nil {
				t.Fatal(err)
			}
			reader := bufio.NewReaderSize(bytes.NewReader(encoded), capacity)
			buffer, err := reader.Peek(capacity)
			if err != nil {
				t.Fatal(err)
			}
			// When only the body fits, discarding the header lets the refill move it to the front.
			start := &buffer[0]
			if FrameSize(size) <= capacity {
				start = &buffer[3]
			}
			frame, err := ReadBufferedFrame(reader)
			if err != nil || frame.Type != FrameData || !bytes.Equal(frame.Payload, payload) {
				t.Fatalf("read payload of size %d: %v", size, err)
			}
			if (&frame.Payload[0] == start) != (size <= capacity) {
				t.Fatal("unexpected frame storage")
			}
			next, err := ReadBufferedFrame(reader)
			if err != nil || next.Type != FramePing || !bytes.Equal(next.Payload, []byte{1}) {
				t.Fatalf("following frame = %#v, %v", next, err)
			}
			if _, err := ReadBufferedFrame(reader); !errors.Is(err, io.EOF) {
				t.Fatalf("end of stream = %v", err)
			}
		})
	}
}

func TestReadBufferedFrames(t *testing.T) {
	encoded, err := MarshalFrame(Frame{Type: FramePong, Payload: []byte{1, 2, 3}})
	if err != nil {
		t.Fatal(err)
	}
	pair := bytes.Repeat(encoded, 2)
	malformed := append(bytes.Clone(pair), 0, 0)
	for _, tt := range []struct {
		name    string
		encoded []byte
		limit   int
		want    int
		wantErr error
	}{
		{name: "EmptyDestination", encoded: pair},
		{name: "Complete", encoded: pair, limit: 3, want: 2},
		{name: "ShortHeader", encoded: encoded[:1], limit: 1},
		{name: "ShortContent", encoded: encoded[:len(encoded)-1], limit: 1},
		{name: "TooLarge", encoded: []byte{0x22, 0x81, 0x20}, limit: 1, wantErr: ErrFrameTooLarge},
		{name: "PartialHeaderAfterPrefix", encoded: append(bytes.Clone(pair), 0x01, 0x80), limit: 3, want: 2},
		{name: "PartialContentAfterPrefix", encoded: pair[:len(pair)-1], limit: 2, want: 1},
		{name: "InvalidAfterPrefix", encoded: malformed, limit: 3, want: 2, wantErr: ErrInvalidFrameType},
		{name: "InvalidBeyondLimit", encoded: malformed, limit: 2, want: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reader := bufio.NewReaderSize(bytes.NewReader(tt.encoded), len(tt.encoded))
			reader.Peek(len(tt.encoded))
			frames := make([]Frame, tt.limit)
			count, err := ReadBufferedFrames(reader, frames)
			if count != tt.want || !errors.Is(err, tt.wantErr) {
				t.Fatalf("ReadBufferedFrames() = %d, %v, want %d, %v", count, err, tt.want, tt.wantErr)
			}
			if want := len(tt.encoded) - count*len(encoded); reader.Buffered() != want {
				t.Fatalf("remaining bytes = %d, want %d", reader.Buffered(), want)
			}
			for _, frame := range frames[:count] {
				if frame.Type != FramePong || !bytes.Equal(frame.Payload, []byte{1, 2, 3}) {
					t.Fatalf("ReadBufferedFrames() frame = %#v", frame)
				}
			}
		})
	}
}

func TestFrameErrors(t *testing.T) {
	for _, tt := range []struct {
		name    string
		encoded []byte
		want    error
	}{
		{name: "TooLarge", encoded: []byte{0x22, 0x81, 0x20}, want: ErrFrameTooLarge},
		{name: "UnknownType", encoded: []byte{15, 0}, want: ErrInvalidFrameType},
		{name: "ShortHeader", encoded: []byte{0x82}, want: io.ErrUnexpectedEOF},
		{name: "ShortExtension", encoded: []byte{0x02, 0x80}, want: io.ErrUnexpectedEOF},
		{name: "ShortContent", encoded: []byte{0x22, 0, 1}, want: io.ErrUnexpectedEOF},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ReadFrame(bytes.NewReader(tt.encoded))
			if !errors.Is(err, tt.want) {
				t.Fatalf("ReadFrame() error = %v, want %v", err, tt.want)
			}
			if _, err := ReadBufferedFrame(bufio.NewReader(bytes.NewReader(tt.encoded))); !errors.Is(err, tt.want) {
				t.Fatalf("ReadBufferedFrame() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestParseFramesErrors(t *testing.T) {
	for _, tt := range []struct {
		name    string
		message []byte
		want    error
	}{
		{name: "TrailingPrefix", message: []byte{0x80}, want: ErrTrailingFrameData},
		{name: "ShortContent", message: []byte{0x22, 0, 1}, want: ErrTrailingFrameData},
		{name: "UnknownType", message: []byte{15, 0}, want: ErrInvalidFrameType},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseFrames(tt.message)
			if !errors.Is(err, tt.want) {
				t.Fatalf("ParseFrames() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestDataRoundTrip(t *testing.T) {
	if Version != 1 || MaxFrameContentSize != 65_551 || MaxEncodedFrameSize != 65_554 {
		t.Fatalf("protocol limits = version %d, content %d, encoded %d", Version, MaxFrameContentSize, MaxEncodedFrameSize)
	}
	want := Data{PacketID: 11, DeadlineMicros: 123456, Payload: make([]byte, 32)}
	copy(want.Payload, []byte{4, 0, 0, 0, 9})
	frame, err := MarshalData(want)
	if err != nil {
		t.Fatal(err)
	}
	if frame.Type != FrameData || !bytes.Equal(frame.Payload, append([]byte{0xa1, 11, 124, 0}, want.Payload[4:]...)) {
		t.Fatalf("MarshalData() = %#v", frame)
	}
	want.DeadlineMicros = 124000
	generic, err := MarshalFrame(frame)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ConsumeData(frame)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("ConsumeData() = %#v, %v, want %#v", got, err, want)
	}
	direct, err := MarshalDataFrame(want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(direct, generic) || !bytes.Equal(direct[:2], []byte{0x02, 2}) {
		t.Fatalf("MarshalDataFrame() = %v, want %v", direct, generic)
	}
	if size, err := DataFrameSize(want); err != nil || size != len(direct) {
		t.Fatalf("DataFrameSize() = %d, %v, want %d", size, err, len(direct))
	}
}

func TestDataErrors(t *testing.T) {
	valid := Data{PacketID: 1, DeadlineMicros: 1, Payload: make([]byte, 32)}
	for _, tt := range []struct {
		name string
		edit func(*Data)
		want error
	}{
		{name: "ZeroPacketID", edit: func(data *Data) { data.PacketID = 0 }, want: ErrInvalidDataFrame},
		{name: "ZeroDeadline", edit: func(data *Data) { data.DeadlineMicros = 0 }, want: ErrInvalidDataFrame},
		{name: "ShortPayload", edit: func(data *Data) { data.Payload = data.Payload[:31] }, want: ErrInvalidDataFrame},
		{name: "LargePayload", edit: func(data *Data) { data.Payload = make([]byte, MaxPacketSize+1) }, want: ErrInvalidDataFrame},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := valid
			tt.edit(&data)
			_, err := MarshalData(data)
			if !errors.Is(err, tt.want) {
				t.Fatalf("MarshalData() error = %v, want %v", err, tt.want)
			}
		})
	}
	prefix := []byte{9}
	got, err := AppendDataFrame(prefix, Data{})
	if !errors.Is(err, ErrInvalidDataFrame) || !bytes.Equal(got, prefix) {
		t.Fatalf("AppendDataFrame() after invalid data = %v, %v, want unchanged prefix", got, err)
	}
}

func FuzzParseFrames(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte{byte(FramePing), 0})
	f.Add([]byte{0x21, 0, 1, 2, 0x14, 0, 1})
	f.Add([]byte{0x14, 0, 1, 0x35, 0, 1, 2, 3})
	for reserved := byte(10); reserved <= 15; reserved++ {
		f.Add([]byte{reserved, 0})
	}
	f.Fuzz(func(t *testing.T, message []byte) {
		frames, parseErr := ParseFrames(message)
		reader := bufio.NewReader(bytes.NewReader(message))
		var encoded []byte
		count := 0
		for {
			frame, err := ReadBufferedFrame(reader)
			if err != nil {
				if parseErr == nil && (err != io.EOF || count != len(frames)) {
					t.Fatalf("stream and message decoding differ: count %d, error %v", count, err)
				}
				if parseErr != nil && err == io.EOF {
					t.Fatal("stream accepted a malformed message")
				}
				break
			}
			if parseErr == nil && (count >= len(frames) || frame.Type != frames[count].Type ||
				!bytes.Equal(frame.Payload, frames[count].Payload)) {
				t.Fatal("stream and message frames differ")
			}
			encoded, err = AppendFrame(encoded, frame)
			if err != nil {
				t.Fatalf("decoded frame cannot be encoded: %v", err)
			}
			count++
		}
		if parseErr == nil && !bytes.Equal(encoded, message) {
			t.Fatal("accepted sequence differs from its canonical encoding")
		}
	})
}

func FuzzConsumeData(f *testing.F) {
	seed, err := MarshalData(Data{
		PacketID:       1,
		DeadlineMicros: 1,
		Payload:        append([]byte{4}, make([]byte, 31)...),
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed.Payload)
	probe, err := MarshalData(Data{Payload: make([]byte, CapacityProbePaddingSize)})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(probe.Payload)
	f.Add([]byte(nil))
	f.Fuzz(func(t *testing.T, payload []byte) {
		frame := Frame{Type: FrameData, Payload: bytes.Clone(payload)}
		data, err := ConsumeData(frame)
		if err != nil {
			if !bytes.Equal(frame.Payload, payload) {
				t.Fatal("rejected payload was modified")
			}
			return
		}
		encoded, err := MarshalData(data)
		if err != nil {
			t.Fatalf("MarshalData(ConsumeData()) error = %v", err)
		}
		if !bytes.Equal(encoded.Payload, payload) {
			t.Fatal("data-frame round trip changed a valid payload")
		}
	})
}

func TestReadBufferedFrameLengthBoundaries(t *testing.T) {
	for _, tt := range []struct {
		name   string
		size   int
		header []byte
	}{
		{name: "Empty", header: []byte{2, 0}},
		{name: "Small", size: 7, header: []byte{0x72, 0}},
		{name: "EightBytes", size: 8, header: []byte{0x82, 0}},
		{name: "MTU", size: 1452, header: []byte{0xc2, 0x5a}},
		{name: "TwoByteMaximum", size: 2047, header: []byte{0xf2, 0x7f}},
		{name: "ThreeBytes", size: 2048, header: []byte{0x02, 0x80, 1}},
		{name: "Maximum", size: 65551, header: []byte{0xf2, 0x80, 0x20}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			payload := bytes.Repeat([]byte{0xa5}, tt.size)
			encoded, err := MarshalFrame(Frame{Type: FrameData, Payload: payload})
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(encoded[:len(tt.header)], tt.header) || len(encoded) != tt.size+len(tt.header) {
				t.Fatalf("encoded size or header differs from vector: %d, %v", len(encoded), encoded[:len(tt.header)])
			}
			stream := iotest.OneByteReader(bytes.NewReader(append(bytes.Clone(encoded), byte(FrameLaneProgress), 0)))
			reader := bufio.NewReader(stream)
			frame, err := ReadBufferedFrame(reader)
			if err != nil || frame.Type != FrameData || !bytes.Equal(frame.Payload, payload) {
				t.Fatalf("fragmented frame differs: %v", err)
			}
			next, err := ReadBufferedFrame(reader)
			if err != nil || next.Type != FrameLaneProgress || len(next.Payload) != 0 {
				t.Fatalf("next frame = %#v, %v", next, err)
			}
		})
	}
}

func TestReadBufferedFramesPartialHeader(t *testing.T) {
	for _, size := range []int{0, 128, 2047, 2048} {
		t.Run("Content"+strconv.Itoa(size), func(t *testing.T) {
			encoded, err := MarshalFrame(Frame{Type: FrameData, Payload: make([]byte, size)})
			if err != nil {
				t.Fatal(err)
			}
			for cut := 0; cut <= len(encoded); cut++ {
				reader := bufio.NewReaderSize(bytes.NewReader(encoded[:cut]), len(encoded))
				reader.Peek(cut)
				var frames [1]Frame
				count, err := ReadBufferedFrames(reader, frames[:])
				if err != nil || (count == 1) != (cut == len(encoded)) {
					t.Fatalf("cut %d: count %d, error %v", cut, count, err)
				}
				if count == 0 && reader.Buffered() != cut {
					t.Fatalf("partial frame consumed bytes at cut %d", cut)
				}
				if count == 1 && len(frames[0].Payload) != size {
					t.Fatal("complete payload changed")
				}
			}
		})
	}
}

func TestReadBufferedFramesPreservesBorrowedPrefix(t *testing.T) {
	want := []Frame{
		{Type: FrameData, Payload: bytes.Repeat([]byte{0xa5}, 1452)},
		{Type: FramePing, Payload: []byte{0x5a}},
	}
	var encoded []byte
	for _, frame := range want {
		var err error
		encoded, err = AppendFrame(encoded, frame)
		if err != nil {
			t.Fatal(err)
		}
	}
	encoded = append(encoded, 0x01, 0x80)
	reader := bufio.NewReaderSize(bytes.NewReader(encoded), len(encoded))
	buffered, err := reader.Peek(len(encoded))
	if err != nil {
		t.Fatal(err)
	}
	var frames [2]Frame
	count, err := ReadBufferedFrames(reader, frames[:1])
	if err != nil || count != 1 || &frames[0].Payload[0] != &buffered[2] {
		t.Fatalf("first frame did not borrow buffered content: %d, %v", count, err)
	}
	count, err = ReadBufferedFrames(reader, frames[1:])
	if err != nil || count != 1 {
		t.Fatalf("second frame: %d, %v", count, err)
	}
	if count, err := ReadBufferedFrames(reader, frames[:]); err != nil || count != 0 || reader.Buffered() != 2 {
		t.Fatalf("partial tail: %d, %v, %d bytes", count, err, reader.Buffered())
	}
	if !reflect.DeepEqual(frames[:], want) {
		t.Fatal("later buffered operations invalidated the borrowed prefix")
	}
}

func TestFrameCanonicalLength(t *testing.T) {
	for _, tt := range []struct {
		name   string
		header []byte
		want   error
	}{
		{name: "ZeroType", header: []byte{0, 0}, want: ErrInvalidFrameType},
		{name: "FirstReservedType", header: []byte{10, 0}, want: ErrInvalidFrameType},
		{name: "UnknownType", header: []byte{15, 0}, want: ErrInvalidFrameType},
		{name: "UnknownTypeWithLength", header: []byte{0x8f, 1}, want: ErrInvalidFrameType},
		{name: "NonminimalZero", header: []byte{0x01, 0x80, 0}, want: ErrInvalidInteger},
		{name: "NonminimalOne", header: []byte{0x11, 0x80, 0}, want: ErrInvalidInteger},
		{name: "TooLarge", header: []byte{0x02, 0x81, 0x20}, want: ErrFrameTooLarge},
		{name: "MaximumExtension", header: []byte{0xf2, 0xff, 0xff}, want: ErrFrameTooLarge},
		{name: "OversizedClockSync", header: []byte{0x51, 0x01}, want: ErrFrameTooLarge},
		{name: "OversizedLaneProgress", header: []byte{0x33, 0x03}, want: ErrFrameTooLarge},
		{name: "OversizedPing", header: []byte{0xb4, 0}, want: ErrFrameTooLarge},
		{name: "OversizedPong", header: []byte{0xf5, 0x01}, want: ErrFrameTooLarge},
		{name: "OversizedRTTCalibration", header: []byte{0x46, 0x02}, want: ErrFrameTooLarge},
		{name: "OversizedAbandonLane", header: []byte{0x57, 0x01}, want: ErrFrameTooLarge},
		{name: "OversizedCloseSession", header: []byte{0x18, 0}, want: ErrFrameTooLarge},
		{name: "OversizedError", header: []byte{0x39, 0x20}, want: ErrFrameTooLarge},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := ReadFrame(bytes.NewReader(tt.header)); !errors.Is(err, tt.want) {
				t.Fatalf("ReadFrame() = %v", err)
			}
			if _, err := ReadBufferedFrame(bufio.NewReader(bytes.NewReader(tt.header))); !errors.Is(err, tt.want) {
				t.Fatalf("ReadBufferedFrame() = %v", err)
			}
			if _, err := ParseFrames(tt.header); !errors.Is(err, tt.want) {
				t.Fatalf("ParseFrames() = %v", err)
			}
			reader := bufio.NewReader(bytes.NewReader(tt.header))
			reader.Peek(len(tt.header))
			var frames [1]Frame
			if _, err := ReadBufferedFrames(reader, frames[:]); !errors.Is(err, tt.want) {
				t.Fatalf("ReadBufferedFrames() = %v", err)
			}
		})
	}
}

func TestFrameHeaderValues(t *testing.T) {
	// V1 payload limits in frame ID order, including the unused zero ID.
	limits := [...]int{0, 20, 65_551, 50, 10, 30, 35, 20, 0, 514}
	// Exercise every value representable by the two-byte base and its optional extension.
	var encoded [3]byte
	for frameType := FrameType(0); frameType < 16; frameType++ {
		for length := range 1 << 19 {
			width := FrameSize(length) - length
			putFrameHeader(encoded[:], length, frameType)
			got, headerSize, err := frameHeader(encoded[:width])
			if !frameType.Valid() {
				if !errors.Is(err, ErrInvalidFrameType) {
					t.Fatalf("type %d, length %d: error %v", frameType, length, err)
				}
				continue
			}
			if length > limits[frameType] {
				if !errors.Is(err, ErrFrameTooLarge) {
					t.Fatalf("type %d, length %d: error %v, want %v", frameType, length, err, ErrFrameTooLarge)
				}
				continue
			}
			if err != nil || got != length || headerSize != width || FrameSize(length) != width+length {
				t.Fatalf("type %d, length %d: parsed length %d, width %d, error %v", frameType, length, got, headerSize, err)
			}
		}
	}
}

func TestDataFullWidthAndReusableEncoding(t *testing.T) {
	for _, tt := range []struct {
		name         string
		id, deadline uint64
		payloadSize  int
		overhead     int
	}{
		{name: "Small", id: 1, deadline: 1, payloadSize: 32, overhead: 6},
		{name: "Ordinary", id: 8_640_000_000, deadline: 604_805_000_000, payloadSize: 1452, overhead: 12},
		{name: "FullWidth", id: math.MaxUint64, deadline: math.MaxUint64 - math.MaxUint64%1000, payloadSize: MaxPacketSize, overhead: 19},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := Data{
				PacketID:       tt.id,
				DeadlineMicros: tt.deadline,
				Payload:        bytes.Repeat([]byte{0x96}, tt.payloadSize),
			}
			backing := bytes.Repeat([]byte{0x5a}, MaxEncodedFrameSize+1)
			encoded, err := AppendDataFrame(backing[:1], data)
			if err != nil {
				t.Fatal(err)
			}
			if &encoded[0] != &backing[0] || encoded[0] != 0x5a || len(encoded)-1 != tt.payloadSize+tt.overhead {
				t.Fatal("encoding changed prefix, capacity, or expected size")
			}
			frames, err := ParseFrames(encoded[1:])
			if err != nil || len(frames) != 1 {
				t.Fatalf("ParseFrames() = %v", err)
			}
			data.DeadlineMicros = ((data.DeadlineMicros-1)/1000 + 1) * 1000
			got, err := ConsumeData(frames[0])
			if err != nil || !reflect.DeepEqual(got, data) {
				t.Fatalf("ConsumeData() = %#v, %v", got, err)
			}
			if len(got.Payload) != 0 && &got.Payload[0] != &frames[0].Payload[len(frames[0].Payload)-len(got.Payload)] {
				t.Fatal("parsed datagram did not borrow the original payload")
			}
		})
	}
}

func TestConsumeData(t *testing.T) {
	t.Run("Widths", func(t *testing.T) {
		for idBytes := 1; idBytes <= 8; idBytes++ {
			for timeBytes := 2; timeBytes <= 7; timeBytes++ {
				for _, reserved := range []byte{0, 1} {
					packet := bytes.Repeat([]byte{0xff}, 32)
					copy(packet, []byte{4, 0, 0, reserved})
					data := Data{
						PacketID:       1 << (8 * (idBytes - 1)),
						DeadlineMicros: 1000 << (8 * (timeBytes - 1)),
						Payload:        packet,
					}
					frame, err := MarshalData(data)
					if err != nil {
						t.Fatal(err)
					}
					tag := byte(timeBytes<<4 | idBytes)
					omitted := 0
					if reserved == 0 {
						tag |= 0x80
						omitted = 4
					}
					want := make([]byte, 1+idBytes+timeBytes)
					want[0], want[idBytes], want[idBytes+timeBytes] = tag, 1, 1
					want = append(want, packet[omitted:]...)
					if !bytes.Equal(frame.Payload, want) {
						t.Fatalf("tag %x encoded %x, want %x", tag, frame.Payload, want)
					}
					got, err := ConsumeData(frame)
					if err != nil || !reflect.DeepEqual(got, data) {
						t.Fatalf("tag %x decoded %+v, %v, want %+v", tag, got, err, data)
					}
					if &got.Payload[0] != &frame.Payload[len(want)-len(packet)] {
						t.Fatalf("tag %x copied the datagram", tag)
					}
				}
			}
		}
	})

	packet := make([]byte, 32)
	packet[0] = 4
	for _, tt := range []struct {
		name    string
		header  []byte
		payload []byte
	}{
		{name: "Empty"},
		{name: "ZeroIDWidth", header: []byte{0xa0, 1, 0}, payload: packet},
		{name: "OversizedIDWidth", header: []byte{0xa9, 1, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0}, payload: packet[4:]},
		{name: "ShortDeadlineWidth", header: []byte{0x91, 1, 1}, payload: packet},
		{name: "ZeroID", header: []byte{0xa1, 0, 1, 0}, payload: packet[4:]},
		{name: "ZeroDeadline", header: []byte{0xa1, 1, 0, 0}, payload: packet[4:]},
		{name: "NonminimalID", header: []byte{0xa2, 1, 0, 1, 0}, payload: packet[4:]},
		{name: "NonminimalDeadline", header: []byte{0xb1, 1, 1, 1, 0}, payload: packet[4:]},
		{name: "ExplicitCompactPrefix", header: []byte{0x21, 1, 1, 0}, payload: packet},
		{name: "ShortDatagram", header: []byte{0x21, 1, 1, 0}, payload: make([]byte, 31)},
		{name: "ShortCompactDatagram", header: []byte{0xa1, 1, 1, 0}, payload: packet[5:]},
		{name: "OversizedCompactDatagram", header: []byte{0xa1, 1, 1, 0}, payload: make([]byte, MaxPacketSize-3)},
		{name: "ShortProbe", header: []byte{0}, payload: make([]byte, CapacityProbePaddingSize-1)},
		{name: "LongProbe", header: []byte{0}, payload: make([]byte, CapacityProbePaddingSize+1)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			payload := append(tt.header, tt.payload...)
			before := bytes.Clone(payload)
			if _, err := ConsumeData(Frame{Type: FrameData, Payload: payload}); !errors.Is(err, ErrInvalidDataFrame) {
				t.Fatalf("ConsumeData() error = %v, want %v", err, ErrInvalidDataFrame)
			}
			if !bytes.Equal(payload, before) {
				t.Fatal("rejected payload was modified")
			}
		})
	}
}

func TestAppendOverlappingPayload(t *testing.T) {
	wideMetadata := binary.LittleEndian.AppendUint64([]byte{0x78}, math.MaxUint64)
	wideMetadata = binary.LittleEndian.AppendUint64(wideMetadata, math.MaxUint64/1000)[:16]
	for _, tt := range []struct {
		name      string
		frameType FrameType
		metadata  []byte
		omitted   int
		sizes     []int
		append    func([]byte, []byte) ([]byte, error)
	}{
		{
			name:      "Frame",
			frameType: FrameData,
			sizes:     []int{0, 7, 8, 2047, 2048, MaxFrameContentSize},
			append: func(destination, payload []byte) ([]byte, error) {
				return AppendFrame(destination, Frame{Type: FrameData, Payload: payload})
			},
		},
		{
			name:      "Data",
			frameType: FrameData,
			metadata:  []byte{0x21, 1, 1, 0},
			sizes:     []int{32, 2043, 2044, MaxPacketSize},
			append: func(destination, payload []byte) ([]byte, error) {
				return AppendDataFrame(destination, Data{PacketID: 1, DeadlineMicros: 2, Payload: payload})
			},
		},
		{
			name:      "CompactData",
			frameType: FrameData,
			metadata:  []byte{0xa1, 1, 1, 0},
			omitted:   4,
			sizes:     []int{32, 2047, 2048, MaxPacketSize},
			append: func(destination, payload []byte) ([]byte, error) {
				return AppendDataFrame(destination, Data{PacketID: 1, DeadlineMicros: 2, Payload: payload})
			},
		},
		{
			name:      "FullWidthData",
			frameType: FrameData,
			metadata:  wideMetadata,
			sizes:     []int{32, 2031, 2032, MaxPacketSize},
			append: func(destination, payload []byte) ([]byte, error) {
				return AppendDataFrame(destination, Data{
					PacketID:       math.MaxUint64,
					DeadlineMicros: math.MaxUint64 - math.MaxUint64%1000,
					Payload:        payload,
				})
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for _, size := range tt.sizes {
				t.Run("Payload"+strconv.Itoa(size), func(t *testing.T) {
					contentSize := size + len(tt.metadata) - tt.omitted
					header := make([]byte, FrameSize(contentSize)-contentSize)
					putFrameHeader(header, contentSize, tt.frameType)
					header = append(header, tt.metadata...)
					for _, prefixSize := range []int{0, 1, 5} {
						for _, sourceOffset := range []int{0, prefixSize + 1, prefixSize + len(header) + 1} {
							for _, grow := range []bool{false, true} {
								backing := make([]byte, prefixSize+len(header)+sourceOffset+size)
								for index := range backing {
									backing[index] = byte(index*17 + 3)
								}
								payload := backing[sourceOffset : sourceOffset+size]
								if tt.omitted != 0 {
									copy(payload, []byte{4, 0, 0, 0})
								}
								want := append(bytes.Clone(backing[:prefixSize]), header...)
								want = append(want, payload[tt.omitted:]...)
								destination := backing[:prefixSize]
								if grow {
									destination = destination[:prefixSize:prefixSize]
								}
								encoded, err := tt.append(destination, payload)
								if err != nil || !bytes.Equal(encoded, want) {
									t.Fatalf("prefix %d, source %d, grow %t: overlapping encoding differs: %v", prefixSize, sourceOffset, grow, err)
								}
								if reused := &encoded[0] == &backing[0]; reused == grow {
									t.Fatalf("prefix %d, source %d, grow %t: reused storage = %t", prefixSize, sourceOffset, grow, reused)
								}
							}
						}
					}
				})
			}
		})
	}
}
