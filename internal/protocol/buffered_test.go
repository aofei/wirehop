package protocol

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strconv"
	"testing"
)

type bufferedFrameSource struct {
	*bytes.Reader
	reads int
}

func (s *bufferedFrameSource) Read(buffer []byte) (int, error) {
	s.reads++
	return s.Reader.Read(buffer)
}

func FuzzReadBufferedFrame(f *testing.F) {
	for _, encoded := range [][]byte{
		{}, {byte(FramePing)}, {0x81}, {0}, {0, 0},
		{0x81, 0}, {0x81, 0x80}, {0x81, 0x80, 0x80},
		{byte(FrameClockSync), 0x80, 0}, {byte(FrameData), 0x80}, {0x22, 0x81, 0x20},
		{0x46, 0x02}, {10, 0}, {11, 0},
	} {
		f.Add(encoded)
	}
	for _, size := range []int{32, 1452, 2047, 2048, 32768, MaxFrameContentSize} {
		encoded, err := MarshalFrame(Frame{Type: FrameData, Payload: bytes.Repeat([]byte{0xa5}, size)})
		if err != nil {
			f.Fatal(err)
		}
		f.Add(encoded)
	}
	prefix := bytes.Repeat([]byte{byte(FramePing), 0}, 17)
	f.Add(append(bytes.Clone(prefix), 0, 0))
	f.Add(append(bytes.Clone(prefix), byte(FrameData), 0x80))
	f.Fuzz(func(t *testing.T, encoded []byte) {
		if len(encoded) > 2*MaxEncodedFrameSize {
			t.Skip()
		}
		source := &bufferedFrameSource{Reader: bytes.NewReader(encoded)}
		reader := bufio.NewReaderSize(source, max(16, len(encoded)))
		reader.Peek(len(encoded))
		initialReads := source.reads
		reference := bytes.NewReader(encoded)
		var frames [16]Frame
		var borrowed []Frame
		var expected []Frame
		for reader.Buffered() > 0 {
			count, err := ReadBufferedFrames(reader, frames[:])
			if source.reads != initialReads {
				t.Fatal("buffered decoding read from the underlying source")
			}
			for _, frame := range frames[:count] {
				want, expectedErr := ReadFrame(reference)
				if expectedErr != nil || frame.Type != want.Type || !bytes.Equal(frame.Payload, want.Payload) {
					t.Fatalf("buffered and stream decoding differ: %v", expectedErr)
				}
				borrowed = append(borrowed, frame)
				expected = append(expected, want)
			}
			if reader.Buffered() != reference.Len() {
				t.Fatal("buffered decoding consumed bytes beyond the complete prefix")
			}
			if count == len(frames) || reference.Len() == 0 {
				if err != nil {
					t.Fatalf("complete batch returned error %v", err)
				}
				continue
			}
			_, expectedErr := ReadFrame(reference)
			if expectedErr == nil {
				t.Fatal("buffered decoding did not return a complete frame")
			}
			if errors.Is(expectedErr, io.ErrUnexpectedEOF) {
				expectedErr = nil
			}
			if !errors.Is(err, expectedErr) {
				t.Fatalf("buffered error = %v, want %v", err, expectedErr)
			}
			break
		}
		for index, frame := range borrowed {
			if !bytes.Equal(frame.Payload, expected[index].Payload) {
				t.Fatal("later buffered decoding changed a borrowed payload")
			}
		}
	})
}

func TestReadBufferedFramesShortHeaders(t *testing.T) {
	// Compare every short header with the scalar parser, including invalid types and calibration lengths.
	var encoded [2 + 2047]byte
	var frames [1]Frame
	source := bytes.NewReader(nil)
	reader := bufio.NewReader(source)
	for header := range 1 << 15 {
		encoded[0], encoded[1] = byte(header), byte(header>>8)
		length, width, wantErr := frameHeader(encoded[:2])
		source.Reset(encoded[:])
		reader.Reset(source)
		reader.Peek(len(encoded))
		count, err := ReadBufferedFrames(reader, frames[:])
		if !errors.Is(err, wantErr) {
			t.Fatalf("header %04x: error = %v, want %v", header, err, wantErr)
		}
		if wantErr != nil {
			if count != 0 || reader.Buffered() != len(encoded) {
				t.Fatalf("header %04x: consumed an invalid frame", header)
			}
			continue
		}
		if count != 1 || frames[0].Type != FrameType(header&15) || len(frames[0].Payload) != length ||
			reader.Buffered() != len(encoded)-width-length {
			t.Fatalf("header %04x: buffered frame differs from scalar parser", header)
		}
	}
}

func BenchmarkBufferedDataBatch(b *testing.B) {
	for _, payloadSize := range []int{32, 1452} {
		b.Run(strconv.Itoa(payloadSize), func(b *testing.B) {
			payload := make([]byte, payloadSize)
			payload[0] = 4
			var encoded []byte
			for index := range 16 {
				var err error
				encoded, err = AppendDataFrame(encoded, Data{
					PacketID:       1_000_000_000 + uint64(index),
					DeadlineMicros: 86_405_000_000,
					Payload:        payload,
				})
				if err != nil {
					b.Fatal(err)
				}
			}
			source := bytes.NewReader(encoded)
			reader := bufio.NewReaderSize(source, 32*1024)
			var frames [16]Frame
			b.SetBytes(int64(16 * payloadSize))
			b.ReportAllocs()
			for b.Loop() {
				source.Reset(encoded)
				reader.Reset(source)
				reader.Peek(len(encoded))
				count, err := ReadBufferedFrames(reader, frames[:])
				if err != nil || count != len(frames) {
					b.Fatalf("buffered batch: %d, %v", count, err)
				}
				for _, frame := range frames[:count] {
					if _, err := ConsumeData(frame); err != nil {
						b.Fatal(err)
					}
					benchmarkFrameSink = frame
				}
			}
		})
	}
}
