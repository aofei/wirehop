package carrier

import (
	"bufio"
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aofei/wirehop/internal/protocol"
	"github.com/coder/websocket"
)

type benchmarkConn struct{}

var benchmarkFrameSink protocol.Frame

func (benchmarkConn) Read([]byte) (int, error)         { panic("unexpected read") }
func (benchmarkConn) Write(value []byte) (int, error)  { return len(value), nil }
func (benchmarkConn) Close() error                     { return nil }
func (benchmarkConn) LocalAddr() net.Addr              { return nil }
func (benchmarkConn) RemoteAddr() net.Addr             { return nil }
func (benchmarkConn) SetDeadline(time.Time) error      { return nil }
func (benchmarkConn) SetReadDeadline(time.Time) error  { return nil }
func (benchmarkConn) SetWriteDeadline(time.Time) error { return nil }

func BenchmarkStreamConnWriteDataBatch(b *testing.B) {
	stream := NewStreamConn(benchmarkConn{})
	batch := make([]protocol.Data, 16)
	for index := range batch {
		batch[index] = protocol.Data{
			PacketID:       1_000_000_000 + uint64(index),
			DeadlineMicros: 864_005_000_000,
			Payload:        make([]byte, 1420),
		}
		batch[index].Payload[0] = 4
	}
	if err := stream.WriteDataBatch(context.Background(), batch); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(batch) * 1420))
	for b.Loop() {
		if err := stream.WriteDataBatch(context.Background(), batch); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStreamConnWriteJumboBatch(b *testing.B) {
	stream := NewStreamConn(benchmarkConn{})
	var batch [8]protocol.Data
	for index := range batch {
		batch[index] = protocol.Data{
			PacketID:       123456 + uint64(index),
			DeadlineMicros: 12345600,
			Payload:        make([]byte, 8952),
		}
		batch[index].Payload[0] = 4
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(batch) * len(batch[0].Payload)))
	for b.Loop() {
		if err := stream.WriteDataBatch(context.Background(), batch[:]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStreamConnWriteMixedBatch(b *testing.B) {
	for _, tt := range []struct {
		name       string
		count      int
		size       int
		shortIndex int
	}{
		{name: "ShortTail", count: MaximumBatchFrames, size: 1452, shortIndex: MaximumBatchFrames - 1},
		{name: "ShortHead", count: MaximumBatchFrames, size: 1452},
		{name: "JumboAfterKeepalive", count: 8, size: 8952},
	} {
		b.Run(tt.name, func(b *testing.B) {
			stream := NewStreamConn(benchmarkConn{})
			batch := make([]protocol.Data, tt.count)
			for index := range batch {
				batch[index] = protocol.Data{
					PacketID:       1_000_000_000 + uint64(index),
					DeadlineMicros: 864_005_000_000,
					Payload:        make([]byte, tt.size),
				}
				batch[index].Payload[0] = 4
			}
			if err := stream.WriteDataBatch(context.Background(), batch[:1]); err != nil {
				b.Fatal(err)
			}
			batch[tt.shortIndex].Payload = batch[tt.shortIndex].Payload[:32]
			b.ReportAllocs()
			b.SetBytes(int64(len(batch[tt.shortIndex].Payload) + (len(batch)-1)*tt.size))
			for b.Loop() {
				if err := stream.WriteDataBatch(context.Background(), batch); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkStreamConnWriteProbeBatch(b *testing.B) {
	for _, count := range []int{1, 4, 8, 16} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			stream := NewStreamConn(benchmarkConn{})
			padding := make([]byte, protocol.ProbePayloadSize)
			batch := make([]protocol.Data, count)
			for index := range batch {
				batch[index].Payload = padding
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := stream.WriteDataBatch(context.Background(), batch); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkStreamConnReadFrame(b *testing.B) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { listener.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		connection, err := listener.Accept()
		if err == nil {
			accepted <- connection
		}
	}()
	connection, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		b.Fatal(err)
	}
	stream := NewStreamConn(connection)
	peer := <-accepted
	expected := protocol.Frame{Type: protocol.FramePing, Payload: make([]byte, 16)}
	encoded, err := protocol.MarshalFrame(expected)
	if err != nil {
		b.Fatal(err)
	}
	writeResult := make(chan error, 1)
	go func() {
		for {
			if _, err := peer.Write(encoded); err != nil {
				writeResult <- err
				return
			}
		}
	}()
	b.Cleanup(func() {
		stream.Close()
		peer.Close()
		<-writeResult
	})
	b.ReportAllocs()
	b.SetBytes(int64(len(expected.Payload)))
	for b.Loop() {
		frame, err := stream.ReadFrame(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		if frame.Type != expected.Type || len(frame.Payload) != len(expected.Payload) {
			b.Fatalf("ReadFrame() = %#v, want %#v", frame, expected)
		}
		benchmarkFrameSink = frame
	}
}

func BenchmarkWebSocketConnReadFrames(b *testing.B) {
	for _, frameCount := range []int{1, 16} {
		b.Run(strconv.Itoa(frameCount), func(b *testing.B) {
			for _, cancelable := range []bool{false, true} {
				name := "Background"
				if cancelable {
					name = "Cancelable"
				}
				b.Run(name, func(b *testing.B) {
					var message []byte
					for range frameCount {
						var err error
						message, err = protocol.AppendFrame(message, protocol.Frame{
							Type:    protocol.FrameDeliveryReport,
							Payload: make([]byte, 1420),
						})
						if err != nil {
							b.Fatal(err)
						}
					}
					done := make(chan struct{})
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						defer close(done)
						connection, err := AcceptWebSocket(w, r, nil)
						if err != nil {
							return
						}
						defer connection.Close()
						for connection.conn.Write(context.Background(), websocket.MessageBinary, message) == nil {
						}
					}))
					b.Cleanup(server.Close)
					connection, _, err := DialWebSocket(context.Background(), "ws"+strings.TrimPrefix(server.URL, "http"), nil)
					if err != nil {
						b.Fatal(err)
					}

					b.Cleanup(func() {
						connection.Close()
						<-done
					})
					ctx := context.Background()
					if cancelable {
						var cancel context.CancelFunc
						ctx, cancel = context.WithCancel(ctx)
						b.Cleanup(cancel)
					}
					var frames [16]protocol.Frame
					b.ReportAllocs()
					b.SetBytes(int64(len(message)))
					for b.Loop() {
						for remaining := frameCount; remaining > 0; {
							count, err := connection.ReadFrames(ctx, frames[:remaining])
							if err != nil || count == 0 {
								b.Fatalf("read batch = %d, %v", count, err)
							}
							remaining -= count
							benchmarkFrameSink = frames[count-1]
							clear(frames[:count])
						}
					}
				})
			}
		})
	}
}

func BenchmarkWebSocketConnReadBufferedFrames(b *testing.B) {
	for _, frameCount := range []int{1, 16} {
		b.Run(strconv.Itoa(frameCount), func(b *testing.B) {
			for _, cancelable := range []bool{false, true} {
				name := "Background"
				if cancelable {
					name = "Cancelable"
				}
				b.Run(name, func(b *testing.B) {
					var message []byte
					payload := make([]byte, 1452)
					payload[0] = 4
					for index := range frameCount {
						var err error
						message, err = protocol.AppendDataFrame(message, protocol.Data{
							PacketID:       1_000_000_000 + uint64(index),
							DeadlineMicros: 864_005_000_000,
							Payload:        payload,
						})
						if err != nil {
							b.Fatal(err)
						}
					}
					input := bytes.NewReader(message)
					reader := bufio.NewReaderSize(input, streamReadBufferSize)
					stream := WebSocketConn{messageReader: reader, messageOpen: true}
					ctx := context.Background()
					if cancelable {
						var cancel context.CancelFunc
						ctx, cancel = context.WithCancel(ctx)
						b.Cleanup(cancel)
					}
					var frames [MaximumBatchFrames]protocol.Frame
					b.ReportAllocs()
					b.SetBytes(int64(len(message)))
					for b.Loop() {
						input.Reset(message)
						reader.Reset(input)
						// Include the same buffer fill in both implementations without network scheduling noise.
						if _, err := reader.Peek(len(message)); err != nil {
							b.Fatal(err)
						}
						count, err := stream.ReadFrames(ctx, frames[:])
						if err != nil || count != frameCount {
							b.Fatalf("read batch = %d, %v", count, err)
						}
						benchmarkFrameSink = frames[count-1]
					}
				})
			}
		})
	}
}

func BenchmarkStreamConnReadBufferedFrames(b *testing.B) {
	for _, frameCount := range []int{1, MaximumBatchFrames} {
		b.Run(strconv.Itoa(frameCount), func(b *testing.B) {
			var encoded []byte
			payload := make([]byte, 1452)
			payload[0] = 4
			for index := range frameCount {
				var err error
				encoded, err = protocol.AppendDataFrame(encoded, protocol.Data{
					PacketID:       1_000_000_000 + uint64(index),
					DeadlineMicros: 86_405_000_000,
					Payload:        payload,
				})
				if err != nil {
					b.Fatal(err)
				}
			}
			input := &fragmentedReadConn{input: bytes.NewReader(encoded), limit: len(encoded)}
			stream := NewStreamConn(input)
			var frames [MaximumBatchFrames]protocol.Frame
			b.SetBytes(int64(frameCount * len(payload)))
			b.ReportAllocs()
			for b.Loop() {
				input.input.Reset(encoded)
				stream.reader.Reset(input)
				if _, err := stream.reader.Peek(len(encoded)); err != nil {
					b.Fatal(err)
				}
				count, err := stream.ReadFrames(context.Background(), frames[:])
				if err != nil || count != frameCount {
					b.Fatalf("read batch = %d, %v", count, err)
				}
				benchmarkFrameSink = frames[count-1]
			}
		})
	}
}

func BenchmarkStreamConnReadFragmentedFrame(b *testing.B) {
	for _, tt := range []struct {
		name  string
		size  int
		count int
		limit int
	}{
		{name: "Complete", size: 1452, count: 1, limit: streamReadBufferSize},
		{name: "CompleteBatch", size: 1452, count: MaximumBatchFrames, limit: streamReadBufferSize},
		{name: "TwoReads", size: 1452, count: 1, limit: 1024},
		{name: "SmallReads", size: 1452, count: 1, limit: 128},
		{name: "Large", size: 24 * 1024, count: 1, limit: 16 * 1024},
	} {
		b.Run(tt.name, func(b *testing.B) {
			encoded, err := protocol.MarshalFrame(protocol.Frame{
				Type:    protocol.FrameData,
				Payload: make([]byte, tt.size),
			})
			if err != nil {
				b.Fatal(err)
			}
			encoded = bytes.Repeat(encoded, tt.count)
			input := &fragmentedReadConn{input: bytes.NewReader(encoded), limit: tt.limit}
			stream := NewStreamConn(input)
			var frames [MaximumBatchFrames]protocol.Frame
			b.SetBytes(int64(tt.count * tt.size))
			b.ReportAllocs()
			for b.Loop() {
				input.input.Reset(encoded)
				stream.reader.Reset(input)
				count, err := stream.ReadFrames(context.Background(), frames[:])
				if err != nil || count != tt.count {
					b.Fatalf("read batch = %d, %v", count, err)
				}
				benchmarkFrameSink = frames[count-1]
			}
		})
	}
}

// BenchmarkStreamConnReadContinuous covers partial tails left by earlier batches at each refill.
func BenchmarkStreamConnReadContinuous(b *testing.B) {
	const batch = 1024
	for _, limit := range []int{16 * 1024, streamReadBufferSize} {
		b.Run(strconv.Itoa(limit), func(b *testing.B) {
			encoded, err := protocol.MarshalFrame(protocol.Frame{Type: protocol.FrameData, Payload: make([]byte, 1452)})
			if err != nil {
				b.Fatal(err)
			}
			streamBytes := bytes.Repeat(encoded, batch)
			source := &fragmentedReadConn{input: bytes.NewReader(streamBytes), limit: limit}
			stream := NewStreamConn(source)
			var frames [MaximumBatchFrames]protocol.Frame
			b.SetBytes(int64(len(streamBytes)))
			b.ReportAllocs()
			for b.Loop() {
				source.input.Reset(streamBytes)
				for remaining := batch; remaining > 0; {
					count, err := stream.ReadFrames(context.Background(), frames[:])
					if err != nil || count == 0 || count > remaining {
						b.Fatalf("read batch = %d, %v", count, err)
					}
					remaining -= count
					benchmarkFrameSink = frames[count-1]
				}
			}
			b.ReportMetric(float64(source.reads)/float64(b.N), "reads/op")
		})
	}
}
