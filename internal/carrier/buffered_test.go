package carrier

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aofei/wirehop/internal/protocol"
	"github.com/coder/websocket"
)

func TestWebSocketConnReadFramesBorrowsBufferedPrefix(t *testing.T) {
	for _, tt := range []struct {
		name    string
		size    int
		packets int
	}{
		{name: "OrdinaryBatch", size: 1452, packets: 15},
		{name: "NearBufferLimit", size: 8000, packets: 4},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var encoded []byte
			var want []protocol.Frame
			for index := range tt.packets + 1 {
				size := tt.size
				if index == 0 {
					size = 32
				}
				payload := bytes.Repeat([]byte{byte(index + 1)}, size)
				payload[0] = 4
				data := protocol.Data{PacketID: 1_000_000_000 + uint64(index), DeadlineMicros: 86_405_000_000, Payload: payload}
				frame, err := protocol.MarshalData(data)
				if err != nil {
					t.Fatal(err)
				}
				want = append(want, frame)
				encoded, err = protocol.AppendFrame(encoded, frame)
				if err != nil {
					t.Fatal(err)
				}
			}
			reader := bufio.NewReaderSize(bytes.NewReader(encoded), streamReadBufferSize)
			borrowed, err := reader.Peek(len(encoded))
			if err != nil {
				t.Fatal(err)
			}
			stream := WebSocketConn{messageReader: reader, messageOpen: true}
			var frames [maximumStreamReadBatchFrames]protocol.Frame
			count, err := stream.ReadFrames(context.Background(), frames[:])
			if err != nil || count != len(want) || !reflect.DeepEqual(frames[:count], want) {
				t.Fatalf("read batch = %d frames, %v", count, err)
			}
			// Conn permits borrowing until the next read. Buffered parsing must preserve that prefix without copying.
			for index, offset := 0, 0; index < count; index++ {
				size := protocol.FrameSize(len(frames[index].Payload))
				headerSize := size - len(frames[index].Payload)
				if &frames[index].Payload[0] != &borrowed[offset+headerSize] {
					t.Fatal("buffered frame does not borrow the message read buffer")
				}
				offset += size
			}
		})
	}
}

type fragmentedReadConn struct {
	net.Conn
	input *bytes.Reader
	limit int
	reads int
}

func (c *fragmentedReadConn) Read(buffer []byte) (int, error) {
	c.reads++
	return c.input.Read(buffer[:min(len(buffer), c.limit)])
}

func (*fragmentedReadConn) SetReadDeadline(time.Time) error { return nil }

func TestReadCarrierFrames(t *testing.T) {
	for _, tt := range []struct {
		name  string
		size  int
		limit int
	}{
		{name: "SplitBaseHeader", size: 32, limit: 1},
		{name: "SplitExtension", size: 2048, limit: 2},
		{name: "SplitPayloadWithFollower", size: 1452, limit: 730},
		{name: "ExactBuffer", size: streamReadBufferSize - 3, limit: 8192},
	} {
		t.Run(tt.name, func(t *testing.T) {
			first := protocol.Frame{Type: protocol.FrameData, Payload: bytes.Repeat([]byte{0x96}, tt.size)}
			follower := protocol.Frame{Type: protocol.FramePing, Payload: []byte{1}}
			encoded, err := protocol.MarshalFrame(first)
			if err != nil {
				t.Fatal(err)
			}
			size := len(encoded)
			for range 3 {
				encoded, err = protocol.AppendFrame(encoded, follower)
				if err != nil {
					t.Fatal(err)
				}
			}
			input := &fragmentedReadConn{input: bytes.NewReader(encoded), limit: tt.limit}
			reader := bufio.NewReaderSize(input, streamReadBufferSize)
			buffer, err := reader.Peek(1)
			if err != nil {
				t.Fatal(err)
			}
			// Save the address before refilling. The buffered bytes themselves may change.
			payloadStart := &buffer[:cap(buffer)][size-tt.size]
			var frames [maximumStreamReadBatchFrames]protocol.Frame
			count, err := readCarrierFrames(reader, frames[:])
			if err != nil || count == 0 || !reflect.DeepEqual(frames[0], first) {
				t.Fatalf("fragmented frame = %d frames, %v", count, err)
			}
			if &frames[0].Payload[0] != payloadStart {
				t.Fatal("fragmented frame did not borrow the read buffer")
			}
			reads := (size + tt.limit - 1) / tt.limit
			if input.reads != reads {
				t.Fatalf("underlying reads = %d, want %d", input.reads, reads)
			}
			want := 1 + (reads*tt.limit-size)/protocol.FrameSize(len(follower.Payload))
			if count != want {
				t.Fatalf("batch size = %d, want %d", count, want)
			}
			for _, frame := range frames[1:count] {
				if !reflect.DeepEqual(frame, follower) {
					t.Fatalf("buffered follower = %#v, want %#v", frame, follower)
				}
			}
		})
	}
}

type deadlineReadConn struct {
	*fragmentedReadConn
	deadline time.Time
}

func (c *deadlineReadConn) SetReadDeadline(deadline time.Time) error {
	c.deadline = deadline
	return nil
}

func TestStreamConnReadFramesBufferedDeadline(t *testing.T) {
	encoded, err := protocol.MarshalFrame(protocol.Frame{Type: protocol.FramePing, Payload: []byte{1}})
	if err != nil {
		t.Fatal(err)
	}
	input := &deadlineReadConn{
		fragmentedReadConn: &fragmentedReadConn{input: bytes.NewReader(bytes.Repeat(encoded, 3)), limit: 2 * len(encoded)},
	}
	stream := NewStreamConn(input)
	deadline := time.Now().Add(time.Hour)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	t.Cleanup(cancel)
	if _, err := stream.ReadFrame(ctx); err != nil {
		t.Fatal(err)
	}
	if input.deadline != deadline || input.reads != 1 {
		t.Fatal("initial read did not apply its deadline before filling the buffer")
	}
	if _, err := stream.ReadFrame(context.Background()); err != nil {
		t.Fatal(err)
	}
	if input.deadline != deadline || input.reads != 1 {
		t.Fatal("buffered read changed the socket deadline or refilled the buffer")
	}
	if _, err := stream.ReadFrame(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !input.deadline.IsZero() || input.reads != 2 {
		t.Fatal("blocking read retained the previous call's deadline")
	}
}

func TestStreamConnReadFramesExpiredSocketDeadline(t *testing.T) {
	for _, withDeadline := range []bool{false, true} {
		name := "Background"
		if withDeadline {
			name = "NewDeadline"
		}
		t.Run(name, func(t *testing.T) {
			encoded, err := protocol.MarshalFrame(protocol.Frame{Type: protocol.FramePing, Payload: []byte{1}})
			if err != nil {
				t.Fatal(err)
			}
			wire := bytes.Repeat(encoded, 3)
			left, right := net.Pipe()
			finished := make(chan error, 1)
			go func() {
				_, err := right.Write(wire[:len(wire)-1])
				if err == nil {
					_, err = right.Write(wire[len(wire)-1:])
				}
				finished <- err
			}()
			t.Cleanup(func() {
				left.Close()
				right.Close()
				<-finished
			})
			stream := NewStreamConn(left)
			if _, err := stream.ReadFrame(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := left.SetReadDeadline(time.Now().Add(-time.Hour)); err != nil {
				t.Fatal(err)
			}
			canceled, cancel := context.WithCancel(t.Context())
			cancel()
			expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Hour))
			defer stop()
			for _, ctx := range []context.Context{canceled, expired} {
				if _, err := stream.ReadFrame(ctx); !errors.Is(err, ctx.Err()) {
					t.Fatalf("canceled buffered read = %v, want %v", err, ctx.Err())
				}
			}
			if frame, err := stream.ReadFrame(t.Context()); err != nil || !bytes.Equal(frame.Payload, []byte{1}) {
				t.Fatalf("buffered read with expired socket deadline = %#v, %v", frame, err)
			}
			ctx := t.Context()
			if withDeadline {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, time.Second)
				defer cancel()
			}
			if frame, err := stream.ReadFrame(ctx); err != nil || !bytes.Equal(frame.Payload, []byte{1}) {
				t.Fatalf("refill after expired socket deadline = %#v, %v", frame, err)
			}
		})
	}
}

func TestWebSocketConnBorrowedBatchStopsBeforeRefill(t *testing.T) {
	want := []protocol.Frame{
		{Type: protocol.FrameData, Payload: bytes.Repeat([]byte{0xa5}, 1452)},
		{Type: protocol.FramePing, Payload: bytes.Repeat([]byte{0x5a}, 16)},
		{Type: protocol.FrameData, Payload: bytes.Repeat([]byte{0x96}, 128)},
	}
	var encoded []byte
	for _, frame := range want {
		var err error
		encoded, err = protocol.AppendFrame(encoded, frame)
		if err != nil {
			t.Fatal(err)
		}
	}
	input := &fragmentedReadConn{input: bytes.NewReader(encoded), limit: len(encoded) - 64}
	stream := WebSocketConn{messageReader: bufio.NewReaderSize(input, streamReadBufferSize), messageOpen: true}
	var frames [maximumStreamReadBatchFrames]protocol.Frame
	count, err := stream.ReadFrames(context.Background(), frames[:])
	if err != nil || count != 2 || !reflect.DeepEqual(frames[:count], want[:2]) {
		t.Fatalf("complete prefix = %d frames, %v", count, err)
	}
	if input.reads != 1 {
		t.Fatalf("complete prefix used %d underlying reads, want 1", input.reads)
	}
	count, err = stream.ReadFrames(context.Background(), frames[:])
	if err != nil || count != 1 || !reflect.DeepEqual(frames[0], want[2]) {
		t.Fatalf("fragmented tail = %d frames, %v", count, err)
	}
}

func FuzzCarrierReadFrames(f *testing.F) {
	for _, encoded := range [][]byte{
		{}, {byte(protocol.FrameData)}, {0}, {0, 0},
		{byte(protocol.FramePing)}, {0x81, 0},
		{byte(protocol.FramePing), 0x81, 0x80},
		{0x05, 0x80, 0}, {0x03, 0x80}, {0x23, 0x81, 0x20}, {0x48, 0x02},
	} {
		for _, maximumRead := range []uint16{0, 65_535} {
			for _, batchSize := range []uint8{0, 15} {
				f.Add(encoded, maximumRead, batchSize)
			}
		}
	}
	for _, size := range []int{0, 32, 1452, 2047, 2048, streamReadBufferSize, 40_000, protocol.MaxFrameContentSize} {
		encoded, err := protocol.MarshalFrame(protocol.Frame{
			Type: protocol.FrameData, Payload: bytes.Repeat([]byte{0xa5}, size),
		})
		if err != nil {
			f.Fatal(err)
		}
		for index := range 17 {
			encoded, err = protocol.AppendFrame(encoded, protocol.Frame{
				Type: protocol.FramePing, Payload: bytes.Repeat([]byte{byte(index + 1)}, 16),
			})
			if err != nil {
				f.Fatal(err)
			}
		}
		for _, maximumRead := range []uint16{0, 16_383, 32_767, 65_535} {
			for _, batchSize := range []uint8{0, 15} {
				f.Add(encoded, maximumRead, batchSize)
			}
		}
	}
	f.Fuzz(func(t *testing.T, encoded []byte, maximumRead uint16, batchSize uint8) {
		if len(encoded) > 2*protocol.MaxEncodedFrameSize {
			t.Skip()
		}
		for _, stream := range []frameBatchReader{
			NewStreamConn(&fragmentedReadConn{input: bytes.NewReader(encoded), limit: 1 + int(maximumRead)}),
			// Decode an open WebSocket message. Real message boundaries have separate carrier tests.
			&WebSocketConn{
				messageReader: bufio.NewReaderSize(&fragmentedReadConn{
					input: bytes.NewReader(encoded), limit: 1 + int(maximumRead),
				}, streamReadBufferSize),
				messageOpen: true,
			},
		} {
			reference := bytes.NewReader(encoded)
			var frames [maximumStreamReadBatchFrames]protocol.Frame
			for {
				count, err := stream.ReadFrames(context.Background(), frames[:1+int(batchSize)%len(frames)])
				if count == 0 && err == nil {
					t.Fatalf("%T returned without a frame or an error", stream)
				}
				for _, frame := range frames[:count] {
					want, expectedErr := protocol.ReadFrame(reference)
					if expectedErr != nil || frame.Type != want.Type || !bytes.Equal(frame.Payload, want.Payload) {
						t.Fatalf("%T differs from the scalar reference: %v", stream, expectedErr)
					}
				}
				if err != nil {
					_, expectedErr := protocol.ReadFrame(reference)
					if !errors.Is(err, expectedErr) {
						t.Fatalf("%T error %v differs from reference error %v", stream, err, expectedErr)
					}
					break
				}
			}
		}
	})
}

func TestStreamConnBorrowedBatchStopsBeforeRefill(t *testing.T) {
	left, right := net.Pipe()
	stream := NewStreamConn(right)
	t.Cleanup(func() {
		left.Close()
		stream.Close()
	})
	want := []protocol.Frame{
		{Type: protocol.FrameData, Payload: bytes.Repeat([]byte{0xa5}, 1452)},
		{Type: protocol.FramePing, Payload: bytes.Repeat([]byte{0x5a}, 16)},
		{Type: protocol.FrameData, Payload: bytes.Repeat([]byte{0x96}, 128)},
	}
	var encoded []byte
	for _, frame := range want {
		var err error
		encoded, err = protocol.AppendFrame(encoded, frame)
		if err != nil {
			t.Fatal(err)
		}
	}
	cut := len(encoded) - 64
	resume := make(chan struct{})
	t.Cleanup(func() { close(resume) })
	result := make(chan error, 1)
	go func() {
		if _, err := left.Write(encoded[:cut]); err != nil {
			result <- err
			return
		}
		<-resume
		_, err := left.Write(encoded[cut:])
		result <- err
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var frames [16]protocol.Frame
	count, err := stream.ReadFrames(ctx, frames[:])
	if err != nil || count != 2 || !reflect.DeepEqual(frames[:count], want[:2]) {
		t.Fatalf("complete prefix = %d frames, %v", count, err)
	}
	resume <- struct{}{}
	count, err = stream.ReadFrames(ctx, frames[:])
	if err != nil || count != 1 || !reflect.DeepEqual(frames[0], want[2]) {
		t.Fatalf("fragmented tail = %d frames, %v", count, err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestStreamConnTLSRecordPrefix(t *testing.T) {
	fixture := httptest.NewTLSServer(http.NotFoundHandler())
	fixture.Close()
	for _, tt := range []struct {
		name    string
		version uint16
	}{
		{name: "TLS12", version: tls.VersionTLS12},
		{name: "TLS13", version: tls.VersionTLS13},
	} {
		t.Run(tt.name, func(t *testing.T) {
			left, right := net.Pipe()
			serverConfig := fixture.TLS.Clone()
			serverConfig.MinVersion, serverConfig.MaxVersion = tt.version, tt.version
			clientConfig := fixture.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
			clientConfig.MinVersion, clientConfig.MaxVersion = tt.version, tt.version
			clientConfig.ServerName = "example.com"
			server := tls.Server(left, serverConfig)
			client := tls.Client(right, clientConfig)
			stream := NewStreamConn(client)
			want := []protocol.Frame{
				{Type: protocol.FrameData, Payload: bytes.Repeat([]byte{0xa5}, 32)},
				{Type: protocol.FrameData, Payload: bytes.Repeat([]byte{0x5a}, 1452)},
			}
			first, err := protocol.MarshalFrame(want[0])
			if err != nil {
				t.Fatal(err)
			}
			tail, err := protocol.MarshalFrame(want[1])
			if err != nil {
				t.Fatal(err)
			}
			prefix := append(first, tail[:len(tail)/2]...)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			resume := make(chan struct{})
			finished := make(chan error, 1)
			t.Cleanup(func() {
				close(resume)
				left.Close()
				right.Close()
				<-finished
			})
			go func() {
				defer close(finished)
				err := server.HandshakeContext(ctx)
				if err == nil {
					_, err = server.Write(prefix)
				}
				if err == nil {
					<-resume
					_, err = server.Write(tail[len(tail)/2:])
				}
				finished <- err
			}()
			if err := client.HandshakeContext(ctx); err != nil {
				t.Fatal(err)
			}
			var frames [maximumStreamReadBatchFrames]protocol.Frame
			count, err := stream.ReadFrames(ctx, frames[:])
			if err != nil || count != 1 || !reflect.DeepEqual(frames[0], want[0]) {
				t.Fatalf("complete TLS prefix = %d frames, %v", count, err)
			}
			resume <- struct{}{}
			count, err = stream.ReadFrames(ctx, frames[:])
			if err != nil || count != 1 || !reflect.DeepEqual(frames[0], want[1]) {
				t.Fatalf("TLS record continuation = %d frames, %v", count, err)
			}
			if err := <-finished; err != nil {
				t.Fatalf("TLS record writer = %v", err)
			}
		})
	}
}

func TestReadFramesMalformedTail(t *testing.T) {
	want := []protocol.Frame{
		{Type: protocol.FrameData, Payload: bytes.Repeat([]byte{0xa5}, 1452)},
		{Type: protocol.FramePing, Payload: []byte{1}},
	}
	encoded, err := protocol.MarshalFrame(want[0])
	if err != nil {
		t.Fatal(err)
	}
	cut := len(encoded) - 1
	encoded, err = protocol.AppendFrame(encoded, want[1])
	if err != nil {
		t.Fatal(err)
	}
	encoded = append(encoded, 0, 0)
	for _, tt := range []struct {
		name      string
		webSocket bool
		limit     int
		reads     int
	}{
		{name: "Stream", limit: len(encoded), reads: 1},
		{name: "StreamFragmented", limit: cut, reads: 2},
		{name: "WebSocket", webSocket: true, limit: len(encoded), reads: 1},
		{name: "WebSocketFragmented", webSocket: true, limit: cut, reads: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			input := &fragmentedReadConn{input: bytes.NewReader(encoded), limit: tt.limit}
			var stream Conn
			if tt.webSocket {
				stream = &WebSocketConn{
					messageReader: bufio.NewReaderSize(input, streamReadBufferSize),
					messageOpen:   true,
				}
			} else {
				stream = NewStreamConn(input)
			}
			var frames [maximumStreamReadBatchFrames]protocol.Frame
			count, err := ReadFrames(context.Background(), stream, frames[:])
			if !errors.Is(err, protocol.ErrInvalidFrameType) || !reflect.DeepEqual(frames[:count], want) {
				t.Fatalf("malformed tail lost its valid prefix: %d frames, %v", count, err)
			}
			if input.reads != tt.reads {
				t.Fatalf("underlying reads = %d, want %d", input.reads, tt.reads)
			}
		})
	}
}

func TestStreamConnLargeFrameBatch(t *testing.T) {
	for _, tt := range []struct {
		name       string
		size       int
		firstBatch int
	}{
		{name: "BufferBoundary", size: streamReadBufferSize, firstBatch: 1},
		{name: "BeyondBuffer", size: 40_000, firstBatch: 3},
		{name: "MaximumContent", size: protocol.MaxFrameContentSize, firstBatch: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			left, right := net.Pipe()
			stream := NewStreamConn(right)
			t.Cleanup(func() {
				left.Close()
				stream.Close()
			})
			want := []protocol.Frame{
				{Type: protocol.FrameData, Payload: bytes.Repeat([]byte{0xa5}, tt.size)},
				{Type: protocol.FramePing, Payload: bytes.Repeat([]byte{0x5a}, 16)},
				{Type: protocol.FrameData, Payload: bytes.Repeat([]byte{0x96}, 128)},
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- NewStreamConn(left).WriteFrames(ctx, want) }()
			var frames [16]protocol.Frame
			for offset := 0; offset < len(want); {
				count, err := stream.ReadFrames(ctx, frames[:])
				if err != nil || count == 0 || offset+count > len(want) || !reflect.DeepEqual(frames[:count], want[offset:offset+count]) {
					t.Fatalf("large-frame batch at %d: %d frames, %v", offset, count, err)
				}
				if offset == 0 && count != tt.firstBatch {
					t.Fatalf("first batch contains %d frames, want %d", count, tt.firstBatch)
				}
				offset += count
			}
			if err := <-result; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestWebSocketConnLargeFrameBatch(t *testing.T) {
	for _, tt := range []struct {
		name string
		size int
	}{
		{name: "BufferBoundary", size: streamReadBufferSize},
		{name: "BeyondBuffer", size: 40_000},
		{name: "MaximumContent", size: protocol.MaxFrameContentSize},
	} {
		t.Run(tt.name, func(t *testing.T) {
			want := []protocol.Frame{{Type: protocol.FrameData, Payload: bytes.Repeat([]byte{0xa5}, tt.size)}}
			for index := range 17 {
				want = append(want, protocol.Frame{Type: protocol.FramePing, Payload: bytes.Repeat([]byte{byte(index + 1)}, 16)})
			}
			var message []byte
			for _, frame := range want {
				var err error
				message, err = protocol.AppendFrame(message, frame)
				if err != nil {
					t.Fatal(err)
				}
			}
			last := protocol.Frame{Type: protocol.FramePong, Payload: bytes.Repeat([]byte{0x5a}, 24)}
			nextMessage, err := protocol.MarshalFrame(last)
			if err != nil {
				t.Fatal(err)
			}
			want = append(want, last)
			written := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				connection, err := AcceptWebSocket(w, r, nil)
				if err != nil {
					written <- err
					return
				}
				defer connection.Close()
				err = connection.conn.Write(r.Context(), websocket.MessageBinary, message)
				if err == nil {
					err = connection.conn.Write(r.Context(), websocket.MessageBinary, nextMessage)
				}
				written <- err
				connection.conn.Read(r.Context())
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer connection.Close()
			var frames [maximumStreamReadBatchFrames]protocol.Frame
			capacities := [...]int{16, 2, 1, 15}
			for offset, call := 0, 0; offset < len(want); call++ {
				readContext, stop := context.WithCancel(ctx)
				count, err := connection.ReadFrames(readContext, frames[:capacities[call%len(capacities)]])
				stop()
				if err != nil || count == 0 || offset+count > len(want) || !reflect.DeepEqual(frames[:count], want[offset:offset+count]) {
					t.Fatalf("WebSocket batch at %d = %d frames, %v", offset, count, err)
				}
				clear(frames[:count])
				offset += count
			}
			if err := <-written; err != nil {
				t.Fatal(err)
			}
		})
	}
}
