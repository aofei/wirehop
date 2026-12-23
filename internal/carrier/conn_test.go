package carrier

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aofei/wirehop/internal/protocol"
	"github.com/coder/websocket"
)

func TestDataRecordSize(t *testing.T) {
	left, right := net.Pipe()
	t.Cleanup(func() {
		left.Close()
		right.Close()
	})
	for _, tt := range []struct {
		name       string
		connection Conn
		want       int
	}{
		{name: "TCP", connection: NewStreamConn(left)},
		{name: "TLS", connection: NewStreamConn(tls.Client(left, &tls.Config{})), want: 16 * 1024},
		{name: "WebSocket", connection: &WebSocketConn{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := DataRecordSize(tt.connection); got != tt.want {
				t.Fatalf("DataRecordSize() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestStreamConn(t *testing.T) {
	leftStream, rightStream := net.Pipe()
	left := NewStreamConn(leftStream)
	right := NewStreamConn(rightStream)
	t.Cleanup(func() {
		left.Close()
		right.Close()
	})

	want := []protocol.Frame{
		{Type: protocol.FramePing, Payload: []byte{1}},
		{Type: protocol.FrameLaneProgress, Payload: []byte{2, 3, 4, 5, 6}},
	}
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- left.WriteFrames(context.Background(), want)
	}()
	for _, expected := range want {
		got, err := right.ReadFrame(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, expected) {
			t.Fatalf("ReadFrame() = %#v, want %#v", got, expected)
		}
	}
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	data := protocol.Data{
		PacketID:       1,
		DeadlineMicros: 1000,
		Payload:        append([]byte{4, 0, 0, 0, 9}, make([]byte, 27)...),
	}
	go func() { writeDone <- left.WriteDataBatch(context.Background(), []protocol.Data{data}) }()
	frame, err := right.ReadFrame(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got, err := protocol.ConsumeData(frame)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, data) {
		t.Fatalf("WriteData() payload = %#v, want %#v", got, data)
	}
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
}

func TestStreamConnFrameBatch(t *testing.T) {
	leftStream, rightStream := net.Pipe()
	left := NewStreamConn(leftStream)
	right := NewStreamConn(rightStream)
	t.Cleanup(func() {
		left.Close()
		right.Close()
	})
	assertRejectedFrameBatch(t, left)
	want := []protocol.Frame{
		{Type: protocol.FramePing, Payload: []byte{1}},
		{Type: protocol.FrameLaneProgress, Payload: []byte{2, 3, 4, 5, 6}},
		{Type: protocol.FramePong, Payload: []byte{4, 5, 6}},
	}
	writeDone := make(chan error, 1)
	go func() { writeDone <- left.WriteFrames(context.Background(), want) }()
	var got [MaximumBatchFrames]protocol.Frame
	count, err := right.ReadFrames(context.Background(), got[:])
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got[:count], want) {
		t.Fatalf("ReadFrames() = %#v, want %#v", got[:count], want)
	}
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
}

// The peer's first read must still start with the valid batch that follows this rejection.
func assertRejectedFrameBatch(t *testing.T, conn Conn) {
	t.Helper()
	frames := []protocol.Frame{{Type: protocol.FramePing, Payload: []byte{1}}, {}}
	if err := WriteFramesWithin(t.Context(), conn, frames, time.Second); !errors.Is(err, protocol.ErrInvalidFrameType) {
		t.Fatalf("WriteFramesWithin() error = %v, want %v", err, protocol.ErrInvalidFrameType)
	}
}

func TestEncodeFrameBatch(t *testing.T) {
	for _, tt := range []struct {
		name   string
		size   int
		retain bool
	}{
		{name: "InvalidSuffix", size: 32, retain: true},
		{name: "InvalidSuffixAfterLargeFrame", size: maximumRetainedBufferCapacity + 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var buffer []byte
			first := protocol.Frame{Type: protocol.FrameData, Payload: make([]byte, tt.size)}
			encoded, err := encodeFrameBatch(&buffer, []protocol.Frame{first, {}})
			if !errors.Is(err, protocol.ErrInvalidFrameType) {
				t.Fatalf("encodeFrameBatch() error = %v, want %v", err, protocol.ErrInvalidFrameType)
			}
			if encoded != nil {
				t.Fatal("rejected batch exposed a partial encoding")
			}
			if tt.retain {
				if len(buffer) != 0 || cap(buffer) < protocol.FrameSize(tt.size) {
					t.Fatalf("buffer cannot reuse the prefix storage: length = %d, capacity = %d", len(buffer), cap(buffer))
				}
			} else if buffer != nil {
				t.Fatalf("rejected batch retained an oversized buffer of capacity %d", cap(buffer))
			}
		})
	}
}

func TestEncodeDataBatch(t *testing.T) {
	probe := protocol.Data{Payload: make([]byte, protocol.CapacityProbePaddingSize)}
	opaque := protocol.Data{Payload: bytes.Clone(probe.Payload)}
	opaque.Payload[len(opaque.Payload)-1] = 1
	packet := protocol.Data{
		PacketID:       1,
		DeadlineMicros: 1000,
		Payload:        append([]byte{4}, make([]byte, 31)...),
	}
	jumbo := packet
	jumbo.Payload = make([]byte, 8952)
	jumbo.Payload[0] = 4
	t.Run("PacketIDGrowth", func(t *testing.T) {
		var buffer []byte
		batch := []protocol.Data{jumbo, jumbo, jumbo}
		for _, firstID := range []uint64{1, 256} {
			for index := range batch {
				batch[index].PacketID = firstID + uint64(index)
			}
			encoded, err := encodeDataBatch(&buffer, batch)
			if err != nil {
				t.Fatal(err)
			}
			if cap(buffer) < len(encoded) || cap(buffer) > maximumRetainedBufferCapacity {
				t.Fatalf("retained capacity = %d for %d encoded bytes", cap(buffer), len(encoded))
			}
		}
	})

	for _, tt := range []struct {
		name   string
		batch  []protocol.Data
		shared bool
	}{
		{name: "Single", batch: []protocol.Data{probe}},
		{name: "Shared", batch: []protocol.Data{probe, probe}, shared: true},
		{name: "FullBatch", batch: slices.Repeat([]protocol.Data{probe}, MaximumBatchFrames), shared: true},
		{name: "OversizedBatch", batch: slices.Repeat([]protocol.Data{probe}, MaximumBatchFrames+1)},
		{name: "OpaqueFirst", batch: []protocol.Data{opaque, probe}},
		{name: "OpaqueLast", batch: []protocol.Data{probe, opaque}},
		{name: "Mixed", batch: []protocol.Data{probe, packet, probe}},
		{name: "MixedSizes", batch: []protocol.Data{jumbo, packet, probe}},
		{name: "JumboBatch", batch: slices.Repeat([]protocol.Data{jumbo}, 8)},
		{name: "JumboAfterKeepalive", batch: append([]protocol.Data{packet}, slices.Repeat([]protocol.Data{jumbo}, 7)...)},
		{name: "InvalidSuffix", batch: []protocol.Data{packet, {PacketID: 2, Payload: packet.Payload}}},
		{name: "InvalidJumboSuffix", batch: []protocol.Data{packet, jumbo, {PacketID: 2, Payload: jumbo.Payload}}},
		{name: "InvalidProbe", batch: []protocol.Data{probe, {DeadlineMicros: 1, Payload: probe.Payload}}},
		{name: "MissingDeadline", batch: []protocol.Data{probe, {PacketID: 1, Payload: probe.Payload}}},
		{name: "ShortProbe", batch: []protocol.Data{probe, {Payload: probe.Payload[1:]}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var want []byte
			var wantErr error
			for _, packet := range tt.batch {
				want, wantErr = protocol.AppendDataFrame(want, packet)
				if wantErr != nil {
					break
				}
			}
			private := make([]byte, 0, protocol.CapacityProbeFrameSize)
			buffer := private
			got, err := encodeDataBatch(&buffer, tt.batch)
			if !errors.Is(err, wantErr) || err == nil && !bytes.Equal(got, want) {
				t.Fatalf("batch differs from individual frames, error = %v, want %v", err, wantErr)
			}
			if err != nil {
				if got != nil || cap(buffer) != cap(private) || &buffer[:1][0] != &private[:1][0] {
					t.Fatal("rejected batch exposed a prefix or replaced the private write buffer")
				}
				return
			}
			if (&got[0] == &encodedProbes()[0]) != tt.shared {
				t.Fatal("unexpected use of shared probe storage")
			}
			if tt.shared || len(got) > maximumRetainedBufferCapacity {
				if cap(buffer) != cap(private) || &buffer[:1][0] != &private[:1][0] {
					t.Fatal("shared or oversized batch replaced the connection's private write buffer")
				}
			}
		})
	}
}

func TestStreamConnDeadline(t *testing.T) {
	leftStream, rightStream := net.Pipe()
	left := NewStreamConn(leftStream)
	t.Cleanup(func() {
		left.Close()
		rightStream.Close()
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	_, err := left.ReadFrame(ctx)
	assertNetworkTimeout(t, err)
}

func TestStreamConnClosedContext(t *testing.T) {
	leftStream, rightStream := net.Pipe()
	left := NewStreamConn(leftStream)
	t.Cleanup(func() {
		left.Close()
		rightStream.Close()
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := left.ReadFrame(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReadFrame() error = %v", err)
	}
	if err := left.WriteFrames(ctx, []protocol.Frame{{Type: protocol.FramePing}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("WriteFrames() error = %v", err)
	}
}

func TestWriteFramesWithin(t *testing.T) {
	leftStream, rightStream := net.Pipe()
	stream := NewStreamConn(leftStream)
	t.Cleanup(func() {
		stream.Close()
		rightStream.Close()
	})
	err := WriteFramesWithin(context.Background(), stream, []protocol.Frame{{Type: protocol.FramePing}},
		time.Millisecond)
	assertNetworkTimeout(t, err)
}

func TestWriteDataBatchWithin(t *testing.T) {
	leftStream, rightStream := net.Pipe()
	stream := NewStreamConn(leftStream)
	t.Cleanup(func() {
		stream.Close()
		rightStream.Close()
	})
	err := WriteDataBatchWithin(context.Background(), stream, []protocol.Data{{
		PacketID:       1,
		DeadlineMicros: 1,
		Payload:        append([]byte{4}, make([]byte, 31)...),
	}}, time.Millisecond)
	assertNetworkTimeout(t, err)
}

func assertNetworkTimeout(t *testing.T, err error) {
	t.Helper()
	networkError, ok := errors.AsType[net.Error](err)
	if !ok || !networkError.Timeout() {
		t.Fatalf("error = %v, want network timeout", err)
	}
}

func TestStreamConnAbort(t *testing.T) {
	for _, tt := range []struct {
		name string
		wrap func(net.Conn) net.Conn
	}{
		{name: "TCP", wrap: func(connection net.Conn) net.Conn { return connection }},
		{
			name: "TLS",
			wrap: func(connection net.Conn) net.Conn {
				return tls.Client(connection, &tls.Config{InsecureSkipVerify: true})
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			accepted := make(chan net.Conn, 1)
			go func() {
				connection, err := listener.Accept()
				if err == nil {
					accepted <- connection
				}
			}()
			connection, err := net.Dial("tcp", listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			peer := <-accepted
			defer peer.Close()
			if err := NewStreamConn(tt.wrap(connection)).Abort(); err != nil {
				t.Fatal(err)
			}
		})
	}

	t.Run("TLSFullSendBuffer", func(t *testing.T) {
		testTLSCloseWithFullSendBuffer(t, nil, nil)
	})
}

func TestWebSocketConnAbort(t *testing.T) {
	t.Run("WS", func(t *testing.T) {
		serverResult := make(chan error, 1)
		accepted := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			connection, err := AcceptWebSocket(writer, request, nil)
			if err != nil {
				serverResult <- err
				return
			}
			defer connection.Close()
			close(accepted)
			_, _, err = connection.conn.Read(request.Context())
			serverResult <- err
		}))
		defer server.Close()

		rawConnections := make(chan net.Conn, 1)
		transport := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			connection, err := (&net.Dialer{}).DialContext(ctx, network, address)
			if err == nil {
				rawConnections <- connection
			}
			return connection, err
		}}
		defer transport.CloseIdleConnections()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), &websocket.DialOptions{
			HTTPClient: &http.Client{Transport: transport},
		})
		if err != nil {
			t.Fatal(err)
		}
		connection.SetNetworkConnection(<-rawConnections)
		<-accepted
		if err := connection.Abort(); err != nil {
			t.Fatal(err)
		}
		if err := connection.Abort(); err != nil {
			t.Fatalf("second Abort() error = %v", err)
		}
		if err := connection.Close(); err != nil {
			t.Fatalf("Close() after Abort() error = %v", err)
		}
		select {
		case err := <-serverResult:
			if err == nil {
				t.Fatal("peer read succeeded after abortive close")
			}
		case <-time.After(time.Second):
			t.Fatal("peer read remained blocked after abortive close")
		}
	})

	t.Run("WSSFullSendBuffer", func(t *testing.T) {
		testTLSCloseWithFullSendBuffer(t, (*WebSocketConn).Abort, nil)
	})
}

func TestWebSocketConnBoundedWritesPreserveControlFrames(t *testing.T) {
	for _, tt := range []struct {
		name   string
		secure bool
		data   bool
	}{
		{name: "Frames"},
		{name: "Data", data: true},
		{name: "SecureFrames", secure: true},
		{name: "SecureData", secure: true, data: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			const timeout = 100 * time.Millisecond
			written := make(chan error, 1)
			done := make(chan struct{})
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				defer close(done)
				connection, err := AcceptWebSocket(writer, request, nil)
				if err != nil {
					written <- err
					return
				}
				defer connection.Close()
				if tt.data {
					err = WriteDataBatchWithin(ctx, connection, []protocol.Data{{
						PacketID:       1,
						DeadlineMicros: 1,
						Payload:        append([]byte{4}, make([]byte, 31)...),
					}}, timeout)
				} else {
					err = WriteFramesWithin(ctx, connection, []protocol.Frame{{Type: protocol.FramePing}}, timeout)
				}
				written <- err
				connection.ReadFrame(ctx)
			}))
			if tt.secure {
				server.StartTLS()
			} else {
				server.Start()
			}
			defer server.Close()
			connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), &websocket.DialOptions{
				HTTPClient: server.Client(),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				connection.Close()
				<-done
			}()
			if _, _, err := connection.conn.Read(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-written; err != nil {
				t.Fatal(err)
			}
			connection.conn.CloseRead(ctx)
			time.Sleep(timeout)
			if err := connection.conn.Ping(ctx); err != nil {
				t.Fatalf("Ping() after the completed write deadline expired: %v", err)
			}
		})
	}
}

func TestWebSocketConnReadLimit(t *testing.T) {
	t.Run("MaximumMessage", func(t *testing.T) {
		ping := protocol.Frame{Type: protocol.FramePing, Payload: []byte{1}}
		result := make(chan error, 1)
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			connection, err := AcceptWebSocket(writer, request, nil)
			if err != nil {
				result <- err
				return
			}
			defer connection.Close()
			var frames [2]protocol.Frame
			count := 0
			for count < len(frames) && err == nil {
				var read int
				read, err = connection.ReadFrames(request.Context(), frames[:len(frames)-count])
				for index, frame := range frames[:read] {
					data, parseErr := protocol.ConsumeData(frame)
					if parseErr != nil || data.PacketID != math.MaxUint64-uint64(count+index) ||
						data.DeadlineMicros != math.MaxUint64-math.MaxUint64%protocol.DeadlineResolutionMicros || len(data.Payload) != protocol.MaxPacketSize ||
						bytes.Count(data.Payload, []byte{byte(count + index + 1)}) != protocol.MaxPacketSize {
						err = errors.New("maximum message changed data fields")
						break
					}
				}
				count += read
			}
			if err == nil && count != len(frames) {
				err = errors.New("maximum message lost a frame")
			}
			if err == nil {
				var next protocol.Frame
				next, err = connection.ReadFrame(request.Context())
				if err == nil && !reflect.DeepEqual(next, ping) {
					err = errors.New("unexpected frame after maximum message")
				}
			}
			result <- err
		}))
		defer server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		var data [2]protocol.Data
		for index := range data {
			data[index] = protocol.Data{
				PacketID:       math.MaxUint64 - uint64(index),
				DeadlineMicros: math.MaxUint64 - math.MaxUint64%protocol.DeadlineResolutionMicros,
				Payload:        bytes.Repeat([]byte{byte(index + 1)}, protocol.MaxPacketSize),
			}
		}
		if WebSocketReadLimit != 131_108 {
			t.Fatalf("message limit = %d, want 131108", WebSocketReadLimit)
		}
		if err := connection.WriteDataBatch(ctx, data[:]); err != nil {
			t.Fatal(err)
		}
		if err := connection.WriteFrames(ctx, []protocol.Frame{ping}); err != nil {
			t.Fatal(err)
		}
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	})

	t.Run("LargeFrame", func(t *testing.T) {
		result := make(chan error, 1)
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			connection, err := AcceptWebSocket(writer, request, nil)
			if err != nil {
				result <- err
				return
			}
			defer connection.Close()
			frame, err := connection.ReadFrame(request.Context())
			if err == nil {
				var data protocol.Data
				data, err = protocol.ConsumeData(frame)
				if err == nil && len(data.Payload) != protocol.MaxPacketSize {
					err = errors.New("large data payload was truncated")
				}
			}
			result <- err
		}))
		defer server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		if err := connection.WriteDataBatch(ctx, []protocol.Data{{
			PacketID:       1,
			DeadlineMicros: 100,
			Payload:        make([]byte, protocol.MaxPacketSize),
		}}); err != nil {
			t.Fatal(err)
		}
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	})

	t.Run("OversizedMessage", func(t *testing.T) {
		encoded, err := protocol.MarshalFrame(protocol.Frame{Type: protocol.FramePing, Payload: []byte{1}})
		if err != nil {
			t.Fatal(err)
		}
		allowed := WebSocketReadLimit / len(encoded)
		message := bytes.Repeat(encoded, allowed+1)
		if len(message) != WebSocketReadLimit+1 {
			t.Fatal("the last frame must cross the message limit by one byte")
		}
		result := make(chan error, 1)
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			connection, err := AcceptWebSocket(writer, request, nil)
			if err != nil {
				result <- err
				return
			}
			defer connection.Close()
			var frames [MaximumBatchFrames]protocol.Frame
			received := 0
			for err == nil {
				var count int
				count, err = connection.ReadFrames(request.Context(), frames[:])
				received += count
			}
			if received != allowed {
				t.Errorf("received %d frames before the message limit error, want %d", received, allowed)
			}
			result <- err
		}))
		defer server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		if err := connection.conn.Write(ctx, websocket.MessageBinary, message); err != nil {
			t.Fatal(err)
		}
		if err := <-result; !errors.Is(err, ErrInvalidWebSocketMessage) {
			t.Fatalf("oversized WebSocket message error = %v, want %v", err, ErrInvalidWebSocketMessage)
		}
	})

	t.Run("OversizedWrite", func(t *testing.T) {
		release := make(chan struct{})
		accepted := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			connection, err := AcceptWebSocket(writer, request, nil)
			if err != nil {
				return
			}
			defer connection.Close()
			close(accepted)
			<-release
		}))
		defer server.Close()
		defer close(release)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		<-accepted
		packets := make([]protocol.Data, 3)
		for index := range packets {
			packets[index] = protocol.Data{
				PacketID:       uint64(index + 1),
				DeadlineMicros: 100,
				Payload:        make([]byte, protocol.MaxPacketSize),
			}
		}
		if err := connection.WriteDataBatch(ctx, packets); !errors.Is(err, ErrWebSocketMessageTooLarge) {
			t.Fatalf("WriteDataBatch() error = %v, want %v", err, ErrWebSocketMessageTooLarge)
		}
	})
}

// webSocketCreationHello provides a signed hello large enough to use an extended WebSocket payload length.
func webSocketCreationHello(t *testing.T) (protocol.ServerHello, []byte) {
	t.Helper()
	hello := protocol.ServerHello{
		Result:            protocol.ServerSessionCreated,
		ServerUnixSeconds: 123,
		RequestNonce:      protocol.Nonce{1},
		ReceiveMicros:     4,
		SendMicros:        5,
		SessionID:         protocol.SessionID{2},
		PathGroupID:       1,
		SessionSecret:     protocol.SessionSecret{3},
	}
	if err := protocol.SignServerHello(&hello, []byte("test-token")); err != nil {
		t.Fatal(err)
	}
	encoded, err := protocol.MarshalServerHello(hello)
	if err != nil {
		t.Fatal(err)
	}
	return hello, encoded
}

func TestWebSocketConnReadServerHello(t *testing.T) {
	hello, encoded := webSocketCreationHello(t)
	rejection := protocol.ServerHello{
		Result:            protocol.ServerRejected,
		ServerUnixSeconds: hello.ServerUnixSeconds,
		RequestNonce:      hello.RequestNonce,
		Rejection: protocol.ErrorInfo{
			Code:        protocol.ErrorSessionLimit,
			Disposition: protocol.RetrySession,
		},
	}
	if err := protocol.SignServerHello(&rejection, []byte("test-token")); err != nil {
		t.Fatal(err)
	}
	rejected, err := protocol.MarshalServerHello(rejection)
	if err != nil {
		t.Fatal(err)
	}
	ping := []byte{0x14, 0, 1}
	// Split the hello inside its preface. Only the continuation completes the binary message.
	fragment := append([]byte{0x02, 4}, encoded[:4]...)
	fragmented := append(bytes.Clone(fragment), 0x80, byte(len(encoded)-4))
	fragmented = append(fragmented, encoded[4:]...)
	// The authenticated length does not delimit the WebSocket message. A continuation can still add bytes.
	unfinished := binary.BigEndian.AppendUint16([]byte{0x02, 126}, uint16(len(encoded)))
	unfinished = append(unfinished, encoded...)
	for _, tt := range []struct {
		name    string
		message []byte
		wire    []byte
		write   bool
		text    bool
		wantErr error
	}{
		{name: "DedicatedMessage", write: true},
		{name: "FragmentedMessage", wire: fragmented},
		{name: "MissingContinuation", wire: fragment, wantErr: io.ErrUnexpectedEOF},
		{name: "FinalEmptyContinuation", wire: append(bytes.Clone(unfinished), 0x80, 0)},
		{name: "MissingFinalFragment", wire: unfinished, wantErr: io.ErrUnexpectedEOF},
		{name: "TrailingContinuation", wire: append(bytes.Clone(unfinished), 0x80, 1, 0), wantErr: protocol.ErrInvalidServerHello},
		{name: "Text", text: true, message: []byte("hello"), wantErr: ErrInvalidWebSocketMessage},
		{name: "Empty", wantErr: protocol.ErrInvalidServerHello},
		{name: "FrameBeforeHello", message: ping, wantErr: protocol.ErrInvalidServerHello},
		{name: "Truncated", message: encoded[:len(encoded)-1], wantErr: protocol.ErrInvalidServerHello},
		{name: "TrailingFrame", message: append(bytes.Clone(encoded), ping...), wantErr: protocol.ErrInvalidServerHello},
		{name: "Oversized", message: make([]byte, protocol.MaxServerHelloSize+1), wantErr: protocol.ErrInvalidServerHello},
		{name: "RejectionAfterUpgrade", message: rejected, wantErr: protocol.ErrInvalidServerHello},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			result := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ws, err := AcceptWebSocket(w, r, nil)
				if err != nil {
					result <- err
					return
				}
				defer ws.Close()
				switch {
				case tt.write:
					// Failed writes must leave the first message available for the valid acceptance.
					for _, invalid := range []protocol.ServerHello{rejection, {}} {
						if err := ws.WriteServerHello(ctx, invalid); !errors.Is(err, protocol.ErrInvalidServerHello) {
							t.Errorf("WriteServerHello() accepted invalid result %d: %v", invalid.Result, err)
						}
					}
					err = ws.WriteServerHello(ctx, hello)
				case tt.wire != nil:
					_, err = ws.networkConnection.Write(tt.wire)
				case tt.text:
					err = ws.conn.Write(ctx, websocket.MessageText, tt.message)
				default:
					err = ws.conn.Write(ctx, websocket.MessageBinary, tt.message)
				}
				if err == nil && tt.wantErr == nil {
					err = ws.conn.Write(ctx, websocket.MessageBinary, ping)
				}
				if err == nil && tt.wantErr == nil {
					err = ws.WriteServerHello(ctx, hello)
				}
				result <- err
			}))
			defer server.Close()
			conn, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			helloCtx, stop := context.WithCancel(ctx)
			got, err := conn.ReadServerHello(helloCtx)
			stop()
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ReadServerHello() error = %v, want %v", err, tt.wantErr)
			}
			if err := <-result; err != nil {
				t.Fatal(err)
			}
			if tt.wantErr != nil {
				return
			}
			if got != hello {
				t.Fatal("unexpected server hello")
			}
			frame, err := conn.ReadFrame(ctx)
			if err != nil || frame.Type != protocol.FramePing || !bytes.Equal(frame.Payload, []byte{1}) {
				t.Fatalf("first frame after server hello = %+v, %v", frame, err)
			}
			if _, err := conn.ReadFrame(ctx); !errors.Is(err, protocol.ErrFrameTooLarge) {
				t.Fatalf("duplicate server hello after a frame = %v", err)
			}
		})
	}
}

func TestWebSocketConnMessageBoundaries(t *testing.T) {
	frames := []protocol.Frame{
		{Type: protocol.FramePing, Payload: []byte{0x80, 1}},
		{Type: protocol.FrameLaneProgress, Payload: []byte{1, 1, 3, 1, 0}},
	}
	encoded := make([]byte, 0)
	for _, frame := range frames {
		value, err := protocol.MarshalFrame(frame)
		if err != nil {
			t.Fatal(err)
		}
		encoded = append(encoded, value...)
	}

	t.Run("MultipleFrames", func(t *testing.T) {
		result := make(chan error, 1)
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			connection, err := AcceptWebSocket(writer, request, nil)
			if err != nil {
				result <- err
				return
			}
			defer connection.Close()
			for _, expected := range frames {
				frame, err := connection.ReadFrame(request.Context())
				if err != nil {
					result <- err
					return
				}
				if !reflect.DeepEqual(frame, expected) {
					result <- errors.New("decoded WebSocket frame mismatch")
					return
				}
			}
			result <- nil
		}))
		defer server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		if err := connection.conn.Write(ctx, websocket.MessageBinary, encoded); err != nil {
			t.Fatal(err)
		}
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	})

	t.Run("FrameBatch", func(t *testing.T) {
		result := make(chan error, 1)
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			connection, err := AcceptWebSocket(writer, request, nil)
			if err != nil {
				result <- err
				return
			}
			defer connection.Close()
			var received [4]protocol.Frame
			count, err := connection.ReadFrames(request.Context(), received[:])
			if err == nil && (count != len(frames) || !reflect.DeepEqual(received[:count], frames)) {
				err = errors.New("decoded WebSocket frame batch mismatch")
			}
			result <- err
		}))
		defer server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		if err := connection.conn.Write(ctx, websocket.MessageBinary, encoded); err != nil {
			t.Fatal(err)
		}
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	})

	t.Run("PendingFrameHonorsCancellation", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			connection, err := AcceptWebSocket(writer, request, nil)
			if err != nil {
				return
			}
			defer connection.Close()
			connection.conn.Write(request.Context(), websocket.MessageBinary, encoded)
		}))
		defer server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		if _, err := connection.ReadFrame(ctx); err != nil {
			t.Fatal(err)
		}
		canceled, stop := context.WithCancel(context.Background())
		stop()
		if _, err := connection.ReadFrame(canceled); !errors.Is(err, context.Canceled) {
			t.Fatalf("ReadFrame() error = %v, want %v", err, context.Canceled)
		}
		if frame, err := connection.ReadFrame(ctx); err != nil || !reflect.DeepEqual(frame, frames[1]) {
			t.Fatalf("ReadFrame() after cancellation = %#v, %v, want %#v", frame, err, frames[1])
		}
	})

	// Split the two-byte Ping ID across messages, after its continuation bit.
	split := protocol.FrameSize(len(frames[0].Payload)) - 1
	for _, tt := range []struct {
		name        string
		messageType websocket.MessageType
		messages    [][]byte
		prefix      []protocol.Frame
		want        error
	}{
		{
			name:        "SplitFrame",
			messageType: websocket.MessageBinary,
			messages:    [][]byte{encoded[:split], encoded[split:]},
			want:        protocol.ErrTrailingFrameData,
		},
		{
			name:        "EmptyMessage",
			messageType: websocket.MessageBinary,
			messages:    [][]byte{{}},
			want:        ErrInvalidWebSocketMessage,
		},
		{
			name:        "TextMessage",
			messageType: websocket.MessageText,
			messages:    [][]byte{encoded},
			want:        ErrInvalidWebSocketMessage,
		},
		{
			name:        "TrailingPartialFrame",
			messageType: websocket.MessageBinary,
			messages:    [][]byte{append(append([]byte(nil), encoded...), 0x80)},
			prefix:      frames,
			want:        protocol.ErrTrailingFrameData,
		},
		{
			name:        "NonminimalLength",
			messageType: websocket.MessageBinary,
			messages:    [][]byte{{byte(protocol.FrameClockSync), 0x80, 0}},
			want:        protocol.ErrInvalidInteger,
		},
		{
			name:        "ValidPrefixBeforeNonminimalLength",
			messageType: websocket.MessageBinary,
			messages:    [][]byte{append(append([]byte(nil), encoded...), byte(protocol.FrameClockSync), 0x80, 0)},
			prefix:      frames,
			want:        protocol.ErrInvalidInteger,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			result := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				connection, err := AcceptWebSocket(writer, request, nil)
				if err != nil {
					result <- err
					return
				}
				defer connection.Close()
				for _, expected := range tt.prefix {
					frame, err := connection.ReadFrame(ctx)
					if err != nil || !reflect.DeepEqual(frame, expected) {
						result <- errors.New("valid WebSocket frame prefix was rejected or changed")
						return
					}
				}
				_, err = connection.ReadFrame(ctx)
				result <- err
			}))
			defer server.Close()
			connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer connection.Close()
			for _, message := range tt.messages {
				if err := connection.conn.Write(ctx, tt.messageType, message); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-ctx.Done():
				t.Fatalf("ReadFrame() did not reject the malformed message: %v", ctx.Err())
			case err := <-result:
				if !errors.Is(err, tt.want) {
					t.Fatalf("ReadFrame() error = %v, want %v", err, tt.want)
				}
			}
		})
	}
}

func TestReusableBuffer(t *testing.T) {
	for _, tt := range []struct {
		name     string
		capacity int
		wantNil  bool
	}{
		{name: "Ordinary", capacity: maximumRetainedBufferCapacity},
		{name: "Large", capacity: maximumRetainedBufferCapacity + 1, wantNil: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			buffer := reusableBuffer(make([]byte, tt.capacity))
			if (buffer == nil) != tt.wantNil || (!tt.wantNil && (len(buffer) != 0 || cap(buffer) != tt.capacity)) {
				t.Fatalf("reusableBuffer() length = %d, capacity = %d, nil = %t",
					len(buffer), cap(buffer), buffer == nil)
			}
		})
	}
}

func TestWebSocketConnWriteBoundary(t *testing.T) {
	probes := bytes.Clone(encodedProbes())
	result := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		connection, err := AcceptWebSocket(writer, request, nil)
		if err != nil {
			result <- err
			return
		}
		defer connection.Close()
		messageType, message, err := connection.conn.Read(request.Context())
		if err == nil && messageType != websocket.MessageBinary {
			err = ErrInvalidWebSocketMessage
		}
		if err == nil {
			var frames []protocol.Frame
			frames, err = protocol.ParseFrames(message)
			if err == nil && len(frames) != 2 {
				err = errors.New("WebSocket write did not preserve one two-frame message")
			}
		}
		if err == nil {
			messageType, message, err = connection.conn.Read(request.Context())
			if err == nil && (messageType != websocket.MessageBinary || !bytes.Equal(message, probes)) {
				err = errors.New("WebSocket write changed the probe batch")
			}
		}
		result <- err
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	connection, _, err := DialWebSocket(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	assertRejectedFrameBatch(t, connection)
	if err := connection.WriteFrames(ctx, []protocol.Frame{
		{Type: protocol.FramePing, Payload: []byte{1}},
		{Type: protocol.FrameLaneProgress, Payload: []byte{1, 1, 3, 1, 0}},
	}); err != nil {
		t.Fatal(err)
	}
	probe := protocol.Data{Payload: make([]byte, protocol.CapacityProbePaddingSize)}
	if err := connection.WriteDataBatch(ctx, slices.Repeat([]protocol.Data{probe}, MaximumBatchFrames)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encodedProbes(), probes) {
		t.Fatal("WebSocket client masking modified shared probe storage")
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}
