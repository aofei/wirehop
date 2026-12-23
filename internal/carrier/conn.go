// Package carrier provides a common framed connection contract for WireHop lanes.
package carrier

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/aofei/wirehop/internal/protocol"
	"github.com/coder/websocket"
)

const (
	// WebSocketReadLimit bounds one carrier message to two maximum-sized frames.
	WebSocketReadLimit = 2 * protocol.MaxEncodedFrameSize

	// webSocketCloseTimeout bounds the entire normal closing handshake, including blocked carrier writes.
	webSocketCloseTimeout = 200 * time.Millisecond

	// maximumRetainedBufferCapacity preserves ordinary batches without retaining exceptional carrier high-water marks.
	maximumRetainedBufferCapacity = 32 * 1024

	// streamReadBufferSize captures one ordinary data batch from an ordered byte stream.
	streamReadBufferSize = 32 * 1024

	// MaximumBatchFrames bounds the relay's carrier read and write vectors.
	MaximumBatchFrames = 16

	// maximumTLSRecordPayload is the maximum plaintext payload of one TLS record.
	maximumTLSRecordPayload = 16 * 1024
)

var (
	// ErrInvalidWebSocketMessage indicates a non-binary, empty, or structurally incomplete carrier message.
	ErrInvalidWebSocketMessage = errors.New("invalid WebSocket carrier message")

	// ErrWebSocketMessageTooLarge indicates an outbound carrier batch above the peer's exact read limit.
	ErrWebSocketMessageTooLarge = errors.New("WebSocket carrier message too large")
)

// Conn is one full-duplex framed carrier connection for exactly one lane. Read calls must not overlap. Returned frame
// payloads remain valid until the next read call on the same connection.
type Conn interface {
	ReadFrame(context.Context) (protocol.Frame, error)
	WriteFrames(context.Context, []protocol.Frame) error
	WriteDataBatch(context.Context, []protocol.Data) error
	Close() error
}

// frameBatchReader extends [Conn] with complete ordered frames already available. A nonzero count can accompany an
// error, in which case callers must process the returned prefix before handling the error.
type frameBatchReader interface {
	ReadFrames(context.Context, []protocol.Frame) (int, error)
}

// boundedWriter lets a carrier enforce write timeouts directly on its network connection when possible.
type boundedWriter interface {
	writeFramesWithin(context.Context, []protocol.Frame, time.Duration) error
	writeDataBatchWithin(context.Context, []protocol.Data, time.Duration) error
}

// ReadFrames reads the next frame and any already buffered prefix while preserving scalar fallback behavior.
func ReadFrames(ctx context.Context, connection Conn, frames []protocol.Frame) (int, error) {
	if len(frames) == 0 {
		return 0, nil
	}
	if batch, ok := connection.(frameBatchReader); ok {
		return batch.ReadFrames(ctx, frames)
	}
	frame, err := connection.ReadFrame(ctx)
	if err != nil {
		return 0, err
	}
	frames[0] = frame
	return 1, nil
}

// WriteFramesWithin writes one frame batch with a maximum blocking duration.
func WriteFramesWithin(ctx context.Context, connection Conn, frames []protocol.Frame, timeout time.Duration) error {
	if writer, ok := connection.(boundedWriter); ok {
		return writer.writeFramesWithin(ctx, frames, timeout)
	}
	writeContext, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return connection.WriteFrames(writeContext, frames)
}

// WriteDataBatchWithin writes one data batch with a maximum blocking duration.
func WriteDataBatchWithin(ctx context.Context, connection Conn, data []protocol.Data, timeout time.Duration) error {
	if writer, ok := connection.(boundedWriter); ok {
		return writer.writeDataBatchWithin(ctx, data, timeout)
	}
	writeContext, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return connection.WriteDataBatch(writeContext, data)
}

// StreamConn carries WireHop frames over one ordered byte stream.
type StreamConn struct {
	conn        net.Conn
	reader      *bufio.Reader
	writeBuffer []byte
	writeMu     sync.Mutex
	closeOnce   sync.Once
	closeErr    error
}

// TCPOptionsListener applies WireHop TCP options before returning accepted sockets.
type TCPOptionsListener struct {
	net.Listener
}

// NewTCPOptionsListener wraps a TCP listener for pre-handshake socket configuration.
func NewTCPOptionsListener(listener net.Listener) *TCPOptionsListener {
	return &TCPOptionsListener{Listener: listener}
}

// Accept accepts and configures one TCP connection.
func (l *TCPOptionsListener) Accept() (net.Conn, error) {
	connection, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	tcp, ok := connection.(*net.TCPConn)
	if !ok {
		connection.Close()
		return nil, fmt.Errorf("accepted non-TCP connection %T", connection)
	}
	if err := ConfigureTCP(tcp); err != nil {
		connection.Close()
		return nil, err
	}
	return connection, nil
}

// NewStreamConn wraps one connected TCP or TLS stream.
func NewStreamConn(conn net.Conn) *StreamConn {
	return &StreamConn{conn: conn, reader: bufio.NewReaderSize(conn, streamReadBufferSize)}
}

// DataRecordSize returns the maximum plaintext record size relevant to Data coalescing. Zero leaves the normal frame
// and writer budgets in effect.
func DataRecordSize(connection Conn) int {
	if stream, ok := connection.(*StreamConn); ok {
		if _, secure := stream.conn.(*tls.Conn); secure {
			return maximumTLSRecordPayload
		}
	}
	return 0
}

// WebSocketConn carries a server hello followed by bounded binary messages containing complete WireHop frames.
type WebSocketConn struct {
	conn              *websocket.Conn
	networkConnection net.Conn
	messageReader     *bufio.Reader
	messageOpen       bool
	message           webSocketMessageReader
	writeBuffer       []byte
	writeMu           sync.Mutex
	deadline          *webSocketDeadline
	closeOnce         sync.Once
	closeErr          error
}

// webSocketMessageReader distinguishes a valid message boundary from a truncated underlying TCP connection.
type webSocketMessageReader struct {
	reader    io.Reader
	remaining int
	ended     bool
}

// Read tracks message boundaries and discards failed reads whose bytes may still be WebSocket-masked.
func (r *webSocketMessageReader) Read(buffer []byte) (int, error) {
	count, err := r.reader.Read(buffer)
	if err == io.EOF {
		r.ended = true
	} else if err != nil {
		return 0, err
	}
	// SetReadLimit permits one extra byte to detect the end of a message.
	// Keep that byte out of any frame delivered before the size error.
	if count > r.remaining {
		return r.remaining, websocket.ErrMessageTooBig
	}
	r.remaining -= count
	return count, err
}

// newWebSocketConn wraps a WebSocket whose transport keeps connection EOF distinct from message boundaries.
func newWebSocketConn(connection *websocket.Conn, networkConnection net.Conn, deadline *webSocketDeadline) *WebSocketConn {
	connection.SetReadLimit(WebSocketReadLimit)
	return &WebSocketConn{
		conn:              connection,
		networkConnection: networkConnection,
		messageReader:     bufio.NewReaderSize(nil, streamReadBufferSize),
		deadline:          deadline,
	}
}

// SetNetworkConnection retains the underlying connection for direct deadlines and bounded teardown.
// Call it before starting the lane.
func (c *WebSocketConn) SetNetworkConnection(connection net.Conn) {
	c.networkConnection = connection
}

// ReadServerHello reads a single binary admission message before starting the framed reader.
// A WebSocket rejection belongs to the HTTP response and cannot follow a successful upgrade.
func (c *WebSocketConn) ReadServerHello(ctx context.Context) (protocol.ServerHello, error) {
	messageType, reader, err := c.conn.Reader(ctx)
	if err != nil {
		return protocol.ServerHello{}, webSocketReadError(err)
	}
	if messageType != websocket.MessageBinary {
		return protocol.ServerHello{}, ErrInvalidWebSocketMessage
	}
	// Read one extra byte so an oversized message cannot be mistaken for a complete hello.
	encoded, err := io.ReadAll(io.LimitReader(reader, protocol.MaxServerHelloSize+1))
	if err != nil {
		return protocol.ServerHello{}, webSocketReadError(err)
	}
	hello, err := protocol.ParseServerHello(encoded)
	if err != nil {
		return protocol.ServerHello{}, err
	}
	if hello.Result == protocol.ServerRejected {
		return protocol.ServerHello{}, protocol.ErrInvalidServerHello
	}
	return hello, nil
}

// WriteServerHello writes a successful admission as a dedicated binary message before the lane starts.
func (c *WebSocketConn) WriteServerHello(ctx context.Context, hello protocol.ServerHello) error {
	if hello.Result == protocol.ServerRejected {
		return protocol.ErrInvalidServerHello
	}
	encoded, err := protocol.MarshalServerHello(hello)
	if err != nil {
		return err
	}
	return c.conn.Write(ctx, websocket.MessageBinary, encoded)
}

// ReadFrame returns the next complete frame from the current binary WebSocket message.
func (c *WebSocketConn) ReadFrame(ctx context.Context) (protocol.Frame, error) {
	var frames [1]protocol.Frame
	count, err := c.ReadFrames(ctx, frames[:])
	if count > 0 {
		return frames[0], nil
	}
	return protocol.Frame{}, err
}

// ReadFrames returns one blocking frame plus complete frames already buffered in its binary WebSocket message. Valid
// prefixes can be delivered before a later malformed tail or message-size violation closes the lane.
func (c *WebSocketConn) ReadFrames(ctx context.Context, frames []protocol.Frame) (int, error) {
	if len(frames) == 0 {
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	frames = frames[:min(len(frames), MaximumBatchFrames)]
	if c.messageOpen {
		count, err := protocol.ReadBufferedFrames(c.messageReader, frames)
		if count > 0 || err != nil {
			return count, c.readFrameError(err)
		}
	}
	if ctx.Done() != nil {
		stop := context.AfterFunc(ctx, func() { c.Close() })
		defer stop()
	}
	for {
		if !c.messageOpen {
			if err := c.readMessage(); err != nil {
				if ctx.Err() != nil {
					return 0, ctx.Err()
				}
				return 0, err
			}
		}
		count, err := readCarrierFrames(c.messageReader, frames)
		if err == io.EOF && c.message.ended {
			c.messageOpen = false
			c.messageReader.Reset(nil)
			c.message.reader = nil
			if c.message.remaining == WebSocketReadLimit {
				return 0, ErrInvalidWebSocketMessage
			}
			continue
		}
		if count == 0 && ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return count, c.readFrameError(err)
	}
}

// readMessage starts the next binary message without consuming its complete payload.
func (c *WebSocketConn) readMessage() error {
	// ClockSync and later frames can share a message even though their read deadlines differ.
	// ReadFrames owns cancellation for each call, and Close interrupts the message's stable reader context.
	messageType, reader, err := c.conn.Reader(context.Background())
	if err != nil {
		return webSocketReadError(err)
	}
	if messageType != websocket.MessageBinary {
		return ErrInvalidWebSocketMessage
	}
	c.message = webSocketMessageReader{reader: reader, remaining: WebSocketReadLimit}
	c.messageReader.Reset(&c.message)
	c.messageOpen = true
	return nil
}

// webSocketReadError preserves protocol boundaries and classifies message-size failures.
func webSocketReadError(err error) error {
	if errors.Is(err, websocket.ErrMessageTooBig) {
		return fmt.Errorf("%w: %v", ErrInvalidWebSocketMessage, err)
	}
	return fmt.Errorf("read WebSocket carrier message: %w", err)
}

// readFrameError distinguishes truncation at a message boundary from a transport failure.
func (c *WebSocketConn) readFrameError(err error) error {
	if err == nil {
		return nil
	}
	if c.message.ended && errors.Is(err, io.ErrUnexpectedEOF) {
		return protocol.ErrTrailingFrameData
	}
	return webSocketReadError(err)
}

// WriteFrames writes one nonempty sequence as one binary WebSocket message.
func (c *WebSocketConn) WriteFrames(ctx context.Context, frames []protocol.Frame) error {
	return c.writeFrames(ctx, frames, time.Time{})
}

// writeFramesWithin writes one frame batch with a direct network deadline when the underlying connection is known.
func (c *WebSocketConn) writeFramesWithin(ctx context.Context, frames []protocol.Frame, timeout time.Duration) error {
	if c.networkConnection != nil {
		return c.writeFrames(ctx, frames, OperationDeadline(ctx, timeout))
	}
	writeContext, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return c.WriteFrames(writeContext, frames)
}

// writeFrames encodes and writes one WebSocket frame batch with an optional direct network deadline.
func (c *WebSocketConn) writeFrames(ctx context.Context, frames []protocol.Frame, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(frames) == 0 {
		return nil
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	encoded, err := encodeFrameBatch(&c.writeBuffer, frames)
	if err != nil {
		return err
	}
	return c.writeLocked(ctx, encoded, deadline)
}

// WriteDataBatch writes one nonempty data batch as one binary WebSocket message.
func (c *WebSocketConn) WriteDataBatch(ctx context.Context, data []protocol.Data) error {
	return c.writeDataBatch(ctx, data, time.Time{})
}

// writeDataBatchWithin writes one data batch with a direct network deadline when the underlying connection is known.
func (c *WebSocketConn) writeDataBatchWithin(ctx context.Context, data []protocol.Data, timeout time.Duration) error {
	if c.networkConnection != nil {
		return c.writeDataBatch(ctx, data, OperationDeadline(ctx, timeout))
	}
	writeContext, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return c.WriteDataBatch(writeContext, data)
}

// writeDataBatch encodes and writes one WebSocket data batch with an optional direct network deadline.
func (c *WebSocketConn) writeDataBatch(ctx context.Context, data []protocol.Data, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	encoded, err := encodeDataBatch(&c.writeBuffer, data)
	if err != nil {
		return err
	}
	return c.writeLocked(ctx, encoded, deadline)
}

// setWriteDeadline applies or clears the direct deadline on the retained network connection.
func (c *WebSocketConn) setWriteDeadline(deadline time.Time) error {
	if c.networkConnection == nil {
		return nil
	}
	c.deadline.mu.Lock()
	defer c.deadline.mu.Unlock()
	if c.deadline.closing {
		return net.ErrClosed
	}
	if err := c.networkConnection.SetWriteDeadline(deadline); err != nil {
		return fmt.Errorf("set WebSocket carrier write deadline: %w", err)
	}
	return nil
}

// writeLocked writes one complete binary WebSocket message while writeMu is held and clears its operation deadline.
func (c *WebSocketConn) writeLocked(ctx context.Context, encoded []byte, deadline time.Time) error {
	if len(encoded) > WebSocketReadLimit {
		return ErrWebSocketMessageTooLarge
	}
	if err := c.setWriteDeadline(deadline); err != nil {
		return err
	}
	if err := c.conn.Write(ctx, websocket.MessageBinary, encoded); err != nil {
		return fmt.Errorf("write WebSocket carrier message: %w", err)
	}
	if !deadline.IsZero() {
		// The reader may write WebSocket control frames between successful application writes.
		return c.setWriteDeadline(time.Time{})
	}
	return nil
}

// CloseGracefully attempts a normal WebSocket close on an admitted lane. It requires the network connection to
// interrupt a stalled handshake, so a caller without one gets an immediate close. A timeout returns
// [context.DeadlineExceeded]. A successful close does not acknowledge WireHop session cleanup.
func (c *WebSocketConn) CloseGracefully() error {
	socket := underlyingConn(c.networkConnection)
	if socket == nil {
		return c.Close()
	}
	c.closeOnce.Do(func() {
		c.deadline.beginClose()
		// The WebSocket library has its own write and response timeouts. TLS Close can also replace a socket
		// deadline, and a concurrent CloseNow waits for the ongoing handshake. Close beneath both layers on expiry.
		done := make(chan struct{})
		timer := time.AfterFunc(webSocketCloseTimeout, func() {
			socket.Close()
			close(done)
		})
		c.closeErr = c.conn.Close(websocket.StatusNormalClosure, "")
		if !timer.Stop() {
			<-done
			c.closeErr = context.DeadlineExceeded
		}
	})
	return c.closeErr
}

// Close closes the underlying connection without a WebSocket close handshake.
func (c *WebSocketConn) Close() error {
	c.closeOnce.Do(func() {
		c.closeErr = c.conn.CloseNow()
	})
	return c.closeErr
}

// Abort discards unacknowledged carrier bytes and closes the WebSocket without a close handshake.
func (c *WebSocketConn) Abort() error {
	c.closeOnce.Do(func() {
		socketErr := abortTCP(c.networkConnection)
		c.closeErr = errors.Join(socketErr, c.conn.CloseNow())
	})
	return c.closeErr
}

// ReadFrame reads one complete frame, applying the context deadline before network I/O.
func (c *StreamConn) ReadFrame(ctx context.Context) (protocol.Frame, error) {
	var frames [1]protocol.Frame
	count, err := c.ReadFrames(ctx, frames[:])
	if count > 0 {
		return frames[0], nil
	}
	return protocol.Frame{}, err
}

// ReadFrames returns one blocking frame plus complete frames already buffered from the stream.
func (c *StreamConn) ReadFrames(ctx context.Context, frames []protocol.Frame) (int, error) {
	if len(frames) == 0 {
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	frames = frames[:min(len(frames), MaximumBatchFrames)]
	count, err := protocol.ReadBufferedFrames(c.reader, frames)
	if count == 0 && err == nil {
		if err := c.conn.SetReadDeadline(contextDeadline(ctx)); err != nil {
			return 0, fmt.Errorf("set carrier read deadline: %w", err)
		}
		count, err = readCarrierFrames(c.reader, frames)
	}
	if err != nil {
		return count, fmt.Errorf("read carrier frame: %w", err)
	}
	return count, nil
}

// readCarrierFrames waits for the first byte and borrows a complete batch when possible. Only a fragmented
// first frame needs further reads. Once any frame is borrowed, the buffer must not be refilled.
func readCarrierFrames(reader *bufio.Reader, frames []protocol.Frame) (int, error) {
	if reader.Buffered() == 0 {
		if _, err := reader.Peek(1); err != nil {
			return 0, err
		}
		count, err := protocol.ReadBufferedFrames(reader, frames)
		if count > 0 || err != nil {
			return count, err
		}
	}
	frame, err := protocol.ReadBufferedFrame(reader)
	if err != nil {
		return 0, err
	}
	frames[0] = frame
	count, err := protocol.ReadBufferedFrames(reader, frames[1:])
	return 1 + count, err
}

// WriteFrames writes one nonempty frame batch without interleaving another writer.
func (c *StreamConn) WriteFrames(ctx context.Context, frames []protocol.Frame) error {
	return c.writeFrames(ctx, frames, contextDeadline(ctx))
}

// writeFramesWithin writes one frame batch with a direct stream deadline.
func (c *StreamConn) writeFramesWithin(ctx context.Context, frames []protocol.Frame, timeout time.Duration) error {
	return c.writeFrames(ctx, frames, OperationDeadline(ctx, timeout))
}

// writeFrames encodes and writes one frame batch with deadline.
func (c *StreamConn) writeFrames(ctx context.Context, frames []protocol.Frame, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(frames) == 0 {
		return nil
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	encoded, err := encodeFrameBatch(&c.writeBuffer, frames)
	if err != nil {
		return err
	}
	return c.writeLocked(deadline, encoded)
}

// WriteDataBatch writes a nonempty data batch without interleaving another writer.
func (c *StreamConn) WriteDataBatch(ctx context.Context, data []protocol.Data) error {
	return c.writeDataBatch(ctx, data, contextDeadline(ctx))
}

// writeDataBatchWithin writes one data batch with a direct stream deadline.
func (c *StreamConn) writeDataBatchWithin(ctx context.Context, data []protocol.Data, timeout time.Duration) error {
	return c.writeDataBatch(ctx, data, OperationDeadline(ctx, timeout))
}

// writeDataBatch encodes and writes one data batch with deadline.
func (c *StreamConn) writeDataBatch(ctx context.Context, data []protocol.Data, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	encoded, err := encodeDataBatch(&c.writeBuffer, data)
	if err != nil {
		return err
	}
	return c.writeLocked(deadline, encoded)
}

// encodeFrameBatch encodes a complete batch in private storage. The caller holds the connection's write lock until
// the carrier finishes reading the returned bytes.
func encodeFrameBatch(buffer *[]byte, frames []protocol.Frame) ([]byte, error) {
	encoded := (*buffer)[:0]
	for _, frame := range frames {
		var err error
		encoded, err = protocol.AppendFrame(encoded, frame)
		if err != nil {
			*buffer = reusableBuffer(encoded)
			return nil, err
		}
	}
	*buffer = reusableBuffer(encoded)
	return encoded, nil
}

// encodeDataBatch borrows a shared encoding for zero-filled probes and uses private storage for other data. The caller
// holds the connection's write lock until the carrier finishes reading the returned bytes.
func encodeDataBatch(buffer *[]byte, data []protocol.Data) ([]byte, error) {
	if len(data) > 1 && len(data) <= MaximumBatchFrames && data[0].PacketID == 0 && zeroProbeBatch(data) {
		return encodedProbes()[:len(data)*protocol.CapacityProbeFrameSize], nil
	}
	encoded := (*buffer)[:0]
	// Every frame is larger than its payload. A short first datagram can precede a full jumbo batch.
	if len(data) > 1 && batchPayloadSize(data) > cap(encoded) {
		var size int
		for _, packet := range data {
			frameSize, err := protocol.DataFrameSize(packet)
			if err != nil {
				return nil, err
			}
			size += frameSize
		}
		encoded = make([]byte, 0, size)
	}
	for _, packet := range data {
		var err error
		encoded, err = protocol.AppendDataFrame(encoded, packet)
		if err != nil {
			return nil, err
		}
	}
	if cap(encoded) <= maximumRetainedBufferCapacity {
		*buffer = encoded[:0]
	} else if len(encoded) <= maximumRetainedBufferCapacity {
		// Slice growth can overshoot the retention limit even when the batch fits.
		*buffer = make([]byte, 0, maximumRetainedBufferCapacity)
	}
	return encoded, nil
}

// batchPayloadSize returns a lower bound on the encoded size without inspecting packet contents.
func batchPayloadSize(data []protocol.Data) int {
	var size int
	for index := range data {
		size += len(data[index].Payload)
	}
	return size
}

// zeroProbeBatch recognizes the shared padding used by capacity discovery. Only the first copy of a repeated
// payload needs a byte scan.
func zeroProbeBatch(data []protocol.Data) bool {
	padding := data[0].Payload
	if !bytes.Equal(padding, zeroPadding[:]) {
		return false
	}
	for _, packet := range data {
		if packet.PacketID != 0 || packet.DeadlineMicros != 0 || !bytes.Equal(packet.Payload, padding) {
			return false
		}
	}
	return true
}

// zeroPadding supplies the reference bytes for recognizing and encoding zero-filled capacity probes.
var zeroPadding [protocol.CapacityProbePaddingSize]byte

// encodedProbes provides one immutable vector for all lanes that run capacity discovery.
var encodedProbes = sync.OnceValue(func() []byte {
	frame, err := protocol.MarshalDataFrame(protocol.Data{Payload: zeroPadding[:]})
	if err != nil {
		panic(err)
	}
	return bytes.Repeat(frame, MaximumBatchFrames)
})

// writeLocked writes one complete encoded frame sequence while writeMu is held.
func (c *StreamConn) writeLocked(deadline time.Time, encoded []byte) error {
	if err := c.conn.SetWriteDeadline(deadline); err != nil {
		return fmt.Errorf("set carrier write deadline: %w", err)
	}
	for len(encoded) > 0 {
		written, err := c.conn.Write(encoded)
		if err != nil {
			return fmt.Errorf("write carrier frames: %w", err)
		}
		if written <= 0 || written > len(encoded) {
			return fmt.Errorf("write carrier frames: %w", io.ErrShortWrite)
		}
		encoded = encoded[written:]
	}
	return nil
}

// Close closes the underlying stream exactly once.
func (c *StreamConn) Close() error {
	c.closeOnce.Do(func() {
		c.closeErr = c.conn.Close()
	})
	return c.closeErr
}

// Abort discards unacknowledged carrier bytes before closing the stream.
func (c *StreamConn) Abort() error {
	c.closeOnce.Do(func() {
		socketErr := abortTCP(c.conn)
		closeErr := c.conn.Close()
		if errors.Is(closeErr, net.ErrClosed) {
			closeErr = nil
		}
		c.closeErr = errors.Join(socketErr, closeErr)
	})
	return c.closeErr
}

// reusableBuffer retains ordinary carrier storage and releases exceptional historical capacity.
func reusableBuffer(buffer []byte) []byte {
	if cap(buffer) > maximumRetainedBufferCapacity {
		return nil
	}
	return buffer[:0]
}

// underlyingConn unwraps TLS, the server admission reservation, and the client's first-hop connection.
func underlyingConn(connection net.Conn) net.Conn {
	for connection != nil {
		provider, ok := connection.(interface{ NetConn() net.Conn })
		if !ok {
			break
		}
		connection = provider.NetConn()
	}
	return connection
}

// abortTCP discards pending bytes and closes TCP beneath known wrappers before TLS can send a close notification.
func abortTCP(connection net.Conn) error {
	socket := underlyingConn(connection)
	if socket == nil {
		return errors.New("configure abortive carrier close: missing connection")
	}
	tcp, ok := socket.(*net.TCPConn)
	if !ok {
		return fmt.Errorf("configure abortive carrier close: unsupported connection %T", socket)
	}
	lingerErr := tcp.SetLinger(0)
	if lingerErr != nil {
		lingerErr = fmt.Errorf("configure abortive carrier close: %w", lingerErr)
	}
	return errors.Join(lingerErr, tcp.Close())
}

// ConfigureTCP enables latency-sensitive TCP behavior on conn.
func ConfigureTCP(conn *net.TCPConn) error {
	if err := conn.SetNoDelay(true); err != nil {
		return fmt.Errorf("enable TCP_NODELAY: %w", err)
	}
	if err := conn.SetKeepAlive(false); err != nil {
		return fmt.Errorf("disable redundant TCP keepalive: %w", err)
	}
	if err := configureTCPWriteQueue(conn); err != nil {
		return fmt.Errorf("limit unsent TCP data: %w", err)
	}
	return nil
}

// contextDeadline returns the context deadline or a zero deadline when none exists.
func contextDeadline(ctx context.Context) time.Time {
	deadline, _ := ctx.Deadline()
	return deadline
}

// OperationDeadline returns the earlier context deadline or timeout boundary.
func OperationDeadline(ctx context.Context, timeout time.Duration) time.Time {
	deadline := time.Now().Add(timeout)
	if contextValue, ok := ctx.Deadline(); ok && contextValue.Before(deadline) {
		return contextValue
	}
	return deadline
}
