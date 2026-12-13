package carrier

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// webSocketDeadline prevents an application write from clearing a concurrent TLS close deadline. The WebSocket library
// can initiate shutdown itself, so both upgraded transports mark the start of Close.
type webSocketDeadline struct {
	mu      sync.Mutex
	closing bool
}

// close transfers deadline control to the transport without waiting for an in-progress application write.
func (d *webSocketDeadline) close(transport io.Closer) error {
	d.mu.Lock()
	d.closing = true
	d.mu.Unlock()
	return transport.Close()
}

// webSocketNetworkConn preserves transport EOF separately from WebSocket message boundaries.
type webSocketNetworkConn struct {
	net.Conn
	deadline *webSocketDeadline
}

// Read prevents the WebSocket reader from normalizing a transport EOF into a message boundary.
func (c webSocketNetworkConn) Read(buffer []byte) (int, error) {
	return readWebSocketTransport(c.Conn, buffer)
}

// Close hands control of the socket deadline to the server transport.
func (c webSocketNetworkConn) Close() error {
	return c.deadline.close(c.Conn)
}

// webSocketResponseBody preserves transport EOF on the client's upgraded HTTP response.
type webSocketResponseBody struct {
	io.ReadWriteCloser
	deadline *webSocketDeadline
	upgraded bool
}

// Read exposes the upgraded stream only after the WebSocket handshake succeeds.
func (b *webSocketResponseBody) Read(buffer []byte) (int, error) {
	// On a rejected 101 response, websocket.Dial tries to read a diagnostic body from the live socket.
	if !b.upgraded {
		return 0, io.EOF
	}
	return readWebSocketTransport(b.ReadWriteCloser, buffer)
}

// Close hands control of the socket deadline to the client transport.
func (b *webSocketResponseBody) Close() error {
	return b.deadline.close(b.ReadWriteCloser)
}

// readWebSocketTransport reports connection EOF as truncation, leaving EOF exclusively for message boundaries.
func readWebSocketTransport(reader io.Reader, buffer []byte) (int, error) {
	count, err := reader.Read(buffer)
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return count, err
}

// webSocketResponseWriter clears handshake deadlines and preserves transport errors after HTTP hijacking.
type webSocketResponseWriter struct {
	http.ResponseWriter
	connection *net.Conn
	deadline   *webSocketDeadline
}

// Hijack transfers the socket without retaining HTTP deadlines or losing already buffered bytes.
func (w webSocketResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	connection, readWriter, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	if err := connection.SetDeadline(time.Time{}); err != nil {
		connection.Close()
		return nil, nil, fmt.Errorf("clear WebSocket handshake deadline: %w", err)
	}
	*w.connection = connection
	return webSocketNetworkConn{Conn: connection, deadline: w.deadline}, readWriter, nil
}

// webSocketRoundTripper preserves transport errors on successful client upgrades.
type webSocketRoundTripper struct {
	http.RoundTripper
	body *webSocketResponseBody
}

// RoundTrip preserves upgrade streams and discards rejection bodies. Admission needs only the status and headers.
func (t webSocketRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := t.RoundTripper.RoundTrip(request)
	if err != nil {
		return response, err
	}
	if body, ok := response.Body.(io.ReadWriteCloser); ok && response.StatusCode == http.StatusSwitchingProtocols {
		t.body.ReadWriteCloser = body
		response.Body = t.body
	} else {
		response.Body.Close()
		response.Body = http.NoBody
	}
	return response, nil
}

// AcceptWebSocket upgrades one request and preserves both message boundaries and transport failures.
func AcceptWebSocket(writer http.ResponseWriter, request *http.Request, options *websocket.AcceptOptions) (*WebSocketConn, error) {
	var networkConnection net.Conn
	deadline := new(webSocketDeadline)
	connection, err := websocket.Accept(webSocketResponseWriter{
		ResponseWriter: writer,
		connection:     &networkConnection,
		deadline:       deadline,
	}, request, options)
	if err != nil {
		return nil, err
	}
	return newWebSocketConn(connection, networkConnection, deadline), nil
}

// DialWebSocket upgrades one HTTP connection and preserves transport failures across direct and proxied TLS routes.
func DialWebSocket(ctx context.Context, url string, options *websocket.DialOptions) (*WebSocketConn, *http.Response, error) {
	var dialOptions websocket.DialOptions
	if options != nil {
		dialOptions = *options
	}
	client := http.DefaultClient
	if dialOptions.HTTPClient != nil {
		client = dialOptions.HTTPClient
	}
	httpClient := *client
	transport := httpClient.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	body := &webSocketResponseBody{deadline: new(webSocketDeadline)}
	httpClient.Transport = webSocketRoundTripper{RoundTripper: transport, body: body}
	dialOptions.HTTPClient = &httpClient
	connection, response, err := websocket.Dial(ctx, url, &dialOptions)
	if err != nil {
		return nil, response, err
	}
	body.upgraded = true
	return newWebSocketConn(connection, nil, body.deadline), response, nil
}
