package transport

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

// ClientOption customizes TCPClient behavior.
type ClientOption func(*TCPClient)

// WithPeerID sets the expected Coordinator node_id (default "coordinator").
func WithPeerID(peerID string) ClientOption {
	return func(c *TCPClient) {
		if peerID != "" {
			c.peerID = peerID
		}
	}
}

// WithConnectTimeout sets the TCP dial timeout (default 10s).
func WithConnectTimeout(d time.Duration) ClientOption {
	return func(c *TCPClient) {
		if d > 0 {
			c.connectTimeout = d
		}
	}
}

// WithClientIOTimeout sets the per-write I/O timeout (default 10s).
func WithClientIOTimeout(d time.Duration) ClientOption {
	return func(c *TCPClient) {
		if d > 0 {
			c.ioTimeout = d
		}
	}
}

// WithClientLogger sets the structured logger for TCPClient.
func WithClientLogger(logger *slog.Logger) ClientOption {
	return func(c *TCPClient) {
		if logger != nil {
			c.logger = logger
		}
	}
}

// DialFunc overrides net.Dialer.DialContext (used in tests).
type DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// WithDialFunc sets a custom dialer for testing.
func WithDialFunc(fn DialFunc) ClientOption {
	return func(c *TCPClient) {
		if fn != nil {
			c.dial = fn
		}
	}
}

// TCPClient maintains one TCP connection from a Worker Agent to the Coordinator.
type TCPClient struct {
	baseTransport
	addr           string
	peerID         string
	connectTimeout time.Duration
	dial           DialFunc

	mu     sync.Mutex
	conn   *Conn
	cancel context.CancelFunc
}

// NewTCPClient constructs a TCPClient targeting host:port.
func NewTCPClient(host string, port int, nodeID string, opts ...ClientOption) *TCPClient {
	c := &TCPClient{
		baseTransport:  newBaseTransport(nodeID, 10*time.Second, nil),
		addr:           net.JoinHostPort(host, fmt.Sprintf("%d", port)),
		peerID:         "coordinator",
		connectTimeout: 10 * time.Second,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// Connected reports whether the client currently holds an open connection.
func (c *TCPClient) Connected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn != nil && c.conn.IsOpen()
}

// Done returns a channel closed when the current connection terminates.
// If not connected, returns an already-closed channel.
func (c *TCPClient) Done() <-chan struct{} {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return conn.Done()
}

// Start dials the Coordinator and starts the receive loop.
func (c *TCPClient) Start(ctx context.Context) error {
	c.mu.Lock()
	if c.conn != nil && c.conn.IsOpen() {
		c.mu.Unlock()
		return nil
	}
	oldConn := c.conn
	oldCancel := c.cancel
	c.conn = nil
	c.cancel = nil
	c.mu.Unlock()

	if oldCancel != nil {
		oldCancel()
	}
	if oldConn != nil {
		_ = oldConn.Close()
	}

	dialCtx, dialCancel := context.WithTimeout(ctx, c.connectTimeout)
	defer dialCancel()

	var (
		raw net.Conn
		err error
	)
	if c.dial != nil {
		raw, err = c.dial(dialCtx, "tcp", c.addr)
	} else {
		var d net.Dialer
		raw, err = d.DialContext(dialCtx, "tcp", c.addr)
	}
	if err != nil {
		return &ConnectionError{Msg: "could not connect to Coordinator", Err: err}
	}

	conn := NewConn(raw, c.ioTimeout, c.peerID)
	loopCtx, loopCancel := context.WithCancel(context.Background())

	c.mu.Lock()
	c.conn = conn
	c.cancel = loopCancel
	c.mu.Unlock()

	go c.receiveLoop(loopCtx, conn, c.validatePeer, func() {
		c.discard(conn)
	})
	return nil
}

// Close closes the active connection. Safe to call from inside a message handler.
func (c *TCPClient) Close() error {
	c.mu.Lock()
	conn := c.conn
	cancel := c.cancel
	c.conn = nil
	c.cancel = nil
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if conn != nil {
		return conn.Close()
	}
	return nil
}

// Send writes msg to the Coordinator if connected and msg.Receiver matches peerID.
func (c *TCPClient) Send(msg contracts.Message) error {
	c.mu.Lock()
	var conn *Conn
	if msg.Receiver == c.peerID && c.conn != nil && c.conn.IsOpen() {
		conn = c.conn
	}
	c.mu.Unlock()
	return c.sendOver(conn, msg)
}

func (c *TCPClient) discard(conn *Conn) {
	c.mu.Lock()
	if c.conn == conn {
		c.conn = nil
		if c.cancel != nil {
			c.cancel()
			c.cancel = nil
		}
	}
	c.mu.Unlock()
}

func (c *TCPClient) validatePeer(conn *Conn, msg contracts.Message, _ contracts.MessageType) error {
	if msg.Sender != conn.PeerID() {
		return Reject("WRONG_SENDER", "Message sender does not match the connected node ID")
	}
	return nil
}
