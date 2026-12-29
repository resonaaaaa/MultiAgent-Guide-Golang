package transport

import (
	"bufio"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/resonaaaaa/multiagent-guide/internal/protocol"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

// Conn owns one TCP stream, buffered reader, serialized writes, and lifecycle notification.
type Conn struct {
	ID        uuid.UUID
	raw       net.Conn
	reader    *bufio.Reader
	ioTimeout time.Duration

	writeMu sync.Mutex
	peerMu  sync.RWMutex
	peerID  string

	closed    atomic.Bool
	closeOnce sync.Once
	done      chan struct{}
	doneOnce  sync.Once
}

// NewConn wraps a net.Conn with TCP keepalive enabled and serialized write semantics.
func NewConn(raw net.Conn, ioTimeout time.Duration, peerID string) *Conn {
	if tcp, ok := raw.(*net.TCPConn); ok {
		_ = tcp.SetKeepAlive(true)
		_ = tcp.SetKeepAlivePeriod(30 * time.Second)
		_ = tcp.SetNoDelay(true)
	}
	return &Conn{
		ID:        uuid.New(),
		raw:       raw,
		reader:    bufio.NewReaderSize(raw, 64*1024),
		ioTimeout: ioTimeout,
		peerID:    peerID,
		done:      make(chan struct{}),
	}
}

// IsOpen reports whether the connection has not been closed.
func (c *Conn) IsOpen() bool {
	return !c.closed.Load()
}

// PeerID returns the bound remote node ID, or "" if not yet bound.
func (c *Conn) PeerID() string {
	c.peerMu.RLock()
	defer c.peerMu.RUnlock()
	return c.peerID
}

// SetPeerID sets the remote node ID for this connection.
func (c *Conn) SetPeerID(peerID string) {
	c.peerMu.Lock()
	c.peerID = peerID
	c.peerMu.Unlock()
}

// Done is closed when the connection's read loop finishes.
func (c *Conn) Done() <-chan struct{} {
	return c.done
}

func (c *Conn) markDone() {
	c.doneOnce.Do(func() {
		close(c.done)
	})
}

// ReadMessage reads one length-prefixed protocol message from the stream.
func (c *Conn) ReadMessage() (contracts.Message, error) {
	return protocol.ReadMessage(c.reader)
}

// Send writes a complete pre-encoded frame with write serialization and deadline protection.
func (c *Conn) Send(frame []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if c.closed.Load() {
		return &ConnectionError{Msg: "connection is closing"}
	}
	if c.ioTimeout > 0 {
		_ = c.raw.SetWriteDeadline(time.Now().Add(c.ioTimeout))
	}
	written := 0
	for written < len(frame) {
		n, err := c.raw.Write(frame[written:])
		if err != nil {
			_ = c.Close()
			return &ConnectionError{Msg: "TCP send failed", Err: err}
		}
		written += n
	}
	return nil
}

// Close closes the underlying network connection idempotently.
func (c *Conn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		err = c.raw.Close()
	})
	return err
}
