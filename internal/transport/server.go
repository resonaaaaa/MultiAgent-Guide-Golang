package transport

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

// ServerOption customizes TCPServer behavior.
type ServerOption func(*TCPServer)

// WithServerNodeID sets the Coordinator's node_id (default "coordinator").
func WithServerNodeID(nodeID string) ServerOption {
	return func(s *TCPServer) {
		if nodeID != "" {
			s.nodeID = nodeID
		}
	}
}

// WithServerIOTimeout sets per-write I/O timeout (default 10s).
func WithServerIOTimeout(d time.Duration) ServerOption {
	return func(s *TCPServer) {
		if d > 0 {
			s.ioTimeout = d
		}
	}
}

// WithServerLogger sets the structured logger for TCPServer.
func WithServerLogger(logger *slog.Logger) ServerOption {
	return func(s *TCPServer) {
		if logger != nil {
			s.logger = logger
		}
	}
}

// TCPServer listens for Worker Agents and routes messages by node_id.
type TCPServer struct {
	baseTransport
	addr        string
	connections *ConnectionManager

	guardMu      sync.RWMutex
	messageGuard MessageGuard

	lifecycleMu sync.Mutex
	listener    net.Listener
	acceptDone  chan struct{}
	cancel      context.CancelFunc
}

// NewTCPServer constructs a TCPServer bound to host:port (port 0 chooses an ephemeral port).
func NewTCPServer(host string, port int, opts ...ServerOption) *TCPServer {
	s := &TCPServer{
		baseTransport: newBaseTransport("coordinator", 10*time.Second, nil),
		addr:          net.JoinHostPort(host, fmt.Sprintf("%d", port)),
		connections:   NewConnectionManager(),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Addr returns the bound listener address, or "" if not started.
func (s *TCPServer) Addr() string {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// TCPAddr returns the bound *net.TCPAddr, or nil if not started.
func (s *TCPServer) TCPAddr() *net.TCPAddr {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.listener == nil {
		return nil
	}
	if addr, ok := s.listener.Addr().(*net.TCPAddr); ok {
		return addr
	}
	return nil
}

// ConnectedNodeIDs returns the node IDs currently bound to open connections.
func (s *TCPServer) ConnectedNodeIDs() []string {
	return s.connections.ConnectedNodeIDs()
}

// GetConnectionID returns the active connection UUID for nodeID, if connected.
func (s *TCPServer) GetConnectionID(nodeID string) (uuid.UUID, bool) {
	conn := s.connections.Get(nodeID)
	if conn == nil {
		return uuid.Nil, false
	}
	return conn.ID, true
}

// Disconnect forcefully disconnects nodeID, returning true if an active connection was closed.
func (s *TCPServer) Disconnect(nodeID string) bool {
	return s.connections.Disconnect(nodeID)
}

// SetMessageGuard installs a validation hook executed before every handler.
func (s *TCPServer) SetMessageGuard(guard MessageGuard) {
	s.guardMu.Lock()
	s.messageGuard = guard
	s.guardMu.Unlock()
}

// OnDisconnect registers a callback invoked whenever a bound worker disconnects.
func (s *TCPServer) OnDisconnect(cb DisconnectCallback) {
	s.connections.OnDisconnect(cb)
}

// Start begins listening and accepting TCP connections.
func (s *TCPServer) Start() error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	if s.listener != nil {
		return nil
	}
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return &ConnectionError{Msg: "could not start TCP server", Err: err}
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.listener = ln
	s.cancel = cancel
	s.acceptDone = make(chan struct{})

	go s.acceptLoop(ctx, ln, s.acceptDone)
	return nil
}

// Close stops accepting connections and closes all active worker streams.
// Safe to call from inside a message handler without deadlocking.
func (s *TCPServer) Close() error {
	s.lifecycleMu.Lock()
	ln := s.listener
	s.listener = nil
	cancel := s.cancel
	s.cancel = nil
	acceptDone := s.acceptDone
	s.acceptDone = nil
	s.lifecycleMu.Unlock()

	if cancel != nil {
		cancel()
	}
	var closeErr error
	if ln != nil {
		closeErr = ln.Close()
	}
	s.connections.CloseAll()
	if acceptDone != nil {
		<-acceptDone
	}
	return closeErr
}

// Send delivers msg over the active connection bound to msg.Receiver.
func (s *TCPServer) Send(msg contracts.Message) error {
	return s.sendOver(s.connections.Get(msg.Receiver), msg)
}

func (s *TCPServer) acceptLoop(ctx context.Context, ln net.Listener, done chan struct{}) {
	defer close(done)
	for {
		raw, err := ln.Accept()
		if err != nil {
			return
		}
		conn := NewConn(raw, s.ioTimeout, "")
		s.connections.Track(conn)
		go s.receiveLoop(ctx, conn, s.validatePeer, func() {
			s.connections.Discard(conn)
		})
	}
}

func (s *TCPServer) validatePeer(conn *Conn, msg contracts.Message, msgType contracts.MessageType) error {
	if conn.PeerID() == "" {
		if msgType != contracts.MessageRegister {
			return Reject("REGISTRATION_REQUIRED", "The first message must be REGISTER")
		}
		if !s.connections.Bind(conn, msg.Sender) {
			return Reject("DUPLICATE_NODE_ID", "Node ID is already connected")
		}
	}
	if msg.Sender != conn.PeerID() {
		return Reject("WRONG_SENDER", "Message sender does not match the connected node ID")
	}
	if s.connections.Get(msg.Sender) != conn {
		return Reject("CONNECTION_CLOSED", "The connection is no longer active")
	}

	s.guardMu.RLock()
	guard := s.messageGuard
	s.guardMu.RUnlock()
	if guard != nil {
		return guard(msg)
	}
	return nil
}
