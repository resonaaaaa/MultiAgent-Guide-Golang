package transport

import (
	"sync"

	"github.com/google/uuid"
)

// ConnectionManager tracks a server's open streams and node ID -> Conn routes safely across goroutines.
type ConnectionManager struct {
	mu           sync.RWMutex
	conns        map[*Conn]struct{}
	routes       map[string]*Conn
	onDisconnect []DisconnectCallback
}

// NewConnectionManager initializes an empty ConnectionManager.
func NewConnectionManager() *ConnectionManager {
	return &ConnectionManager{
		conns:  make(map[*Conn]struct{}),
		routes: make(map[string]*Conn),
	}
}

// OnDisconnect registers a callback fired when a bound peer connection is removed.
func (m *ConnectionManager) OnDisconnect(cb DisconnectCallback) {
	if cb == nil {
		return
	}
	m.mu.Lock()
	m.onDisconnect = append(m.onDisconnect, cb)
	m.mu.Unlock()
}

// Track registers a newly accepted connection.
func (m *ConnectionManager) Track(c *Conn) {
	m.mu.Lock()
	m.conns[c] = struct{}{}
	m.mu.Unlock()
}

// Bind associates peerID with c unless peerID already has an open route.
func (m *ConnectionManager) Bind(c *Conn, peerID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, ok := m.routes[peerID]; ok && existing.IsOpen() {
		return false
	}
	if !c.IsOpen() {
		return false
	}
	c.SetPeerID(peerID)
	m.routes[peerID] = c
	return true
}

// Get returns the active open connection bound to peerID, if any.
func (m *ConnectionManager) Get(peerID string) *Conn {
	m.mu.RLock()
	defer m.mu.RUnlock()

	c, ok := m.routes[peerID]
	if ok && c.IsOpen() {
		return c
	}
	return nil
}

// ConnectedNodeIDs returns a snapshot slice of currently open bound node IDs.
func (m *ConnectionManager) ConnectedNodeIDs() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	ids := make([]string, 0, len(m.routes))
	for id, c := range m.routes {
		if c.IsOpen() {
			ids = append(ids, id)
		}
	}
	return ids
}

// Disconnect closes and unbinds the active connection for peerID, returning true if one existed.
func (m *ConnectionManager) Disconnect(peerID string) bool {
	m.mu.Lock()
	c, ok := m.routes[peerID]
	if !ok {
		m.mu.Unlock()
		return false
	}
	delete(m.routes, peerID)
	delete(m.conns, c)
	cbs := append([]DisconnectCallback(nil), m.onDisconnect...)
	m.mu.Unlock()

	_ = c.Close()
	for _, cb := range cbs {
		cb(peerID, c.ID)
	}
	return true
}

// Discard removes c from tracking and clears its route if still pointing to c.
func (m *ConnectionManager) Discard(c *Conn) {
	m.mu.Lock()
	delete(m.conns, c)
	peerID := c.PeerID()
	var notify bool
	var cbs []DisconnectCallback
	if peerID != "" && m.routes[peerID] == c {
		delete(m.routes, peerID)
		notify = true
		cbs = append([]DisconnectCallback(nil), m.onDisconnect...)
	}
	m.mu.Unlock()

	if notify {
		for _, cb := range cbs {
			cb(peerID, c.ID)
		}
	}
}

// CloseAll closes all tracked connections and clears routes immediately.
func (m *ConnectionManager) CloseAll() {
	m.mu.Lock()
	conns := make([]*Conn, 0, len(m.conns))
	for c := range m.conns {
		conns = append(conns, c)
	}
	type disconnected struct {
		peerID string
		connID uuid.UUID
	}
	var lost []disconnected
	for peerID, c := range m.routes {
		lost = append(lost, disconnected{peerID: peerID, connID: c.ID})
	}
	m.conns = make(map[*Conn]struct{})
	m.routes = make(map[string]*Conn)
	cbs := append([]DisconnectCallback(nil), m.onDisconnect...)
	m.mu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}
	for _, item := range lost {
		for _, cb := range cbs {
			cb(item.peerID, item.connID)
		}
	}
}
