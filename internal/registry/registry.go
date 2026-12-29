package registry

import (
	"context"
	"encoding/json"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/resonaaaaa/multiagent-guide/internal/transport"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

// NodeStatus represents an Agent's registration readiness on its active TCP connection.
type NodeStatus string

const (
	StatusOffline    NodeStatus = "OFFLINE"
	StatusRegistered NodeStatus = "REGISTERED"
	StatusReady      NodeStatus = "READY"
)

// NodeRecord is an immutable snapshot of a registered worker node.
type NodeRecord struct {
	NodeID       string                `json:"node_id"`
	Role         string                `json:"role"`
	Name         string                `json:"name"`
	AgentVersion string                `json:"agent_version"`
	ConnectionID uuid.UUID             `json:"connection_id"`
	Status       NodeStatus            `json:"status"`
	Capability   *contracts.Capability `json:"capability"`
	ConnectedAt  time.Time             `json:"connected_at"`
	LastSeen     time.Time             `json:"last_seen"`
}

// NodeRegistry associates Agent registration, capabilities, and liveness with live TCP connections.
type NodeRegistry struct {
	transport transport.ConnectionAwareTransport
	logger    *slog.Logger

	mu      sync.RWMutex
	nodes   map[string]NodeRecord
	changed chan struct{}
}

// NewNodeRegistry installs REGISTER, CAPABILITY_REPORT, HEARTBEAT handlers and registration guard on t.
func NewNodeRegistry(t transport.ConnectionAwareTransport, logger ...*slog.Logger) *NodeRegistry {
	log := slog.Default()
	if len(logger) > 0 && logger[0] != nil {
		log = logger[0]
	}
	r := &NodeRegistry{
		transport: t,
		logger:    log,
		nodes:     make(map[string]NodeRecord),
		changed:   make(chan struct{}),
	}
	t.RegisterHandler(contracts.MessageRegister, r.handleRegister)
	t.RegisterHandler(contracts.MessageCapabilityReport, r.handleCapability)
	t.RegisterHandler(contracts.MessageHeartbeat, r.handleHeartbeat)
	t.SetMessageGuard(r.requireRegistration)
	t.OnDisconnect(func(nodeID string, connID uuid.UUID) {
		r.logger.Info("registry.node_disconnected", "node_id", nodeID, "connection_id", connID.String())
		r.notifyChanged()
	})
	return r
}

// Changed returns a channel that is closed whenever any node registers, reports capabilities, or disconnects.
func (r *NodeRegistry) Changed() <-chan struct{} {
	r.mu.RLock()
	ch := r.changed
	r.mu.RUnlock()
	return ch
}

func (r *NodeRegistry) notifyChanged() {
	r.mu.Lock()
	close(r.changed)
	r.changed = make(chan struct{})
	r.mu.Unlock()
}

// GetNode returns a deep-copied snapshot of a registered node, if known.
func (r *NodeRegistry) GetNode(nodeID string) (NodeRecord, bool) {
	r.mu.RLock()
	node, ok := r.nodes[nodeID]
	r.mu.RUnlock()
	if !ok {
		return NodeRecord{}, false
	}
	return r.snapshot(node), true
}

// ListNodes returns snapshots of known nodes, sorted by NodeID.
func (r *NodeRegistry) ListNodes(onlineOnly bool) []NodeRecord {
	r.mu.RLock()
	raw := make([]NodeRecord, 0, len(r.nodes))
	for _, node := range r.nodes {
		raw = append(raw, node)
	}
	r.mu.RUnlock()

	result := make([]NodeRecord, 0, len(raw))
	for _, node := range raw {
		if onlineOnly && !r.isCurrent(node) {
			continue
		}
		result = append(result, r.snapshot(node))
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].NodeID < result[j].NodeID
	})
	return result
}

// FindAgents returns online READY nodes that reported support for taskType.
func (r *NodeRegistry) FindAgents(taskType string) []NodeRecord {
	r.mu.RLock()
	raw := make([]NodeRecord, 0, len(r.nodes))
	for _, node := range r.nodes {
		raw = append(raw, node)
	}
	r.mu.RUnlock()

	matches := make([]NodeRecord, 0)
	for _, node := range raw {
		if node.Capability == nil || !r.isCurrent(node) {
			continue
		}
		for _, supported := range node.Capability.SupportedTasks {
			if supported == taskType {
				matches = append(matches, r.snapshot(node))
				break
			}
		}
	}
	sort.Slice(matches, func(i, j int) bool {
		return matches[i].NodeID < matches[j].NodeID
	})
	return matches
}

// StartHeartbeatMonitor periodically checks online nodes and disconnects any node whose LastSeen
// exceeds timeout. If timeout <= 0, the monitor returns immediately (legacy Python interop mode).
func (r *NodeRegistry) StartHeartbeatMonitor(ctx context.Context, timeout, checkInterval time.Duration) {
	if timeout <= 0 {
		return
	}
	if checkInterval <= 0 {
		checkInterval = timeout / 3
		if checkInterval < 50*time.Millisecond {
			checkInterval = 50 * time.Millisecond
		}
	}
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			r.evictStaleNodes(now, timeout)
		}
	}
}

func (r *NodeRegistry) evictStaleNodes(now time.Time, timeout time.Duration) {
	r.mu.RLock()
	var stale []string
	for _, node := range r.nodes {
		if r.isCurrent(node) && now.Sub(node.LastSeen) > timeout {
			stale = append(stale, node.NodeID)
		}
	}
	r.mu.RUnlock()

	for _, nodeID := range stale {
		r.logger.Warn("registry.heartbeat_timeout", "node_id", nodeID, "timeout", timeout.String())
		r.transport.Disconnect(nodeID)
	}
}

func (r *NodeRegistry) isCurrent(node NodeRecord) bool {
	connID, ok := r.transport.GetConnectionID(node.NodeID)
	return ok && connID == node.ConnectionID
}

func (r *NodeRegistry) snapshot(node NodeRecord) NodeRecord {
	status := StatusOffline
	if r.isCurrent(node) {
		status = node.Status
	}
	node.Status = status
	node.Capability = node.Capability.Clone()
	return node
}

func (r *NodeRegistry) requireRegistration(msg contracts.Message) error {
	if msg.Type == string(contracts.MessageRegister) || msg.Type == string(contracts.MessageError) {
		return nil
	}
	r.mu.Lock()
	node, ok := r.nodes[msg.Sender]
	if !ok || !r.isCurrent(node) {
		r.mu.Unlock()
		return transport.Reject("REGISTRATION_REQUIRED", "Agent must register on this connection")
	}
	node.LastSeen = time.Now().UTC()
	r.nodes[msg.Sender] = node
	r.mu.Unlock()
	return nil
}

func (r *NodeRegistry) handleRegister(_ context.Context, msg contracts.Message) error {
	connID, ok := r.transport.GetConnectionID(msg.Sender)
	if !ok {
		return nil
	}
	var reg contracts.RegisterPayload
	if err := json.Unmarshal(msg.Payload, &reg); err != nil {
		_ = r.sendAck(msg.Sender, contracts.StrPtr("Invalid REGISTER payload: "+err.Error()))
		return nil
	}
	if err := reg.Validate(); err != nil {
		_ = r.sendAck(msg.Sender, contracts.StrPtr(err.Error()))
		return nil
	}
	if reg.NodeID != msg.Sender {
		_ = r.sendAck(msg.Sender, contracts.StrPtr("REGISTER node_id must match the sender"))
		return nil
	}
	if !r.sendAck(msg.Sender, nil) {
		return nil
	}
	// Verify connection did not change while sending REGISTER_ACK.
	if currentID, exists := r.transport.GetConnectionID(msg.Sender); !exists || currentID != connID {
		return nil
	}

	now := time.Now().UTC()
	r.mu.Lock()
	prev, hadPrev := r.nodes[msg.Sender]
	var capCopy *contracts.Capability
	connectedAt := now
	if hadPrev && prev.ConnectionID == connID {
		capCopy = prev.Capability.Clone()
		connectedAt = prev.ConnectedAt
	}
	status := StatusRegistered
	if capCopy != nil {
		status = StatusReady
	}
	r.nodes[msg.Sender] = NodeRecord{
		NodeID:       reg.NodeID,
		Role:         reg.Role,
		Name:         reg.Name,
		AgentVersion: reg.AgentVersion,
		ConnectionID: connID,
		Status:       status,
		Capability:   capCopy,
		ConnectedAt:  connectedAt,
		LastSeen:     now,
	}
	r.mu.Unlock()
	r.notifyChanged()
	return nil
}

func (r *NodeRegistry) handleCapability(_ context.Context, msg contracts.Message) error {
	if err := r.requireRegistration(msg); err != nil {
		return err
	}
	var capPayload contracts.Capability
	if err := json.Unmarshal(msg.Payload, &capPayload); err != nil {
		return transport.Reject("INVALID_CAPABILITY", "Invalid CAPABILITY_REPORT payload")
	}
	if capPayload.AgentID != msg.Sender {
		return transport.Reject("INVALID_CAPABILITY", "Capability agent_id must match the sender")
	}

	r.mu.Lock()
	node, ok := r.nodes[msg.Sender]
	if !ok || !r.isCurrent(node) {
		r.mu.Unlock()
		return transport.Reject("REGISTRATION_REQUIRED", "Agent must register on this connection")
	}
	node.Status = StatusReady
	node.Capability = capPayload.Clone()
	node.LastSeen = time.Now().UTC()
	r.nodes[msg.Sender] = node
	r.mu.Unlock()
	r.notifyChanged()
	return nil
}

func (r *NodeRegistry) handleHeartbeat(_ context.Context, msg contracts.Message) error {
	r.logger.Debug("registry.heartbeat", "node_id", msg.Sender)
	return nil
}

func (r *NodeRegistry) sendAck(receiver string, reason *string) bool {
	msg, err := contracts.NewMessage(
		contracts.MessageRegisterAck,
		r.transport.NodeID(),
		receiver,
		contracts.RegisterAckPayload{
			Accepted:      reason == nil,
			CoordinatorID: r.transport.NodeID(),
			Reason:        reason,
		},
	)
	if err != nil {
		return false
	}
	if err := r.transport.Send(msg); err != nil {
		return false
	}
	return true
}
