package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/resonaaaaa/multiagent-guide/internal/transport"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

type queuedWork struct {
	assign contracts.TaskAssignment
	runID  *string
}

type workKey struct {
	taskID    string
	subtaskID string
}

// boundedSet is a fixed-capacity ring deduplication cache that prevents unbounded memory growth.
type boundedSet struct {
	mu    sync.Mutex
	cap   int
	ring  []workKey
	idx   int
	items map[workKey]struct{}
}

func newBoundedSet(capacity int) *boundedSet {
	if capacity <= 0 {
		capacity = 1024
	}
	return &boundedSet{
		cap:   capacity,
		ring:  make([]workKey, 0, capacity),
		items: make(map[workKey]struct{}, capacity),
	}
}

func (s *boundedSet) AddIfAbsent(k workKey) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.items[k]; exists {
		return false
	}
	if len(s.ring) < s.cap {
		s.ring = append(s.ring, k)
	} else {
		evicted := s.ring[s.idx]
		delete(s.items, evicted)
		s.ring[s.idx] = k
		s.idx = (s.idx + 1) % s.cap
	}
	s.items[k] = struct{}{}
	return true
}

func (s *boundedSet) Clear() {
	s.mu.Lock()
	s.ring = s.ring[:0]
	s.idx = 0
	s.items = make(map[workKey]struct{}, s.cap)
	s.mu.Unlock()
}

// AgentRuntime manages one worker's TCP lifecycle, registration, bidding, heartbeat,
// queued task execution with end-to-end timeouts, and RESULT delivery.
type AgentRuntime struct {
	config    WorkerConfig
	executors map[contracts.TaskType]AgentExecutor
	logger    *slog.Logger

	mu         sync.RWMutex
	client     *transport.TCPClient
	registered bool
	stateCh    chan struct{}

	queue           chan queuedWork
	seenAssignments *boundedSet
	bidsSent        *boundedSet
}

// NewAgentRuntime validates executors against cfg.Bids and creates an AgentRuntime.
func NewAgentRuntime(cfg WorkerConfig, executors map[contracts.TaskType]AgentExecutor, logger ...*slog.Logger) (*AgentRuntime, error) {
	var missing []string
	for tt := range cfg.Bids {
		if _, ok := executors[tt]; !ok {
			missing = append(missing, string(tt))
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return nil, fmt.Errorf("no agent implementation for configured bid task types: %s", strings.Join(missing, ", "))
	}
	log := slog.Default()
	if len(logger) > 0 && logger[0] != nil {
		log = logger[0]
	}
	execCopy := make(map[contracts.TaskType]AgentExecutor, len(executors))
	for k, v := range executors {
		execCopy[k] = v
	}
	return &AgentRuntime{
		config:          cfg,
		executors:       execCopy,
		logger:          log,
		stateCh:         make(chan struct{}),
		queue:           make(chan queuedWork, 64),
		seenAssignments: newBoundedSet(1024),
		bidsSent:        newBoundedSet(1024),
	}, nil
}

// Registered reports whether this worker is currently connected and registered.
func (r *AgentRuntime) Registered() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.registered && r.client != nil && r.client.Connected()
}

// WaitRegistered blocks until the worker completes registration or ctx is canceled.
func (r *AgentRuntime) WaitRegistered(ctx context.Context) error {
	for {
		r.mu.RLock()
		if r.registered && r.client != nil && r.client.Connected() {
			r.mu.RUnlock()
			return nil
		}
		ch := r.stateCh
		r.mu.RUnlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (r *AgentRuntime) notifyStateLocked() {
	close(r.stateCh)
	r.stateCh = make(chan struct{})
}

// QueueLen returns the number of currently queued assignments (useful for tests/metrics).
func (r *AgentRuntime) QueueLen() int {
	return len(r.queue)
}

// Run keeps the worker connected and executing tasks until ctx is canceled.
// Uses event-driven channel selects on TCPClient.Done() with zero polling.
func (r *AgentRuntime) Run(ctx context.Context) error {
	r.logger.Info("worker.starting",
		"node_id", r.config.NodeID,
		"role", r.config.Role,
		"coordinator", fmt.Sprintf("%s:%d", r.config.CoordinatorHost, r.config.CoordinatorPort),
	)

	workerCtx, workerCancel := context.WithCancel(ctx)
	var workerWG sync.WaitGroup
	workerWG.Add(1)
	go func() {
		defer workerWG.Done()
		r.workerLoop(workerCtx)
	}()

	defer func() {
		workerCancel()
		r.disconnect()
		workerWG.Wait()
		r.logger.Info("worker.stopped", "node_id", r.config.NodeID)
	}()

	reconnectDelay := time.Duration(r.config.ReconnectDelaySeconds * float64(time.Second))
	regTimeout := time.Duration(r.config.RegistrationTimeoutSeconds * float64(time.Second))
	hbInterval := time.Duration(r.config.HeartbeatIntervalSeconds * float64(time.Second))

	for ctx.Err() == nil {
		client, regCh, err := r.connectOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			r.logger.Warn("worker.connect_failed", "node_id", r.config.NodeID, "error", err)
			if !sleepCtx(ctx, reconnectDelay) {
				return nil
			}
			continue
		}

		r.logger.Info("worker.connected",
			"node_id", r.config.NodeID,
			"coordinator", fmt.Sprintf("%s:%d", r.config.CoordinatorHost, r.config.CoordinatorPort),
		)

		// Wait event-driven for REGISTER_ACK (or disconnect / timeout / shutdown).
		regTimer := time.NewTimer(regTimeout)
		regCompleted := false
		select {
		case <-ctx.Done():
			regTimer.Stop()
			return nil
		case <-regCh:
			regTimer.Stop()
			regCompleted = r.Registered()
		case <-client.Done():
			regTimer.Stop()
		case <-regTimer.C:
		}

		if !regCompleted {
			reason := "registration_timeout"
			if !client.Connected() {
				reason = "connection_lost"
			}
			r.logger.Warn("worker.registration_not_completed", "node_id", r.config.NodeID, "reason", reason)
			r.disconnect()
			if !sleepCtx(ctx, reconnectDelay) {
				return nil
			}
			continue
		}

		// Connected & registered: send periodic heartbeats and wait for disconnect or shutdown.
		r.waitUntilDisconnected(ctx, client, hbInterval)
		if ctx.Err() != nil {
			return nil
		}
		r.logger.Warn("worker.connection_lost", "node_id", r.config.NodeID)
		r.disconnect()
		if !sleepCtx(ctx, reconnectDelay) {
			return nil
		}
	}
	return nil
}

func (r *AgentRuntime) waitUntilDisconnected(ctx context.Context, client *transport.TCPClient, hbInterval time.Duration) {
	if hbInterval <= 0 {
		select {
		case <-ctx.Done():
		case <-client.Done():
		}
		return
	}
	ticker := time.NewTicker(hbInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-client.Done():
			return
		case <-ticker.C:
			hb, err := r.newMessage(contracts.MessageHeartbeat, map[string]any{}, nil, nil, nil)
			if err != nil {
				continue
			}
			if err := client.Send(hb); err != nil {
				return
			}
		}
	}
}

func (r *AgentRuntime) connectOnce(ctx context.Context) (*transport.TCPClient, chan struct{}, error) {
	client := transport.NewTCPClient(
		r.config.CoordinatorHost,
		r.config.CoordinatorPort,
		r.config.NodeID,
		transport.WithPeerID(r.config.CoordinatorID),
		transport.WithConnectTimeout(time.Duration(r.config.ConnectTimeoutSeconds*float64(time.Second))),
		transport.WithClientIOTimeout(time.Duration(r.config.IOTimeoutSeconds*float64(time.Second))),
		transport.WithClientLogger(r.logger),
	)

	regCh := make(chan struct{})
	r.mu.Lock()
	r.client = client
	r.registered = false
	r.notifyStateLocked()
	r.mu.Unlock()
	r.bidsSent.Clear()

	client.RegisterHandler(contracts.MessageRegisterAck, func(_ context.Context, msg contracts.Message) error {
		return r.onRegisterAck(client, regCh, msg)
	})
	client.RegisterHandler(contracts.MessageTaskAnnounce, func(_ context.Context, msg contracts.Message) error {
		return r.onTaskAnnounce(client, msg)
	})
	client.RegisterHandler(contracts.MessageAssign, func(_ context.Context, msg contracts.Message) error {
		return r.onAssign(client, msg)
	})
	client.RegisterHandler(contracts.MessageError, func(_ context.Context, msg contracts.Message) error {
		r.onError(client, msg)
		return nil
	})

	if err := client.Start(ctx); err != nil {
		r.disconnect()
		return nil, nil, err
	}

	regMsg, err := r.newMessage(contracts.MessageRegister, contracts.RegisterPayload{
		NodeID:       r.config.NodeID,
		Role:         "AGENT",
		Name:         r.config.Name,
		AgentVersion: "1.0",
	}, nil, nil, nil)
	if err != nil {
		r.disconnect()
		return nil, nil, err
	}
	if err := client.Send(regMsg); err != nil {
		r.disconnect()
		return nil, nil, err
	}
	return client, regCh, nil
}

func (r *AgentRuntime) disconnect() {
	r.mu.Lock()
	client := r.client
	r.client = nil
	r.registered = false
	r.mu.Unlock()

	if client != nil {
		_ = client.Close()
	}
}

func (r *AgentRuntime) isActiveClient(c *transport.TCPClient) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.client == c
}

func (r *AgentRuntime) onRegisterAck(client *transport.TCPClient, regCh chan struct{}, msg contracts.Message) error {
	if !r.isActiveClient(client) {
		return nil
	}
	var ack contracts.RegisterAckPayload
	if err := msg.DecodePayload(&ack); err != nil || !ack.Accepted {
		r.logger.Warn("worker.registration_rejected", "node_id", r.config.NodeID, "reason", contracts.DerefStr(ack.Reason))
		_ = client.Close()
		return nil
	}

	if r.config.SendCapabilityReport {
		supported := make([]string, 0, len(r.config.Bids))
		for tt := range r.config.Bids {
			supported = append(supported, string(tt))
		}
		sort.Strings(supported)
		capMsg, err := r.newMessage(contracts.MessageCapabilityReport, contracts.Capability{
			AgentID:        r.config.NodeID,
			Name:           r.config.Name,
			Description:    r.config.Description,
			SupportedTasks: supported,
		}, nil, nil, nil)
		if err != nil {
			return nil
		}
		if err := client.Send(capMsg); err != nil {
			r.logger.Warn("worker.capability_report_failed", "node_id", r.config.NodeID, "error", err)
			return nil
		}
	}

	r.mu.Lock()
	if r.client == client && !r.registered {
		r.registered = true
		close(regCh)
		r.notifyStateLocked()
	}
	r.mu.Unlock()
	r.logger.Info("worker.registered", "node_id", r.config.NodeID, "coordinator", msg.Sender)
	return nil
}

func (r *AgentRuntime) onTaskAnnounce(client *transport.TCPClient, msg contracts.Message) error {
	if !r.isActiveClient(client) {
		return nil
	}
	var ann contracts.TaskAnnouncement
	if err := json.Unmarshal(msg.Payload, &ann); err != nil {
		r.logger.Warn("worker.invalid_announcement", "node_id", r.config.NodeID, "error", err)
		return nil
	}
	if msg.TaskID != nil && *msg.TaskID != ann.TaskID {
		r.logger.Warn("worker.invalid_announcement", "node_id", r.config.NodeID, "reason", "task_id_mismatch")
		return nil
	}

	for _, subtask := range ann.Subtasks {
		policy, ok := r.config.Bids[subtask.TaskType]
		if !ok {
			continue
		}
		key := workKey{taskID: ann.TaskID, subtaskID: subtask.SubtaskID}
		if !r.bidsSent.AddIfAbsent(key) {
			r.logger.Info("worker.bid_duplicate", "task_id", ann.TaskID, "subtask_id", subtask.SubtaskID, "task_type", subtask.TaskType)
			continue
		}
		bid := contracts.Bid{
			SubtaskID:       subtask.SubtaskID,
			CapabilityScore: policy.CapabilityScore,
			Quote:           policy.Quote,
		}
		bidMsg, err := r.newMessage(contracts.MessageBid, bid, msg.RunID, contracts.StrPtr(ann.TaskID), contracts.StrPtr(subtask.SubtaskID))
		if err != nil {
			return nil
		}
		if err := client.Send(bidMsg); err != nil {
			r.logger.Warn("worker.bid_send_failed", "task_id", ann.TaskID, "subtask_id", subtask.SubtaskID, "error", err)
			return nil
		}
		r.logger.Info("worker.bid_sent",
			"task_id", ann.TaskID,
			"subtask_id", subtask.SubtaskID,
			"task_type", subtask.TaskType,
			"capability_score", policy.CapabilityScore,
			"quote", policy.Quote,
		)
	}
	return nil
}

func (r *AgentRuntime) onAssign(client *transport.TCPClient, msg contracts.Message) error {
	if !r.isActiveClient(client) {
		return nil
	}
	var assign contracts.TaskAssignment
	if err := json.Unmarshal(msg.Payload, &assign); err != nil {
		r.logger.Warn("worker.invalid_assignment", "node_id", r.config.NodeID, "error", err)
		var fallback struct {
			TaskID    string `json:"task_id"`
			SubtaskID string `json:"subtask_id"`
		}
		_ = json.Unmarshal(msg.Payload, &fallback)
		taskID := contracts.DerefStr(msg.TaskID)
		if taskID == "" {
			taskID = fallback.TaskID
		}
		subtaskID := contracts.DerefStr(msg.SubtaskID)
		if subtaskID == "" {
			subtaskID = fallback.SubtaskID
		}
		if taskID != "" && subtaskID != "" {
			r.sendInvalidAssignment(client, taskID, subtaskID, msg.RunID, "Payload does not match the TaskAssignment contract")
		}
		return nil
	}

	if msg.TaskID != nil && *msg.TaskID != assign.TaskID {
		r.sendInvalidAssignment(client, assign.TaskID, assign.SubtaskID, msg.RunID, "Envelope task_id does not match payload")
		return nil
	}
	if msg.SubtaskID != nil && *msg.SubtaskID != assign.SubtaskID {
		r.sendInvalidAssignment(client, assign.TaskID, assign.SubtaskID, msg.RunID, "Envelope subtask_id does not match payload")
		return nil
	}

	key := workKey{taskID: assign.TaskID, subtaskID: assign.SubtaskID}
	if !r.seenAssignments.AddIfAbsent(key) {
		r.logger.Info("worker.assignment_duplicate", "task_id", assign.TaskID, "subtask_id", assign.SubtaskID)
		return nil
	}
	r.queue <- queuedWork{assign: assign, runID: msg.RunID}
	r.logger.Info("worker.assignment_queued", "task_id", assign.TaskID, "subtask_id", assign.SubtaskID, "task_type", assign.TaskType)
	return nil
}

func (r *AgentRuntime) onError(client *transport.TCPClient, msg contracts.Message) {
	if !r.isActiveClient(client) {
		return
	}
	var ep contracts.ErrorPayload
	_ = msg.DecodePayload(&ep)
	r.logger.Warn("worker.protocol_error",
		"node_id", r.config.NodeID,
		"code", ep.Code,
		"message", ep.Message,
		"task_id", contracts.DerefStr(msg.TaskID),
	)
}

func (r *AgentRuntime) sendInvalidAssignment(client *transport.TCPClient, taskID, subtaskID string, runID *string, detail string) {
	res := contracts.TaskResult{
		TaskID:    taskID,
		SubtaskID: subtaskID,
		AgentID:   r.config.NodeID,
		Status:    contracts.ResultFailed,
		Findings:  []contracts.Finding{},
		Sources:   []contracts.Evidence{},
		Error:     &contracts.TaskError{Code: "INVALID_ASSIGNMENT", Message: detail},
	}
	r.sendResult(client, res, runID)
}

func (r *AgentRuntime) workerLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case work := <-r.queue:
			r.executeQueued(ctx, work)
		}
	}
}

func (r *AgentRuntime) executeQueued(ctx context.Context, work queuedWork) {
	assign := work.assign
	exec, ok := r.executors[assign.TaskType]
	var res contracts.TaskResult
	if !ok {
		res = contracts.TaskResult{
			TaskID:    assign.TaskID,
			SubtaskID: assign.SubtaskID,
			AgentID:   r.config.NodeID,
			Status:    contracts.ResultFailed,
			Findings:  []contracts.Finding{},
			Sources:   []contracts.Evidence{},
			Error: &contracts.TaskError{
				Code:    "UNSUPPORTED_TASK_TYPE",
				Message: fmt.Sprintf("No agent configured for %s", assign.TaskType),
			},
		}
	} else {
		timeout := time.Duration(assign.TimeoutSeconds) * time.Second
		taskCtx, cancel := context.WithTimeout(ctx, timeout)
		res = r.safeExecute(taskCtx, exec, assign)
		cancel()
	}

	if ctx.Err() != nil {
		return
	}
	r.mu.RLock()
	client := r.client
	registered := r.registered
	r.mu.RUnlock()

	if client == nil || !registered {
		r.logger.Error("worker.result_not_sent", "task_id", res.TaskID, "subtask_id", res.SubtaskID, "reason", "not_registered")
		return
	}
	r.sendResult(client, res, work.runID)
}

func (r *AgentRuntime) safeExecute(ctx context.Context, exec AgentExecutor, assign contracts.TaskAssignment) (res contracts.TaskResult) {
	defer func() {
		if rec := recover(); rec != nil {
			r.logger.Error("worker.agent_crashed", "task_id", assign.TaskID, "subtask_id", assign.SubtaskID, "panic", rec)
			res = contracts.TaskResult{
				TaskID:    assign.TaskID,
				SubtaskID: assign.SubtaskID,
				AgentID:   r.config.NodeID,
				Status:    contracts.ResultFailed,
				Findings:  []contracts.Finding{},
				Sources:   []contracts.Evidence{},
				Error: &contracts.TaskError{
					Code:      "AGENT_CRASHED",
					Message:   "Agent raised an unexpected panic",
					Retryable: true,
				},
			}
		}
	}()
	return exec.Execute(ctx, assign)
}

func (r *AgentRuntime) sendResult(client *transport.TCPClient, res contracts.TaskResult, runID *string) {
	msg, err := r.newMessage(contracts.MessageResult, res, runID, contracts.StrPtr(res.TaskID), contracts.StrPtr(res.SubtaskID))
	if err != nil {
		r.logger.Error("worker.result_encode_failed", "task_id", res.TaskID, "subtask_id", res.SubtaskID, "error", err)
		return
	}
	if err := client.Send(msg); err != nil {
		r.logger.Error("worker.result_send_failed", "task_id", res.TaskID, "subtask_id", res.SubtaskID, "error", err)
		return
	}
	r.logger.Info("worker.result_sent",
		"task_id", res.TaskID,
		"subtask_id", res.SubtaskID,
		"status", res.Status,
		"fetch_ms", res.FetchMs,
		"model_ms", res.ModelMs,
	)
}

func (r *AgentRuntime) newMessage(kind contracts.MessageType, payload any, runID, taskID, subtaskID *string) (contracts.Message, error) {
	msg, err := contracts.NewMessage(kind, r.config.NodeID, r.config.CoordinatorID, payload)
	if err != nil {
		return contracts.Message{}, err
	}
	return msg.WithIDs(runID, taskID, subtaskID), nil
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
