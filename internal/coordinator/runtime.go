package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/resonaaaaa/multiagent-guide/internal/registry"
	"github.com/resonaaaaa/multiagent-guide/internal/transport"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

// BidCandidate pairs an agent ID with its submitted Bid and computed score.
type BidCandidate struct {
	AgentID string        `json:"agent_id"`
	Bid     contracts.Bid `json:"bid"`
	Score   float64       `json:"score"`
}

// FailoverRecord captures a runtime re-dispatch when a winning worker fails or disconnects.
type FailoverRecord struct {
	SubtaskID string    `json:"subtask_id"`
	FromAgent string    `json:"from_agent"`
	ToAgent   string    `json:"to_agent"`
	Reason    string    `json:"reason"`
	Timestamp time.Time `json:"timestamp"`
}

// RunEvent is emitted throughout a guide generation lifecycle for SSE streaming and observability.
type RunEvent struct {
	Type      string    `json:"type"`
	RunID     string    `json:"run_id"`
	TaskID    string    `json:"task_id"`
	SubtaskID string    `json:"subtask_id,omitempty"`
	AgentID   string    `json:"agent_id,omitempty"`
	Message   string    `json:"message,omitempty"`
	Data      any       `json:"data,omitempty"`
	Timestamp time.Time `json:"timestamp"`
}

// GuideRun is the completed output and telemetry of one guide generation run.
type GuideRun struct {
	RunID         string                    `json:"run_id"`
	TaskID        string                    `json:"task_id"`
	RepositoryURL string                    `json:"repository_url"`
	CommitSHA     string                    `json:"commit_sha"`
	Preference    contracts.Preference      `json:"preference"`
	Status        string                    `json:"status"`
	Results       []contracts.TaskResult    `json:"results"`
	Bids          map[string][]BidCandidate `json:"bids,omitempty"`
	Failovers     []FailoverRecord          `json:"failovers,omitempty"`
	Markdown      string                    `json:"markdown,omitempty"`
	StartedAt     time.Time                 `json:"started_at"`
	FinishedAt    time.Time                 `json:"finished_at"`
	DurationMs    int64                     `json:"duration_ms"`
	Error         string                    `json:"error,omitempty"`
}

// GenerateOptions controls one CoordinatorRuntime.Generate execution.
type GenerateOptions struct {
	RunID            string
	RepositoryURL    string
	CommitSHA        string
	Preference       contracts.Preference
	BidWindow        time.Duration
	AgentWaitTimeout time.Duration
	Timeout          time.Duration
	EarlyBidClose    bool
	DisableFailover  bool
	OnEvent          func(RunEvent)
}

type subtaskTracker struct {
	subtask      contracts.Subtask
	ranked       []BidCandidate
	nextIdx      int
	currentAgent string
	done         bool
}

type runState struct {
	runID           string
	taskID          string
	repositoryURL   string
	commitSHA       string
	preference      contracts.Preference
	enableFailover  bool
	onEvent         func(RunEvent)
	expectedBids    map[string]int // subtaskID -> number of announced eligible agents
	mu              sync.Mutex
	bids            map[string][]BidCandidate
	seenBid         map[string]map[string]struct{} // subtaskID -> set(agentID)
	results         map[string]contracts.TaskResult
	trackers        map[string]*subtaskTracker
	failovers       []FailoverRecord
	signalCh        chan struct{}
	allBidsReadyCh  chan struct{}
	allBidsClosed   bool
}

func newRunState(runID, taskID string, opts GenerateOptions) *runState {
	return &runState{
		runID:          runID,
		taskID:         taskID,
		repositoryURL:  opts.RepositoryURL,
		commitSHA:      opts.CommitSHA,
		preference:     opts.Preference,
		enableFailover: !opts.DisableFailover,
		onEvent:        opts.OnEvent,
		expectedBids:   make(map[string]int),
		bids:           make(map[string][]BidCandidate),
		seenBid:        make(map[string]map[string]struct{}),
		results:        make(map[string]contracts.TaskResult),
		trackers:       make(map[string]*subtaskTracker),
		signalCh:       make(chan struct{}, 1),
		allBidsReadyCh: make(chan struct{}),
	}
}

func (rs *runState) notify() {
	select {
	case rs.signalCh <- struct{}{}:
	default:
	}
}

func (rs *runState) emit(ev RunEvent) {
	if rs.onEvent == nil {
		return
	}
	ev.RunID = rs.runID
	ev.TaskID = rs.taskID
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	rs.onEvent(ev)
}

// CoordinatorRuntime orchestrates bidding, scoring, assignment, failover, and aggregation for Node A.
type CoordinatorRuntime struct {
	transport transport.ConnectionAwareTransport
	registry  *registry.NodeRegistry
	logger    *slog.Logger

	mu   sync.RWMutex
	runs map[string]*runState // taskID -> active runState
}

// NewCoordinatorRuntime wires BID, RESULT, and disconnect handlers onto the transport.
func NewCoordinatorRuntime(t transport.ConnectionAwareTransport, reg *registry.NodeRegistry, logger ...*slog.Logger) *CoordinatorRuntime {
	log := slog.Default()
	if len(logger) > 0 && logger[0] != nil {
		log = logger[0]
	}
	rt := &CoordinatorRuntime{
		transport: t,
		registry:  reg,
		logger:    log,
		runs:      make(map[string]*runState),
	}
	t.RegisterHandler(contracts.MessageBid, rt.onBid)
	t.RegisterHandler(contracts.MessageResult, rt.onResult)
	t.OnDisconnect(rt.onDisconnect)
	return rt
}

// Weights returns (capabilityWeight, priceWeight) for the given scheduling preference.
func Weights(pref contracts.Preference) (float64, float64) {
	if pref == contracts.PreferenceCostFirst {
		return 0.3, 0.7
	}
	return 0.7, 0.3
}

// RankCandidates scores and sorts bid candidates deterministically (highest score first;
// on equal score, lexicographically greater AgentID wins to match Python's max()).
func RankCandidates(candidates []BidCandidate, pref contracts.Preference) []BidCandidate {
	capW, priceW := Weights(pref)
	ranked := make([]BidCandidate, len(candidates))
	for i, c := range candidates {
		c.Score = capW*c.Bid.CapabilityScore + priceW*(100.0-c.Bid.Quote)
		ranked[i] = c
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].Score != ranked[j].Score {
			return ranked[i].Score > ranked[j].Score
		}
		return ranked[i].AgentID > ranked[j].AgentID
	})
	return ranked
}

// SelectWinner chooses the winning agent ID deterministically from submitted bids.
func SelectWinner(candidates []BidCandidate, pref contracts.Preference) (string, error) {
	if len(candidates) == 0 {
		return "", errors.New("cannot select a winner without bids")
	}
	ranked := RankCandidates(candidates, pref)
	return ranked[0].AgentID, nil
}

// WaitForAgents blocks event-driven via NodeRegistry.Changed() until every required TaskType
// has at least one READY online worker, or ctx expires.
func (c *CoordinatorRuntime) WaitForAgents(ctx context.Context, taskTypes []contracts.TaskType) error {
	for {
		missing := c.missingTaskTypes(taskTypes)
		if len(missing) == 0 {
			return nil
		}
		changed := c.registry.Changed()
		// Re-check after obtaining channel to avoid missed wakeups.
		if missing = c.missingTaskTypes(taskTypes); len(missing) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("等待 Agent 超时：%s", strings.Join(missing, ", "))
		case <-changed:
		}
	}
}

func (c *CoordinatorRuntime) missingTaskTypes(taskTypes []contracts.TaskType) []string {
	var missing []string
	for _, tt := range taskTypes {
		if len(c.registry.FindAgents(string(tt))) == 0 {
			missing = append(missing, string(tt))
		}
	}
	return missing
}

// DefaultSubtasks returns the standard three subtasks in canonical presentation order.
func DefaultSubtasks() []contracts.Subtask {
	return []contracts.Subtask{
		{
			SubtaskID:          "install",
			TaskType:           contracts.TaskInstallDependencies,
			Description:        "提取 Python 版本、依赖和安装命令",
			MaterialScope:      []string{},
			OutputRequirements: map[string]any{},
			TimeoutSeconds:     120,
		},
		{
			SubtaskID:          "example",
			TaskType:           contracts.TaskMinimalExample,
			Description:        "提取最小运行示例、输入和预期输出",
			MaterialScope:      []string{},
			OutputRequirements: map[string]any{},
			TimeoutSeconds:     120,
		},
		{
			SubtaskID:          "issues",
			TaskType:           contracts.TaskCommonIssues,
			Description:        "整理常见问题及有来源的解决方法",
			MaterialScope:      []string{},
			OutputRequirements: map[string]any{},
			TimeoutSeconds:     120,
		},
	}
}

// Generate runs one complete announce -> bid -> award -> execute (with failover) -> aggregate flow.
func (c *CoordinatorRuntime) Generate(ctx context.Context, opts GenerateOptions) (GuideRun, error) {
	startedAt := time.Now().UTC()
	if opts.Preference == "" {
		opts.Preference = contracts.PreferenceCapabilityFirst
	}
	if opts.BidWindow <= 0 {
		opts.BidWindow = 2 * time.Second
	}
	if opts.AgentWaitTimeout <= 0 {
		opts.AgentWaitTimeout = 60 * time.Second
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 180 * time.Second
	}
	runID := opts.RunID
	if runID == "" {
		runID = uuid.NewString()
	}
	taskID := uuid.NewString()
	subtasks := DefaultSubtasks()

	rs := newRunState(runID, taskID, opts)
	c.mu.Lock()
	c.runs[taskID] = rs
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.runs, taskID)
		c.mu.Unlock()
	}()

	rs.emit(RunEvent{
		Type:    "run_started",
		Message: fmt.Sprintf("开始分析 %s @ %s (%s)", opts.RepositoryURL, opts.CommitSHA[:min(8, len(opts.CommitSHA))], opts.Preference),
		Data:    map[string]any{"repository_url": opts.RepositoryURL, "commit_sha": opts.CommitSHA, "preference": opts.Preference},
	})

	reqTypes := make([]contracts.TaskType, 0, len(subtasks))
	for _, st := range subtasks {
		reqTypes = append(reqTypes, st.TaskType)
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, opts.AgentWaitTimeout)
	err := c.WaitForAgents(waitCtx, reqTypes)
	waitCancel()
	if err != nil {
		return c.failedRun(rs, startedAt, err), err
	}

	// Collect unique online receivers covering the subtasks and record expected bid counts.
	receiverSet := make(map[string]struct{})
	for _, st := range subtasks {
		agents := c.registry.FindAgents(string(st.TaskType))
		rs.expectedBids[st.SubtaskID] = len(agents)
		for _, a := range agents {
			receiverSet[a.NodeID] = struct{}{}
		}
	}
	receivers := make([]string, 0, len(receiverSet))
	for id := range receiverSet {
		receivers = append(receivers, id)
	}
	sort.Strings(receivers)

	pref := opts.Preference
	capW, priceW := Weights(pref)
	announcement := contracts.TaskAnnouncement{
		TaskID:        taskID,
		RepositoryURL: opts.RepositoryURL,
		RepositoryRef: contracts.StrPtr(opts.CommitSHA),
		Preference:    &pref,
		Weights:       map[string]float64{"capability": capW, "price": priceW},
		BidWindowMs:   int(opts.BidWindow / time.Millisecond),
		Subtasks:      subtasks,
	}

	for _, receiver := range receivers {
		msg, err := c.newMessage(contracts.MessageTaskAnnounce, receiver, announcement, runID, taskID, "")
		if err != nil {
			return c.failedRun(rs, startedAt, err), err
		}
		if err := c.transport.Send(msg); err != nil {
			c.logger.Warn("coordinator.announce_send_failed", "receiver", receiver, "task_id", taskID, "error", err)
		}
	}
	rs.emit(RunEvent{
		Type:    "announced",
		Message: fmt.Sprintf("已向 %d 个节点公布 %d 个子任务，竞标窗口 %dms", len(receivers), len(subtasks), announcement.BidWindowMs),
		Data:    map[string]any{"receivers": receivers, "bid_window_ms": announcement.BidWindowMs},
	})

	// Wait for bid window (or early close once all announced receivers have responded).
	bidTimer := time.NewTimer(opts.BidWindow)
	if opts.EarlyBidClose {
		select {
		case <-ctx.Done():
			bidTimer.Stop()
			return c.failedRun(rs, startedAt, ctx.Err()), ctx.Err()
		case <-rs.allBidsReadyCh:
			bidTimer.Stop()
		case <-bidTimer.C:
		}
	} else {
		select {
		case <-ctx.Done():
			bidTimer.Stop()
			return c.failedRun(rs, startedAt, ctx.Err()), ctx.Err()
		case <-bidTimer.C:
		}
	}

	// Score bids and dispatch each subtask to its winning online agent.
	for _, st := range subtasks {
		rs.mu.Lock()
		rawBids := append([]BidCandidate(nil), rs.bids[st.SubtaskID]...)
		rs.mu.Unlock()
		if len(rawBids) == 0 {
			err := fmt.Errorf("子任务 %s 没有收到竞标", st.SubtaskID)
			return c.failedRun(rs, startedAt, err), err
		}
		ranked := RankCandidates(rawBids, opts.Preference)
		rs.mu.Lock()
		rs.bids[st.SubtaskID] = ranked
		tracker := &subtaskTracker{
			subtask: st,
			ranked:  ranked,
			nextIdx: 0,
		}
		rs.trackers[st.SubtaskID] = tracker
		rs.mu.Unlock()

		if err := c.dispatchNextCandidate(rs, tracker, ""); err != nil {
			return c.failedRun(rs, startedAt, err), err
		}
	}

	// Wait event-driven for all subtasks to complete (or timeout/cancel).
	execCtx, execCancel := context.WithTimeout(ctx, opts.Timeout)
	defer execCancel()

	for {
		rs.mu.Lock()
		doneCount := len(rs.results)
		rs.mu.Unlock()
		if doneCount >= len(subtasks) {
			break
		}
		select {
		case <-execCtx.Done():
			err := errors.New("等待 Agent 结果超时")
			if ctx.Err() != nil {
				err = ctx.Err()
			}
			return c.failedRun(rs, startedAt, err), err
		case <-rs.signalCh:
		}
	}

	finishedAt := time.Now().UTC()
	rs.mu.Lock()
	orderedResults := make([]contracts.TaskResult, 0, len(subtasks))
	for _, st := range subtasks {
		if res, ok := rs.results[st.SubtaskID]; ok {
			orderedResults = append(orderedResults, res)
		}
	}
	bidsCopy := make(map[string][]BidCandidate, len(rs.bids))
	for k, v := range rs.bids {
		bidsCopy[k] = append([]BidCandidate(nil), v...)
	}
	failoversCopy := append([]FailoverRecord(nil), rs.failovers...)
	rs.mu.Unlock()

	run := GuideRun{
		RunID:         runID,
		TaskID:        taskID,
		RepositoryURL: opts.RepositoryURL,
		CommitSHA:     opts.CommitSHA,
		Preference:    opts.Preference,
		Status:        "COMPLETED",
		Results:       orderedResults,
		Bids:          bidsCopy,
		Failovers:     failoversCopy,
		StartedAt:     startedAt,
		FinishedAt:    finishedAt,
		DurationMs:    finishedAt.Sub(startedAt).Milliseconds(),
	}
	run.Markdown = RenderMarkdown(run)

	rs.emit(RunEvent{
		Type:    "completed",
		Message: fmt.Sprintf("指南生成完成，共耗时 %dms", run.DurationMs),
		Data:    map[string]any{"duration_ms": run.DurationMs, "failovers": len(failoversCopy)},
	})
	return run, nil
}

func (c *CoordinatorRuntime) dispatchNextCandidate(rs *runState, tracker *subtaskTracker, failoverReason string) error {
	for {
		rs.mu.Lock()
		if tracker.done {
			rs.mu.Unlock()
			return nil
		}
		if tracker.nextIdx >= len(tracker.ranked) {
			rs.mu.Unlock()
			return fmt.Errorf("子任务 %s 没有可用的候选节点", tracker.subtask.SubtaskID)
		}
		cand := tracker.ranked[tracker.nextIdx]
		prevAgent := tracker.currentAgent
		tracker.nextIdx++
		tracker.currentAgent = cand.AgentID
		rs.mu.Unlock()

		assign := contracts.TaskAssignment{
			TaskID:             rs.taskID,
			SubtaskID:          tracker.subtask.SubtaskID,
			TaskType:           tracker.subtask.TaskType,
			Description:        tracker.subtask.Description,
			RepositoryURL:      rs.repositoryURL,
			CommitSHA:          rs.commitSHA,
			MaterialScope:      tracker.subtask.MaterialScope,
			OutputRequirements: tracker.subtask.OutputRequirements,
			TimeoutSeconds:     tracker.subtask.TimeoutSeconds,
		}
		msg, err := c.newMessage(contracts.MessageAssign, cand.AgentID, assign, rs.runID, rs.taskID, tracker.subtask.SubtaskID)
		if err != nil {
			return err
		}
		if err := c.transport.Send(msg); err != nil {
			c.logger.Warn("coordinator.assign_send_failed",
				"task_id", rs.taskID,
				"subtask_id", tracker.subtask.SubtaskID,
				"agent_id", cand.AgentID,
				"error", err,
			)
			if !rs.enableFailover {
				return err
			}
			failoverReason = "assign_send_failed"
			continue
		}

		if prevAgent != "" && failoverReason != "" {
			rec := FailoverRecord{
				SubtaskID: tracker.subtask.SubtaskID,
				FromAgent: prevAgent,
				ToAgent:   cand.AgentID,
				Reason:    failoverReason,
				Timestamp: time.Now().UTC(),
			}
			rs.mu.Lock()
			rs.failovers = append(rs.failovers, rec)
			rs.mu.Unlock()
			c.logger.Warn("coordinator.failover_dispatched",
				"task_id", rs.taskID,
				"subtask_id", tracker.subtask.SubtaskID,
				"from", prevAgent,
				"to", cand.AgentID,
				"reason", failoverReason,
			)
			rs.emit(RunEvent{
				Type:      "failover",
				SubtaskID: tracker.subtask.SubtaskID,
				AgentID:   cand.AgentID,
				Message:   fmt.Sprintf("子任务 %s 从 %s 故障转移至 %s（原因：%s）", tracker.subtask.SubtaskID, prevAgent, cand.AgentID, failoverReason),
				Data:      rec,
			})
		} else {
			c.logger.Info("coordinator.assigned",
				"task_id", rs.taskID,
				"subtask_id", tracker.subtask.SubtaskID,
				"agent_id", cand.AgentID,
				"score", cand.Score,
			)
			rs.emit(RunEvent{
				Type:      "assigned",
				SubtaskID: tracker.subtask.SubtaskID,
				AgentID:   cand.AgentID,
				Message:   fmt.Sprintf("子任务 %s 派发给 %s（综合分 %.1f）", tracker.subtask.SubtaskID, cand.AgentID, cand.Score),
				Data:      cand,
			})
		}
		return nil
	}
}

func (c *CoordinatorRuntime) onBid(_ context.Context, msg contracts.Message) error {
	var bid contracts.Bid
	if err := json.Unmarshal(msg.Payload, &bid); err != nil {
		return nil
	}
	taskID := contracts.DerefStr(msg.TaskID)
	if taskID == "" || contracts.DerefStr(msg.SubtaskID) != bid.SubtaskID {
		return nil
	}
	c.mu.RLock()
	rs := c.runs[taskID]
	c.mu.RUnlock()
	if rs == nil {
		return nil
	}

	rs.mu.Lock()
	if rs.seenBid[bid.SubtaskID] == nil {
		rs.seenBid[bid.SubtaskID] = make(map[string]struct{})
	}
	if _, dup := rs.seenBid[bid.SubtaskID][msg.Sender]; dup {
		rs.mu.Unlock()
		return nil
	}
	rs.seenBid[bid.SubtaskID][msg.Sender] = struct{}{}
	capW, priceW := Weights(rs.preference)
	cand := BidCandidate{
		AgentID: msg.Sender,
		Bid:     bid,
		Score:   capW*bid.CapabilityScore + priceW*(100.0-bid.Quote),
	}
	rs.bids[bid.SubtaskID] = append(rs.bids[bid.SubtaskID], cand)

	// Check if all expected bids from announced agents have arrived.
	if !rs.allBidsClosed && len(rs.expectedBids) > 0 {
		allReady := true
		for subID, want := range rs.expectedBids {
			if len(rs.bids[subID]) < want {
				allReady = false
				break
			}
		}
		if allReady {
			rs.allBidsClosed = true
			close(rs.allBidsReadyCh)
		}
	}
	rs.mu.Unlock()

	rs.emit(RunEvent{
		Type:      "bid_received",
		SubtaskID: bid.SubtaskID,
		AgentID:   msg.Sender,
		Message:   fmt.Sprintf("收到 %s 对 %s 的报价：能力=%.0f 报价=%.0f 得分=%.1f", msg.Sender, bid.SubtaskID, bid.CapabilityScore, bid.Quote, cand.Score),
		Data:      cand,
	})
	return nil
}

func (c *CoordinatorRuntime) onResult(_ context.Context, msg contracts.Message) error {
	var result contracts.TaskResult
	if err := json.Unmarshal(msg.Payload, &result); err != nil {
		return nil
	}
	if contracts.DerefStr(msg.TaskID) != result.TaskID || contracts.DerefStr(msg.SubtaskID) != result.SubtaskID {
		return nil
	}

	c.mu.RLock()
	rs := c.runs[result.TaskID]
	c.mu.RUnlock()
	if rs == nil {
		return nil
	}

	rs.mu.Lock()
	tracker := rs.trackers[result.SubtaskID]
	if tracker != nil {
		// Ignore stale results from a previously failed-over worker.
		if tracker.done || (tracker.currentAgent != "" && tracker.currentAgent != msg.Sender) {
			rs.mu.Unlock()
			return nil
		}
		// If retryable failure and a backup bidder exists, failover instead of finishing with FAILED.
		if rs.enableFailover && result.Status == contracts.ResultFailed && result.Error != nil && result.Error.Retryable && tracker.nextIdx < len(tracker.ranked) {
			reason := "retryable_failure:" + result.Error.Code
			rs.mu.Unlock()
			if err := c.dispatchNextCandidate(rs, tracker, reason); err == nil {
				return nil
			}
			// No backup bidder could be reached; accept the original failure result.
			rs.mu.Lock()
		}
		tracker.done = true
	}
	rs.results[result.SubtaskID] = result
	rs.mu.Unlock()

	rs.emit(RunEvent{
		Type:      "result_received",
		SubtaskID: result.SubtaskID,
		AgentID:   result.AgentID,
		Message:   fmt.Sprintf("节点 %s 完成 %s（状态=%s, fetch=%dms, model=%dms）", result.AgentID, result.SubtaskID, result.Status, result.FetchMs, result.ModelMs),
		Data:      map[string]any{"status": result.Status, "fetch_ms": result.FetchMs, "model_ms": result.ModelMs, "findings": len(result.Findings)},
	})
	rs.notify()
	return nil
}

func (c *CoordinatorRuntime) onDisconnect(nodeID string, _ uuid.UUID) {
	c.mu.RLock()
	activeRuns := make([]*runState, 0, len(c.runs))
	for _, rs := range c.runs {
		activeRuns = append(activeRuns, rs)
	}
	c.mu.RUnlock()

	for _, rs := range activeRuns {
		if !rs.enableFailover {
			continue
		}
		rs.mu.Lock()
		var affected []*subtaskTracker
		for _, tracker := range rs.trackers {
			if !tracker.done && tracker.currentAgent == nodeID {
				affected = append(affected, tracker)
			}
		}
		rs.mu.Unlock()

		for _, tracker := range affected {
			if err := c.dispatchNextCandidate(rs, tracker, "worker_disconnected"); err != nil {
				// No backup candidate left; mark subtask FAILED immediately instead of waiting for full timeout.
				rs.mu.Lock()
				if !tracker.done {
					tracker.done = true
					rs.results[tracker.subtask.SubtaskID] = contracts.TaskResult{
						TaskID:    rs.taskID,
						SubtaskID: tracker.subtask.SubtaskID,
						AgentID:   nodeID,
						Status:    contracts.ResultFailed,
						Findings:  []contracts.Finding{},
						Sources:   []contracts.Evidence{},
						Error: &contracts.TaskError{
							Code:      "WORKER_DISCONNECTED",
							Message:   fmt.Sprintf("Worker %s disconnected and no backup candidate remained", nodeID),
							Retryable: true,
						},
					}
				}
				rs.mu.Unlock()
				rs.notify()
			}
		}
	}
}

func (c *CoordinatorRuntime) failedRun(rs *runState, startedAt time.Time, err error) GuideRun {
	finishedAt := time.Now().UTC()
	rs.emit(RunEvent{
		Type:    "failed",
		Message: err.Error(),
	})
	return GuideRun{
		RunID:         rs.runID,
		TaskID:        rs.taskID,
		RepositoryURL: rs.repositoryURL,
		CommitSHA:     rs.commitSHA,
		Preference:    rs.preference,
		Status:        "FAILED",
		Results:       []contracts.TaskResult{},
		StartedAt:     startedAt,
		FinishedAt:    finishedAt,
		DurationMs:    finishedAt.Sub(startedAt).Milliseconds(),
		Error:         err.Error(),
	}
}

func (c *CoordinatorRuntime) newMessage(kind contracts.MessageType, receiver string, payload any, runID, taskID, subtaskID string) (contracts.Message, error) {
	msg, err := contracts.NewMessage(kind, c.transport.NodeID(), receiver, payload)
	if err != nil {
		return contracts.Message{}, err
	}
	return msg.WithIDs(contracts.StrPtr(runID), contracts.StrPtr(taskID), contracts.StrPtr(subtaskID)), nil
}
