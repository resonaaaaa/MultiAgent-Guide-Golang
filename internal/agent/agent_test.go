package agent

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/resonaaaaa/multiagent-guide/internal/llm"
	"github.com/resonaaaaa/multiagent-guide/internal/registry"
	"github.com/resonaaaaa/multiagent-guide/internal/repository"
	"github.com/resonaaaaa/multiagent-guide/internal/transport"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

var (
	workerTestSHA  = strings.Repeat("c", 40)
	workerTestRepo = "https://github.com/acme/demo"
)

type fakeRepo struct {
	mu          sync.Mutex
	paths       []repository.RepositoryPath
	files       map[string]string
	issues      []repository.RepositoryIssue
	listErr     error
	issueErr    error
	requested   []string
	issueReqs   []int
	closed      bool
	treeTrunc   bool
	readDelay   time.Duration
}

func (f *fakeRepo) ListPaths(_ context.Context) ([]repository.RepositoryPath, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.paths, nil
}

func (f *fakeRepo) ReadFile(ctx context.Context, path string) (repository.RepositoryFile, error) {
	if f.readDelay > 0 {
		select {
		case <-ctx.Done():
			return repository.RepositoryFile{}, ctx.Err()
		case <-time.After(f.readDelay):
		}
	}
	f.mu.Lock()
	f.requested = append(f.requested, path)
	content, ok := f.files[path]
	f.mu.Unlock()
	if !ok {
		return repository.RepositoryFile{}, &repository.Error{Code: "GITHUB_NOT_FOUND", Message: "not found"}
	}
	return repository.RepositoryFile{
		Path:    path,
		Content: content,
		URL:     workerTestRepo + "/blob/" + workerTestSHA + "/" + path,
	}, nil
}

func (f *fakeRepo) ListIssues(_ context.Context, limit int) ([]repository.RepositoryIssue, error) {
	f.mu.Lock()
	f.issueReqs = append(f.issueReqs, limit)
	f.mu.Unlock()
	if f.issueErr != nil {
		return nil, f.issueErr
	}
	if limit < len(f.issues) {
		return f.issues[:limit], nil
	}
	return f.issues, nil
}

func (f *fakeRepo) TreeTruncated() bool { return f.treeTrunc }
func (f *fakeRepo) Close() error        { f.closed = true; return nil }

type fakeLLM struct {
	mu        sync.Mutex
	responses []any
	calls     [][2]string
}

func (f *fakeLLM) CompleteJSON(_ context.Context, sys, user string) (map[string]any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, [2]string{sys, user})
	resp := f.responses[0]
	f.responses = f.responses[1:]
	if err, ok := resp.(error); ok {
		return nil, err
	}
	return resp.(map[string]any), nil
}

func (f *fakeLLM) Close() error { return nil }

func loadRoleConfig(t *testing.T, role string) WorkerConfig {
	t.Helper()
	cfg, err := LoadConfig(filepath.Join("..", "..", "configs", "agent-"+role+".json"))
	if err != nil {
		t.Fatalf("LoadConfig(%s): %v", role, err)
	}
	return cfg
}

func makeAssign(tt contracts.TaskType) contracts.TaskAssignment {
	return contracts.TaskAssignment{
		TaskID:         "task-1",
		SubtaskID:      "sub-1",
		TaskType:       tt,
		RepositoryURL:  workerTestRepo,
		CommitSHA:      workerTestSHA,
		TimeoutSeconds: 30,
	}
}

func TestWorkerBDependencyPromptAndDeterministicS1Order(t *testing.T) {
	cfg := loadRoleConfig(t, "b")
	repo := &fakeRepo{
		paths: []repository.RepositoryPath{
			rp("README.md", 120),
			rp("pyproject.toml", 150),
			rp("requirements.txt", 20),
			rp("docs/installation.md", 80),
			rp("LICENSE", 50),
		},
		files: map[string]string{
			"README.md":            "# Demo\n## Installation\npip install -e .\n",
			"pyproject.toml":       "[project]\nrequires-python = '>=3.10'\n",
			"requirements.txt":     "httpx==0.29.0\n",
			"docs/installation.md": "# Install\nUse a virtual environment.\n",
		},
	}
	completer := &fakeLLM{
		responses: []any{
			map[string]any{
				"findings": []map[string]any{
					{"text": "项目要求 Python >= 3.10", "citations": []map[string]any{{"source_id": "S2", "locator": "L2-L2"}}},
					{"text": "安装命令 pip install -e .", "citations": []map[string]any{{"source_id": "S1", "locator": "L3-L3"}}},
				},
			},
		},
	}
	agents := CreateAgents(cfg, completer, func(_, _ string) (repository.Reader, error) { return repo, nil })
	res := agents[contracts.TaskInstallDependencies].Execute(context.Background(), makeAssign(contracts.TaskInstallDependencies))

	if res.Status != contracts.ResultSucceeded || res.AgentID != "agent-b" || len(res.Findings) != 2 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if res.Sources[0].Source != workerTestRepo+"/blob/"+workerTestSHA+"/pyproject.toml" {
		t.Fatalf("S2 should map to pyproject.toml, got %s", res.Sources[0].Source)
	}
	if !repo.closed {
		t.Fatal("repository should be closed")
	}
	userPrompt := completer.calls[0][1]
	if !strings.Contains(userPrompt, "[资料 S1] 文件: README.md") || !strings.Contains(userPrompt, "[资料 S2] 文件: pyproject.toml") {
		t.Fatalf("prompt missing deterministic S1/S2 ordering: %s", userPrompt)
	}
}

func TestWorkerDDegradesToPartialAndRetryInvalidCitation(t *testing.T) {
	// Node D degrades to PARTIAL when GitHub Issues fail.
	repoD := &fakeRepo{
		paths:    []repository.RepositoryPath{rp("README.md", 100)},
		files:    map[string]string{"README.md": "# Demo\n## FAQ\nKnown issue.\n"},
		issueErr: &repository.Error{Code: "GITHUB_RATE_LIMITED", Message: "rate limit", Retryable: true},
	}
	llmD := &fakeLLM{
		responses: []any{
			map[string]any{"findings": []map[string]any{{"text": "文档仅包含少量 FAQ", "citations": []map[string]any{{"source_id": "S1", "locator": "L1-L3"}}}}},
		},
	}
	agentD := CreateAgents(loadRoleConfig(t, "d"), llmD, func(_, _ string) (repository.Reader, error) { return repoD, nil })[contracts.TaskCommonIssues]
	resD := agentD.Execute(context.Background(), makeAssign(contracts.TaskCommonIssues))
	if resD.Status != contracts.ResultPartial || resD.Error != nil {
		t.Fatalf("expected PARTIAL on issue error, got %+v", resD)
	}

	// Invalid citation triggers corrective retry with feedback.
	repoC := &fakeRepo{
		paths: []repository.RepositoryPath{rp("README.md", 100)},
		files: map[string]string{"README.md": "# Demo\npip install demo\n"},
	}
	llmC := &fakeLLM{
		responses: []any{
			map[string]any{"findings": []map[string]any{{"text": "错误引用", "citations": []map[string]any{{"source_id": "S99", "locator": "L1"}}}}},
			map[string]any{"findings": []map[string]any{{"text": "正确引用", "citations": []map[string]any{{"source_id": "S1", "locator": "L2"}}}}},
		},
	}
	agentC := CreateAgents(loadRoleConfig(t, "c"), llmC, func(_, _ string) (repository.Reader, error) { return repoC, nil })[contracts.TaskMinimalExample]
	resC := agentC.Execute(context.Background(), makeAssign(contracts.TaskMinimalExample))
	if resC.Status != contracts.ResultSucceeded || len(llmC.calls) != 2 || !strings.Contains(llmC.calls[1][1], "S99") {
		t.Fatalf("expected corrective retry success, got res=%+v calls=%d", resC, len(llmC.calls))
	}

	// LLM error produces FAILED with error code.
	llmErr := &fakeLLM{
		responses: []any{&llm.Error{Code: "LLM_TIMEOUT", Message: "timeout", Retryable: true}},
	}
	agentB := CreateAgents(loadRoleConfig(t, "b"), llmErr, func(_, _ string) (repository.Reader, error) { return repoC, nil })[contracts.TaskInstallDependencies]
	resErr := agentB.Execute(context.Background(), makeAssign(contracts.TaskInstallDependencies))
	if resErr.Status != contracts.ResultFailed || resErr.Error == nil || resErr.Error.Code != "LLM_TIMEOUT" {
		t.Fatalf("expected LLM_TIMEOUT failure, got %+v", resErr)
	}
}

type stubExecutor struct {
	name    string
	mu      *sync.Mutex
	order   *[]string
	started chan struct{}
	gate    chan struct{}
}

func (s *stubExecutor) Execute(_ context.Context, assign contracts.TaskAssignment) contracts.TaskResult {
	if s.mu != nil && s.order != nil {
		s.mu.Lock()
		*s.order = append(*s.order, s.name)
		s.mu.Unlock()
	}
	if s.started != nil {
		select {
		case <-s.started:
		default:
			close(s.started)
		}
	}
	if s.gate != nil {
		<-s.gate
	}
	return contracts.TaskResult{
		TaskID:    assign.TaskID,
		SubtaskID: assign.SubtaskID,
		AgentID:   "agent-b",
		Status:    contracts.ResultSucceeded,
		Findings:  []contracts.Finding{{ID: "f1", Text: s.name + " completed", SourceIDs: []string{}}},
		Sources:   []contracts.Evidence{},
		FetchMs:   11,
		ModelMs:   22,
	}
}

func TestAgentRuntimeRegistrationBiddingQueueAndMalformedAssignment(t *testing.T) {
	srv := transport.NewTCPServer("127.0.0.1", 0, transport.WithServerIOTimeout(2*time.Second))
	reg := registry.NewNodeRegistry(srv)
	bidsCh := make(chan contracts.Message, 8)
	resultsCh := make(chan contracts.Message, 8)
	srv.RegisterHandler(contracts.MessageBid, func(_ context.Context, msg contracts.Message) error {
		bidsCh <- msg
		return nil
	})
	srv.RegisterHandler(contracts.MessageResult, func(_ context.Context, msg contracts.Message) error {
		resultsCh <- msg
		return nil
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer srv.Close()

	cfg := loadRoleConfig(t, "b")
	cfg.CoordinatorHost = "127.0.0.1"
	cfg.CoordinatorPort = srv.TCPAddr().Port
	cfg.ReconnectDelaySeconds = 0.05
	cfg.HeartbeatIntervalSeconds = 0.5

	var orderMu sync.Mutex
	var order []string
	started := make(chan struct{})
	gate := make(chan struct{})
	rt, err := NewAgentRuntime(cfg, map[contracts.TaskType]AgentExecutor{
		contracts.TaskInstallDependencies: &stubExecutor{name: "install", mu: &orderMu, order: &order, started: started, gate: gate},
		contracts.TaskMinimalExample:      &stubExecutor{name: "minimal", mu: &orderMu, order: &order},
	})
	if err != nil {
		t.Fatalf("NewAgentRuntime: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rt.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer waitCancel()
	if err := rt.WaitRegistered(waitCtx); err != nil {
		t.Fatalf("WaitRegistered: %v", err)
	}

	// Wait until READY in registry.
	for i := 0; i < 100; i++ {
		if n, ok := reg.GetNode("agent-b"); ok && n.Status == registry.StatusReady {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	node, _ := reg.GetNode("agent-b")
	if node.Status != registry.StatusReady || !slices.Contains(node.Capability.SupportedTasks, "INSTALL_DEPENDENCIES") {
		t.Fatalf("expected READY agent-b, got %+v", node)
	}

	// Announce 3 subtasks; agent-b should bid on 2.
	pref := contracts.PreferenceCostFirst
	ann := contracts.TaskAnnouncement{
		TaskID:        "task-1",
		RepositoryURL: workerTestRepo,
		RepositoryRef: contracts.StrPtr("main"),
		Preference:    &pref,
		BidWindowMs:   2000,
		Subtasks: []contracts.Subtask{
			{SubtaskID: "sub-install", TaskType: contracts.TaskInstallDependencies},
			{SubtaskID: "sub-minimal", TaskType: contracts.TaskMinimalExample},
			{SubtaskID: "sub-issues", TaskType: contracts.TaskCommonIssues},
		},
	}
	annMsg, _ := contracts.NewMessage(contracts.MessageTaskAnnounce, "coordinator", "agent-b", ann)
	annMsg = annMsg.WithIDs(contracts.StrPtr("run-1"), contracts.StrPtr("task-1"), nil)
	if err := srv.Send(annMsg); err != nil {
		t.Fatalf("send TASK_ANNOUNCE: %v", err)
	}

	gotBids := make(map[string]contracts.Bid)
	for i := 0; i < 2; i++ {
		select {
		case m := <-bidsCh:
			var b contracts.Bid
			_ = m.DecodePayload(&b)
			gotBids[b.SubtaskID] = b
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for bids")
		}
	}
	if gotBids["sub-install"].CapabilityScore != 95 || gotBids["sub-minimal"].Quote != 15 {
		t.Fatalf("unexpected bids: %+v", gotBids)
	}

	// Send two assignments while the first is gated; both should execute in order.
	a1 := contracts.TaskAssignment{TaskID: "task-1", SubtaskID: "sub-install", TaskType: contracts.TaskInstallDependencies, RepositoryURL: workerTestRepo, CommitSHA: workerTestSHA, TimeoutSeconds: 30}
	a2 := contracts.TaskAssignment{TaskID: "task-1", SubtaskID: "sub-minimal", TaskType: contracts.TaskMinimalExample, RepositoryURL: workerTestRepo, CommitSHA: workerTestSHA, TimeoutSeconds: 30}
	m1, _ := contracts.NewMessage(contracts.MessageAssign, "coordinator", "agent-b", a1)
	m1 = m1.WithIDs(contracts.StrPtr("run-1"), contracts.StrPtr("task-1"), contracts.StrPtr("sub-install"))
	m2, _ := contracts.NewMessage(contracts.MessageAssign, "coordinator", "agent-b", a2)
	m2 = m2.WithIDs(contracts.StrPtr("run-1"), contracts.StrPtr("task-1"), contracts.StrPtr("sub-minimal"))

	_ = srv.Send(m1)
	<-started
	_ = srv.Send(m2)
	time.Sleep(30 * time.Millisecond)
	close(gate)

	r1 := <-resultsCh
	r2 := <-resultsCh
	if contracts.DerefStr(r1.SubtaskID) != "sub-install" || contracts.DerefStr(r2.SubtaskID) != "sub-minimal" {
		t.Fatalf("unexpected result order: %v, %v", contracts.DerefStr(r1.SubtaskID), contracts.DerefStr(r2.SubtaskID))
	}

	// Malformed assignment returns FAILED INVALID_ASSIGNMENT.
	badMsg, _ := contracts.NewMessage(contracts.MessageAssign, "coordinator", "agent-b", map[string]any{
		"task_id": "task-bad", "subtask_id": "sub-bad", "task_type": "INSTALL_DEPENDENCIES",
	})
	badMsg = badMsg.WithIDs(contracts.StrPtr("run-1"), contracts.StrPtr("task-bad"), contracts.StrPtr("sub-bad"))
	_ = srv.Send(badMsg)

	badResMsg := <-resultsCh
	var badRes contracts.TaskResult
	_ = badResMsg.DecodePayload(&badRes)
	if badRes.Status != contracts.ResultFailed || badRes.Error == nil || badRes.Error.Code != "INVALID_ASSIGNMENT" {
		t.Fatalf("expected INVALID_ASSIGNMENT, got %+v", badRes)
	}
}
