package coordinator

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/resonaaaaa/multiagent-guide/internal/agent"
	"github.com/resonaaaaa/multiagent-guide/internal/registry"
	"github.com/resonaaaaa/multiagent-guide/internal/transport"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

var coordTestSHA = strings.Repeat("a", 40)

func TestSelectWinnerCostFirstCapabilityFirstTieBreakAndEmpty(t *testing.T) {
	cands := []BidCandidate{
		{AgentID: "agent-b", Bid: contracts.Bid{SubtaskID: "example", CapabilityScore: 70, Quote: 15}},
		{AgentID: "agent-c", Bid: contracts.Bid{SubtaskID: "example", CapabilityScore: 95, Quote: 45}},
	}
	w, err := SelectWinner(cands, contracts.PreferenceCostFirst)
	if err != nil || w != "agent-b" {
		t.Fatalf("cost_first: got (%q, %v), want agent-b", w, err)
	}
	w, err = SelectWinner(cands, contracts.PreferenceCapabilityFirst)
	if err != nil || w != "agent-c" {
		t.Fatalf("capability_first: got (%q, %v), want agent-c", w, err)
	}

	// Tie-breaking must pick lexicographically greater agent_id (matching Python max()).
	tie := []BidCandidate{
		{AgentID: "agent-a", Bid: contracts.Bid{SubtaskID: "example", CapabilityScore: 80, Quote: 20}},
		{AgentID: "agent-z", Bid: contracts.Bid{SubtaskID: "example", CapabilityScore: 80, Quote: 20}},
	}
	w, err = SelectWinner(tie, contracts.PreferenceCapabilityFirst)
	if err != nil || w != "agent-z" {
		t.Fatalf("tie-break: got (%q, %v), want agent-z", w, err)
	}

	if _, err := SelectWinner(nil, contracts.PreferenceCostFirst); err == nil {
		t.Fatal("expected error for empty bids")
	}
}

func TestRenderMarkdownCanonicalSectionOrderAndSources(t *testing.T) {
	loc := "L1-L3"
	run := GuideRun{
		RunID:         "run-1",
		TaskID:        "task-1",
		RepositoryURL: "https://example.test/repo",
		CommitSHA:     coordTestSHA,
		Results: []contracts.TaskResult{
			// Deliberately out of order to verify install -> example -> issues.
			{TaskID: "task-1", SubtaskID: "issues", AgentID: "agent-d", Status: contracts.ResultSucceeded, Findings: []contracts.Finding{{ID: "f1", Text: "常见问题1"}}},
			{TaskID: "task-1", SubtaskID: "example", AgentID: "agent-c", Status: contracts.ResultSucceeded, Findings: []contracts.Finding{{ID: "f1", Text: "最小示例1"}}},
			{
				TaskID:    "task-1",
				SubtaskID: "install",
				AgentID:   "agent-b",
				Status:    contracts.ResultSucceeded,
				Findings:  []contracts.Finding{{ID: "f1", Text: "使用 pip 安装", SourceIDs: []string{"e1"}}},
				Sources:   []contracts.Evidence{{ID: "e1", Source: "https://example.test/blob/abc/README.md", Locator: &loc, Claim: "安装说明"}},
			},
		},
	}
	md := RenderMarkdown(run)
	iInstall := strings.Index(md, "## 安装与依赖")
	iExample := strings.Index(md, "## 最小运行示例")
	iIssues := strings.Index(md, "## 常见问题")
	if !(iInstall >= 0 && iInstall < iExample && iExample < iIssues) {
		t.Fatalf("markdown sections out of order:\n%s", md)
	}
	if !strings.Contains(md, "使用 pip 安装") || !strings.Contains(md, "https://example.test/blob/abc/README.md") || !strings.Contains(md, "`agent-b`") {
		t.Fatalf("missing expected markdown content:\n%s", md)
	}
}

type funcExecutor func(ctx context.Context, assign contracts.TaskAssignment) contracts.TaskResult

func (f funcExecutor) Execute(ctx context.Context, assign contracts.TaskAssignment) contracts.TaskResult {
	return f(ctx, assign)
}

func startWorker(t *testing.T, port int, nodeID string, role agent.WorkerRole, bids map[contracts.TaskType]agent.BidPolicy, execs map[contracts.TaskType]agent.AgentExecutor) (context.CancelFunc, *agent.AgentRuntime) {
	t.Helper()
	cfg := agent.DefaultWorkerConfig()
	cfg.NodeID = nodeID
	cfg.Role = role
	cfg.Name = nodeID
	cfg.Description = nodeID
	cfg.CoordinatorHost = "127.0.0.1"
	cfg.CoordinatorPort = port
	cfg.ReconnectDelaySeconds = 0.05
	cfg.HeartbeatIntervalSeconds = 0.5
	cfg.Bids = bids
	rt, err := agent.NewAgentRuntime(cfg, execs)
	if err != nil {
		t.Fatalf("NewAgentRuntime(%s): %v", nodeID, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = rt.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer waitCancel()
	if err := rt.WaitRegistered(waitCtx); err != nil {
		t.Fatalf("worker %s WaitRegistered: %v", nodeID, err)
	}
	return cancel, rt
}

func TestCoordinatorFailoverOnDisconnectAndRetryableFailure(t *testing.T) {
	srv := transport.NewTCPServer("127.0.0.1", 0, transport.WithServerIOTimeout(2*time.Second))
	reg := registry.NewNodeRegistry(srv)
	coord := NewCoordinatorRuntime(srv, reg)
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer srv.Close()
	port := srv.TCPAddr().Port

	// Agent B handles install + backup example.
	startWorker(t, port, "agent-b", agent.RoleB,
		map[contracts.TaskType]agent.BidPolicy{
			contracts.TaskInstallDependencies: {CapabilityScore: 95, Quote: 20},
			contracts.TaskMinimalExample:      {CapabilityScore: 70, Quote: 15},
		},
		map[contracts.TaskType]agent.AgentExecutor{
			contracts.TaskInstallDependencies: funcExecutor(func(_ context.Context, a contracts.TaskAssignment) contracts.TaskResult {
				return contracts.TaskResult{TaskID: a.TaskID, SubtaskID: a.SubtaskID, AgentID: "agent-b", Status: contracts.ResultSucceeded, Findings: []contracts.Finding{{ID: "f1", Text: "pip install ok"}}}
			}),
			contracts.TaskMinimalExample: funcExecutor(func(_ context.Context, a contracts.TaskAssignment) contracts.TaskResult {
				return contracts.TaskResult{TaskID: a.TaskID, SubtaskID: a.SubtaskID, AgentID: "agent-b", Status: contracts.ResultSucceeded, Findings: []contracts.Finding{{ID: "f1", Text: "fallback minimal example from B"}}}
			}),
		},
	)

	// Agent C wins capability_first for example, then returns a retryable failure -> triggers failover to B!
	startWorker(t, port, "agent-c", agent.RoleC,
		map[contracts.TaskType]agent.BidPolicy{
			contracts.TaskMinimalExample: {CapabilityScore: 95, Quote: 45},
		},
		map[contracts.TaskType]agent.AgentExecutor{
			contracts.TaskMinimalExample: funcExecutor(func(_ context.Context, a contracts.TaskAssignment) contracts.TaskResult {
				return contracts.TaskResult{
					TaskID:    a.TaskID,
					SubtaskID: a.SubtaskID,
					AgentID:   "agent-c",
					Status:    contracts.ResultFailed,
					Error:     &contracts.TaskError{Code: "LLM_TIMEOUT", Message: "upstream timeout", Retryable: true},
				}
			}),
		},
	)

	// Agent D handles issues.
	startWorker(t, port, "agent-d", agent.RoleD,
		map[contracts.TaskType]agent.BidPolicy{
			contracts.TaskCommonIssues: {CapabilityScore: 90, Quote: 20},
		},
		map[contracts.TaskType]agent.AgentExecutor{
			contracts.TaskCommonIssues: funcExecutor(func(_ context.Context, a contracts.TaskAssignment) contracts.TaskResult {
				return contracts.TaskResult{TaskID: a.TaskID, SubtaskID: a.SubtaskID, AgentID: "agent-d", Status: contracts.ResultSucceeded, Findings: []contracts.Finding{{ID: "f1", Text: "常见错误已整理"}}}
			}),
		},
	)

	// Wait until all 3 nodes are READY in registry.
	deadline := time.Now().Add(3 * time.Second)
	for len(reg.ListNodes(true)) < 3 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	for time.Now().Before(deadline) {
		if len(reg.FindAgents(string(contracts.TaskMinimalExample))) == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	run, err := coord.Generate(context.Background(), GenerateOptions{
		RepositoryURL: "https://github.com/acme/demo",
		CommitSHA:     coordTestSHA,
		Preference:    contracts.PreferenceCapabilityFirst,
		BidWindow:     500 * time.Millisecond,
		EarlyBidClose: true,
		Timeout:       5 * time.Second,
	})
	if err != nil {
		t.Fatalf("Generate failed: %v", err)
	}
	if len(run.Failovers) != 1 || run.Failovers[0].FromAgent != "agent-c" || run.Failovers[0].ToAgent != "agent-b" {
		t.Fatalf("expected failover agent-c -> agent-b, got %+v", run.Failovers)
	}
	// Example section should now be SUCCEEDED by backup agent-b!
	if run.Results[1].SubtaskID != "example" || run.Results[1].AgentID != "agent-b" || run.Results[1].Status != contracts.ResultSucceeded {
		t.Fatalf("expected failover result from agent-b, got %+v", run.Results[1])
	}
}

func TestCoordinatorFailoverOnWorkerDisconnect(t *testing.T) {
	srv := transport.NewTCPServer("127.0.0.1", 0, transport.WithServerIOTimeout(2*time.Second))
	reg := registry.NewNodeRegistry(srv)
	coord := NewCoordinatorRuntime(srv, reg)
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer srv.Close()
	port := srv.TCPAddr().Port

	startWorker(t, port, "agent-b", agent.RoleB,
		map[contracts.TaskType]agent.BidPolicy{
			contracts.TaskInstallDependencies: {CapabilityScore: 95, Quote: 20},
			contracts.TaskMinimalExample:      {CapabilityScore: 70, Quote: 15},
		},
		map[contracts.TaskType]agent.AgentExecutor{
			contracts.TaskInstallDependencies: funcExecutor(func(_ context.Context, a contracts.TaskAssignment) contracts.TaskResult {
				return contracts.TaskResult{TaskID: a.TaskID, SubtaskID: a.SubtaskID, AgentID: "agent-b", Status: contracts.ResultSucceeded, Findings: []contracts.Finding{{ID: "f1", Text: "install ok"}}}
			}),
			contracts.TaskMinimalExample: funcExecutor(func(_ context.Context, a contracts.TaskAssignment) contracts.TaskResult {
				return contracts.TaskResult{TaskID: a.TaskID, SubtaskID: a.SubtaskID, AgentID: "agent-b", Status: contracts.ResultSucceeded, Findings: []contracts.Finding{{ID: "f1", Text: "disconnect failover from B"}}}
			}),
		},
	)

	cStarted := make(chan struct{})
	var cancelC context.CancelFunc
	cancelC, _ = startWorker(t, port, "agent-c", agent.RoleC,
		map[contracts.TaskType]agent.BidPolicy{
			contracts.TaskMinimalExample: {CapabilityScore: 95, Quote: 45},
		},
		map[contracts.TaskType]agent.AgentExecutor{
			contracts.TaskMinimalExample: funcExecutor(func(ctx context.Context, a contracts.TaskAssignment) contracts.TaskResult {
				close(cStarted)
				<-ctx.Done()
				return contracts.TaskResult{TaskID: a.TaskID, SubtaskID: a.SubtaskID, AgentID: "agent-c", Status: contracts.ResultFailed}
			}),
		},
	)
	go func() {
		<-cStarted
		cancelC() // Kill agent-c mid-execution!
	}()

	startWorker(t, port, "agent-d", agent.RoleD,
		map[contracts.TaskType]agent.BidPolicy{
			contracts.TaskCommonIssues: {CapabilityScore: 90, Quote: 20},
		},
		map[contracts.TaskType]agent.AgentExecutor{
			contracts.TaskCommonIssues: funcExecutor(func(_ context.Context, a contracts.TaskAssignment) contracts.TaskResult {
				return contracts.TaskResult{TaskID: a.TaskID, SubtaskID: a.SubtaskID, AgentID: "agent-d", Status: contracts.ResultSucceeded, Findings: []contracts.Finding{{ID: "f1", Text: "issues ok"}}}
			}),
		},
	)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(reg.FindAgents(string(contracts.TaskMinimalExample))) == 2 && len(reg.FindAgents(string(contracts.TaskCommonIssues))) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	run, err := coord.Generate(context.Background(), GenerateOptions{
		RepositoryURL: "https://github.com/acme/demo",
		CommitSHA:     coordTestSHA,
		Preference:    contracts.PreferenceCapabilityFirst,
		BidWindow:     500 * time.Millisecond,
		EarlyBidClose: true,
		Timeout:       5 * time.Second,
	})
	if err != nil {
		t.Fatalf("Generate failed: %v", err)
	}
	if len(run.Failovers) != 1 || run.Failovers[0].Reason != "worker_disconnected" || run.Failovers[0].ToAgent != "agent-b" {
		t.Fatalf("expected worker_disconnected failover to agent-b, got %+v", run.Failovers)
	}
	if run.Results[1].AgentID != "agent-b" || run.Results[1].Status != contracts.ResultSucceeded {
		t.Fatalf("expected backup agent-b to complete example, got %+v", run.Results[1])
	}
}

func TestHTTPServiceSubmitSSEAndMarkdown(t *testing.T) {
	srv := transport.NewTCPServer("127.0.0.1", 0, transport.WithServerIOTimeout(2*time.Second))
	reg := registry.NewNodeRegistry(srv)
	coord := NewCoordinatorRuntime(srv, reg)
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer srv.Close()
	port := srv.TCPAddr().Port

	startWorker(t, port, "agent-b", agent.RoleB,
		map[contracts.TaskType]agent.BidPolicy{
			contracts.TaskInstallDependencies: {CapabilityScore: 95, Quote: 20},
			contracts.TaskMinimalExample:      {CapabilityScore: 70, Quote: 15},
		},
		map[contracts.TaskType]agent.AgentExecutor{
			contracts.TaskInstallDependencies: funcExecutor(func(_ context.Context, a contracts.TaskAssignment) contracts.TaskResult {
				return contracts.TaskResult{TaskID: a.TaskID, SubtaskID: a.SubtaskID, AgentID: "agent-b", Status: contracts.ResultSucceeded, Findings: []contracts.Finding{{ID: "f1", Text: "pip install demo"}}}
			}),
			contracts.TaskMinimalExample: funcExecutor(func(_ context.Context, a contracts.TaskAssignment) contracts.TaskResult {
				return contracts.TaskResult{TaskID: a.TaskID, SubtaskID: a.SubtaskID, AgentID: "agent-b", Status: contracts.ResultSucceeded, Findings: []contracts.Finding{{ID: "f1", Text: "python -m demo"}}}
			}),
		},
	)
	startWorker(t, port, "agent-d", agent.RoleD,
		map[contracts.TaskType]agent.BidPolicy{
			contracts.TaskCommonIssues: {CapabilityScore: 90, Quote: 20},
		},
		map[contracts.TaskType]agent.AgentExecutor{
			contracts.TaskCommonIssues: funcExecutor(func(_ context.Context, a contracts.TaskAssignment) contracts.TaskResult {
				return contracts.TaskResult{TaskID: a.TaskID, SubtaskID: a.SubtaskID, AgentID: "agent-d", Status: contracts.ResultSucceeded, Findings: []contracts.Finding{{ID: "f1", Text: "FAQ 说明"}}}
			}),
		},
	)

	httpSvc := NewHTTPService(coord, reg, func(_ context.Context, _, _ string) (string, error) {
		return coordTestSHA, nil
	})
	ts := httptest.NewServer(httpSvc.Handler())
	defer ts.Close()

	// Wait for READY nodes.
	for i := 0; i < 100; i++ {
		if len(reg.FindAgents(string(contracts.TaskInstallDependencies))) > 0 && len(reg.FindAgents(string(contracts.TaskCommonIssues))) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Submit async guide run.
	body := `{"repository_url":"https://github.com/acme/demo","ref":"main","preference":"cost_first","bid_window_ms":300}`
	resp, err := http.Post(ts.URL+"/api/v1/guides", "application/json", bytes.NewBufferString(body))
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/v1/guides failed: resp=%v err=%v", resp, err)
	}
	var accepted map[string]string
	_ = json.NewDecoder(resp.Body).Decode(&accepted)
	_ = resp.Body.Close()
	runID := accepted["run_id"]
	if runID == "" {
		t.Fatal("missing run_id")
	}

	// Stream SSE events until completed.
	sseResp, err := http.Get(ts.URL + "/api/v1/guides/" + runID + "/events")
	if err != nil || sseResp.StatusCode != http.StatusOK {
		t.Fatalf("GET events failed: resp=%v err=%v", sseResp, err)
	}
	defer sseResp.Body.Close()

	scanner := bufio.NewScanner(sseResp.Body)
	var sawCompleted bool
	for scanner.Scan() {
		line := scanner.Text()
		if line == "event: completed" {
			sawCompleted = true
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("error reading SSE: %v", err)
	}
	if !sawCompleted {
		t.Fatal("did not receive completed SSE event")
	}

	// Fetch markdown endpoint.
	mdResp, err := http.Get(ts.URL + "/api/v1/guides/" + runID + "/markdown")
	if err != nil || mdResp.StatusCode != http.StatusOK {
		t.Fatalf("GET markdown failed: %v", err)
	}
	defer mdResp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(mdResp.Body)
	if !strings.Contains(buf.String(), "pip install demo") || !strings.Contains(buf.String(), "## 安装与依赖") {
		t.Fatalf("unexpected markdown:\n%s", buf.String())
	}
}
