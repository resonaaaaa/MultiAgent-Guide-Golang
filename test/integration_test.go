package integration_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/resonaaaaa/multiagent-guide/internal/agent"
	"github.com/resonaaaaa/multiagent-guide/internal/coordinator"
	"github.com/resonaaaaa/multiagent-guide/internal/llm"
	"github.com/resonaaaaa/multiagent-guide/internal/protocol"
	"github.com/resonaaaaa/multiagent-guide/internal/registry"
	"github.com/resonaaaaa/multiagent-guide/internal/transport"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

var e2eSHA = strings.Repeat("e", 40)

func mockGitHubServer(t *testing.T) *httptest.Server {
	t.Helper()
	files := map[string]string{
		"README.md":               "# Demo\n## Install\npip install demo\n## Quickstart\npython examples/minimal.py\n",
		"pyproject.toml":          "[project]\nrequires-python = '>=3.11'\ndependencies = ['httpx']\n",
		"examples/minimal.py":     "import demo\nprint(demo.run())\n",
		"docs/troubleshooting.md": "# Troubleshooting\nIf ImportError occurs, install in a venv.\n",
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/repos/acme/demo/git/trees/"+e2eSHA:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha": e2eSHA,
				"tree": []map[string]any{
					{"path": "README.md", "type": "blob", "size": len(files["README.md"])},
					{"path": "pyproject.toml", "type": "blob", "size": len(files["pyproject.toml"])},
					{"path": "examples/minimal.py", "type": "blob", "size": len(files["examples/minimal.py"])},
					{"path": "docs/troubleshooting.md", "type": "blob", "size": len(files["docs/troubleshooting.md"])},
				},
				"truncated": false,
			})
		case strings.HasPrefix(r.URL.Path, "/repos/acme/demo/contents/"):
			rel := strings.TrimPrefix(r.URL.Path, "/repos/acme/demo/contents/")
			if body, ok := files[rel]; ok {
				_, _ = w.Write([]byte(body))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case r.URL.Path == "/repos/acme/demo/issues":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"number":   7,
					"title":    "ImportError on startup",
					"body":     "ModuleNotFoundError when running without venv",
					"state":    "open",
					"labels":   []map[string]any{{"name": "bug"}},
					"html_url": "https://github.com/acme/demo/issues/7",
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}

func mockDeepSeekServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		sys := ""
		if len(req.Messages) > 0 {
			sys = req.Messages[0].Content
		}
		var reply string
		switch {
		case strings.Contains(sys, "安装与依赖专家"):
			reply = `{"findings":[{"text":"要求 Python >= 3.11，使用 pip install demo 安装","citations":[{"source_id":"S2","locator":"L2-L2"},{"source_id":"S1","locator":"L3-L3"}]}]}`
		case strings.Contains(sys, "最小示例专家"):
			reply = `{"findings":[{"text":"深度核对 examples/minimal.py 后，运行 python examples/minimal.py","citations":[{"source_id":"S3","locator":"L1-L2"}]}]}`
		case strings.Contains(sys, "低成本最小示例"):
			reply = `{"findings":[{"text":"根据 README 快速开始运行 python examples/minimal.py","citations":[{"source_id":"S1","locator":"L5-L5"}]}]}`
		default:
			reply = `{"findings":[{"text":"有用户报告缺少虚拟环境时触发 ImportError，建议按排查文档在 venv 中安装","citations":[{"source_id":"I1","locator":"Issue #7"},{"source_id":"S2","locator":"L2-L2"}]}]}`
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{"message": map[string]any{"role": "assistant", "content": reply}},
			},
		})
	}))
}

func TestEndToEndFourNodesCapabilityFirstAndCostFirst(t *testing.T) {
	ghSrv := mockGitHubServer(t)
	defer ghSrv.Close()
	llmSrv := mockDeepSeekServer(t)
	defer llmSrv.Close()

	tcpSrv := transport.NewTCPServer("127.0.0.1", 0, transport.WithServerIOTimeout(3*time.Second))
	reg := registry.NewNodeRegistry(tcpSrv)
	coord := coordinator.NewCoordinatorRuntime(tcpSrv, reg)
	if err := tcpSrv.Start(); err != nil {
		t.Fatalf("tcpSrv.Start: %v", err)
	}
	defer tcpSrv.Close()
	port := tcpSrv.TCPAddr().Port

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Boot real B, C, D workers using configs/agent-{b,c,d}.json pointed at mock HTTP servers.
	for _, role := range []string{"b", "c", "d"} {
		cfg, err := agent.LoadConfig(filepath.Join("..", "configs", "agent-"+role+".json"))
		if err != nil {
			t.Fatalf("LoadConfig(%s): %v", role, err)
		}
		cfg.CoordinatorHost = "127.0.0.1"
		cfg.CoordinatorPort = port
		cfg.ReconnectDelaySeconds = 0.05
		cfg.HeartbeatIntervalSeconds = 1.0
		cfg.GitHub.APIBaseURL = ghSrv.URL
		cfg.GitHub.WebBaseURL = "https://github.com"
		cfg.LLM.BaseURL = llmSrv.URL

		completer, err := llm.NewDeepSeekClient("test-key", llm.DeepSeekOptions{
			BaseURL:      llmSrv.URL,
			Model:        cfg.LLM.Model,
			MaxRetries:   0,
			RetryBackoff: 0,
		})
		if err != nil {
			t.Fatalf("NewDeepSeekClient: %v", err)
		}
		rt, err := agent.BuildRuntime(cfg, completer, agent.GitHubRepositoryFactory(cfg, "gh-token"))
		if err != nil {
			t.Fatalf("BuildRuntime(%s): %v", role, err)
		}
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
		if err := rt.WaitRegistered(waitCtx); err != nil {
			waitCancel()
			t.Fatalf("worker %s failed to register: %v", role, err)
		}
		waitCancel()
	}

	// Ensure all 3 workers reported capabilities to NodeRegistry.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(reg.FindAgents(string(contracts.TaskInstallDependencies))) == 1 &&
			len(reg.FindAgents(string(contracts.TaskMinimalExample))) == 2 &&
			len(reg.FindAgents(string(contracts.TaskCommonIssues))) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Run 1: capability_first -> B (install), C (example), D (issues).
	runCap, err := coord.Generate(ctx, coordinator.GenerateOptions{
		RepositoryURL: "https://github.com/acme/demo",
		CommitSHA:     e2eSHA,
		Preference:    contracts.PreferenceCapabilityFirst,
		BidWindow:     500 * time.Millisecond,
		EarlyBidClose: true,
		Timeout:       10 * time.Second,
	})
	if err != nil {
		t.Fatalf("capability_first failed: %v", err)
	}
	if len(runCap.Results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(runCap.Results))
	}
	if runCap.Results[0].AgentID != "agent-b" || runCap.Results[1].AgentID != "agent-c" || runCap.Results[2].AgentID != "agent-d" {
		t.Fatalf("unexpected capability_first winners: %s, %s, %s",
			runCap.Results[0].AgentID, runCap.Results[1].AgentID, runCap.Results[2].AgentID)
	}
	if !strings.Contains(runCap.Markdown, "深度核对 examples/minimal.py") ||
		!strings.Contains(runCap.Markdown, "https://github.com/acme/demo/blob/"+e2eSHA+"/pyproject.toml") ||
		!strings.Contains(runCap.Markdown, "https://github.com/acme/demo/issues/7") {
		t.Fatalf("unexpected capability_first markdown:\n%s", runCap.Markdown)
	}

	// Run 2: cost_first on the SAME live cluster -> B wins BOTH install & example, D wins issues.
	runCost, err := coord.Generate(ctx, coordinator.GenerateOptions{
		RepositoryURL: "https://github.com/acme/demo",
		CommitSHA:     e2eSHA,
		Preference:    contracts.PreferenceCostFirst,
		BidWindow:     500 * time.Millisecond,
		EarlyBidClose: true,
		Timeout:       10 * time.Second,
	})
	if err != nil {
		t.Fatalf("cost_first failed: %v", err)
	}
	if runCost.Results[0].AgentID != "agent-b" || runCost.Results[1].AgentID != "agent-b" || runCost.Results[2].AgentID != "agent-d" {
		t.Fatalf("unexpected cost_first winners: %s, %s, %s",
			runCost.Results[0].AgentID, runCost.Results[1].AgentID, runCost.Results[2].AgentID)
	}
	if !strings.Contains(runCost.Markdown, "根据 README 快速开始") {
		t.Fatalf("expected B cheap example output in cost_first markdown:\n%s", runCost.Markdown)
	}
}

func BenchmarkProtocolEncodeDecode(b *testing.B) {
	msg, _ := contracts.NewMessage(contracts.MessageTaskAnnounce, "coordinator", "agent-b", contracts.TaskAnnouncement{
		TaskID:        "task-bench",
		RepositoryURL: "https://github.com/psf/requests",
		RepositoryRef: contracts.StrPtr(e2eSHA),
		BidWindowMs:   2000,
		Subtasks:      coordinator.DefaultSubtasks(),
	})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		frame, err := protocol.EncodeMessage(msg)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := protocol.DecodeJSON(frame[4:]); err != nil {
			b.Fatal(err)
		}
	}
}
