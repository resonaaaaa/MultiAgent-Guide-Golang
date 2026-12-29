package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/resonaaaaa/multiagent-guide/internal/registry"
	"github.com/resonaaaaa/multiagent-guide/internal/repository"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

// CommitResolver resolves a repository URL + ref to a 40-char commit SHA.
type CommitResolver func(ctx context.Context, repositoryURL, ref string) (string, error)

// HTTPService exposes REST + SSE endpoints and an embedded status UI for daemon mode (--serve).
type HTTPService struct {
	runtime  *CoordinatorRuntime
	registry *registry.NodeRegistry
	resolve  CommitResolver
	logger   *slog.Logger

	mu   sync.RWMutex
	runs map[string]*managedRun
}

type managedRun struct {
	mu          sync.Mutex
	run         GuideRun
	events      []RunEvent
	subscribers map[chan RunEvent]struct{}
	done        bool
}

func (m *managedRun) publish(ev RunEvent) {
	m.mu.Lock()
	m.events = append(m.events, ev)
	for ch := range m.subscribers {
		select {
		case ch <- ev:
		default:
		}
	}
	m.mu.Unlock()
}

func (m *managedRun) finish(run GuideRun) {
	m.mu.Lock()
	m.run = run
	m.done = true
	for ch := range m.subscribers {
		close(ch)
		delete(m.subscribers, ch)
	}
	m.mu.Unlock()
}

func (m *managedRun) subscribe() ([]RunEvent, chan RunEvent, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	history := append([]RunEvent(nil), m.events...)
	if m.done {
		return history, nil, true
	}
	ch := make(chan RunEvent, 32)
	m.subscribers[ch] = struct{}{}
	return history, ch, false
}

func (m *managedRun) unsubscribe(ch chan RunEvent) {
	if ch == nil {
		return
	}
	m.mu.Lock()
	delete(m.subscribers, ch)
	m.mu.Unlock()
}

// NewHTTPService builds an HTTPService backed by CoordinatorRuntime and NodeRegistry.
func NewHTTPService(rt *CoordinatorRuntime, reg *registry.NodeRegistry, resolve CommitResolver, logger ...*slog.Logger) *HTTPService {
	log := slog.Default()
	if len(logger) > 0 && logger[0] != nil {
		log = logger[0]
	}
	if resolve == nil {
		resolve = func(ctx context.Context, repoURL, ref string) (string, error) {
			return repository.ResolveCommit(ctx, repoURL, ref, repository.GitHubOptions{})
		}
	}
	return &HTTPService{
		runtime:  rt,
		registry: reg,
		resolve:  resolve,
		logger:   log,
		runs:     make(map[string]*managedRun),
	}
}

// Handler returns the configured http.Handler with all REST, SSE, and dashboard routes.
func (s *HTTPService) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", s.handleIndex)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /api/v1/nodes", s.handleNodes)
	mux.HandleFunc("POST /api/v1/guides", s.handleCreateGuide)
	mux.HandleFunc("GET /api/v1/guides", s.handleListGuides)
	mux.HandleFunc("GET /api/v1/guides/{run_id}", s.handleGetGuide)
	mux.HandleFunc("GET /api/v1/guides/{run_id}/markdown", s.handleGetGuideMarkdown)
	mux.HandleFunc("GET /api/v1/guides/{run_id}/events", s.handleGuideEvents)
	return mux
}

type createGuideRequest struct {
	RepositoryURL  string `json:"repository_url"`
	Ref            string `json:"ref"`
	CommitSHA      string `json:"commit_sha"`
	Preference     string `json:"preference"`
	BidWindowMs    int    `json:"bid_window_ms"`
	TimeoutSeconds int    `json:"timeout_seconds"`
	EarlyBidClose  *bool  `json:"early_bid_close"`
}

func (s *HTTPService) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	online := s.registry.ListNodes(true)
	writeJSON(w, http.StatusOK, map[string]any{
		"status":       "ok",
		"online_nodes": len(online),
		"timestamp":    time.Now().UTC(),
	})
}

func (s *HTTPService) handleNodes(w http.ResponseWriter, r *http.Request) {
	onlineOnly := r.URL.Query().Get("online_only") == "true"
	nodes := s.registry.ListNodes(onlineOnly)
	writeJSON(w, http.StatusOK, map[string]any{
		"nodes": nodes,
		"count": len(nodes),
	})
}

func (s *HTTPService) handleCreateGuide(w http.ResponseWriter, r *http.Request) {
	var req createGuideRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON request body"})
		return
	}
	if req.RepositoryURL == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "repository_url is required"})
		return
	}
	pref := contracts.PreferenceCapabilityFirst
	if req.Preference != "" {
		parsed, err := contracts.ParsePreference(req.Preference)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		pref = parsed
	}
	ref := req.Ref
	if ref == "" {
		ref = "main"
	}
	bidWindow := 2 * time.Second
	if req.BidWindowMs > 0 {
		bidWindow = time.Duration(req.BidWindowMs) * time.Millisecond
	}
	timeout := 180 * time.Second
	if req.TimeoutSeconds > 0 {
		timeout = time.Duration(req.TimeoutSeconds) * time.Second
	}
	earlyClose := true
	if req.EarlyBidClose != nil {
		earlyClose = *req.EarlyBidClose
	}

	runID := uuid.NewString()
	mr := &managedRun{
		run: GuideRun{
			RunID:         runID,
			RepositoryURL: req.RepositoryURL,
			CommitSHA:     req.CommitSHA,
			Preference:    pref,
			Status:        "RUNNING",
			Results:       []contracts.TaskResult{},
			StartedAt:     time.Now().UTC(),
		},
		subscribers: make(map[chan RunEvent]struct{}),
	}
	s.mu.Lock()
	s.runs[runID] = mr
	s.mu.Unlock()

	execRun := func(ctx context.Context) GuideRun {
		sha := req.CommitSHA
		if sha == "" {
			resolved, err := s.resolve(ctx, req.RepositoryURL, ref)
			if err != nil {
				mr.publish(RunEvent{Type: "failed", RunID: runID, Message: err.Error(), Timestamp: time.Now().UTC()})
				failed := mr.run
				failed.Status = "FAILED"
				failed.Error = err.Error()
				failed.FinishedAt = time.Now().UTC()
				failed.DurationMs = failed.FinishedAt.Sub(failed.StartedAt).Milliseconds()
				mr.finish(failed)
				return failed
			}
			sha = resolved
			mr.publish(RunEvent{
				Type:      "commit_resolved",
				RunID:     runID,
				Message:   fmt.Sprintf("分支 %s 已解析为提交 %s", ref, sha),
				Data:      map[string]string{"ref": ref, "commit_sha": sha},
				Timestamp: time.Now().UTC(),
			})
		}

		run, _ := s.runtime.Generate(ctx, GenerateOptions{
			RunID:            runID,
			RepositoryURL:    req.RepositoryURL,
			CommitSHA:        sha,
			Preference:       pref,
			BidWindow:        bidWindow,
			AgentWaitTimeout: 30 * time.Second,
			Timeout:          timeout,
			EarlyBidClose:    earlyClose,
			OnEvent:          mr.publish,
		})
		mr.finish(run)
		return run
	}

	if r.URL.Query().Get("sync") == "true" {
		run := execRun(r.Context())
		status := http.StatusOK
		if run.Status == "FAILED" {
			status = http.StatusBadGateway
		}
		writeJSON(w, status, run)
		return
	}

	go execRun(context.Background())

	writeJSON(w, http.StatusAccepted, map[string]any{
		"run_id":       runID,
		"status":       "RUNNING",
		"events_url":   "/api/v1/guides/" + runID + "/events",
		"detail_url":   "/api/v1/guides/" + runID,
		"markdown_url": "/api/v1/guides/" + runID + "/markdown",
	})
}

func (s *HTTPService) handleListGuides(w http.ResponseWriter, _ *http.Request) {
	s.mu.RLock()
	runs := make([]GuideRun, 0, len(s.runs))
	for _, mr := range s.runs {
		mr.mu.Lock()
		cp := mr.run
		cp.Markdown = ""
		runs = append(runs, cp)
		mr.mu.Unlock()
	}
	s.mu.RUnlock()

	sort.Slice(runs, func(i, j int) bool {
		return runs[i].StartedAt.After(runs[j].StartedAt)
	})
	writeJSON(w, http.StatusOK, map[string]any{"runs": runs, "count": len(runs)})
}

func (s *HTTPService) handleGetGuide(w http.ResponseWriter, r *http.Request) {
	mr := s.getManagedRun(r.PathValue("run_id"))
	if mr == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "run not found"})
		return
	}
	mr.mu.Lock()
	run := mr.run
	mr.mu.Unlock()
	writeJSON(w, http.StatusOK, run)
}

func (s *HTTPService) handleGetGuideMarkdown(w http.ResponseWriter, r *http.Request) {
	mr := s.getManagedRun(r.PathValue("run_id"))
	if mr == nil {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	mr.mu.Lock()
	md := mr.run.Markdown
	status := mr.run.Status
	mr.mu.Unlock()
	if status == "RUNNING" {
		http.Error(w, "guide generation still in progress", http.StatusConflict)
		return
	}
	w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
	_, _ = w.Write([]byte(md))
}

func (s *HTTPService) handleGuideEvents(w http.ResponseWriter, r *http.Request) {
	mr := s.getManagedRun(r.PathValue("run_id"))
	if mr == nil {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	history, ch, done := mr.subscribe()
	defer mr.unsubscribe(ch)

	for _, ev := range history {
		writeSSE(w, flusher, ev)
	}
	if done {
		return
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case ev, open := <-ch:
			if !open {
				return
			}
			writeSSE(w, flusher, ev)
		}
	}
}

func (s *HTTPService) getManagedRun(runID string) *managedRun {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.runs[runID]
}

func writeSSE(w http.ResponseWriter, flusher http.Flusher, ev RunEvent) {
	data, err := json.Marshal(ev)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, data)
	flusher.Flush()
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func (s *HTTPService) handleIndex(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(dashboardHTML))
}

const dashboardHTML = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>MultiAgent-Guide Coordinator</title>
<style>
  body { font-family: system-ui, -apple-system, sans-serif; max-width: 960px; margin: 24px auto; padding: 0 16px; color: #1f2937; }
  h1 { margin-bottom: 4px; }
  .card { border: 1px solid #e5e7eb; border-radius: 8px; padding: 16px; margin: 16px 0; background: #fff; }
  label { display: block; font-weight: 600; margin-top: 8px; }
  input, select, button { padding: 8px 10px; border-radius: 6px; border: 1px solid #d1d5db; font-size: 14px; }
  input { width: 100%; box-sizing: border-box; }
  button { background: #2563eb; color: #fff; border: none; cursor: pointer; margin-top: 12px; }
  button:hover { background: #1d4ed8; }
  pre { background: #f9fafb; border: 1px solid #e5e7eb; border-radius: 6px; padding: 12px; overflow-x: auto; white-space: pre-wrap; }
  .badge { display: inline-block; padding: 2px 8px; border-radius: 12px; font-size: 12px; font-weight: 600; background: #dcfce7; color: #166534; }
  .badge.offline { background: #fee2e2; color: #991b1b; }
  .md-header { display: flex; align-items: center; justify-content: space-between; gap: 12px; }
  .md-header h3 { margin: 0; }
  .btn-toggle { margin-top: 0; background: #f3f4f6; color: #1f2937; border: 1px solid #d1d5db; padding: 6px 10px; font-size: 13px; }
  .btn-toggle:hover { background: #e5e7eb; }
  .md-body { line-height: 1.65; }
  .md-body h1, .md-body h2, .md-body h3, .md-body h4 { margin: 16px 0 8px; line-height: 1.3; }
  .md-body h1 { font-size: 1.5em; border-bottom: 1px solid #e5e7eb; padding-bottom: 6px; }
  .md-body h2 { font-size: 1.25em; border-bottom: 1px solid #f3f4f6; padding-bottom: 4px; }
  .md-body p { margin: 8px 0; }
  .md-body ul, .md-body ol { margin: 8px 0; padding-left: 22px; }
  .md-body li { margin: 4px 0; }
  .md-body blockquote { margin: 10px 0; padding: 6px 12px; border-left: 4px solid #cbd5e1; color: #4b5563; background: #f8fafc; border-radius: 0 6px 6px 0; }
  .md-body code { background: #f3f4f6; padding: 2px 5px; border-radius: 4px; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.9em; }
  .md-body pre code { background: transparent; padding: 0; font-size: 0.88em; }
  .md-body table { width: 100%; border-collapse: collapse; margin: 12px 0; font-size: 14px; }
  .md-body th, .md-body td { border: 1px solid #e5e7eb; padding: 8px 10px; text-align: left; }
  .md-body th { background: #f9fafb; font-weight: 600; }
  .md-body hr { border: none; border-top: 1px solid #e5e7eb; margin: 16px 0; }
  .md-body a { color: #2563eb; text-decoration: none; }
  .md-body a:hover { text-decoration: underline; }
</style>
</head>
<body>
  <h1>MultiAgent-Guide · Go Coordinator</h1>
  <p>基于 TCP/JSON 竞标调度的多智能体开源项目上手指南生成器</p>

  <div class="card">
    <h3>在线工作节点</h3>
    <div id="nodes">加载中...</div>
  </div>

  <div class="card">
    <h3>提交指南生成任务</h3>
    <label>GitHub 仓库 URL</label>
    <input id="repo" value="https://github.com/psf/requests" />
    <label>分支 / Ref</label>
    <input id="ref" value="main" />
    <label>调度偏好</label>
    <select id="pref">
      <option value="capability_first">capability_first（能力优先 · C 节点深度示例）</option>
      <option value="cost_first">cost_first（成本优先 · B 节点快速示例）</option>
    </select>
    <button onclick="submitRun()">开始生成</button>
  </div>

  <div class="card">
    <h3>实时调度事件流 (SSE)</h3>
    <pre id="events">等待任务提交...</pre>
  </div>

  <div class="card">
    <div class="md-header">
      <h3>生成的 Markdown 指南</h3>
      <button type="button" class="btn-toggle" id="mdToggle" onclick="toggleMarkdownView()">查看原文</button>
    </div>
    <div id="markdownRendered" class="md-body" style="margin-top: 12px;">暂无结果</div>
    <pre id="markdown" style="display: none; margin-top: 12px;">暂无结果</pre>
  </div>

<script>
async function refreshNodes() {
  const res = await fetch('/api/v1/nodes');
  const data = await res.json();
  const el = document.getElementById('nodes');
  if (!data.nodes || data.nodes.length === 0) {
    el.innerHTML = '暂无已注册节点，请先启动 B/C/D Worker。';
    return;
  }
  el.innerHTML = data.nodes.map(n => {
    const cls = n.status === 'OFFLINE' ? 'badge offline' : 'badge';
    const tasks = n.capability ? n.capability.supported_tasks.join(', ') : '-';
    return '<div style="margin:6px 0"><strong>' + n.node_id + '</strong> <span class="' + cls + '">' + n.status + '</span> · ' + n.name + ' · 任务: ' + tasks + '</div>';
  }).join('');
}
refreshNodes();
setInterval(refreshNodes, 3000);

let showRawMarkdown = false;

function toggleMarkdownView() {
  showRawMarkdown = !showRawMarkdown;
  document.getElementById('markdownRendered').style.display = showRawMarkdown ? 'none' : 'block';
  document.getElementById('markdown').style.display = showRawMarkdown ? 'block' : 'none';
  document.getElementById('mdToggle').textContent = showRawMarkdown ? '渲染预览' : '查看原文';
}

function escapeHtml(s) {
  return s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

function renderInline(text) {
  let out = escapeHtml(text);
  const codes = [];
  out = out.replace(/\x60([^\x60]+)\x60/g, (_, code) => {
    const idx = codes.length;
    codes.push('<code>' + code + '</code>');
    return '\x00C' + idx + '\x00';
  });
  out = out.replace(/\[([^\]]+)\]\((https?:\/\/[^\s)]+)\)/g, '<a href="$2" target="_blank" rel="noopener noreferrer">$1</a>');
  out = out.replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>');
  out = out.replace(/\*([^*]+)\*/g, '<em>$1</em>');
  out = out.replace(/\x00C(\d+)\x00/g, (_, idx) => codes[Number(idx)]);
  return out;
}

function renderMarkdown(md) {
  const lines = md.replace(/\r\n/g, '\n').split('\n');
  let html = '';
  let i = 0;
  while (i < lines.length) {
    const line = lines[i];
    if (line.trim() === '') { i++; continue; }

    // Fenced code block
    const fence = line.match(/^\x60\x60\x60(\w*)/);
    if (fence) {
      const lang = fence[1] ? ' class="language-' + escapeHtml(fence[1]) + '"' : '';
      let code = '';
      i++;
      while (i < lines.length && !lines[i].startsWith('\x60\x60\x60')) {
        code += lines[i] + '\n';
        i++;
      }
      if (i < lines.length) i++;
      html += '<pre><code' + lang + '>' + escapeHtml(code.replace(/\n$/, '')) + '</code></pre>';
      continue;
    }

    // Heading
    const heading = line.match(/^(#{1,6})\s+(.*)$/);
    if (heading) {
      const lvl = heading[1].length;
      html += '<h' + lvl + '>' + renderInline(heading[2]) + '</h' + lvl + '>';
      i++; continue;
    }

    // Horizontal rule
    if (/^(\s*[-*_]\s*){3,}$/.test(line)) {
      html += '<hr>';
      i++; continue;
    }

    // Blockquote
    if (line.startsWith('>')) {
      const quoteLines = [];
      while (i < lines.length && lines[i].startsWith('>')) {
        quoteLines.push(lines[i].replace(/^>\s?/, ''));
        i++;
      }
      html += '<blockquote>' + quoteLines.map(renderInline).join('<br>') + '</blockquote>';
      continue;
    }

    // Table
    if (line.includes('|') && i + 1 < lines.length && /^\s*\|?\s*:?-{2,}/.test(lines[i + 1])) {
      const splitRow = (r) => r.trim().replace(/^\|/, '').replace(/\|$/, '').split('|').map(c => c.trim());
      const headers = splitRow(line);
      i += 2;
      html += '<table><thead><tr>' + headers.map(h => '<th>' + renderInline(h) + '</th>').join('') + '</tr></thead><tbody>';
      while (i < lines.length && lines[i].includes('|') && lines[i].trim() !== '') {
        const cols = splitRow(lines[i]);
        html += '<tr>' + cols.map(c => '<td>' + renderInline(c) + '</td>').join('') + '</tr>';
        i++;
      }
      html += '</tbody></table>';
      continue;
    }

    // Unordered list
    if (/^\s*[-*]\s+/.test(line)) {
      html += '<ul>';
      while (i < lines.length && /^\s*[-*]\s+/.test(lines[i])) {
        html += '<li>' + renderInline(lines[i].replace(/^\s*[-*]\s+/, '')) + '</li>';
        i++;
      }
      html += '</ul>';
      continue;
    }

    // Ordered list
    if (/^\s*\d+\.\s+/.test(line)) {
      html += '<ol>';
      while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i])) {
        html += '<li>' + renderInline(lines[i].replace(/^\s*\d+\.\s+/, '')) + '</li>';
        i++;
      }
      html += '</ol>';
      continue;
    }

    // Paragraph
    const para = [];
    while (i < lines.length && lines[i].trim() !== '' && !/^(\x60\x60\x60|#{1,6}\s|>|\s*[-*]\s+|\s*\d+\.\s+|(\s*[-*_]\s*){3,}$)/.test(lines[i])) {
      if (lines[i].includes('|') && i + 1 < lines.length && /^\s*\|?\s*:?-{2,}/.test(lines[i + 1])) break;
      para.push(lines[i]);
      i++;
    }
    html += '<p>' + para.map(renderInline).join('<br>') + '</p>';
  }
  return html;
}

function setMarkdownContent(text) {
  document.getElementById('markdown').textContent = text;
  document.getElementById('markdownRendered').innerHTML = renderMarkdown(text);
}

async function submitRun() {
  const eventsEl = document.getElementById('events');
  eventsEl.textContent = '提交中...\n';
  setMarkdownContent('生成中...');
  const res = await fetch('/api/v1/guides', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      repository_url: document.getElementById('repo').value,
      ref: document.getElementById('ref').value,
      preference: document.getElementById('pref').value
    })
  });
  const data = await res.json();
  if (!res.ok) {
    eventsEl.textContent = '提交失败: ' + JSON.stringify(data);
    return;
  }
  eventsEl.textContent = 'Run ID: ' + data.run_id + '\n';
  const es = new EventSource(data.events_url);
  const logEvent = (e) => {
    const payload = JSON.parse(e.data);
    eventsEl.textContent += '[' + payload.type + '] ' + (payload.message || '') + '\n';
  };
  ['commit_resolved','run_started','announced','bid_received','assigned','failover','result_received'].forEach(t => es.addEventListener(t, logEvent));
  es.addEventListener('completed', async (e) => {
    logEvent(e);
    es.close();
    const mdRes = await fetch(data.markdown_url);
    setMarkdownContent(await mdRes.text());
  });
  es.addEventListener('failed', (e) => {
    logEvent(e);
    es.close();
    setMarkdownContent('生成失败，请查看上方事件日志。');
  });
}
</script>
</body>
</html>
`
