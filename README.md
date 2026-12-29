# MultiAgent-Guide (Go)

**MultiAgent-Guide** 是一个基于 **TCP/JSON 竞标调度协议** 的分布式多智能体开源项目上手指南生成系统。

输入任意公开 GitHub 仓库地址与分支，Coordinator（节点 A）自动解析固定 Commit SHA、向在线工作节点（B/C/D）公布子任务、收集报价并按策略评标派单，最终将带 **Commit 固定行号引用** 的结论汇总为中文 Markdown 指南。

---

## 核心架构与工程亮点

```mermaid
flowchart LR
    User["CLI / Web UI / REST+SSE Client"] --> A["Coordinator (Node A)<br/>TCP :9000 + HTTP/SSE :8080"]
    A <-->|"4B BigEndian Frame + UTF-8 JSON"| B["Agent B<br/>依赖与安装 + 低成本示例"]
    A <-->|"REGISTER / BID / ASSIGN / RESULT / HEARTBEAT"| C["Agent C<br/>深度最小示例"]
    A <-->|"Failover 自动重派"| D["Agent D<br/>FAQ 与公开 Issues"]
    B & C & D -->|"有界并发 (errgroup)"| GH["GitHub REST API<br/>(Commit Pinned)"]
    B & C & D -->|"JSON Schema 校验 + 纠错重试"| LLM["DeepSeek API"]
```

### 项目亮点
1. **极简依赖与单二进制交付**：核心仅依赖 `github.com/google/uuid` 与 `golang.org/x/sync`，HTTP/SSE/日志（`log/slog`）/TCP 通信全部基于 Go 标准库，支持交叉编译静态单二进制与多阶段 Alpine Docker 镜像。
2. **全事件驱动并发模型（零轮询）**：
   - `TCPClient.Done()` / `NodeRegistry.Changed()` 通过 channel 关闭广播替代高频轮询，降低调度延迟与 CPU 开销。
   - `CoordinatorRuntime` 为每个 `task_id` 维护独立 `runState`，支持多任务并发执行无串扰。
   - `signal.NotifyContext` 跨平台（Linux/Windows）优雅停机。
3. **分布式高可用与故障转移（Failover）**：
   - 内置 `HEARTBEAT` 心跳机制与 `NodeRegistry.StartHeartbeatMonitor` 僵死节点超时摘除（支持通过 `--heartbeat-timeout=0s` 关闭超时检测）。
   - 子任务执行中若中标节点断线或返回 `retryable=true` 失败，Coordinator 自动按竞标得分降序重派给备选在线节点（如 C 故障时自动降级由 B 接管 `MINIMAL_EXAMPLE`）。
4. **端到端超时与有界并发拉取**：
   - `TaskAssignment.timeout_seconds` 通过 `context.WithTimeout` 贯穿 GitHub API 与 DeepSeek HTTP 调用。
   - Worker 采用 `errgroup.SetLimit(4)` 有界并发拉取 GitHub 文件，并按原始筛选下标回填顺序，在提速的同时保持 `S1..Sn` 编号与预算 100% 确定性。
5. **常驻服务化与实时 SSE 可观测**：
   - Coordinator 支持 `--serve :8080` 常驻模式，提供 REST API、Server-Sent Events (`GET /api/v1/guides/{run_id}/events`) 实时调度事件流及零依赖嵌入式 Web 演示面板。
6. **严格的协议契约与跨语言友好**：
   - 保持 `run_id`/`task_id`/`subtask_id`/`reason`/`error` 显式 `null` 语义、空切片序列化为 `[]`、UTF-8 Rune 截断、`fnmatch` 风格跨 `/` 通配符匹配及同分决胜规则，便于多语言 Worker 接入。

---

## 目录结构

```text
MultiAgent-Guide/
├── cmd/
│   ├── coordinator/main.go        # Coordinator CLI + --serve HTTP/SSE 服务入口
│   └── agent/main.go              # Worker B/C/D 统一入口
├── pkg/contracts/                 # 共享消息信封、能力、竞标、派单与结果契约（含交叉引用校验）
├── internal/
│   ├── protocol/                  # 4字节大端分帧编解码 (MaxPayloadSize=4MiB, 严格 UTF-8 & 有限浮点)
│   ├── transport/                 # TCPServer / TCPClient / ConnectionManager / 写串行化
│   ├── registry/                  # 节点状态机 (OFFLINE/REGISTERED/READY)、心跳监控与事件通知
│   ├── coordinator/               # 竞标评分、Failover 重派、Markdown 渲染、HTTP/SSE 服务与面板
│   ├── agent/                     # 配置加载、资料确定性筛选、策略管线与事件驱动 Runtime
│   ├── repository/                # Commit 固定 GitHub REST 客户端（含统一 ResolveCommit）
│   └── llm/                       # DeepSeek OpenAI-compatible 客户端（重试 + JSON 提取）
├── configs/                       # 工作节点配置文件 agent-b/c/d.json
├── deploy/                        # Linux 启动脚本
├── test/                          # 4 节点端到端回环 TCP 集成测试与 Benchmark
├── Dockerfile & docker-compose.yml
└── Makefile
```

---

## 快速开始

### 方式一：离线全量测试（无需任何 API Key）

```bash
go test -v -count=1 ./...
go test -bench=. -benchmem ./test
```

### 方式二：本地构建运行（CLI 模式或常驻面板模式）

```bash
# 编译二进制
go build -o bin/coordinator ./cmd/coordinator
go build -o bin/agent ./cmd/agent

# 设置环境变量
export DEEPSEEK_API_KEY="your-deepseek-api-key"
export GITHUB_TOKEN="your-github-token" # 可选，提高 GitHub API 限额

# 终端 1：启动 Coordinator, 然后开启常驻服务（打开 http://127.0.0.1:8080，或者任意修改你想使用的端口）
./bin/coordinator --host 127.0.0.1 --port 9000 --serve :8080

# 终端 2/3/4：分别启动工作节点 B、C、D
./bin/agent --config configs/agent-b.json
./bin/agent --config configs/agent-c.json
./bin/agent --config configs/agent-d.json
```

或使用一次性 CLI 模式直接输出 `guide.md`：

```bash
./bin/coordinator --host 127.0.0.1 --port 9000 \
  --repository https://github.com/psf/requests --ref main \
  --preference capability_first --output guide.md
```

### 方式三：Docker Compose 一键拉起 4 节点集群

```bash
DEEPSEEK_API_KEY="your-key" GITHUB_TOKEN="optional-token" docker compose up --build
# 浏览器打开 http://127.0.0.1:8080 查看在线节点并提交任务，实时观察 SSE 竞标与调度流
```
---

## HTTP / SSE API（`--serve` 模式）

| 接口 | 说明 |
| --- | --- |
| `GET /` | 嵌入式实时调度面板（在线节点、提交任务、SSE 事件流、Markdown 预览） |
| `GET /healthz` | 健康检查与在线节点数 |
| `GET /api/v1/nodes` | 查询已注册节点、能力列表与心跳 `last_seen` |
| `POST /api/v1/guides` | 提交指南生成任务（支持 `?sync=true` 同步等待，默认异步返回 `202`） |
| `GET /api/v1/guides` | 列出历史运行记录 |
| `GET /api/v1/guides/{run_id}` | 获取任务详情（竞标记录、Failover 记录、各节点耗时与结果） |
| `GET /api/v1/guides/{run_id}/markdown` | 下载生成的 `guide.md` |
| `GET /api/v1/guides/{run_id}/events` | SSE 实时事件流（`commit_resolved` / `announced` / `bid_received` / `assigned` / `failover` / `result_received` / `completed`） |

---

## 常见问题 (FAQ)

### 1. `GITHUB_TOKEN` 是必须的吗？应该如何获取？
不是必须的。分析公开仓库时可留空，但 GitHub 未认证 API 的速率限制较低（60 次/小时），很容易触发限流使得agent无法正常工作。配置 Token 后可提升至 5000 次/小时，减少触发限流的风险。

获取方式：登录 GitHub → **Settings** → **Developer settings** → **Personal access tokens** → **Fine-grained tokens** → **Generate new token**。仅访问公开仓库时选择 **Public Repositories (read-only)** 即可。注意传入的是生成的 `github_pat_...` / `ghp_...` 字符串，而不是仓库 URL。

### 2. 支持私有 GitHub 仓库吗？
可以，但需要配置相应的访问权限。创建一个有目标私有仓库 **Contents: Read-only**（以及默认的 Metadata: Read-only）权限的 Fine-grained Token，通过 `GITHUB_TOKEN` 环境变量传入即可。

### 3. `capability_first` 和 `cost_first` 两种调度偏好有什么区别？
- `capability_first`（能力优先）：竞标评标时更看重节点能力评分，例如 `MINIMAL_EXAMPLE` 子任务通常会优先派给深度示例节点（Agent C）。
- `cost_first`（成本优先）：评标时更看重调用成本与延迟，例如 `MINIMAL_EXAMPLE` 子任务通常会优先派给低成本快速节点（Agent B）。

### 4. 某个工作节点（如 Agent C）中途挂掉或断线会怎样？
Coordinator 会通过心跳超时或 TCP 断线事件感知节点下线。如果该节点正在执行某个子任务，或返回了 `retryable=true` 的失败结果，Coordinator 会自动按竞标得分降序将该子任务重派给其他具备能力的在线节点（例如 C 故障后自动由 B 接管），并在 SSE 事件流中推送 `failover` 事件。

### 5. 如何不消耗真实 API Key 运行测试？
项目内置了完整的离线单元与端到端回环集成测试，直接执行以下命令即可：
```bash
go test -v -count=1 ./...
```
