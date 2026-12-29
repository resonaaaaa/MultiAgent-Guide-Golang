package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/resonaaaaa/multiagent-guide/internal/coordinator"
	"github.com/resonaaaaa/multiagent-guide/internal/registry"
	"github.com/resonaaaaa/multiagent-guide/internal/repository"
	"github.com/resonaaaaa/multiagent-guide/internal/transport"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

func main() {
	_ = loadDotEnv(".env")

	var (
		host             = flag.String("host", "0.0.0.0", "TCP listen host")
		port             = flag.Int("port", 9000, "TCP listen port")
		repoURL          = flag.String("repository", "", "GitHub repository URL (one-shot CLI mode)")
		ref              = flag.String("ref", "main", "Branch, tag, or commit ref")
		commitSHA        = flag.String("commit-sha", "", "Optional explicit 40-char commit SHA (skips GitHub commit lookup)")
		preferenceStr    = flag.String("preference", string(contracts.PreferenceCapabilityFirst), "Scheduling preference: capability_first or cost_first")
		outputPath       = flag.String("output", "guide.md", "Output Markdown file path (CLI mode)")
		bidWindow        = flag.Duration("bid-window", 2*time.Second, "Bid collection window duration")
		timeout          = flag.Duration("timeout", 180*time.Second, "Overall execution timeout")
		agentWaitTimeout = flag.Duration("agent-wait-timeout", 60*time.Second, "Timeout waiting for workers to register")
		heartbeatTimeout = flag.Duration("heartbeat-timeout", 30*time.Second, "Evict silent workers after this duration (0 disables for legacy Python interop)")
		earlyBidClose    = flag.Bool("early-bid-close", false, "Finish bid window early once all announced agents respond")
		serveAddr        = flag.String("serve", "", "Run in persistent daemon mode with HTTP/SSE API & dashboard on this address (e.g. :8080)")
		githubAPIBase    = flag.String("github-api-base", "https://api.github.com", "GitHub REST API base URL")
		logLevelStr      = flag.String("log-level", "INFO", "Log level: DEBUG, INFO, WARN, ERROR")
	)
	flag.Parse()

	logger := newLogger(*logLevelStr)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := transport.NewTCPServer(*host, *port,
		transport.WithServerNodeID("coordinator"),
		transport.WithServerLogger(logger),
	)
	reg := registry.NewNodeRegistry(srv, logger)
	rt := coordinator.NewCoordinatorRuntime(srv, reg, logger)

	if err := srv.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "error: failed to start Coordinator TCP server: %v\n", err)
		os.Exit(1)
	}
	defer srv.Close()

	if *heartbeatTimeout > 0 {
		go reg.StartHeartbeatMonitor(ctx, *heartbeatTimeout, *heartbeatTimeout/3)
	}

	ghOpts := repository.GitHubOptions{
		Token:      os.Getenv("GITHUB_TOKEN"),
		APIBaseURL: *githubAPIBase,
		Timeout:    20 * time.Second,
	}
	resolve := func(rctx context.Context, url, r string) (string, error) {
		return repository.ResolveCommit(rctx, url, r, ghOpts)
	}

	// Daemon mode (--serve :8080)
	if *serveAddr != "" {
		httpSvc := coordinator.NewHTTPService(rt, reg, resolve, logger)
		httpServer := &http.Server{
			Addr:              *serveAddr,
			Handler:           httpSvc.Handler(),
			ReadHeaderTimeout: 10 * time.Second,
		}
		errCh := make(chan error, 1)
		go func() {
			logger.Info("coordinator.http_listening", "tcp_addr", srv.Addr(), "http_addr", *serveAddr)
			fmt.Printf("Coordinator TCP 已监听 %s，HTTP/SSE 服务与面板已监听 http://%s\n", srv.Addr(), displayAddr(*serveAddr))
			if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
			close(errCh)
		}()

		select {
		case <-ctx.Done():
			logger.Info("coordinator.shutting_down")
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = httpServer.Shutdown(shutCtx)
			cancel()
		case err := <-errCh:
			if err != nil {
				fmt.Fprintf(os.Stderr, "error: HTTP server failed: %v\n", err)
				os.Exit(1)
			}
		}
		return
	}

	// One-shot CLI mode (100% compatible with original Python CLI flow)
	pref, err := contracts.ParsePreference(*preferenceStr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(2)
	}

	fmt.Printf("Coordinator 已监听 %s，等待 B/C/D 注册……\n", srv.Addr())
	targetRepo := strings.TrimSpace(*repoURL)
	if targetRepo == "" {
		fmt.Print("GitHub 仓库地址：")
		scanner := bufio.NewScanner(os.Stdin)
		if scanner.Scan() {
			targetRepo = strings.TrimSpace(scanner.Text())
		}
	}
	if targetRepo == "" {
		fmt.Fprintln(os.Stderr, "error: repository URL is required")
		os.Exit(2)
	}

	sha := strings.TrimSpace(*commitSHA)
	if sha == "" {
		resolved, err := resolve(ctx, targetRepo, *ref)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: failed to resolve commit for %s (%s): %v\n", targetRepo, *ref, err)
			os.Exit(1)
		}
		sha = resolved
	} else {
		normalized, err := repository.NormalizeCommitSHA(sha)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(2)
		}
		sha = normalized
	}

	run, err := rt.Generate(ctx, coordinator.GenerateOptions{
		RepositoryURL:    targetRepo,
		CommitSHA:        sha,
		Preference:       pref,
		BidWindow:        *bidWindow,
		AgentWaitTimeout: *agentWaitTimeout,
		Timeout:          *timeout,
		EarlyBidClose:    *earlyBidClose,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: guide generation failed: %v\n", err)
		os.Exit(1)
	}

	if err := os.WriteFile(*outputPath, []byte(run.Markdown), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "error: write %s: %v\n", *outputPath, err)
		os.Exit(1)
	}
	fmt.Println(run.Markdown)
	fmt.Printf("\n已保存到 %s（耗时 %dms，故障转移 %d 次）\n", *outputPath, run.DurationMs, len(run.Failovers))
}

func newLogger(levelStr string) *slog.Logger {
	var level slog.Level
	switch strings.ToUpper(strings.TrimSpace(levelStr)) {
	case "DEBUG":
		level = slog.LevelDebug
	case "WARN", "WARNING":
		level = slog.LevelWarn
	case "ERROR":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
}

func displayAddr(addr string) string {
	if strings.HasPrefix(addr, ":") {
		return "127.0.0.1" + addr
	}
	return addr
}

func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "export ") {
			line = strings.TrimSpace(strings.TrimPrefix(line, "export "))
		}
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		val = strings.TrimSpace(val)
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		} else if idx := strings.Index(val, " #"); idx >= 0 {
			val = strings.TrimSpace(val[:idx])
		}
		if _, exists := os.LookupEnv(key); !exists {
			_ = os.Setenv(key, val)
		}
	}
	return scanner.Err()
}
