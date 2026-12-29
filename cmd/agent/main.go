package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/resonaaaaa/multiagent-guide/internal/agent"
	"github.com/resonaaaaa/multiagent-guide/internal/llm"
)

func main() {
	var (
		configPath        = flag.String("config", "", "Path to an agent-b/c/d JSON config (required)")
		hostOverride      = flag.String("host", "", "Override coordinator_host")
		portOverride      = flag.Int("port", 0, "Override coordinator_port")
		heartbeatOverride = flag.Float64("heartbeat-interval", -1, "Override heartbeat_interval_seconds (0 disables)")
		logLevelOverride  = flag.String("log-level", "", "Override log level (DEBUG, INFO, WARN, ERROR)")
	)
	flag.Parse()

	if strings.TrimSpace(*configPath) == "" {
		fmt.Fprintln(os.Stderr, "error: --config is required (e.g. --config configs/agent-b.json)")
		os.Exit(2)
	}

	cfg, err := agent.LoadConfig(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: cannot load config %q: %v\n", *configPath, err)
		os.Exit(2)
	}

	if *hostOverride != "" {
		cfg.CoordinatorHost = *hostOverride
	}
	if *portOverride > 0 {
		cfg.CoordinatorPort = *portOverride
	}
	if *heartbeatOverride >= 0 {
		cfg.HeartbeatIntervalSeconds = *heartbeatOverride
	}
	if *logLevelOverride != "" {
		cfg.LogLevel = strings.ToUpper(*logLevelOverride)
	}
	if err := cfg.Validate(); err != nil {
		fmt.Fprintf(os.Stderr, "error: invalid config after overrides: %v\n", err)
		os.Exit(2)
	}

	logger := newLogger(cfg.LogLevel)

	apiKey := os.Getenv(cfg.LLM.APIKeyEnv)
	completer, err := llm.NewDeepSeekClient(apiKey, llm.DeepSeekOptions{
		BaseURL:      cfg.LLM.BaseURL,
		Model:        cfg.LLM.Model,
		Timeout:      time.Duration(cfg.LLM.TimeoutSeconds * float64(time.Second)),
		MaxRetries:   cfg.LLM.MaxRetries,
		MaxTokens:    cfg.LLM.MaxTokens,
		Temperature:  cfg.LLM.Temperature,
		RetryBackoff: 500 * time.Millisecond,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v. Set the environment variable %s.\n", err, cfg.LLM.APIKeyEnv)
		os.Exit(2)
	}
	defer completer.Close()

	rt, err := agent.BuildRuntime(cfg, completer, nil, logger)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: failed to build worker runtime: %v\n", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := rt.Run(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "error: worker exited with error: %v\n", err)
		os.Exit(1)
	}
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
