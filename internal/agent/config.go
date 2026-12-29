package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

// WorkerRole identifies the three specialized worker roles.
type WorkerRole string

const (
	RoleB WorkerRole = "B"
	RoleC WorkerRole = "C"
	RoleD WorkerRole = "D"
)

// IsValid reports whether r is B, C, or D.
func (r WorkerRole) IsValid() bool {
	return r == RoleB || r == RoleC || r == RoleD
}

// BidPolicy holds preconfigured capability score and quote for one task type.
type BidPolicy struct {
	CapabilityScore float64 `json:"capability_score"`
	Quote           float64 `json:"quote"`
}

// GitHubSettings configures repository reads for a worker.
type GitHubSettings struct {
	TokenEnv       string  `json:"token_env"`
	APIBaseURL     string  `json:"api_base_url"`
	RawBaseURL     string  `json:"raw_base_url"`
	WebBaseURL     string  `json:"web_base_url"`
	TimeoutSeconds float64 `json:"timeout_seconds"`
	MaxFileBytes   int     `json:"max_file_bytes"`
	MaxFiles       int     `json:"max_files"`
	MaxIssues      int     `json:"max_issues"`
	MaxTotalChars  int     `json:"max_total_chars"`
	Concurrency    int     `json:"concurrency"`
}

// LLMSettings configures DeepSeek calls for a worker.
type LLMSettings struct {
	APIKeyEnv      string  `json:"api_key_env"`
	BaseURL        string  `json:"base_url"`
	Model          string  `json:"model"`
	TimeoutSeconds float64 `json:"timeout_seconds"`
	MaxRetries     int     `json:"max_retries"`
	OutputAttempts int     `json:"output_attempts"`
	MaxTokens      int     `json:"max_tokens"`
	Temperature    float64 `json:"temperature"`
}

// WorkerConfig is the typed configuration for one B/C/D worker process.
// Fully compatible with existing configs/agent-{b,c,d}.json files.
type WorkerConfig struct {
	NodeID                     string                         `json:"node_id"`
	Role                       WorkerRole                     `json:"role"`
	Name                       string                         `json:"name"`
	Description                string                         `json:"description"`
	CoordinatorHost            string                         `json:"coordinator_host"`
	CoordinatorPort            int                            `json:"coordinator_port"`
	CoordinatorID              string                         `json:"coordinator_id"`
	ConnectTimeoutSeconds      float64                        `json:"connect_timeout_seconds"`
	RegistrationTimeoutSeconds float64                        `json:"registration_timeout_seconds"`
	IOTimeoutSeconds           float64                        `json:"io_timeout_seconds"`
	ReconnectDelaySeconds      float64                        `json:"reconnect_delay_seconds"`
	HeartbeatIntervalSeconds   float64                        `json:"heartbeat_interval_seconds"`
	SendCapabilityReport       bool                           `json:"send_capability_report"`
	Bids                       map[contracts.TaskType]BidPolicy `json:"bids"`
	GitHub                     GitHubSettings                 `json:"github"`
	LLM                        LLMSettings                    `json:"llm"`
	LogLevel                   string                         `json:"log_level"`
}

// DefaultWorkerConfig returns a WorkerConfig populated with all Pydantic-matching defaults.
func DefaultWorkerConfig() WorkerConfig {
	return WorkerConfig{
		CoordinatorHost:            "127.0.0.1",
		CoordinatorPort:            9000,
		CoordinatorID:              "coordinator",
		ConnectTimeoutSeconds:      10.0,
		RegistrationTimeoutSeconds: 10.0,
		IOTimeoutSeconds:           10.0,
		ReconnectDelaySeconds:      2.0,
		HeartbeatIntervalSeconds:   10.0,
		SendCapabilityReport:       true,
		GitHub: GitHubSettings{
			TokenEnv:       "GITHUB_TOKEN",
			APIBaseURL:     "https://api.github.com",
			RawBaseURL:     "https://raw.githubusercontent.com",
			WebBaseURL:     "https://github.com",
			TimeoutSeconds: 20.0,
			MaxFileBytes:   20_000,
			MaxFiles:       8,
			MaxIssues:      5,
			MaxTotalChars:  60_000,
			Concurrency:    4,
		},
		LLM: LLMSettings{
			APIKeyEnv:      "DEEPSEEK_API_KEY",
			BaseURL:        "https://api.deepseek.com",
			Model:          "deepseek-chat",
			TimeoutSeconds: 60.0,
			MaxRetries:     1,
			OutputAttempts: 2,
			MaxTokens:      2048,
			Temperature:    0.0,
		},
		LogLevel: "INFO",
	}
}

// LoadConfig reads, parses, applies defaults, and validates a worker JSON config file.
func LoadConfig(path string) (WorkerConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return WorkerConfig{}, err
	}
	return ParseConfig(data)
}

// ParseConfig parses JSON bytes into a validated WorkerConfig with defaults applied.
func ParseConfig(data []byte) (WorkerConfig, error) {
	cfg := DefaultWorkerConfig()
	if err := json.Unmarshal(data, &cfg); err != nil {
		return WorkerConfig{}, err
	}
	if cfg.GitHub.Concurrency <= 0 {
		cfg.GitHub.Concurrency = 4
	}
	if err := cfg.Validate(); err != nil {
		return WorkerConfig{}, err
	}
	return cfg, nil
}

// Validate enforces all WorkerConfig invariants.
func (c WorkerConfig) Validate() error {
	if c.NodeID == "" {
		return errors.New("node_id must not be empty")
	}
	if !c.Role.IsValid() {
		return fmt.Errorf("invalid role %q", c.Role)
	}
	if c.Name == "" {
		return errors.New("name must not be empty")
	}
	if c.Description == "" {
		return errors.New("description must not be empty")
	}
	if c.CoordinatorPort < 1 || c.CoordinatorPort > 65535 {
		return fmt.Errorf("invalid coordinator_port %d", c.CoordinatorPort)
	}
	if c.ConnectTimeoutSeconds <= 0 || c.RegistrationTimeoutSeconds <= 0 || c.IOTimeoutSeconds <= 0 {
		return errors.New("timeouts must be > 0")
	}
	if c.ReconnectDelaySeconds < 0 || c.HeartbeatIntervalSeconds < 0 {
		return errors.New("reconnect_delay_seconds and heartbeat_interval_seconds must be >= 0")
	}
	if len(c.Bids) == 0 {
		return errors.New("bids must contain at least one task type")
	}
	for tt, policy := range c.Bids {
		if !tt.IsValid() {
			return fmt.Errorf("invalid bid task type %q", tt)
		}
		if policy.CapabilityScore < 0 || policy.CapabilityScore > 100 {
			return fmt.Errorf("bid %s capability_score out of [0, 100]", tt)
		}
		if policy.Quote < 0 || policy.Quote > 100 {
			return fmt.Errorf("bid %s quote out of [0, 100]", tt)
		}
	}
	if c.GitHub.TimeoutSeconds <= 0 || c.GitHub.MaxFileBytes < 512 || c.GitHub.MaxFiles < 1 || c.GitHub.MaxFiles > 50 ||
		c.GitHub.MaxIssues < 0 || c.GitHub.MaxIssues > 30 || c.GitHub.MaxTotalChars < 1000 {
		return errors.New("invalid github settings")
	}
	if c.LLM.TimeoutSeconds <= 0 || c.LLM.MaxRetries < 0 || c.LLM.MaxRetries > 5 ||
		c.LLM.OutputAttempts < 1 || c.LLM.OutputAttempts > 4 ||
		c.LLM.MaxTokens < 128 || c.LLM.MaxTokens > 16384 ||
		c.LLM.Temperature < 0 || c.LLM.Temperature > 2 {
		return errors.New("invalid llm settings")
	}
	return nil
}
