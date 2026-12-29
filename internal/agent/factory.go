package agent

import (
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/resonaaaaa/multiagent-guide/internal/llm"
	"github.com/resonaaaaa/multiagent-guide/internal/repository"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

// GitHubRepositoryFactory builds a commit-pinned GitHubRepository factory from WorkerConfig.
func GitHubRepositoryFactory(cfg WorkerConfig, tokenOverride ...string) RepositoryFactory {
	token := os.Getenv(cfg.GitHub.TokenEnv)
	if len(tokenOverride) > 0 {
		token = tokenOverride[0]
	}
	gh := cfg.GitHub
	return func(repositoryURL, commitSHA string) (repository.Reader, error) {
		return repository.NewGitHubRepository(repositoryURL, commitSHA, repository.GitHubOptions{
			Token:        token,
			APIBaseURL:   gh.APIBaseURL,
			RawBaseURL:   gh.RawBaseURL,
			WebBaseURL:   gh.WebBaseURL,
			Timeout:      time.Duration(gh.TimeoutSeconds * float64(time.Second)),
			MaxFileBytes: gh.MaxFileBytes,
		})
	}
}

// CreateAgents wires role-appropriate Pipeline executors filtered by cfg.Bids.
func CreateAgents(cfg WorkerConfig, completer llm.JSONCompleter, factory RepositoryFactory, logger ...*slog.Logger) map[contracts.TaskType]AgentExecutor {
	var strategies map[contracts.TaskType]TaskStrategy
	switch cfg.Role {
	case RoleB:
		strategies = map[contracts.TaskType]TaskStrategy{
			contracts.TaskInstallDependencies: DependencyStrategy{},
			contracts.TaskMinimalExample:      MinimalExampleStrategy{Deep: false},
		}
	case RoleC:
		strategies = map[contracts.TaskType]TaskStrategy{
			contracts.TaskMinimalExample: MinimalExampleStrategy{Deep: true},
		}
	default:
		strategies = map[contracts.TaskType]TaskStrategy{
			contracts.TaskCommonIssues: CommonIssuesStrategy{},
		}
	}

	out := make(map[contracts.TaskType]AgentExecutor, len(cfg.Bids))
	for tt, strategy := range strategies {
		if _, ok := cfg.Bids[tt]; ok {
			out[tt] = NewPipeline(cfg, factory, completer, strategy, logger...)
		}
	}
	return out
}

// BuildRuntime constructs a complete AgentRuntime for one B/C/D process.
func BuildRuntime(cfg WorkerConfig, completer llm.JSONCompleter, factory RepositoryFactory, logger ...*slog.Logger) (*AgentRuntime, error) {
	if factory == nil {
		factory = GitHubRepositoryFactory(cfg)
	}
	executors := CreateAgents(cfg, completer, factory, logger...)
	var missing []string
	for tt := range cfg.Bids {
		if _, ok := executors[tt]; !ok {
			missing = append(missing, string(tt))
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return nil, fmt.Errorf("role %s cannot bid on: %s", cfg.Role, strings.Join(missing, ", "))
	}
	return NewAgentRuntime(cfg, executors, logger...)
}
