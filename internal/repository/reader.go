package repository

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

var (
	shaRegex     = regexp.MustCompile(`^[0-9a-f]{40}$`)
	segmentRegex = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)
)

// RepositoryPath represents one file blob in a pinned Git tree.
type RepositoryPath struct {
	Path string
	Size *int
}

// RepositoryFile is one text file fetched at a pinned commit SHA.
type RepositoryFile struct {
	Path      string
	Content   string
	URL       string
	Truncated bool
}

// RepositoryIssue represents one public GitHub Issue (excluding pull requests).
type RepositoryIssue struct {
	Number int
	Title  string
	Body   string
	URL    string
	State  string
	Labels []string
}

// Error represents a classified repository read failure.
type Error struct {
	Code      string
	Message   string
	Retryable bool
	Err       error
}

func (e *Error) Error() string {
	return e.Message
}

func (e *Error) Unwrap() error {
	return e.Err
}

// Reader abstracts repository metadata, file, and issue reads for workers and test doubles.
type Reader interface {
	ListPaths(ctx context.Context) ([]RepositoryPath, error)
	ReadFile(ctx context.Context, path string) (RepositoryFile, error)
	ListIssues(ctx context.Context, limit int) ([]RepositoryIssue, error)
	TreeTruncated() bool
	Close() error
}

// ParseGitHubRepositoryURL validates and extracts (owner, repo) from a public GitHub URL.
func ParseGitHubRepositoryURL(rawURL string) (string, string, error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", "", &Error{
			Code:    "INVALID_REPOSITORY_URL",
			Message: "Only public https://github.com/<owner>/<repo> URLs are supported",
			Err:     err,
		}
	}
	scheme := strings.ToLower(parsed.Scheme)
	host := strings.ToLower(parsed.Host)
	if (scheme != "http" && scheme != "https") || (host != "github.com" && host != "www.github.com") {
		return "", "", &Error{
			Code:    "INVALID_REPOSITORY_URL",
			Message: "Only public https://github.com/<owner>/<repo> URLs are supported",
		}
	}

	rawParts := strings.Split(parsed.Path, "/")
	parts := make([]string, 0, 2)
	for _, p := range rawParts {
		if p != "" {
			parts = append(parts, p)
		}
	}
	if len(parts) != 2 {
		return "", "", &Error{
			Code:    "INVALID_REPOSITORY_URL",
			Message: "Repository URL must point to <owner>/<repo> without extra path segments",
		}
	}

	owner := parts[0]
	repo := strings.TrimSuffix(parts[1], ".git")
	if owner == "" || repo == "" ||
		owner == "." || owner == ".." ||
		repo == "." || repo == ".." ||
		!segmentRegex.MatchString(owner) || !segmentRegex.MatchString(repo) {
		return "", "", &Error{
			Code:    "INVALID_REPOSITORY_URL",
			Message: "Invalid repository owner or name",
		}
	}
	return owner, repo, nil
}

// NormalizeCommitSHA validates and normalizes a 40-char hexadecimal commit SHA.
func NormalizeCommitSHA(sha string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(sha))
	if !shaRegex.MatchString(normalized) {
		return "", &Error{
			Code:    "INVALID_COMMIT_SHA",
			Message: fmt.Sprintf("commit_sha must be a full 40-character hexadecimal commit SHA (got %q)", sha),
		}
	}
	return normalized, nil
}
