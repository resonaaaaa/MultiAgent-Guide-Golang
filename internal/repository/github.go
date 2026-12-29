package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const defaultUserAgent = "MultiAgent-Guide-Worker/1.0"

// GitHubOptions configures GitHub REST API access.
type GitHubOptions struct {
	Token        string
	APIBaseURL   string
	RawBaseURL   string
	WebBaseURL   string
	Timeout      time.Duration
	MaxFileBytes int
	HTTPClient   *http.Client
}

func (o GitHubOptions) withDefaults() GitHubOptions {
	if o.APIBaseURL == "" {
		o.APIBaseURL = "https://api.github.com"
	}
	o.APIBaseURL = strings.TrimRight(o.APIBaseURL, "/")
	if o.RawBaseURL == "" {
		o.RawBaseURL = "https://raw.githubusercontent.com"
	}
	o.RawBaseURL = strings.TrimRight(o.RawBaseURL, "/")
	if o.WebBaseURL == "" {
		o.WebBaseURL = "https://github.com"
	}
	o.WebBaseURL = strings.TrimRight(o.WebBaseURL, "/")
	if o.Timeout <= 0 {
		o.Timeout = 20 * time.Second
	}
	if o.MaxFileBytes <= 0 {
		o.MaxFileBytes = 20_000
	}
	o.Token = strings.TrimSpace(o.Token)
	return o
}

// ResolveCommit resolves a branch, tag, or commit ref on GitHub to a full 40-char commit SHA.
func ResolveCommit(ctx context.Context, repositoryURL, repositoryRef string, opts GitHubOptions) (string, error) {
	owner, repo, err := ParseGitHubRepositoryURL(repositoryURL)
	if err != nil {
		return "", err
	}
	ref := strings.TrimSpace(repositoryRef)
	if ref == "" {
		ref = "main"
	}
	opts = opts.withDefaults()
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: opts.Timeout}
	}

	endpoint := fmt.Sprintf(
		"%s/repos/%s/%s/commits/%s",
		opts.APIBaseURL,
		url.PathEscape(owner),
		url.PathEscape(repo),
		url.PathEscape(ref),
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", &Error{Code: "GITHUB_REQUEST_FAILED", Message: err.Error(), Err: err}
	}
	applyGitHubHeaders(req, opts.Token, "application/vnd.github+json")

	resp, err := client.Do(req)
	if err != nil {
		return "", classifyTransportError(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return "", classifyHTTPError(resp)
	}
	var payload struct {
		SHA string `json:"sha"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return "", &Error{Code: "GITHUB_BAD_RESPONSE", Message: "GitHub commit response was not valid JSON", Err: err}
	}
	return NormalizeCommitSHA(payload.SHA)
}

// GitHubRepository is a commit-pinned GitHub reader for worker agents.
type GitHubRepository struct {
	Owner     string
	Repo      string
	CommitSHA string

	opts   GitHubOptions
	client *http.Client

	treeMu        sync.Mutex
	treeCached    bool
	tree          []RepositoryPath
	treeTruncated bool
}

// NewGitHubRepository creates a commit-pinned GitHubRepository.
func NewGitHubRepository(repositoryURL, commitSHA string, opts GitHubOptions) (*GitHubRepository, error) {
	owner, repo, err := ParseGitHubRepositoryURL(repositoryURL)
	if err != nil {
		return nil, err
	}
	sha, err := NormalizeCommitSHA(commitSHA)
	if err != nil {
		return nil, err
	}
	opts = opts.withDefaults()
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: opts.Timeout}
	}
	return &GitHubRepository{
		Owner:     owner,
		Repo:      repo,
		CommitSHA: sha,
		opts:      opts,
		client:    client,
	}, nil
}

// FullName returns "owner/repo".
func (g *GitHubRepository) FullName() string {
	return g.Owner + "/" + g.Repo
}

// Permalink returns the browser-openable blob URL pinned to CommitSHA.
func (g *GitHubRepository) Permalink(path string) string {
	cleaned := strings.TrimLeft(path, "/")
	return fmt.Sprintf(
		"%s/%s/%s/blob/%s/%s",
		g.opts.WebBaseURL,
		url.PathEscape(g.Owner),
		url.PathEscape(g.Repo),
		g.CommitSHA,
		escapePathPreservingSlashes(cleaned),
	)
}

// TreeTruncated reports whether the cached Git tree response was truncated by GitHub.
func (g *GitHubRepository) TreeTruncated() bool {
	g.treeMu.Lock()
	defer g.treeMu.Unlock()
	return g.treeTruncated
}

// Close implements Reader.
func (g *GitHubRepository) Close() error {
	return nil
}

// ListPaths lists all file blobs in the pinned commit's recursive Git tree (cached).
func (g *GitHubRepository) ListPaths(ctx context.Context) ([]RepositoryPath, error) {
	g.treeMu.Lock()
	if g.treeCached {
		out := append([]RepositoryPath(nil), g.tree...)
		g.treeMu.Unlock()
		return out, nil
	}
	g.treeMu.Unlock()

	endpoint := fmt.Sprintf(
		"%s/repos/%s/%s/git/trees/%s?recursive=1",
		g.opts.APIBaseURL,
		url.PathEscape(g.Owner),
		url.PathEscape(g.Repo),
		g.CommitSHA,
	)
	resp, err := g.doGET(ctx, endpoint, "application/vnd.github+json")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var body struct {
		Tree      []json.RawMessage `json:"tree"`
		Truncated bool              `json:"truncated"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, &Error{Code: "GITHUB_BAD_RESPONSE", Message: "GitHub tree response was not valid JSON", Err: err}
	}
	if body.Tree == nil {
		return nil, &Error{Code: "GITHUB_BAD_RESPONSE", Message: "GitHub tree response did not contain a file list"}
	}

	paths := make([]RepositoryPath, 0, len(body.Tree))
	for _, rawEntry := range body.Tree {
		var entry struct {
			Path string `json:"path"`
			Type string `json:"type"`
			Size *int   `json:"size"`
		}
		if err := json.Unmarshal(rawEntry, &entry); err != nil {
			continue
		}
		if entry.Type != "blob" || entry.Path == "" {
			continue
		}
		paths = append(paths, RepositoryPath{Path: entry.Path, Size: entry.Size})
	}

	g.treeMu.Lock()
	g.tree = paths
	g.treeTruncated = body.Truncated
	g.treeCached = true
	out := append([]RepositoryPath(nil), g.tree...)
	g.treeMu.Unlock()
	return out, nil
}

// ReadFile reads one text file at CommitSHA using api.github.com raw+json media type,
// capping read memory via io.LimitReader and repairing any split UTF-8 trailing bytes.
func (g *GitHubRepository) ReadFile(ctx context.Context, path string) (RepositoryFile, error) {
	cleaned := strings.TrimLeft(path, "/")
	endpoint := fmt.Sprintf(
		"%s/repos/%s/%s/contents/%s?ref=%s",
		g.opts.APIBaseURL,
		url.PathEscape(g.Owner),
		url.PathEscape(g.Repo),
		escapePathPreservingSlashes(cleaned),
		url.QueryEscape(g.CommitSHA),
	)
	resp, err := g.doGET(ctx, endpoint, "application/vnd.github.raw+json")
	if err != nil {
		return RepositoryFile{}, err
	}
	defer resp.Body.Close()

	limit := int64(g.opts.MaxFileBytes)
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return RepositoryFile{}, classifyTransportError(err)
	}
	truncated := int64(len(raw)) > limit
	if truncated {
		raw = raw[:limit]
	}
	content := strings.ToValidUTF8(string(raw), "\uFFFD")
	return RepositoryFile{
		Path:      cleaned,
		Content:   content,
		URL:       g.Permalink(cleaned),
		Truncated: truncated,
	}, nil
}

// ListIssues returns up to limit recent GitHub issues, excluding pull requests.
func (g *GitHubRepository) ListIssues(ctx context.Context, limit int) ([]RepositoryIssue, error) {
	if limit <= 0 {
		return []RepositoryIssue{}, nil
	}
	perPage := limit * 2
	if perPage < 10 {
		perPage = 10
	}
	if perPage > 100 {
		perPage = 100
	}
	endpoint := fmt.Sprintf(
		"%s/repos/%s/%s/issues?state=all&sort=updated&direction=desc&per_page=%d",
		g.opts.APIBaseURL,
		url.PathEscape(g.Owner),
		url.PathEscape(g.Repo),
		perPage,
	)
	resp, err := g.doGET(ctx, endpoint, "application/vnd.github+json")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var rawItems []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&rawItems); err != nil {
		return nil, &Error{Code: "GITHUB_BAD_RESPONSE", Message: "GitHub issues response was not a valid JSON list", Err: err}
	}

	issues := make([]RepositoryIssue, 0, limit)
	for _, item := range rawItems {
		if _, isPR := item["pull_request"]; isPR {
			continue
		}
		numFloat, ok := item["number"].(float64)
		if !ok {
			continue
		}
		number := int(numFloat)
		title := stringField(item["title"])
		if title == "" {
			title = "Issue #" + strconv.Itoa(number)
		}
		body := truncateRunesSimple(stringField(item["body"]), g.opts.MaxFileBytes)
		htmlURL := stringField(item["html_url"])
		if htmlURL == "" {
			htmlURL = fmt.Sprintf("%s/%s/%s/issues/%d", g.opts.WebBaseURL, g.Owner, g.Repo, number)
		}
		state := stringField(item["state"])
		if state == "" {
			state = "open"
		}
		var labels []string
		if rawLabels, ok := item["labels"].([]any); ok {
			for _, rl := range rawLabels {
				if lm, ok := rl.(map[string]any); ok {
					if name := stringField(lm["name"]); name != "" {
						labels = append(labels, name)
					}
				}
			}
		}
		issues = append(issues, RepositoryIssue{
			Number: number,
			Title:  title,
			Body:   body,
			URL:    htmlURL,
			State:  state,
			Labels: labels,
		})
		if len(issues) >= limit {
			break
		}
	}
	return issues, nil
}

func (g *GitHubRepository) doGET(ctx context.Context, endpoint, accept string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, &Error{Code: "GITHUB_REQUEST_FAILED", Message: err.Error(), Err: err}
	}
	applyGitHubHeaders(req, g.opts.Token, accept)
	resp, err := g.client.Do(req)
	if err != nil {
		return nil, classifyTransportError(err)
	}
	if resp.StatusCode >= 400 {
		defer resp.Body.Close()
		return nil, classifyHTTPError(resp)
	}
	return resp, nil
}

func applyGitHubHeaders(req *http.Request, token, accept string) {
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Accept", accept)
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
}

func classifyTransportError(err error) *Error {
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return &Error{Code: "GITHUB_TIMEOUT", Message: "GitHub request timed out", Retryable: true, Err: err}
	}
	return &Error{Code: "GITHUB_TRANSPORT_ERROR", Message: "GitHub request failed", Retryable: true, Err: err}
}

func classifyHTTPError(resp *http.Response) *Error {
	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 500))
	body := strings.ToLower(string(bodyBytes))
	status := resp.StatusCode
	switch {
	case status == http.StatusNotFound:
		return &Error{
			Code:    "GITHUB_NOT_FOUND",
			Message: "Repository, commit, or requested resource was not found (HTTP 404)",
		}
	case status == http.StatusTooManyRequests ||
		(status == http.StatusForbidden && (resp.Header.Get("X-RateLimit-Remaining") == "0" || strings.Contains(body, "rate limit"))):
		return &Error{
			Code:      "GITHUB_RATE_LIMITED",
			Message:   "GitHub API rate limit exceeded (HTTP 403/429)",
			Retryable: true,
		}
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return &Error{
			Code:    "GITHUB_ACCESS_DENIED",
			Message: fmt.Sprintf("GitHub denied access (HTTP %d)", status),
		}
	case status >= 500:
		return &Error{
			Code:      "GITHUB_UNAVAILABLE",
			Message:   fmt.Sprintf("GitHub is temporarily unavailable (HTTP %d)", status),
			Retryable: true,
		}
	default:
		return &Error{
			Code:    "GITHUB_REQUEST_FAILED",
			Message: fmt.Sprintf("GitHub request failed (HTTP %d)", status),
		}
	}
}

func escapePathPreservingSlashes(p string) string {
	parts := strings.Split(p, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return strings.Join(parts, "/")
}

func stringField(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func truncateRunesSimple(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes])
}
