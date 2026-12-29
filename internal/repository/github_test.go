package repository

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

var testSHA = strings.Repeat("b", 40)

func TestParseGitHubRepositoryURL(t *testing.T) {
	valid := []string{
		"https://github.com/acme/demo",
		"https://github.com/acme/demo/",
		"https://www.github.com/acme/demo.git",
		"http://github.com/acme/demo",
	}
	for _, u := range valid {
		owner, repo, err := ParseGitHubRepositoryURL(u)
		if err != nil || owner != "acme" || repo != "demo" {
			t.Fatalf("url=%q: got (%q, %q, %v)", u, owner, repo, err)
		}
	}

	invalid := []string{
		"https://gitlab.com/acme/demo",
		"https://github.com/acme",
		"https://github.com/acme/demo/tree/main",
		"https://github.com/../demo",
		"not-a-url",
	}
	for _, u := range invalid {
		_, _, err := ParseGitHubRepositoryURL(u)
		var repoErr *Error
		if !errors.As(err, &repoErr) || repoErr.Code != "INVALID_REPOSITORY_URL" {
			t.Fatalf("url=%q: expected INVALID_REPOSITORY_URL, got %v", u, err)
		}
	}

	if _, err := NewGitHubRepository("https://github.com/acme/demo", "main", GitHubOptions{}); err == nil {
		t.Fatal("expected INVALID_COMMIT_SHA for branch ref")
	}
}

func TestGitHubRepositoryTreeFileIssuesAndResolveCommit(t *testing.T) {
	var treeCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/repos/acme/demo/commits/main":
			if r.Header.Get("Authorization") != "Bearer secret-token" {
				t.Errorf("missing auth header on resolve commit")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"sha": testSHA})
		case r.URL.Path == "/repos/acme/demo/git/trees/"+testSHA:
			treeCalls.Add(1)
			if r.URL.Query().Get("recursive") != "1" {
				t.Errorf("missing recursive=1")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha": testSHA,
				"tree": []map[string]any{
					{"path": "README.md", "type": "blob", "size": 11},
					{"path": "src", "type": "tree"},
					{"path": "examples/demo.py", "type": "blob", "size": 12},
				},
				"truncated": false,
			})
		case r.URL.Path == "/repos/acme/demo/contents/README.md":
			if r.URL.Query().Get("ref") != testSHA {
				t.Errorf("missing ref=%s", testSHA)
			}
			if r.Header.Get("Accept") != "application/vnd.github.raw+json" {
				t.Errorf("unexpected accept: %s", r.Header.Get("Accept"))
			}
			_, _ = w.Write([]byte("hello world"))
		case r.URL.Path == "/repos/acme/demo/issues":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"number": 1, "title": "PR", "body": "", "html_url": "https://web.test/pr/1", "pull_request": map[string]any{}},
				{"number": 2, "title": "ImportError", "body": "traceback", "state": "open", "labels": []map[string]any{{"name": "bug"}}, "html_url": "https://web.test/issues/2"},
				{"number": 3, "title": "Second", "body": "body", "state": "closed", "labels": []any{}, "html_url": "https://web.test/issues/3"},
				{"number": 4, "title": "Third", "body": "body", "state": "open", "labels": []any{}, "html_url": "https://web.test/issues/4"},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	opts := GitHubOptions{
		Token:        "secret-token",
		APIBaseURL:   srv.URL,
		WebBaseURL:   "https://web.test",
		MaxFileBytes: 10,
	}

	resolved, err := ResolveCommit(context.Background(), "https://github.com/acme/demo", "main", opts)
	if err != nil || resolved != testSHA {
		t.Fatalf("ResolveCommit got (%q, %v)", resolved, err)
	}

	repo, err := NewGitHubRepository("https://github.com/acme/demo", testSHA, opts)
	if err != nil {
		t.Fatalf("NewGitHubRepository: %v", err)
	}

	paths, err := repo.ListPaths(context.Background())
	if err != nil || len(paths) != 2 || paths[0].Path != "README.md" {
		t.Fatalf("ListPaths: paths=%+v err=%v", paths, err)
	}
	// Second call must hit cache.
	_, _ = repo.ListPaths(context.Background())
	if treeCalls.Load() != 1 {
		t.Fatalf("expected 1 cached tree call, got %d", treeCalls.Load())
	}

	file, err := repo.ReadFile(context.Background(), "README.md")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if file.Content != "hello worl" || !file.Truncated || file.URL != "https://web.test/acme/demo/blob/"+testSHA+"/README.md" {
		t.Fatalf("unexpected file: %+v", file)
	}

	repoFull, _ := NewGitHubRepository("https://github.com/acme/demo", testSHA, GitHubOptions{
		Token:        "secret-token",
		APIBaseURL:   srv.URL,
		WebBaseURL:   "https://web.test",
		MaxFileBytes: 1000,
	})
	issues, err := repoFull.ListIssues(context.Background(), 2)
	if err != nil || len(issues) != 2 || issues[0].Number != 2 || issues[1].Number != 3 {
		t.Fatalf("unexpected issues: %+v err=%v", issues, err)
	}
	if len(issues[0].Labels) != 1 || issues[0].Labels[0] != "bug" {
		t.Fatalf("unexpected labels: %+v", issues[0].Labels)
	}
}

func TestGitHubHTTPErrorClassification(t *testing.T) {
	cases := []struct {
		status    int
		headers   map[string]string
		wantCode  string
		retryable bool
	}{
		{403, map[string]string{"X-RateLimit-Remaining": "0"}, "GITHUB_RATE_LIMITED", true},
		{404, nil, "GITHUB_NOT_FOUND", false},
		{500, nil, "GITHUB_UNAVAILABLE", true},
	}

	for _, tc := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			for k, v := range tc.headers {
				w.Header().Set(k, v)
			}
			w.WriteHeader(tc.status)
		}))
		repo, _ := NewGitHubRepository("https://github.com/acme/demo", testSHA, GitHubOptions{APIBaseURL: srv.URL})
		_, err := repo.ListPaths(context.Background())
		srv.Close()

		var repoErr *Error
		if !errors.As(err, &repoErr) || repoErr.Code != tc.wantCode || repoErr.Retryable != tc.retryable {
			t.Fatalf("status=%d: got %+v, want code=%s retryable=%v", tc.status, repoErr, tc.wantCode, tc.retryable)
		}
	}
}
