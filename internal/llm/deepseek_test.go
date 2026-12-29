package llm

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func completionJSON(content string) map[string]any {
	return map[string]any{
		"choices": []map[string]any{
			{"message": map[string]any{"role": "assistant", "content": content}},
		},
	}
}

func TestDeepSeekClientFencedJSONAndOpenAIContract(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("missing bearer auth")
		}
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req["model"] != "deepseek-chat" || req["stream"] != false {
			t.Errorf("unexpected request body: %+v", req)
		}
		_ = json.NewEncoder(w).Encode(completionJSON("```json\n{\"findings\":[{\"text\":\"ok\",\"citations\":[]}]}\n```"))
	}))
	defer srv.Close()

	cli, err := NewDeepSeekClient("test-key", DeepSeekOptions{
		BaseURL:      srv.URL + "/v1",
		Model:        "deepseek-chat",
		MaxRetries:   1,
		RetryBackoff: 0,
	})
	if err != nil {
		t.Fatalf("NewDeepSeekClient: %v", err)
	}
	res, err := cli.CompleteJSON(context.Background(), "system", "user")
	if err != nil {
		t.Fatalf("CompleteJSON: %v", err)
	}
	findings := res["findings"].([]any)
	if findings[0].(map[string]any)["text"] != "ok" {
		t.Fatalf("unexpected parsed result: %+v", res)
	}
}

func TestDeepSeekClientRetries5xxAndRejectsAuthWithoutRetry(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(completionJSON(`{"findings":[]}`))
	}))
	defer srv.Close()

	cli, _ := NewDeepSeekClient("k", DeepSeekOptions{BaseURL: srv.URL, MaxRetries: 1, RetryBackoff: 0})
	if _, err := cli.CompleteJSON(context.Background(), "s", "u"); err != nil {
		t.Fatalf("expected retry success, got %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 calls, got %d", calls.Load())
	}

	// 401 must not retry.
	var authCalls atomic.Int32
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		authCalls.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer authSrv.Close()

	authCli, _ := NewDeepSeekClient("k", DeepSeekOptions{BaseURL: authSrv.URL, MaxRetries: 2, RetryBackoff: 0})
	_, err := authCli.CompleteJSON(context.Background(), "s", "u")
	var llmErr *Error
	if !errors.As(err, &llmErr) || llmErr.Code != "LLM_AUTH_ERROR" || llmErr.Retryable || authCalls.Load() != 1 {
		t.Fatalf("unexpected auth error: err=%+v calls=%d", llmErr, authCalls.Load())
	}

	// Empty key rejected before request.
	if _, err := NewDeepSeekClient("   ", DeepSeekOptions{}); !errors.As(err, &llmErr) || llmErr.Code != "LLM_API_KEY_MISSING" {
		t.Fatalf("expected LLM_API_KEY_MISSING, got %v", err)
	}

	// Invalid JSON output returns LLM_INVALID_JSON.
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(completionJSON("not json"))
	}))
	defer badSrv.Close()
	badCli, _ := NewDeepSeekClient("k", DeepSeekOptions{BaseURL: badSrv.URL})
	if _, err := badCli.CompleteJSON(context.Background(), "s", "u"); !errors.As(err, &llmErr) || llmErr.Code != "LLM_INVALID_JSON" || llmErr.Kind != KindInvalidResponse {
		t.Fatalf("expected LLM_INVALID_JSON, got %+v", llmErr)
	}
}
