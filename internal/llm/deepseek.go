package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// DeepSeekOptions configures DeepSeekClient.
type DeepSeekOptions struct {
	BaseURL      string
	Model        string
	Timeout      time.Duration
	MaxRetries   int
	MaxTokens    int
	Temperature  float64
	RetryBackoff time.Duration
	HTTPClient   *http.Client
}

// DeepSeekClient calls an OpenAI-compatible POST {base_url}/chat/completions endpoint.
type DeepSeekClient struct {
	apiKey       string
	baseURL      string
	model        string
	maxRetries   int
	maxTokens    int
	temperature  float64
	retryBackoff time.Duration
	client       *http.Client
}

// NewDeepSeekClient constructs a DeepSeekClient, rejecting an empty API key immediately.
func NewDeepSeekClient(apiKey string, opts DeepSeekOptions) (*DeepSeekClient, error) {
	trimmedKey := strings.TrimSpace(apiKey)
	if trimmedKey == "" {
		return nil, &Error{
			Code:    "LLM_API_KEY_MISSING",
			Message: "A DeepSeek API key is required",
			Kind:    KindConfiguration,
		}
	}
	baseURL := strings.TrimRight(strings.TrimSpace(opts.BaseURL), "/")
	if baseURL == "" {
		baseURL = "https://api.deepseek.com"
	}
	model := strings.TrimSpace(opts.Model)
	if model == "" {
		model = "deepseek-chat"
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	maxRetries := opts.MaxRetries
	if maxRetries < 0 {
		maxRetries = 0
	}
	maxTokens := opts.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 2048
	}
	retryBackoff := opts.RetryBackoff
	if retryBackoff < 0 {
		retryBackoff = 0
	}
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	return &DeepSeekClient{
		apiKey:       trimmedKey,
		baseURL:      baseURL,
		model:        model,
		maxRetries:   maxRetries,
		maxTokens:    maxTokens,
		temperature:  opts.Temperature,
		retryBackoff: retryBackoff,
		client:       client,
	}, nil
}

// Close implements JSONCompleter.
func (c *DeepSeekClient) Close() error {
	return nil
}

// CompleteJSON invokes the chat completion endpoint and extracts one JSON object.
func (c *DeepSeekClient) CompleteJSON(ctx context.Context, systemPrompt, userPrompt string) (map[string]any, error) {
	reqBody := map[string]any{
		"model": c.model,
		"messages": []map[string]string{
			{"role": "system", "content": systemPrompt},
			{"role": "user", "content": userPrompt},
		},
		"temperature":     c.temperature,
		"max_tokens":      c.maxTokens,
		"stream":          false,
		"response_format": map[string]string{"type": "json_object"},
	}
	encoded, err := json.Marshal(reqBody)
	if err != nil {
		return nil, &Error{Code: "LLM_REQUEST_FAILED", Message: err.Error(), Err: err}
	}
	endpoint := c.baseURL + "/chat/completions"

	var lastErr *Error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encoded))
		if err != nil {
			return nil, &Error{Code: "LLM_REQUEST_FAILED", Message: err.Error(), Err: err}
		}
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
		req.Header.Set("Content-Type", "application/json")

		resp, err := c.client.Do(req)
		if err != nil {
			lastErr = classifyLLMTransportError(err)
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil, lastErr
			}
		} else {
			if resp.StatusCode < 400 {
				parsed, parseErr := parseChatCompletionResponse(resp.Body)
				_ = resp.Body.Close()
				return parsed, parseErr
			}
			lastErr = classifyLLMHTTPError(resp.StatusCode)
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			if !lastErr.Retryable {
				return nil, lastErr
			}
		}

		if attempt < c.maxRetries {
			delay := c.retryBackoff * time.Duration(1<<attempt)
			if delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return nil, classifyLLMTransportError(ctx.Err())
				case <-timer.C:
				}
			}
		}
	}
	return nil, lastErr
}

func classifyLLMTransportError(err error) *Error {
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return &Error{Code: "LLM_TIMEOUT", Message: "DeepSeek API request timed out", Retryable: true, Err: err}
	}
	return &Error{Code: "LLM_TRANSPORT_ERROR", Message: "DeepSeek API transport failed", Retryable: true, Err: err}
}

func classifyLLMHTTPError(status int) *Error {
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return &Error{
			Code:    "LLM_AUTH_ERROR",
			Message: fmt.Sprintf("DeepSeek API rejected the credentials (HTTP %d)", status),
		}
	case status == http.StatusTooManyRequests:
		return &Error{
			Code:      "LLM_RATE_LIMITED",
			Message:   "DeepSeek API rate limit exceeded (HTTP 429)",
			Retryable: true,
		}
	case status >= 500:
		return &Error{
			Code:      "LLM_UNAVAILABLE",
			Message:   fmt.Sprintf("DeepSeek API is temporarily unavailable (HTTP %d)", status),
			Retryable: true,
		}
	default:
		return &Error{
			Code:    "LLM_REQUEST_FAILED",
			Message: fmt.Sprintf("DeepSeek API request failed (HTTP %d)", status),
		}
	}
}

func parseChatCompletionResponse(r io.Reader) (map[string]any, error) {
	var body struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(r).Decode(&body); err != nil {
		return nil, &Error{
			Code:      "LLM_INVALID_RESPONSE",
			Message:   "DeepSeek API response was not valid JSON",
			Retryable: true,
			Kind:      KindInvalidResponse,
			Err:       err,
		}
	}
	if len(body.Choices) == 0 {
		return nil, &Error{
			Code:      "LLM_INVALID_RESPONSE",
			Message:   "DeepSeek API response did not contain a choice",
			Retryable: true,
			Kind:      KindInvalidResponse,
		}
	}
	content := body.Choices[0].Message.Content
	if strings.TrimSpace(content) == "" {
		return nil, &Error{
			Code:      "LLM_INVALID_RESPONSE",
			Message:   "DeepSeek API returned empty message content",
			Retryable: true,
			Kind:      KindInvalidResponse,
		}
	}
	return ParseJSONObject(content)
}

// ParseJSONObject extracts one JSON object from plain text, optionally fenced in ```.
func ParseJSONObject(content string) (map[string]any, error) {
	text := strings.TrimSpace(content)
	if strings.HasPrefix(text, "```") {
		lines := strings.Split(text, "\n")
		if len(lines) > 0 && strings.HasPrefix(strings.TrimSpace(lines[0]), "```") {
			lines = lines[1:]
		}
		if len(lines) > 0 && strings.TrimSpace(lines[len(lines)-1]) == "```" {
			lines = lines[:len(lines)-1]
		}
		text = strings.TrimSpace(strings.Join(lines, "\n"))
	}

	candidates := []string{text}
	firstBrace := strings.IndexByte(text, '{')
	lastBrace := strings.LastIndexByte(text, '}')
	if firstBrace != -1 && lastBrace > firstBrace {
		candidates = append(candidates, text[firstBrace:lastBrace+1])
	}

	for _, candidate := range candidates {
		var parsed any
		if err := json.Unmarshal([]byte(candidate), &parsed); err != nil {
			continue
		}
		obj, ok := parsed.(map[string]any)
		if !ok {
			return nil, &Error{
				Code:      "LLM_INVALID_JSON",
				Message:   "Model output must be one JSON object",
				Retryable: true,
				Kind:      KindInvalidResponse,
			}
		}
		return obj, nil
	}

	return nil, &Error{
		Code:      "LLM_INVALID_JSON",
		Message:   "Model output did not contain a valid JSON object",
		Retryable: true,
		Kind:      KindInvalidResponse,
	}
}
