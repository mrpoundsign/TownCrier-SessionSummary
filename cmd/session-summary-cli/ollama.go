// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// ChatMessage represents a single role/content message in Ollama's /api/chat payload.
type ChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// OllamaModelInfo describes a model returned by /api/tags.
type OllamaModelInfo struct {
	Name    string `json:"name"`
	Model   string `json:"model"`
	Size    int64  `json:"size"`
	Details struct {
		Family            string `json:"family"`
		ParameterSize     string `json:"parameter_size"`
		QuantizationLevel string `json:"quantization_level"`
		ContextLength     int    `json:"context_length"`
	} `json:"details"`
	Capabilities []string `json:"capabilities"`
}

// RunningModelInfo describes a currently loaded model returned by /api/ps.
type RunningModelInfo struct {
	Name          string `json:"name"`
	SizeVRAM      int64  `json:"size_vram"`
	ContextLength int    `json:"context_length"`
	ExpiresAt     string `json:"expires_at"`
}

// CallMetrics captures timing and token statistics for a single Ollama request.
type CallMetrics struct {
	WallSeconds  float64 `json:"wall_seconds"`
	PromptTokens int     `json:"prompt_tokens"`
	EvalTokens   int     `json:"eval_tokens"`
	TokensPerSec float64 `json:"tokens_per_sec"`
}

// ChatConfig configures an Ollama /api/chat call.
type ChatConfig struct {
	Model       string
	NumCtx      int
	Temperature float64
	Think       bool
	KeepAlive   string
}

// OllamaClient talks to a remote or local Ollama HTTP server.
type OllamaClient struct {
	baseURL    string
	httpClient *http.Client
}

// NewOllamaClient constructs an OllamaClient targeting baseURL.
func NewOllamaClient(baseURL string, timeout time.Duration) *OllamaClient {
	if timeout <= 0 {
		timeout = 120 * time.Second
	}
	return &OllamaClient{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

// ListModels fetches /api/tags and /api/ps from the Ollama server.
func (c *OllamaClient) ListModels(ctx context.Context) ([]OllamaModelInfo, []RunningModelInfo, error) {
	var tagsResp struct {
		Models []OllamaModelInfo `json:"models"`
	}
	if err := c.getJSON(ctx, "/api/tags", &tagsResp); err != nil {
		return nil, nil, fmt.Errorf("fetch /api/tags: %w", err)
	}

	var psResp struct {
		Models []RunningModelInfo `json:"models"`
	}
	if err := c.getJSON(ctx, "/api/ps", &psResp); err != nil {
		return tagsResp.Models, nil, fmt.Errorf("fetch /api/ps: %w", err)
	}
	return tagsResp.Models, psResp.Models, nil
}

func (c *OllamaClient) getJSON(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, http.NoBody)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

type ollamaChatRequest struct {
	Model     string        `json:"model"`
	Messages  []ChatMessage `json:"messages"`
	Stream    bool          `json:"stream"`
	Think     *bool         `json:"think,omitempty"`
	KeepAlive any           `json:"keep_alive,omitempty"`
	Format    any           `json:"format,omitempty"`
	Options   ollamaOptions `json:"options"`
}

type ollamaOptions struct {
	NumCtx      int     `json:"num_ctx"`
	Temperature float64 `json:"temperature"`
}

type ollamaChatResponse struct {
	Message struct {
		Role     string `json:"role"`
		Content  string `json:"content"`
		Thinking string `json:"thinking,omitempty"`
	} `json:"message"`
	DoneReason      string `json:"done_reason,omitempty"`
	PromptEvalCount int    `json:"prompt_eval_count"`
	EvalCount       int    `json:"eval_count"`
	EvalDuration    int64  `json:"eval_duration"`
	Error           string `json:"error,omitempty"`
}

// ChatText sends a /api/chat request and returns plain text content and metrics.
func (c *OllamaClient) ChatText(ctx context.Context, cfg ChatConfig, messages []ChatMessage) (string, CallMetrics, error) {
	return c.chat(ctx, cfg, messages, nil)
}

// ChatJSON sends a /api/chat request with format="json", parses into target, and retries once on malformed JSON.
func (c *OllamaClient) ChatJSON(ctx context.Context, cfg ChatConfig, messages []ChatMessage, target any) (CallMetrics, error) {
	return c.ChatJSONSchema(ctx, cfg, messages, "json", target)
}

// ChatJSONSchema sends a /api/chat request with an explicit JSON schema (or "json"), parses into target, and retries once on malformed JSON.
func (c *OllamaClient) ChatJSONSchema(ctx context.Context, cfg ChatConfig, messages []ChatMessage, schema any, target any) (CallMetrics, error) {
	var totalMetrics CallMetrics
	var lastErr error

	if schema == nil {
		schema = "json"
	}

	for attempt := range 2 {
		raw, m, err := c.chat(ctx, cfg, messages, schema)
		totalMetrics.WallSeconds += m.WallSeconds
		totalMetrics.PromptTokens += m.PromptTokens
		totalMetrics.EvalTokens += m.EvalTokens
		if m.TokensPerSec > 0 {
			totalMetrics.TokensPerSec = m.TokensPerSec
		}
		if err != nil {
			return totalMetrics, err
		}

		cleaned := stripCodeFences(raw)
		if err := json.Unmarshal([]byte(cleaned), target); err == nil {
			return totalMetrics, nil
		} else {
			lastErr = fmt.Errorf("decode JSON response (attempt %d): %w (raw=%q)", attempt+1, err, truncateStr(raw, 200))
		}
	}
	return totalMetrics, lastErr
}

var errEmptyThinkContent = errors.New("ollama exhausted context while thinking")

func (c *OllamaClient) chat(ctx context.Context, cfg ChatConfig, messages []ChatMessage, format any) (string, CallMetrics, error) {
	content, metrics, err := c.chatOnce(ctx, cfg, messages, format)
	if !errors.Is(err, errEmptyThinkContent) {
		return content, metrics, err
	}

	fmt.Fprintln(os.Stderr, "note: model exhausted context while thinking; retrying without thinking")
	fallbackCfg := cfg
	fallbackCfg.Think = false
	fbContent, fbMetrics, fbErr := c.chatOnce(ctx, fallbackCfg, messages, format)
	combined := CallMetrics{
		WallSeconds:  metrics.WallSeconds + fbMetrics.WallSeconds,
		PromptTokens: metrics.PromptTokens + fbMetrics.PromptTokens,
		EvalTokens:   metrics.EvalTokens + fbMetrics.EvalTokens,
		TokensPerSec: fbMetrics.TokensPerSec,
	}
	if combined.TokensPerSec == 0 {
		combined.TokensPerSec = metrics.TokensPerSec
	}
	return fbContent, combined, fbErr
}

func (c *OllamaClient) chatOnce(ctx context.Context, cfg ChatConfig, messages []ChatMessage, format any) (string, CallMetrics, error) {
	think := cfg.Think
	reqBody := ollamaChatRequest{
		Model:    cfg.Model,
		Messages: messages,
		Stream:   false,
		Think:    &think,
		Format:   format,
		Options: ollamaOptions{
			NumCtx:      cfg.NumCtx,
			Temperature: cfg.Temperature,
		},
	}

	ka := strings.TrimSpace(cfg.KeepAlive)
	if ka == "-1" {
		reqBody.KeepAlive = -1
	} else if ka != "" {
		reqBody.KeepAlive = ka
	}

	payload, err := json.Marshal(reqBody)
	if err != nil {
		return "", CallMetrics{}, fmt.Errorf("marshal /api/chat request: %w", err)
	}

	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/chat", bytes.NewReader(payload))
	if err != nil {
		return "", CallMetrics{}, fmt.Errorf("create /api/chat request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", CallMetrics{WallSeconds: time.Since(start).Seconds()}, fmt.Errorf("post /api/chat: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", CallMetrics{WallSeconds: time.Since(start).Seconds()}, fmt.Errorf("ollama HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed ollamaChatResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return "", CallMetrics{WallSeconds: time.Since(start).Seconds()}, fmt.Errorf("decode /api/chat response: %w", err)
	}
	wall := time.Since(start).Seconds()

	if parsed.Error != "" {
		return "", CallMetrics{WallSeconds: wall}, fmt.Errorf("ollama error: %s", parsed.Error)
	}

	var tokPerSec float64
	if parsed.EvalDuration > 0 && parsed.EvalCount > 0 {
		tokPerSec = float64(parsed.EvalCount) / (float64(parsed.EvalDuration) / 1e9)
	}
	metrics := CallMetrics{
		WallSeconds:  wall,
		PromptTokens: parsed.PromptEvalCount,
		EvalTokens:   parsed.EvalCount,
		TokensPerSec: tokPerSec,
	}

	content := strings.TrimSpace(parsed.Message.Content)
	if content == "" {
		if cfg.Think && (strings.TrimSpace(parsed.Message.Thinking) != "" || parsed.DoneReason == "length") {
			return "", metrics, errEmptyThinkContent
		}
		return "", metrics, errors.New("ollama returned empty message content")
	}
	return content, metrics, nil
}

func stripCodeFences(s string) string {
	trimmed := strings.TrimSpace(s)
	if !strings.HasPrefix(trimmed, "```") {
		return trimmed
	}
	if idx := strings.IndexByte(trimmed, '\n'); idx >= 0 {
		trimmed = trimmed[idx+1:]
	} else {
		trimmed = strings.TrimPrefix(trimmed, "```")
	}
	if end := strings.LastIndex(trimmed, "```"); end >= 0 {
		trimmed = trimmed[:end]
	}
	return strings.TrimSpace(trimmed)
}

func truncateStr(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}
