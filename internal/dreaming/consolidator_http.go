package dreaming

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	// DefaultDreamModel routes dreaming consolidation to the strong local pool so private history stays local.
	DefaultDreamModel = "pool/local-strong"
)

// HTTPConsolidatorConfig configures the OpenAI-compatible Model Hub consolidator adapter.
type HTTPConsolidatorConfig struct {
	BaseURL string
	Model   string
	APIKey  string
	Timeout time.Duration
	Client  *http.Client
}

// HTTPConsolidator calls an OpenAI-compatible /v1/chat/completions endpoint (such as Model Hub pool/local-strong)
// to generate a structured ConsolidationPlan.
type HTTPConsolidator struct {
	baseURL string
	model   string
	apiKey  string
	client  *http.Client
}

// NewHTTPConsolidator creates an OpenAI-compatible HTTP Consolidator.
func NewHTTPConsolidator(cfg HTTPConsolidatorConfig) (*HTTPConsolidator, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if base == "" {
		return nil, errors.New("hub BaseURL is required")
	}
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		model = DefaultDreamModel
	}
	client := cfg.Client
	if client == nil {
		timeout := cfg.Timeout
		if timeout <= 0 {
			timeout = 60 * time.Second
		}
		client = &http.Client{Timeout: timeout}
	}
	return &HTTPConsolidator{
		baseURL: base,
		model:   model,
		apiKey:  cfg.APIKey,
		client:  client,
	}, nil
}

type chatCompletionRequest struct {
	Model          string          `json:"model"`
	Temperature    float64         `json:"temperature"`
	Messages       []chatMessage   `json:"messages"`
	ResponseFormat *responseFormat `json:"response_format,omitempty"`
}

type responseFormat struct {
	Type string `json:"type"`
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type chatCompletionResponse struct {
	Choices []struct {
		Message chatMessage `json:"message"`
	} `json:"choices"`
}

const consolidationSystemPrompt = `You are a memory consolidation engine performing offline dreaming.
Return ONLY valid JSON matching ConsolidationPlan: {"mutations":[...],"proposals":[...]}.
Rules:
1. Resolve contradictions by emitting action "supersede" with target_id set to the older entry ID (never delete provenance).
2. Convert relative dates ("yesterday", "tomorrow", "next week") to absolute ISO-8601 dates (YYYY-MM-DD) anchored to signal.emitted_at.
3. Deduplicate repeated lessons/facts while unioning all evidence_refs.
4. NEVER modify or supersede active human_edit entries; emit a tier_c proposal with applied=false instead.
5. Tier C proposals (permissions, data_policy, external_write) MUST ALWAYS have applied=false.`

// Consolidate sends bounded dreaming input to Model Hub /v1/chat/completions and decodes ConsolidationPlan.
func (c *HTTPConsolidator) Consolidate(ctx context.Context, input ConsolidationInput) (ConsolidationPlan, error) {
	payloadBytes, err := json.Marshal(input)
	if err != nil {
		return ConsolidationPlan{}, fmt.Errorf("marshal consolidation input: %w", err)
	}

	reqBody := chatCompletionRequest{
		Model:       c.model,
		Temperature: 0,
		Messages: []chatMessage{
			{Role: "system", Content: consolidationSystemPrompt},
			{Role: "user", Content: string(payloadBytes)},
		},
		ResponseFormat: &responseFormat{Type: "json_object"},
	}
	encodedReq, err := json.Marshal(reqBody)
	if err != nil {
		return ConsolidationPlan{}, fmt.Errorf("marshal chat completion request: %w", err)
	}

	endpoint := c.baseURL + "/v1/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encodedReq))
	if err != nil {
		return ConsolidationPlan{}, fmt.Errorf("build hub request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return ConsolidationPlan{}, fmt.Errorf("call model hub %s: %w", endpoint, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return ConsolidationPlan{}, fmt.Errorf("read model hub response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ConsolidationPlan{}, fmt.Errorf("model hub returned HTTP %d", resp.StatusCode)
	}

	var completion chatCompletionResponse
	if err := json.Unmarshal(body, &completion); err != nil {
		return ConsolidationPlan{}, fmt.Errorf("decode chat completion response: %w", err)
	}
	if len(completion.Choices) == 0 {
		return ConsolidationPlan{}, errors.New("model hub returned zero completion choices")
	}

	rawPlan := stripCodeFences(completion.Choices[0].Message.Content)
	var plan ConsolidationPlan
	if err := json.Unmarshal([]byte(rawPlan), &plan); err != nil {
		return ConsolidationPlan{}, fmt.Errorf("decode consolidation plan JSON: %w", err)
	}
	return plan, nil
}

func stripCodeFences(s string) string {
	trimmed := strings.TrimSpace(s)
	if !strings.HasPrefix(trimmed, "```") {
		return trimmed
	}
	if nl := strings.IndexByte(trimmed, '\n'); nl >= 0 {
		trimmed = trimmed[nl+1:]
	}
	trimmed = strings.TrimSuffix(strings.TrimSpace(trimmed), "```")
	return strings.TrimSpace(trimmed)
}
