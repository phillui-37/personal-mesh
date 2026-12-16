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
	DefaultDreamModel     = "pool/local-strong"
	DefaultMaxToolSteps   = 4
	HardMaxToolSteps      = 8
	maxToolResultBytes    = 4096
	defaultVerifyLookback = 14 * 24 * time.Hour
)

// HTTPConsolidatorConfig configures the OpenAI-compatible Model Hub consolidator adapter.
type HTTPConsolidatorConfig struct {
	BaseURL      string
	Model        string
	APIKey       string
	Timeout      time.Duration
	Client       *http.Client
	GroundTruth  GroundTruthSource // Optional read-only raw transcript & task-event source for Mt. Moon verification.
	MaxToolSteps int               // Bounded tool-call iterations when GroundTruth is wired (default 4, max 8).
}

// HTTPConsolidator calls an OpenAI-compatible /v1/chat/completions endpoint (such as Model Hub pool/local-strong)
// to generate a structured ConsolidationPlan. When GroundTruth is configured, it runs a bounded read-only
// tool-assisted verification loop before producing the final ConsolidationPlan JSON.
type HTTPConsolidator struct {
	baseURL      string
	model        string
	apiKey       string
	client       *http.Client
	groundTruth  GroundTruthSource
	maxToolSteps int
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
	steps := cfg.MaxToolSteps
	if steps <= 0 {
		steps = DefaultMaxToolSteps
	}
	if steps > HardMaxToolSteps {
		steps = HardMaxToolSteps
	}
	return &HTTPConsolidator{
		baseURL:      base,
		model:        model,
		apiKey:       cfg.APIKey,
		client:       client,
		groundTruth:  cfg.GroundTruth,
		maxToolSteps: steps,
	}, nil
}

type chatCompletionRequest struct {
	Model          string          `json:"model"`
	Temperature    float64         `json:"temperature"`
	Messages       []chatMessage   `json:"messages"`
	Tools          []chatToolDef   `json:"tools,omitempty"`
	ToolChoice     string          `json:"tool_choice,omitempty"`
	ResponseFormat *responseFormat `json:"response_format,omitempty"`
}

type chatToolDef struct {
	Type     string           `json:"type"`
	Function chatToolFunction `json:"function"`
}

type chatToolFunction struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

type chatToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type responseFormat struct {
	Type string `json:"type"`
}

type chatMessage struct {
	Role       string         `json:"role"`
	Content    string         `json:"content"`
	ToolCallID string         `json:"tool_call_id,omitempty"`
	ToolCalls  []chatToolCall `json:"tool_calls,omitempty"`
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
5. Tier C proposals (permissions, data_policy, external_write) MUST ALWAYS have applied=false.
6. When ground-truth verification tools are available and an active memory contradicts a signal, shows a repeated failure, or looks stale, inspect raw transcripts or task events BEFORE superseding and cite exact returned refs in evidence_refs. Also repair any broken_links reported in the input.`

func dreamingVerificationTools() []chatToolDef {
	return []chatToolDef{
		{
			Type: "function",
			Function: chatToolFunction{
				Name:        "search_raw_transcripts",
				Description: "Read-only search over sanitized raw conversation turns to verify ground truth before superseding or accepting a disputed memory claim.",
				Parameters: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"query":         map[string]any{"type": "string", "description": "Keywords to match in recent conversation turns."},
						"lookback_days": map[string]any{"type": "integer", "description": "Days back from input.now to search (default 14, max 90)."},
						"limit":         map[string]any{"type": "integer", "description": "Maximum records (default 6, max 12)."},
					},
				},
			},
		},
		{
			Type: "function",
			Function: chatToolFunction{
				Name:        "search_task_events",
				Description: "Read-only search over raw task execution events (status transitions, failures, rationales) to verify operational facts or repeated failures.",
				Parameters: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"query":         map[string]any{"type": "string", "description": "Keywords to match in task titles, statuses, or rationales."},
						"lookback_days": map[string]any{"type": "integer", "description": "Days back from input.now to search (default 14, max 90)."},
						"limit":         map[string]any{"type": "integer", "description": "Maximum records (default 6, max 12)."},
					},
				},
			},
		},
	}
}

// Consolidate sends bounded dreaming input to Model Hub /v1/chat/completions and decodes ConsolidationPlan.
func (c *HTTPConsolidator) Consolidate(ctx context.Context, input ConsolidationInput) (ConsolidationPlan, error) {
	payloadBytes, err := json.Marshal(input)
	if err != nil {
		return ConsolidationPlan{}, fmt.Errorf("marshal consolidation input: %w", err)
	}

	messages := []chatMessage{
		{Role: "system", Content: consolidationSystemPrompt},
		{Role: "user", Content: string(payloadBytes)},
	}

	// Legacy single-shot path when no read-only GroundTruthSource is wired.
	if c.groundTruth == nil {
		msg, err := c.callCompletion(ctx, chatCompletionRequest{
			Model:          c.model,
			Temperature:    0,
			Messages:       messages,
			ResponseFormat: &responseFormat{Type: "json_object"},
		})
		if err != nil {
			return ConsolidationPlan{}, err
		}
		return decodeConsolidationPlan(msg.Content)
	}

	// Bounded read-only tool-assisted verification loop.
	tools := dreamingVerificationTools()
	for step := 0; step < c.maxToolSteps; step++ {
		msg, err := c.callCompletion(ctx, chatCompletionRequest{
			Model:       c.model,
			Temperature: 0,
			Messages:    messages,
			Tools:       tools,
			ToolChoice:  "auto",
		})
		if err != nil {
			return ConsolidationPlan{}, err
		}
		if len(msg.ToolCalls) == 0 {
			return decodeConsolidationPlan(msg.Content)
		}
		messages = append(messages, chatMessage{
			Role:      "assistant",
			Content:   msg.Content,
			ToolCalls: msg.ToolCalls,
		})
		for _, tc := range msg.ToolCalls {
			toolOutput := c.executeReadOnlyTool(ctx, input.Now, tc.Function.Name, tc.Function.Arguments)
			messages = append(messages, chatMessage{
				Role:       "tool",
				ToolCallID: tc.ID,
				Content:    toolOutput,
			})
		}
	}

	// Tool step cap reached: force one final JSON-only consolidation turn with gathered evidence.
	messages = append(messages, chatMessage{
		Role:    "user",
		Content: "Tool budget reached. Return ONLY the final ConsolidationPlan JSON now using the verified evidence above.",
	})
	finalMsg, err := c.callCompletion(ctx, chatCompletionRequest{
		Model:          c.model,
		Temperature:    0,
		Messages:       messages,
		ResponseFormat: &responseFormat{Type: "json_object"},
	})
	if err != nil {
		return ConsolidationPlan{}, err
	}
	return decodeConsolidationPlan(finalMsg.Content)
}

func (c *HTTPConsolidator) callCompletion(ctx context.Context, reqBody chatCompletionRequest) (chatMessage, error) {
	encodedReq, err := json.Marshal(reqBody)
	if err != nil {
		return chatMessage{}, fmt.Errorf("marshal chat completion request: %w", err)
	}

	endpoint := c.baseURL + "/v1/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encodedReq))
	if err != nil {
		return chatMessage{}, fmt.Errorf("build hub request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return chatMessage{}, fmt.Errorf("call model hub %s: %w", endpoint, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return chatMessage{}, fmt.Errorf("read model hub response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return chatMessage{}, fmt.Errorf("model hub returned HTTP %d", resp.StatusCode)
	}

	var completion chatCompletionResponse
	if err := json.Unmarshal(body, &completion); err != nil {
		return chatMessage{}, fmt.Errorf("decode chat completion response: %w", err)
	}
	if len(completion.Choices) == 0 {
		return chatMessage{}, errors.New("model hub returned zero completion choices")
	}
	return completion.Choices[0].Message, nil
}

func (c *HTTPConsolidator) executeReadOnlyTool(ctx context.Context, anchor time.Time, name, rawArgs string) string {
	var args struct {
		Query        string `json:"query"`
		LookbackDays int    `json:"lookback_days"`
		Limit        int    `json:"limit"`
	}
	if strings.TrimSpace(rawArgs) != "" {
		_ = json.Unmarshal([]byte(rawArgs), &args)
	}
	if anchor.IsZero() {
		anchor = time.Now().UTC()
	}
	lookback := defaultVerifyLookback
	if args.LookbackDays > 0 {
		days := args.LookbackDays
		if days > 90 {
			days = 90
		}
		lookback = time.Duration(days) * 24 * time.Hour
	}
	since := anchor.UTC().Add(-lookback)

	var (
		records []GroundTruthRecord
		err     error
	)
	switch name {
	case "search_raw_transcripts":
		records, err = c.groundTruth.SearchTranscripts(ctx, args.Query, since, args.Limit)
	case "search_task_events":
		records, err = c.groundTruth.SearchTaskEvents(ctx, args.Query, since, args.Limit)
	default:
		return `{"error":"unsupported read-only tool"}`
	}
	if err != nil {
		b, _ := json.Marshal(map[string]string{"error": err.Error()})
		return string(b)
	}
	if records == nil {
		records = []GroundTruthRecord{}
	}
	raw, _ := json.Marshal(map[string]any{"records": records})
	if len(raw) > maxToolResultBytes {
		return string(raw[:maxToolResultBytes])
	}
	return string(raw)
}

func decodeConsolidationPlan(raw string) (ConsolidationPlan, error) {
	rawPlan := stripCodeFences(raw)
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
