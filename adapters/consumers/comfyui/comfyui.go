package comfyui

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/open-personal-ai/framework/adapters/consumers"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

const ConsumerName = "consumer.comfyui"

// Config configures the ComfyUI consumer adapter and its target node admission guard check.
type Config struct {
	ComfyBaseURL   string
	GuardBaseURL   string
	BearerToken    string
	WorkerID       string
	HTTPClient     *http.Client
	PollInterval   time.Duration
	HistoryTimeout time.Duration
}

// Consumer checks the target node's admission guard (/guard/status) before running ComfyUI workflows.
// When the guard reports busy/gaming, it returns Status="deferred" without submitting any job.
type Consumer struct {
	comfyBaseURL   string
	guardBaseURL   string
	token          string
	workerID       string
	httpClient     *http.Client
	pollInterval   time.Duration
	historyTimeout time.Duration
}

// NewConsumer constructs a ComfyUI consumer adapter.
func NewConsumer(cfg Config) *Consumer {
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	workerID := cfg.WorkerID
	if workerID == "" {
		workerID = "gpu-worker"
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 250 * time.Millisecond
	}
	if cfg.HistoryTimeout <= 0 {
		cfg.HistoryTimeout = 30 * time.Second
	}
	return &Consumer{
		pollInterval:   cfg.PollInterval,
		historyTimeout: cfg.HistoryTimeout,
		comfyBaseURL:   strings.TrimRight(strings.TrimSpace(cfg.ComfyBaseURL), "/"),
		guardBaseURL:   strings.TrimRight(strings.TrimSpace(cfg.GuardBaseURL), "/"),
		token:          cfg.BearerToken,
		workerID:       workerID,
		httpClient:     client,
	}
}

func (c *Consumer) Name() string {
	return ConsumerName
}

type promptRequest struct {
	ClientID string          `json:"client_id"`
	Prompt   json.RawMessage `json:"prompt"`
}

type promptResponse struct {
	PromptID       string `json:"prompt_id"`
	OutputPath     string `json:"output_path,omitempty"`
	ArtifactURL    string `json:"artifact_url,omitempty"`
	ArtifactBase64 string `json:"artifact_base64,omitempty"`
	Summary        string `json:"summary,omitempty"`
}

func (c *Consumer) Dispatch(ctx context.Context, action contracts.OutboxAction) (*contracts.ConsumerResult, error) {
	if c.comfyBaseURL == "" {
		return nil, errors.New("comfyui base URL is empty")
	}
	intent, err := consumers.ParseWorkIntent(action)
	if err != nil {
		return nil, err
	}

	// Step 1: Check target node admission guard before submitting GPU work.
	if c.guardBaseURL != "" {
		guardStatus, err := c.checkGuard(ctx)
		if err != nil {
			return nil, fmt.Errorf("check worker guard: %w", err)
		}
		if guardStatus.State != contracts.GuardReady {
			reason := guardStatus.Reason
			if reason == "" {
				reason = string(guardStatus.State)
			}
			return &contracts.ConsumerResult{
				ActionID: action.ActionID,
				TaskID:   action.TaskID,
				Status:   "deferred",
				WorkerID: c.workerID,
				Summary:  fmt.Sprintf("worker guard %s: %s", guardStatus.State, reason),
			}, nil
		}
	}

	// Step 2: Submit workflow to ComfyUI.
	workflow := intent.Input
	if len(workflow) == 0 {
		workflow = json.RawMessage(`{}`)
	}
	reqBody, err := json.Marshal(promptRequest{
		ClientID: action.ActionID,
		Prompt:   workflow,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal comfyui prompt: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.comfyBaseURL+"/prompt", bytes.NewReader(reqBody))
	if err != nil {
		return nil, fmt.Errorf("build comfyui request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("submit comfyui workflow: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, fmt.Errorf("read comfyui response: %w", err)
	}
	if resp.StatusCode == http.StatusServiceUnavailable {
		return &contracts.ConsumerResult{
			ActionID: action.ActionID,
			TaskID:   action.TaskID,
			Status:   "deferred",
			WorkerID: c.workerID,
			Summary:  "comfyui worker reported 503 busy",
		}, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("comfyui returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	var parsed promptResponse
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return nil, fmt.Errorf("decode comfyui response: %w", err)
	}

	// Step 3: Compute SHA-256 of generated artifact bytes.
	artifactBytes, artifactPath, err := c.resolveArtifact(ctx, parsed)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(artifactBytes)
	hashHex := hex.EncodeToString(sum[:])

	if artifactPath == "" {
		runID := parsed.PromptID
		if runID == "" {
			runID = action.ActionID
		}
		artifactPath = fmt.Sprintf("comfyui/%s.png", runID)
	}
	externalRunID := parsed.PromptID
	if externalRunID == "" {
		externalRunID = action.ActionID
	}
	summary := parsed.Summary
	if summary == "" {
		summary = fmt.Sprintf("Generated ComfyUI artifact %s", artifactPath)
	}

	return &contracts.ConsumerResult{
		ActionID:      action.ActionID,
		TaskID:        action.TaskID,
		Status:        "succeeded",
		ExternalRunID: externalRunID,
		WorkerID:      c.workerID,
		Summary:       summary,
		Artifacts: []contracts.ArtifactRef{
			{
				Path:   artifactPath,
				SHA256: hashHex,
			},
		},
	}, nil
}

func (c *Consumer) checkGuard(ctx context.Context) (contracts.GuardStatus, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.guardBaseURL+"/guard/status", nil)
	if err != nil {
		return contracts.GuardStatus{}, err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return contracts.GuardStatus{}, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if err != nil {
		return contracts.GuardStatus{}, err
	}

	if resp.StatusCode == http.StatusServiceUnavailable {
		var gs contracts.GuardStatus
		if json.Unmarshal(body, &gs) == nil && gs.State != "" {
			return gs, nil
		}
		return contracts.GuardStatus{
			State:  contracts.GuardBusy,
			Reason: "guard_service_unavailable",
		}, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return contracts.GuardStatus{}, fmt.Errorf("guard status returned HTTP %d", resp.StatusCode)
	}

	var gs contracts.GuardStatus
	if err := json.Unmarshal(body, &gs); err != nil {
		return contracts.GuardStatus{}, fmt.Errorf("decode guard status: %w", err)
	}
	return gs, nil
}

type historyOutput struct {
	Filename  string `json:"filename"`
	Subfolder string `json:"subfolder"`
	Type      string `json:"type"`
}

type historyEntry struct {
	Status struct {
		StatusStr string `json:"status_str"`
		Completed bool   `json:"completed"`
	} `json:"status"`
	Outputs map[string]struct {
		Images []historyOutput `json:"images"`
	} `json:"outputs"`
}

func (c *Consumer) resolveArtifact(ctx context.Context, parsed promptResponse) ([]byte, string, error) {
	if parsed.ArtifactBase64 != "" {
		raw, err := base64.StdEncoding.DecodeString(parsed.ArtifactBase64)
		if err != nil {
			return nil, "", fmt.Errorf("decode artifact_base64: %w", err)
		}
		return raw, parsed.OutputPath, nil
	}
	target := parsed.ArtifactURL
	// Wrapper endpoints may return paths relative to the configured ComfyUI prefix.
	if strings.HasPrefix(target, "/") && !strings.HasPrefix(target, "//") {
		target = "." + target
	}
	outputPath := parsed.OutputPath
	if target == "" {
		if strings.TrimSpace(parsed.PromptID) == "" {
			return nil, "", errors.New("comfyui response missing prompt_id and artifact")
		}
		output, err := c.waitForOutput(ctx, parsed.PromptID)
		if err != nil {
			return nil, "", err
		}
		q := url.Values{"filename": {output.Filename}, "subfolder": {output.Subfolder}, "type": {output.Type}}
		target = "view?" + q.Encode()
		if outputPath == "" {
			name := strings.ReplaceAll(output.Subfolder+"/"+output.Filename, "\\", "/")
			outputPath = path.Join("comfyui", path.Clean("/"+name))
		}
	}
	raw, err := c.get(ctx, target, 32<<20)
	return raw, outputPath, err
}

func (c *Consumer) waitForOutput(ctx context.Context, id string) (historyOutput, error) {
	ctx, cancel := context.WithTimeout(ctx, c.historyTimeout)
	defer cancel()
	var lastErr error
	for {
		body, err := c.get(ctx, "history/"+url.PathEscape(id), 32<<20)
		if err != nil {
			lastErr = fmt.Errorf("poll comfyui history: %w", err)
		} else {
			var history map[string]historyEntry
			if err := json.Unmarshal(body, &history); err != nil {
				lastErr = fmt.Errorf("decode comfyui history: %w", err)
			} else {
				lastErr = nil
				entry := history[id]
				if strings.EqualFold(entry.Status.StatusStr, "error") {
					return historyOutput{}, fmt.Errorf("comfyui workflow %q failed", id)
				}
				nodes := make([]string, 0, len(entry.Outputs))
				for node := range entry.Outputs {
					nodes = append(nodes, node)
				}
				sort.Strings(nodes)
				var fallback *historyOutput
				for _, node := range nodes {
					for _, image := range entry.Outputs[node].Images {
						if strings.TrimSpace(image.Filename) == "" {
							continue
						}
						if strings.EqualFold(strings.TrimSpace(image.Type), "output") {
							return image, nil
						}
						if fallback == nil {
							imgCopy := image
							fallback = &imgCopy
						}
					}
				}
				if fallback != nil {
					return *fallback, nil
				}
				if entry.Status.Completed {
					return historyOutput{}, errors.New("comfyui workflow completed without output artifacts")
				}
			}
		}
		select {
		case <-ctx.Done():
			if lastErr != nil {
				return historyOutput{}, fmt.Errorf("%w: %w", lastErr, ctx.Err())
			}
			return historyOutput{}, fmt.Errorf("poll comfyui history: %w", ctx.Err())
		case <-time.After(c.pollInterval):
		}
	}
}

func (c *Consumer) get(ctx context.Context, target string, limit int64) ([]byte, error) {
	base, err := url.Parse(c.comfyBaseURL + "/")
	if err != nil || base.Hostname() == "" || (base.Scheme != "http" && base.Scheme != "https") {
		return nil, errors.New("invalid comfyui base URL")
	}
	endpoint, err := base.Parse(target)
	if err != nil {
		return nil, fmt.Errorf("invalid comfyui URL: %w", err)
	}
	checkOrigin := func(u *url.URL) error {
		if !strings.EqualFold(base.Scheme, u.Scheme) || !strings.EqualFold(base.Host, u.Host) {
			return errors.New("cross-origin comfyui URL rejected")
		}
		return nil
	}
	if err := checkOrigin(endpoint); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	client := *c.httpClient
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if err := checkOrigin(req.URL); err != nil {
			return err
		}
		if c.httpClient.CheckRedirect != nil {
			return c.httpClient.CheckRedirect(req, via)
		}
		if len(via) >= 10 {
			return errors.New("too many comfyui redirects")
		}
		return nil
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("comfyui GET returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if int64(len(body)) > limit {
		return nil, errors.New("comfyui response exceeds size limit")
	}
	return body, err
}
