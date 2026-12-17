package dagu

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/consumers"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const ConsumerName = "consumer.dagu"

// Config configures the Dagu v1 REST API consumer adapter.
type Config struct {
	SelectWorker func(context.Context, map[string]string) (map[string]string, error)
	BaseURL      string
	BearerToken  string
	PollStatus   bool
	PollInterval time.Duration
	PollTimeout  time.Duration
	HTTPClient   *http.Client
	NowFn        func() time.Time
}

// Consumer dispatches WorkIntents to Dagu v1 REST API using dagRunId = action.ActionID for idempotency.
type Consumer struct {
	selectWorker func(context.Context, map[string]string) (map[string]string, error)
	baseURL      string
	token        string
	pollStatus   bool
	pollInterval time.Duration
	pollTimeout  time.Duration
	httpClient   *http.Client
	nowFn        func() time.Time
}

// NewConsumer creates a Dagu consumer adapter.
func NewConsumer(cfg Config) *Consumer {
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = 250 * time.Millisecond
	}
	pollTimeout := cfg.PollTimeout
	if pollTimeout <= 0 {
		pollTimeout = 30 * time.Second
	}
	nowFn := cfg.NowFn
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &Consumer{
		selectWorker: cfg.SelectWorker,
		baseURL:      strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/"),
		token:        cfg.BearerToken,
		pollStatus:   cfg.PollStatus,
		pollInterval: pollInterval,
		pollTimeout:  pollTimeout,
		httpClient:   client,
		nowFn:        nowFn,
	}
}

func (c *Consumer) Name() string {
	return ConsumerName
}

type daguInput struct {
	DAG    string `json:"dag"`
	Params any    `json:"params,omitempty"`
}

type enqueueRequest struct {
	DAGRunID       string            `json:"dagRunId"`
	Params         any               `json:"params,omitempty"`
	WorkerSelector map[string]string `json:"workerSelector,omitempty"`
	DataPolicy     string            `json:"dataPolicy,omitempty"`
	DeadlineAt     *time.Time        `json:"deadlineAt,omitempty"`
}

type enqueueResponse struct {
	DAGRunID string `json:"dagRunId,omitempty"`
	WorkerID string `json:"workerId,omitempty"`
	Status   string `json:"status,omitempty"`
	Summary  string `json:"summary,omitempty"`
}

type dagRunStatusResponse struct {
	DAGRunID    string                  `json:"dagRunId,omitempty"`
	Status      json.RawMessage         `json:"status"`
	StatusLabel string                  `json:"statusLabel,omitempty"`
	WorkerID    string                  `json:"workerId,omitempty"`
	Summary     string                  `json:"summary,omitempty"`
	Error       string                  `json:"error,omitempty"`
	Artifacts   []contracts.ArtifactRef `json:"artifacts,omitempty"`
	Nodes       []runNode               `json:"nodes,omitempty"`
}

func (c *Consumer) Dispatch(ctx context.Context, action contracts.OutboxAction) (*contracts.ConsumerResult, error) {
	if c.baseURL == "" {
		return nil, errors.New("dagu base URL is empty")
	}
	intent, err := consumers.ParseWorkIntent(action)
	if err != nil {
		return nil, err
	}

	var in daguInput
	if err := json.Unmarshal(intent.Input, &in); err != nil {
		return nil, fmt.Errorf("decode dagu input: %w", err)
	}
	if strings.TrimSpace(in.DAG) == "" {
		return nil, errors.New("dagu input requires non-empty dag name")
	}

	now := time.Now().UTC()
	if c.nowFn != nil {
		now = c.nowFn().UTC()
	}
	var deadlineAt *time.Time
	if intent.Constraints.DeadlineAt != nil && !intent.Constraints.DeadlineAt.IsZero() {
		dl := intent.Constraints.DeadlineAt.UTC()
		if now.After(dl) {
			return nil, fmt.Errorf("dagu work intent deadline expired at %s", dl.Format(time.RFC3339))
		}
		deadlineAt = &dl
	}
	if intent.ApprovalBinding != nil && intent.ApprovalBinding.ExpiresAt != nil && !intent.ApprovalBinding.ExpiresAt.IsZero() {
		exp := intent.ApprovalBinding.ExpiresAt.UTC()
		if now.After(exp) {
			return nil, fmt.Errorf("dagu approval binding expired at %s", exp.Format(time.RFC3339))
		}
	}
	enqReq := enqueueRequest{
		DAGRunID:       action.ActionID,
		Params:         in.Params,
		WorkerSelector: maps.Clone(intent.Constraints.WorkerSelector),
		DataPolicy:     intent.Constraints.DataPolicy,
		DeadlineAt:     deadlineAt,
	}
	if c.selectWorker != nil {
		enqReq.WorkerSelector, err = c.selectWorker(ctx, enqReq.WorkerSelector)
		if err != nil {
			// A previous dispatch may have enqueued this run before the worker was detached.
			existing, ok := c.findExistingRun(ctx, in.DAG, action.ActionID)
			if !ok {
				return nil, err
			}
			return c.dispatchResult(ctx, in.DAG, action, existing)
		}
	}
	bodyBytes, err := json.Marshal(enqReq)
	if err != nil {
		return nil, fmt.Errorf("marshal dagu enqueue request: %w", err)
	}

	endpoint := fmt.Sprintf("%s/api/v1/dags/%s/enqueue", c.baseURL, url.PathEscape(in.DAG))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("build dagu enqueue request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("enqueue dagu dag %q: %w", in.DAG, err)
	}
	respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	if readErr != nil {
		return nil, fmt.Errorf("read dagu enqueue response: %w", readErr)
	}

	// 409 Conflict indicates dagRunId was already enqueued (idempotent retry after crash).
	// Some Dagu v1 versions also return HTTP 500 when dagRunId already exists; probe the
	// run status endpoint before failing so retries stay idempotent without duplicate runs.
	if resp.StatusCode == http.StatusServiceUnavailable {
		return &contracts.ConsumerResult{
			ActionID:      action.ActionID,
			TaskID:        action.TaskID,
			Status:        "deferred",
			ExternalRunID: action.ActionID,
			Summary:       "dagu worker busy/unavailable",
		}, nil
	}
	var enqResp enqueueResponse
	if resp.StatusCode != http.StatusConflict && (resp.StatusCode < 200 || resp.StatusCode >= 300) {
		enqueueErr := fmt.Errorf("dagu enqueue returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
		if resp.StatusCode >= 500 {
			if existing, ok := c.findExistingRun(ctx, in.DAG, action.ActionID); ok {
				return c.dispatchResult(ctx, in.DAG, action, existing)
			}
		}
		return nil, enqueueErr
	}
	_ = json.Unmarshal(respBody, &enqResp)
	return c.dispatchResult(ctx, in.DAG, action, enqResp)
}

func (c *Consumer) findExistingRun(ctx context.Context, dag, actionID string) (enqueueResponse, bool) {
	endpoint := fmt.Sprintf("%s/api/v1/dag-runs/%s/%s", c.baseURL, url.PathEscape(dag), url.PathEscape(actionID))
	run, err := c.fetchRunStatus(ctx, endpoint)
	status := decodeDaguStatusValue(run.StatusLabel, run.Status)
	if err != nil || strings.TrimSpace(run.DAGRunID) != actionID || normalizeDaguStatus(status) == "" {
		return enqueueResponse{}, false
	}
	return enqueueResponse{DAGRunID: run.DAGRunID, WorkerID: run.WorkerID, Status: status, Summary: run.Summary}, true
}

func (c *Consumer) dispatchResult(ctx context.Context, dag string, action contracts.OutboxAction, enqResp enqueueResponse) (*contracts.ConsumerResult, error) {
	if c.pollStatus {
		result, err := c.pollUntilTerminal(ctx, dag, action)
		if result != nil && result.WorkerID == "" {
			result.WorkerID = enqResp.WorkerID
		}
		return result, err
	}

	status := normalizeDaguStatus(enqResp.Status)
	if status == "" || status == "running" || status == "queued" {
		// Non-polling enqueue only confirms acceptance by Dagu; preserve nonterminal
		// task state until reconciliation observes a terminal outcome.
		status = "deferred"
	}
	summary := enqResp.Summary
	if summary == "" {
		summary = fmt.Sprintf("Dagu DAG %s enqueued (dagRunId=%s)", dag, action.ActionID)
	}
	return &contracts.ConsumerResult{
		ActionID:      action.ActionID,
		TaskID:        action.TaskID,
		Status:        status,
		ExternalRunID: action.ActionID,
		WorkerID:      enqResp.WorkerID,
		Summary:       summary,
	}, nil
}

func (c *Consumer) pollUntilTerminal(ctx context.Context, dag string, action contracts.OutboxAction) (*contracts.ConsumerResult, error) {
	pollCtx, cancel := context.WithTimeout(ctx, c.pollTimeout)
	defer cancel()

	endpoint := fmt.Sprintf(
		"%s/api/v1/dag-runs/%s/%s",
		c.baseURL,
		url.PathEscape(dag),
		url.PathEscape(action.ActionID),
	)

	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()

	for {
		statusResp, err := c.fetchRunStatus(pollCtx, endpoint)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				return &contracts.ConsumerResult{
					ActionID:      action.ActionID,
					TaskID:        action.TaskID,
					Status:        "deferred",
					ExternalRunID: action.ActionID,
					Summary:       fmt.Sprintf("Dagu DAG %s still running after poll window (%s); awaiting reconciliation", dag, c.pollTimeout),
				}, nil
			}
			return nil, err
		}

		norm := normalizeDaguStatus(decodeDaguStatusValue(statusResp.StatusLabel, statusResp.Status))
		switch norm {
		case "succeeded", "failed", "cancelled", "deferred":
			summary := statusResp.Summary
			if summary == "" {
				summary = fmt.Sprintf("Dagu DAG %s %s", dag, norm)
			}
			failedStep := ""
			if norm == "failed" {
				failedStep = extractFailedStepName(statusResp.Nodes)
			}
			return &contracts.ConsumerResult{
				ActionID:      action.ActionID,
				TaskID:        action.TaskID,
				Status:        norm,
				ExternalRunID: action.ActionID,
				WorkerID:      statusResp.WorkerID,
				FailedStep:    failedStep,
				Summary:       summary,
				Artifacts:     statusResp.Artifacts,
				Error:         statusResp.Error,
			}, nil
		}

		select {
		case <-pollCtx.Done():
			// Enqueue already succeeded; if only the bounded poll window elapsed (parent ctx still active),
			// return deferred so the task stays nonterminal for reconciliation without burning delivery retries.
			if errors.Is(pollCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
				return &contracts.ConsumerResult{
					ActionID:      action.ActionID,
					TaskID:        action.TaskID,
					Status:        "deferred",
					ExternalRunID: action.ActionID,
					Summary:       fmt.Sprintf("Dagu DAG %s still running after poll window (%s); awaiting reconciliation", dag, c.pollTimeout),
				}, nil
			}
			return nil, fmt.Errorf("poll dagu run %s/%s: %w", dag, action.ActionID, pollCtx.Err())
		case <-ticker.C:
		}
	}
}

func (c *Consumer) fetchRunStatus(ctx context.Context, endpoint string) (dagRunStatusResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return dagRunStatusResponse{}, err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return dagRunStatusResponse{}, fmt.Errorf("poll dagu status: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return dagRunStatusResponse{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return dagRunStatusResponse{}, fmt.Errorf("dagu status returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var envelope struct {
		DAGRunDetails *dagRunStatusResponse `json:"dagRunDetails"`
	}
	if err := json.Unmarshal(body, &envelope); err == nil && envelope.DAGRunDetails != nil {
		return *envelope.DAGRunDetails, nil
	}
	var out dagRunStatusResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return dagRunStatusResponse{}, fmt.Errorf("decode dagu status: %w", err)
	}
	return out, nil
}

func normalizeDaguStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "succeeded", "success", "done", "completed":
		return "succeeded"
	case "failed", "error", "rejected", "partially_succeeded":
		return "failed"
	case "cancelled", "canceled", "aborted":
		return "cancelled"
	case "deferred", "busy", "waiting", "waiting_worker":
		return "deferred"
	case "queued", "running", "not_started":
		return "running"
	default:
		return strings.ToLower(strings.TrimSpace(raw))
	}
}
