package dagu

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type HandoffRunObservation struct {
	Found      bool
	WorkerID   string
	Status     string
	FailedStep string
}

type HandoffReconcilerConfig struct {
	RouteDetached func(string) bool
	BaseURL       string
	Token         string
	ProbeURLs     map[string]string
	ProbeTokens   map[string]string
	HTTPClient    *http.Client
}

type HandoffReconciler struct {
	cfg    HandoffReconcilerConfig
	client *http.Client
}

func NewHandoffReconciler(cfg HandoffReconcilerConfig) *HandoffReconciler {
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	copy := *client
	copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	cfg.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	return &HandoffReconciler{cfg: cfg, client: &copy}
}

func (r *HandoffReconciler) RouteDetached(route string) bool {
	return r.cfg.RouteDetached != nil && r.cfg.RouteDetached(route)
}

func (r *HandoffReconciler) Available(ctx context.Context, route string) (bool, error) {
	if r.RouteDetached(route) {
		return false, nil
	}
	probeURL := strings.TrimSpace(r.cfg.ProbeURLs[route])
	if probeURL == "" {
		return false, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, probeURL, nil)
	if err != nil {
		return false, nil
	}
	if token := strings.TrimSpace(r.cfg.ProbeTokens[route]); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK, nil
}

type runNode struct {
	Step struct {
		Name string `json:"name"`
	} `json:"step"`
	Status      json.RawMessage `json:"status"`
	StatusLabel string          `json:"statusLabel"`
	Error       string          `json:"error"`
}

type runResponse struct {
	DAG         string          `json:"dag"`
	DAGName     string          `json:"dagName"`
	Name        string          `json:"name"`
	DAGRunID    string          `json:"dagRunId"`
	WorkerID    string          `json:"workerId"`
	WorkerID2   string          `json:"worker_id"`
	Status      json.RawMessage `json:"status"`
	StatusLabel string          `json:"statusLabel"`
	Nodes       []runNode       `json:"nodes"`
}

func (r *HandoffReconciler) Lookup(ctx context.Context, dag, runID string) (HandoffRunObservation, error) {
	endpoint := r.cfg.BaseURL + "/api/v1/dag-runs/" + url.PathEscape(dag) + "/" + url.PathEscape(runID)
	resp, err := r.get(ctx, endpoint)
	if err != nil {
		return HandoffRunObservation{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return HandoffRunObservation{}, nil
	}
	if resp.StatusCode != http.StatusOK {
		return HandoffRunObservation{}, fmt.Errorf("dagu lookup returned HTTP %d", resp.StatusCode)
	}
	out, err := decodeRun(resp.Body)
	if err != nil {
		return HandoffRunObservation{}, err
	}
	if out.dag() != dag || out.DAGRunID != runID {
		return HandoffRunObservation{}, errors.New("dagu lookup identity mismatch")
	}
	return HandoffRunObservation{
		Found:      true,
		WorkerID:   out.worker(),
		Status:     out.status(),
		FailedStep: extractFailedStepName(out.Nodes),
	}, nil
}

func (r *HandoffReconciler) Enqueue(ctx context.Context, dag, runID, route string, offer contracts.HandoffOffer) (HandoffRunObservation, error) {
	body, err := json.Marshal(struct {
		DAGRunID string                 `json:"dagRunId"`
		Route    string                 `json:"route"`
		Offer    contracts.HandoffOffer `json:"offer"`
	}{runID, route, offer})
	if err != nil {
		return HandoffRunObservation{}, err
	}
	endpoint := r.cfg.BaseURL + "/api/v1/dags/" + url.PathEscape(dag) + "/enqueue"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return HandoffRunObservation{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	r.authorize(req)
	resp, err := r.client.Do(req)
	if err != nil {
		return HandoffRunObservation{}, fmt.Errorf("dagu enqueue: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusAccepted {
		return HandoffRunObservation{}, fmt.Errorf("dagu enqueue returned HTTP %d", resp.StatusCode)
	}
	out, err := decodeRun(resp.Body)
	if err != nil {
		return HandoffRunObservation{}, err
	}
	if out.DAGRunID != runID || (out.dag() != "" && out.dag() != dag) {
		return HandoffRunObservation{}, errors.New("dagu enqueue identity mismatch")
	}
	status := out.status()
	if status == "" {
		status = "queued"
	}
	return HandoffRunObservation{Found: true, WorkerID: out.worker(), Status: status}, nil
}

func (r *HandoffReconciler) get(ctx context.Context, endpoint string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	r.authorize(req)
	return r.client.Do(req)
}

func (r *HandoffReconciler) authorize(req *http.Request) {
	if r.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+r.cfg.Token)
	}
}

func decodeRun(reader io.Reader) (runResponse, error) {
	raw, err := io.ReadAll(io.LimitReader(reader, 1<<20))
	if err != nil {
		return runResponse{}, fmt.Errorf("read dagu run: %w", err)
	}
	var envelope struct {
		DAGRunDetails *runResponse `json:"dagRunDetails"`
	}
	if err := json.Unmarshal(raw, &envelope); err == nil && envelope.DAGRunDetails != nil {
		return *envelope.DAGRunDetails, nil
	}
	var out runResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return runResponse{}, fmt.Errorf("decode dagu run: %w", err)
	}
	return out, nil
}

func (r runResponse) dag() string {
	if r.DAG != "" { return r.DAG }
	if r.DAGName != "" { return r.DAGName }
	return r.Name
}

func (r runResponse) worker() string {
	if r.WorkerID != "" { return r.WorkerID }
	return r.WorkerID2
}

func (r runResponse) status() string {
	return decodeDaguStatusValue(r.StatusLabel, r.Status)
}

func decodeDaguStatusValue(label string, raw json.RawMessage) string {
	if trimmed := strings.TrimSpace(label); trimmed != "" {
		return trimmed
	}
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return strings.TrimSpace(s)
	}
	var code int
	if err := json.Unmarshal(raw, &code); err == nil {
		switch code {
		case 0:
			return "not_started"
		case 1:
			return "running"
		case 2:
			return "failed"
		case 3:
			return "aborted"
		case 4:
			return "succeeded"
		case 5:
			return "queued"
		case 6:
			return "partially_succeeded"
		case 7:
			return "waiting"
		case 8:
			return "rejected"
		}
	}
	return ""
}

// extractFailedStepName returns a channel-safe identifier for the first failed node step, if any.
func extractFailedStepName(nodes []runNode) string {
	for _, n := range nodes {
		st := normalizeDaguStatus(decodeDaguStatusValue(n.StatusLabel, n.Status))
		if st == "failed" || (strings.TrimSpace(n.Error) != "" && st != "succeeded") {
			if name := sanitizeStepIdentifier(n.Step.Name); name != "" {
				return name
			}
		}
	}
	return ""
}

func sanitizeStepIdentifier(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' || r == ':' || r == '/' {
			b.WriteRune(r)
		} else if r == ' ' {
			b.WriteByte('_')
		}
		if b.Len() >= 64 {
			break
		}
	}
	return strings.Trim(b.String(), "_ ")
}
