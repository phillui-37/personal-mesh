package emitters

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

	"github.com/open-personal-ai/framework/pkg/contracts"
)

// Sink accepts normalized signals from emitters and returns whether the signal was newly inserted.
type Sink interface {
	Submit(ctx context.Context, sig contracts.Signal) (inserted bool, err error)
}

// FuncSink adapts a plain function (such as Store.IngestSignal) to Sink.
type FuncSink func(ctx context.Context, sig contracts.Signal) (bool, error)

func (f FuncSink) Submit(ctx context.Context, sig contracts.Signal) (bool, error) {
	return f(ctx, sig)
}

// HTTPSink delivers normalized signals to assistant-core via POST /v1/signals.
type HTTPSink struct {
	BaseURL    string
	AuthToken  string
	HTTPClient *http.Client
}

// NewHTTPSink creates an authenticated HTTPSink targeting assistantURL.
func NewHTTPSink(assistantURL, authToken string) *HTTPSink {
	return &HTTPSink{
		BaseURL:   strings.TrimRight(strings.TrimSpace(assistantURL), "/"),
		AuthToken: authToken,
		HTTPClient: &http.Client{
			Timeout: 15 * time.Second,
		},
	}
}

func (s *HTTPSink) Submit(ctx context.Context, sig contracts.Signal) (bool, error) {
	if s.BaseURL == "" {
		return false, errors.New("assistant base URL is empty")
	}
	raw, err := json.Marshal(sig)
	if err != nil {
		return false, fmt.Errorf("marshal signal: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.BaseURL+"/v1/signals", bytes.NewReader(raw))
	if err != nil {
		return false, fmt.Errorf("build signal request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if s.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.AuthToken)
	}
	client := s.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, fmt.Errorf("submit signal: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if err != nil {
		return false, fmt.Errorf("read signal response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false, fmt.Errorf("assistant returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	var parsed struct {
		Inserted bool `json:"inserted"`
	}
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return resp.StatusCode == http.StatusAccepted, nil
	}
	return parsed.Inserted, nil
}
