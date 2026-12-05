package assistant_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/contracts"
	"github.com/open-personal-ai/framework/pkg/logging"
)

type cancelAfterTriage struct {
	client assistant.ModelClient
	cancel context.CancelFunc
}

func (c cancelAfterTriage) Triage(ctx context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
	decision, err := c.client.Triage(ctx, req)
	c.cancel()
	return decision, err
}

func TestTriageErrorOmitsUpstreamBody(t *testing.T) {
	const sentinel = "PRIVATE_SIGNAL_SENTINEL_9f8e7d"

	newHub := func(t *testing.T, status int, body string) *httptest.Server {
		t.Helper()
		hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if status < http.StatusOK || status >= http.StatusMultipleChoices {
				w.Header().Set("Content-Length", "1024")
			}
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}))
		t.Cleanup(hub.Close)
		return hub
	}

	runEngine := func(t *testing.T, client assistant.ModelClient) (error, string) {
		t.Helper()
		store := assistant.NewMemoryStore()
		inserted, err := store.IngestSignal(context.Background(), contracts.Signal{
			Source:  "test",
			EventID: "private-signal-1",
			Kind:    "message",
			Payload: json.RawMessage(`{"text":"private"}`),
		})
		if err != nil {
			t.Fatalf("ingest signal: %v", err)
		}
		if !inserted {
			t.Fatal("expected signal to be inserted")
		}

		var logBuf bytes.Buffer
		logger := logging.NewJSONLogger(&logBuf, slog.LevelDebug)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		engine := assistant.NewEngine(store, cancelAfterTriage{client: client, cancel: cancel}, logger)
		runErr := engine.Run(ctx, time.Hour)
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("run engine: got %v, want context cancellation", runErr)
		}
		return runErr, logBuf.String()
	}

	assertOmitsSentinel := func(t *testing.T, err error, logs string) {
		t.Helper()
		if err != nil && strings.Contains(err.Error(), sentinel) {
			t.Fatalf("returned error contains private upstream text: %v", err)
		}
		for _, line := range strings.Split(logs, "\n") {
			if strings.Contains(line, sentinel) {
				t.Fatalf("structured log contains private upstream text: %s", line)
			}
		}
	}

	assertBatchFailure := func(t *testing.T, logs, diagnostic string) {
		t.Helper()
		wantError := "process signal (test, private-signal-1): triage model call: " + diagnostic
		found := false
		for _, line := range strings.Split(logs, "\n") {
			if line == "" {
				continue
			}
			var record struct {
				Message string `json:"msg"`
				Error   string `json:"error"`
			}
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatalf("decode structured log line: %v; line: %s", err, line)
			}
			if record.Message != "decision loop batch failed" {
				continue
			}
			if found {
				t.Fatalf("multiple batch-failure log records: %s", logs)
			}
			found = true
			if record.Error != wantError {
				t.Fatalf("batch-failure error = %q, want %q", record.Error, wantError)
			}
		}
		if !found {
			t.Fatalf("missing batch-failure log record: %s", logs)
		}
	}

	for _, test := range []struct {
		status int
		want   string
	}{
		{status: http.StatusUnprocessableEntity, want: "model hub returned HTTP 422"},
		{status: http.StatusInternalServerError, want: "model hub returned HTTP 500"},
	} {
		t.Run(test.want, func(t *testing.T) {
			hub := newHub(t, test.status, `{"error":"`+sentinel+`"}`)
			client := assistant.NewOpenAIModelClient(hub.URL, "", "pool/local-fast")
			_, err := client.Triage(context.Background(), assistant.TriageRequest{})
			if err == nil || err.Error() != test.want {
				t.Fatalf("triage error = %v, want %q", err, test.want)
			}
			assertOmitsSentinel(t, err, "")

			runErr, logs := runEngine(t, client)
			assertBatchFailure(t, logs, test.want)
			assertOmitsSentinel(t, runErr, logs)
		})
	}

	invalidDecisionResponse, err := json.Marshal(map[string]any{
		"choices": []any{
			map[string]any{
				"message": map[string]string{
					"role":    "assistant",
					"content": `{"decision":"` + sentinel + `"}`,
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal invalid decision response: %v", err)
	}

	t.Run("invalid decision", func(t *testing.T) {
		hub := newHub(t, http.StatusOK, string(invalidDecisionResponse))
		client := assistant.NewOpenAIModelClient(hub.URL, "", "pool/local-fast")
		_, err := client.Triage(context.Background(), assistant.TriageRequest{})
		if err == nil || err.Error() != "invalid triage decision" {
			t.Fatalf("triage error = %v, want invalid triage decision", err)
		}
		assertOmitsSentinel(t, err, "")
	})

	t.Run("engine invalid decision log", func(t *testing.T) {
		hub := newHub(t, http.StatusOK, string(invalidDecisionResponse))
		client := assistant.NewOpenAIModelClient(hub.URL, "", "pool/local-fast")
		runErr, logs := runEngine(t, client)
		assertBatchFailure(t, logs, "invalid triage decision")
		assertOmitsSentinel(t, runErr, logs)
	})

	malformedDeadlineResponse, err := json.Marshal(map[string]any{
		"choices": []any{
			map[string]any{
				"message": map[string]string{
					"role": "assistant",
					"content": `{"decision":"delegate","delegate":{"consumer":"consumer.dagu",` +
						`"operation":"enqueue_dag","constraints":{"deadline_at":"` + sentinel + `"},"input":{}}}`,
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal malformed deadline response: %v", err)
	}

	t.Run("malformed delegate deadline", func(t *testing.T) {
		hub := newHub(t, http.StatusOK, string(malformedDeadlineResponse))
		client := assistant.NewOpenAIModelClient(hub.URL, "", "pool/local-fast")
		_, err := client.Triage(context.Background(), assistant.TriageRequest{})
		if err == nil || err.Error() != "decode triage decision JSON failed" {
			t.Fatalf("triage error = %v, want fixed decode diagnostic", err)
		}
		assertOmitsSentinel(t, err, "")
	})

	t.Run("engine malformed delegate deadline log", func(t *testing.T) {
		hub := newHub(t, http.StatusOK, string(malformedDeadlineResponse))
		client := assistant.NewOpenAIModelClient(hub.URL, "", "pool/local-fast")
		runErr, logs := runEngine(t, client)
		assertBatchFailure(t, logs, "decode triage decision JSON failed")
		assertOmitsSentinel(t, runErr, logs)
	})

	t.Run("redirect error", func(t *testing.T) {
		hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "/"+sentinel)
			w.WriteHeader(http.StatusFound)
		}))
		t.Cleanup(hub.Close)
		client := assistant.NewOpenAIModelClient(hub.URL, "", "pool/local-fast")
		client.HTTPClient.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
			return errors.New("redirect blocked")
		}

		_, err := client.Triage(context.Background(), assistant.TriageRequest{})
		if err == nil || err.Error() != "call model hub failed" {
			t.Fatalf("triage error = %v, want fixed call diagnostic", err)
		}
		assertOmitsSentinel(t, err, "")

		runErr, logs := runEngine(t, client)
		assertBatchFailure(t, logs, "call model hub failed")
		assertOmitsSentinel(t, runErr, logs)
	})

	t.Run("context canceled identity", func(t *testing.T) {
		client := assistant.NewOpenAIModelClient("http://example.invalid", "", "pool/local-fast")
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := client.Triage(ctx, assistant.TriageRequest{})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("triage error = %v, want context.Canceled", err)
		}
		if err.Error() != "call model hub: context canceled" {
			t.Fatalf("triage error = %q, want fixed cancellation diagnostic", err)
		}
	})

	t.Run("context deadline identity", func(t *testing.T) {
		client := assistant.NewOpenAIModelClient("http://example.invalid", "", "pool/local-fast")
		ctx, cancel := context.WithTimeout(context.Background(), 0)
		defer cancel()
		_, err := client.Triage(ctx, assistant.TriageRequest{})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("triage error = %v, want context.DeadlineExceeded", err)
		}
		if err.Error() != "call model hub: context deadline exceeded" {
			t.Fatalf("triage error = %q, want fixed deadline diagnostic", err)
		}
	})

	t.Run("malformed chunked trailer", func(t *testing.T) {
		hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("response writer does not support hijacking")
				return
			}
			conn, buf, err := hj.Hijack()
			if err != nil {
				t.Errorf("hijack connection: %v", err)
				return
			}
			defer conn.Close()
			_, _ = io.WriteString(buf, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n"+sentinel+"\r\n\r\n")
			_ = buf.Flush()
		}))
		t.Cleanup(hub.Close)

		client := assistant.NewOpenAIModelClient(hub.URL, "", "pool/local-fast")
		_, err := client.Triage(context.Background(), assistant.TriageRequest{})
		if err == nil || err.Error() != "read model hub response failed" {
			t.Fatalf("triage error = %v, want fixed read diagnostic", err)
		}
		assertOmitsSentinel(t, err, "")

		runErr, logs := runEngine(t, client)
		assertBatchFailure(t, logs, "read model hub response failed")
		assertOmitsSentinel(t, runErr, logs)
	})

	t.Run("malformed endpoint URL", func(t *testing.T) {
		client := assistant.NewOpenAIModelClient("http://127.0.0.1/\x7f"+sentinel, "", "pool/local-fast")
		_, err := client.Triage(context.Background(), assistant.TriageRequest{})
		if err == nil || err.Error() != "build chat completion request failed" {
			t.Fatalf("triage error = %v, want fixed build request diagnostic", err)
		}
		assertOmitsSentinel(t, err, "")

		runErr, logs := runEngine(t, client)
		assertBatchFailure(t, logs, "build chat completion request failed")
		assertOmitsSentinel(t, runErr, logs)
	})

	t.Run("malformed triage request payload", func(t *testing.T) {
		client := assistant.NewOpenAIModelClient("http://127.0.0.1:14000", "", "pool/local-fast")
		_, err := client.Triage(context.Background(), assistant.TriageRequest{
			Signal: contracts.Signal{
				Source:  "test",
				EventID: "bad-payload",
				Kind:    "message",
				Payload: json.RawMessage("{" + sentinel),
			},
		})
		if err == nil || err.Error() != "marshal triage request failed" {
			t.Fatalf("triage error = %v, want fixed marshal diagnostic", err)
		}
		assertOmitsSentinel(t, err, "")
	})
}
