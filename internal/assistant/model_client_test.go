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
	"sync/atomic"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
	"github.com/phillui-37/personal-mesh/pkg/logging"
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

func TestTriageKeepsStableSystemAndContextPrefixes(t *testing.T) {
	type capturedChatReq struct {
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}
	var calls []capturedChatReq
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		var req capturedChatReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode request: %v", err)
		}
		calls = append(calls, req)
		if len(calls) == 1 {
			_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"tool_call\",\"tool_call\":{\"name\":\"memory_query\",\"input\":{\"action\":\"stats\"}}}"}}]}`)
			return
		}
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"fast_reply\",\"reply_text\":\"ok\"}"}}]}`)
	}))
	defer hub.Close()

	ctx := context.Background()
	store := assistant.NewMemoryStore()
	ledger := assistant.NewMemoryLedger()
	if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
		OwnerID:           "owner-1",
		DeviceID:          "test",
		ClientMutationID:  "seed-pref",
		Actor:             "owner-1",
		Operation:         contracts.MutationCreate,
		RecordType:        contracts.ClaimRecordPreference,
		ClaimStatus:       contracts.ClaimSupported,
		VerificationState: contracts.VerifyUserVerified,
		DataClass:         contracts.DataClassPersonal,
		Scope:             "core",
		Subject:           "style",
		ContentBody:       "Prefer concise answers",
		SourceType:        "companion_explicit",
	}); err != nil {
		t.Fatal(err)
	}
	profiles := assistant.NewOwnerProfileStore(nil)
	if _, err := profiles.Save(ctx, "owner-1", "Alex", "Speaks Cantonese.", 0); err != nil {
		t.Fatal(err)
	}
	affect := assistant.NewAffectStore(nil)
	if _, err := affect.SaveSettings(ctx, "owner-1", true, assistant.AffectModeCompanion); err != nil {
		t.Fatal(err)
	}
	if _, err := affect.ApplyTurn(ctx, "owner-1", "", &assistant.AffectEvent{Mood: "warm"}); err != nil {
		t.Fatal(err)
	}
	wm, err := assistant.NewWorkingMemory("", nil)
	if err != nil {
		t.Fatal(err)
	}
	memSkill := assistant.NewMemoryQuerySkill(assistant.SharedMemoryContextConfig{Ledger: ledger, OwnerID: "owner-1"})
	client := assistant.NewOpenAIModelClient(hub.URL, "", "test")
	client.SetPersonaPrompt("Stable persona.")

	rec := assistant.DefaultReceptionistWithOptions(store, client, nil, nil, assistant.ReceptionistOptions{
		AuthorizedOwnerID:   "owner-1",
		WorkingMemory:       wm,
		MemoryLedger:        ledger,
		MemoryOwnerID:       "owner-1",
		MemoryQuery:         memSkill,
		OwnerProfileStore:   profiles,
		OwnerProfileOwnerID: "owner-1",
		AffectStore:         affect,
		AffectOwnerID:       "owner-1",
		Skills:              assistant.NewSkillRegistry(memSkill),
	})
	direct := true
	_, err = rec(ctx, assistant.StoredSignal{Signal: contracts.Signal{
		Source:         "web:cockpit",
		EventID:        "volatile-1",
		Actor:          "owner-1",
		Kind:           "user.message",
		ConversationID: "web:cockpit",
		IsDirect:       &direct,
		Payload:        json.RawMessage(`{"text":"check memory"}`),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(calls) != 2 {
		t.Fatalf("expected 2 model calls (Turn 1 + Turn 2 synthesis), got %d", len(calls))
	}
	turn1Sys := calls[0].Messages[0].Content
	turn2Sys := calls[1].Messages[0].Content
	if !(strings.Index(turn1Sys, "You are the fast-path") < strings.Index(turn1Sys, "Stable persona.") &&
		strings.Index(turn1Sys, "Stable persona.") < strings.Index(turn1Sys, "You may also return \"working_memory_ops\"")) {
		t.Fatalf("stable identity / feature protocol order: %q", turn1Sys)
	}
	if !strings.HasPrefix(turn1Sys, turn2Sys) {
		t.Fatalf("expected Turn 2 system prompt to remain exact prefix of Turn 1:\nturn1=%q\nturn2=%q", turn1Sys, turn2Sys)
	}
	if len(calls[0].Messages) != 3 ||
		!strings.Contains(calls[0].Messages[1].Content, "OWNER PROFILE (USER.md") ||
		!strings.Contains(calls[0].Messages[1].Content, "SHARED MEMORY LEDGER") ||
		strings.Contains(calls[0].Messages[1].Content, "EPHEMERAL PERSONA AFFECT STATE") ||
		!strings.Contains(calls[0].Messages[2].Content, "volatile-1") ||
		!strings.Contains(calls[0].Messages[2].Content, "EPHEMERAL PERSONA AFFECT STATE") {
		t.Fatalf("stable/volatile context message order: %+v", calls[0].Messages)
	}
}

func TestOpenAIModelClientPersonaFreezeAndFallback(t *testing.T) {
	ctx := context.Background()
	var callModels []string
	var systemPrompts []string
	var failPrimary atomic.Bool
	failPrimary.Store(true)

	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model    string `json:"model"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatal(err)
		}
		callModels = append(callModels, req.Model)
		if len(req.Messages) > 0 {
			systemPrompts = append(systemPrompts, req.Messages[0].Content)
		}
		if req.Model == "primary-model" && failPrimary.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"fast_reply\",\"reply_text\":\"ok\",\"complete_task\":true}"}}]}`))
	}))
	defer hub.Close()

	client := assistant.NewOpenAIModelClient(hub.URL, "", "primary-model")
	client.SetFallbackModel("fallback-model")
	client.SetPersonaPrompt("Secret Persona Voice")
	client.SetPersonaDisabled(true)

	// 1. Primary fails -> falls back to fallback-model; frozen persona is omitted.
	dec, err := client.Triage(ctx, assistant.TriageRequest{
		Signal: contracts.Signal{Source: "web:cockpit", EventID: "fb-1", Kind: "user.message"},
	})
	if err != nil {
		t.Fatalf("expected fallback Triage to succeed, got: %v", err)
	}
	if dec.ReplyText != "ok" {
		t.Fatalf("unexpected reply: %+v", dec)
	}
	if len(callModels) != 2 || callModels[0] != "primary-model" || callModels[1] != "fallback-model" {
		t.Fatalf("unexpected model sequence: %v", callModels)
	}
	if strings.Contains(systemPrompts[1], "Secret Persona Voice") {
		t.Fatal("expected frozen persona to be excluded from system prompt")
	}

	// 2. Updates while persona is frozen are preserved when unfrozen.
	client.SetPersonaPrompt("Updated Persona Voice")
	client.SetPersonaDisabled(false)
	failPrimary.Store(false)
	callModels = nil
	systemPrompts = nil

	if _, err := client.Triage(ctx, assistant.TriageRequest{
		Signal: contracts.Signal{Source: "web:cockpit", EventID: "fb-2", Kind: "user.message"},
	}); err != nil {
		t.Fatalf("expected primary Triage to succeed: %v", err)
	}
	if len(callModels) != 1 || callModels[0] != "primary-model" {
		t.Fatalf("expected single primary call, got %v", callModels)
	}
	if !strings.Contains(systemPrompts[0], "Updated Persona Voice") {
		t.Fatal("expected updated persona prompt to be restored after unfreezing")
	}

	// 3. ModelOverride pins the call and never falls back silently.
	failPrimary.Store(true)
	callModels = nil
	if _, err := client.Triage(ctx, assistant.TriageRequest{
		Signal:        contracts.Signal{Source: "web:cockpit", EventID: "fb-3", Kind: "user.message"},
		ModelOverride: "primary-model",
	}); err == nil {
		t.Fatal("expected error when ModelOverride primary fails")
	}
	if len(callModels) != 1 {
		t.Fatalf("expected no fallback when ModelOverride is pinned, got %v", callModels)
	}

	// 4. Cancelled caller context must not attempt fallback.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	callModels = nil
	if _, err := client.Triage(cctx, assistant.TriageRequest{
		Signal: contracts.Signal{Source: "web:cockpit", EventID: "fb-4", Kind: "user.message"},
	}); err == nil {
		t.Fatal("expected cancelled context error")
	}
	if len(callModels) != 0 {
		t.Fatalf("expected zero calls on cancelled context, got %v", callModels)
	}

	// 5. CompleteJSON also falls back from primary to fallback-model.
	callModels = nil
	var out struct {
		Decision string `json:"decision"`
	}
	if err := client.CompleteJSON(ctx, "sys", "user", &out); err != nil {
		t.Fatalf("CompleteJSON fallback failed: %v", err)
	}
	if len(callModels) != 2 || callModels[0] != "primary-model" || callModels[1] != "fallback-model" {
		t.Fatalf("unexpected CompleteJSON model sequence: %v", callModels)
	}

	// 6. Primary HTTP timeout with active caller context triggers fallback.
	slowHub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Model == "primary-model" {
			time.Sleep(120 * time.Millisecond)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"decision\":\"fast_reply\",\"reply_text\":\"from-fallback\",\"complete_task\":true}"}}]}`))
	}))
	defer slowHub.Close()

	timeoutClient := assistant.NewOpenAIModelClient(slowHub.URL, "", "primary-model")
	timeoutClient.SetFallbackModel("fallback-model")
	timeoutClient.HTTPClient = &http.Client{Timeout: 40 * time.Millisecond}
	timeoutDec, err := timeoutClient.Triage(ctx, assistant.TriageRequest{
		Signal: contracts.Signal{Source: "web:cockpit", EventID: "fb-5", Kind: "user.message"},
	})
	if err != nil {
		t.Fatalf("expected fallback after primary HTTP timeout, got: %v", err)
	}
	if timeoutDec.ReplyText != "from-fallback" {
		t.Fatalf("unexpected timeout fallback reply: %+v", timeoutDec)
	}
}
