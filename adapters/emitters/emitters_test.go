package emitters_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/emitters"
	"github.com/phillui-37/personal-mesh/adapters/emitters/cron"
	"github.com/phillui-37/personal-mesh/adapters/emitters/telegram"
	"github.com/phillui-37/personal-mesh/adapters/emitters/webhook"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestTelegramEmitterAllowlistAndNormalization(t *testing.T) {
	adapter := telegram.NewAdapter([]int64{42}, "tg-hook-secret")

	var captured []contracts.Signal
	sink := emitters.FuncSink(func(_ context.Context, sig contracts.Signal) (bool, error) {
		captured = append(captured, sig)
		return true, nil
	})
	handler := adapter.HTTPHandler(sink)

	// 1. Disallowed user rejected with 403.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/telegram", strings.NewReader(`{
		"update_id": 10,
		"message": {"message_id": 1, "date": 1764000000, "from": {"id": 999}, "chat": {"id": 999}, "text": "intruder"}
	}`))
	req.Header.Set("X-Telegram-Bot-Api-Secret-Token", "tg-hook-secret")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for disallowed user, got %d", rec.Code)
	}

	// 2. Wrong webhook secret rejected with 401.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/telegram", strings.NewReader(`{"update_id": 11}`))
	req.Header.Set("X-Telegram-Bot-Api-Secret-Token", "bad-secret")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad secret, got %d", rec.Code)
	}

	// 3. Allowed natural-language message (no slash command lock-in) normalized cleanly.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/telegram", strings.NewReader(`{
		"update_id": 12,
		"message": {
			"message_id": 2,
			"date": 1764000000,
			"from": {"id": 42, "username": "alice"},
			"chat": {"id": 4200, "type": "private"},
			"text": "Please check the shader PR before tonight"
		}
	}`))
	req.Header.Set("X-Telegram-Bot-Api-Secret-Token", "tg-hook-secret")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 for allowed user, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(captured) != 1 {
		t.Fatalf("expected 1 signal, got %d", len(captured))
	}
	sig := captured[0]
	if sig.Source != "telegram" || sig.EventID != "tg-12" || sig.Kind != "message" {
		t.Fatalf("unexpected signal metadata: %+v", sig)
	}
	if sig.ReplyTarget == nil || sig.ReplyTarget.Channel != "telegram" || sig.ReplyTarget.Address != "4200" {
		t.Fatalf("unexpected reply target: %+v", sig.ReplyTarget)
	}

	// 4. Quote-reply forwards reply_to_id and reply_to context in payload.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/telegram", strings.NewReader(`{
		"update_id": 13,
		"message": {
			"message_id": 3,
			"date": 1764000010,
			"from": {"id": 42, "username": "alice"},
			"chat": {"id": 4200, "type": "private"},
			"text": "<-",
			"reply_to_message": {
				"message_id": 2,
				"from": {"id": 999, "is_bot": true, "username": "assistant_bot"},
				"chat": {"id": 4200, "type": "private"},
				"text": "1) option A\n2) option B"
			}
		}
	}`))
	req.Header.Set("X-Telegram-Bot-Api-Secret-Token", "tg-hook-secret")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 for quote-reply, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(captured) != 2 || captured[1].ReplyToID != "2" {
		t.Fatalf("expected reply_to_id=2 on captured signal, got %+v", captured)
	}
	var payload map[string]any
	if err := json.Unmarshal(captured[1].Payload, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	replyObj, ok := payload["reply_to"].(map[string]any)
	if !ok || replyObj["text"] != "1) option A\n2) option B" || replyObj["from_bot"] != true {
		t.Fatalf("unexpected reply_to payload: %+v", payload["reply_to"])
	}
}

func TestCronEmitterDeterministicEventIDs(t *testing.T) {
	seen := make(map[string]bool)
	sink := emitters.FuncSink(func(_ context.Context, sig contracts.Signal) (bool, error) {
		key := sig.Source + ":" + sig.EventID
		if seen[key] {
			return false, nil
		}
		seen[key] = true
		return true, nil
	})

	jobs := []cron.Job{
		{Name: "cron.daily_digest", Interval: 24 * time.Hour},
		{Name: "cron.dream_cycle", Interval: 6 * time.Hour},
	}
	em := cron.NewEmitter(sink, jobs, nil)

	// Two ticks within the same bucket must produce identical event_ids (second returns 0 newly inserted).
	t1 := time.Date(2026, 11, 24, 1, 5, 0, 0, time.UTC)
	t2 := time.Date(2026, 11, 24, 1, 55, 0, 0, time.UTC)

	em.SetClock(func() time.Time { return t1 })
	n1, err := em.EmitAll(context.Background())
	if err != nil || n1 != 2 {
		t.Fatalf("expected 2 inserted on first tick, got %d err=%v", n1, err)
	}

	em.SetClock(func() time.Time { return t2 })
	n2, err := em.EmitAll(context.Background())
	if err != nil || n2 != 0 {
		t.Fatalf("expected 0 inserted within same bucket, got %d err=%v", n2, err)
	}

	// Next 6h bucket inserts cron.dream_cycle only (daily_digest still in same 24h bucket).
	t3 := time.Date(2026, 11, 24, 6, 1, 0, 0, time.UTC)
	em.SetClock(func() time.Time { return t3 })
	n3, err := em.EmitAll(context.Background())
	if err != nil || n3 != 1 {
		t.Fatalf("expected 1 inserted on next 6h bucket, got %d err=%v", n3, err)
	}
}

func TestCronEmitterPerJobFaultIsolation(t *testing.T) {
	jobs := []cron.Job{
		{Name: "cron.daily_digest", Interval: 24 * time.Hour},
		{Name: "cron.dream_cycle", Interval: 6 * time.Hour},
	}

	t.Run("invalid first job", func(t *testing.T) {
		sink := emitters.FuncSink(func(_ context.Context, sig contracts.Signal) (bool, error) {
			if sig.Kind != jobs[1].Name {
				t.Fatalf("unexpected submission for %q", sig.Kind)
			}
			return true, nil
		})
		em := cron.NewEmitter(sink, []cron.Job{{Name: jobs[0].Name}, jobs[1]}, nil)
		if n, err := em.EmitAll(context.Background()); n != 1 || err == nil {
			t.Fatalf("expected one insertion and a build error, got %d, %v", n, err)
		}
	})

	t.Run("retry after sink failure", func(t *testing.T) {
		sinkErr := errors.New("temporary sink failure")
		failFirst := true
		seen := make(map[string]bool)
		sink := emitters.FuncSink(func(_ context.Context, sig contracts.Signal) (bool, error) {
			if failFirst && sig.Kind == jobs[0].Name {
				failFirst = false
				return false, sinkErr
			}
			if seen[sig.EventID] {
				return false, nil
			}
			seen[sig.EventID] = true
			return true, nil
		})
		em := cron.NewEmitter(sink, jobs, nil)
		now := time.Date(2026, 11, 24, 1, 5, 0, 0, time.UTC)
		em.SetClock(func() time.Time { return now })

		if n, err := em.EmitAll(context.Background()); n != 1 || !errors.Is(err, sinkErr) {
			t.Fatalf("expected one insertion and the sink error, got %d, %v", n, err)
		}
		now = now.Add(time.Minute)
		if n, err := em.EmitAll(context.Background()); n != 1 || err != nil {
			t.Fatalf("expected one insertion and no error on retry, got %d, %v", n, err)
		}
	})

	t.Run("cancelled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		calls := 0
		sink := emitters.FuncSink(func(_ context.Context, sig contracts.Signal) (bool, error) {
			calls++
			if sig.Kind != jobs[0].Name {
				t.Fatalf("unexpected submission after cancellation for %q", sig.Kind)
			}
			cancel()
			return true, nil
		})
		em := cron.NewEmitter(sink, jobs, nil)
		if n, err := em.EmitAll(ctx); n != 1 || !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("expected one insertion, cancellation and one call, got %d, %v, %d", n, err, calls)
		}
		if n, err := em.EmitAll(ctx); n != 0 || !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("expected no insertion or additional calls after cancellation, got %d, %v, %d", n, err, calls)
		}
	})

	t.Run("per-job sink deadline exceeded does not starve sibling", func(t *testing.T) {
		var submitted []string
		sink := emitters.FuncSink(func(_ context.Context, sig contracts.Signal) (bool, error) {
			submitted = append(submitted, sig.Kind)
			if sig.Kind == jobs[0].Name {
				return false, context.DeadlineExceeded
			}
			return true, nil
		})
		em := cron.NewEmitter(sink, jobs, nil)
		n, err := em.EmitAll(context.Background())
		if n != 1 || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected 1 insertion and DeadlineExceeded error, got n=%d err=%v", n, err)
		}
		if len(submitted) != 2 || submitted[1] != jobs[1].Name {
			t.Fatalf("expected second job to still run, got submitted=%v", submitted)
		}
	})

	t.Run("mid-loop cancellation preserves prior job errors", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		sinkErr := errors.New("job 1 failed")
		sink := emitters.FuncSink(func(_ context.Context, sig contracts.Signal) (bool, error) {
			if sig.Kind == jobs[0].Name {
				return false, sinkErr
			}
			cancel()
			return true, nil
		})
		em := cron.NewEmitter(sink, []cron.Job{jobs[0], jobs[1], {Name: "cron.third", Interval: time.Hour}}, nil)
		n, err := em.EmitAll(ctx)
		if n != 1 || !errors.Is(err, sinkErr) || !errors.Is(err, context.Canceled) {
			t.Fatalf("expected prior sinkErr and Canceled preserved, got n=%d err=%v", n, err)
		}
	})
}

func TestWebhookEmitterHMACAndNormalization(t *testing.T) {
	secret := "webhook-hmac-secret"
	var captured []contracts.Signal
	sink := emitters.FuncSink(func(_ context.Context, sig contracts.Signal) (bool, error) {
		captured = append(captured, sig)
		return true, nil
	})

	// 1. GitHub webhook with valid and invalid HMAC-SHA256 signatures.
	ghAdapter := webhook.NewAdapter("github", secret)
	ghHandler := ghAdapter.HTTPHandler(sink)

	ghBody := []byte(`{"action":"opened","sender":{"login":"octocat"}}`)
	badReq := httptest.NewRequest(http.MethodPost, "/github", strings.NewReader(string(ghBody)))
	badReq.Header.Set("X-GitHub-Event", "pull_request")
	badReq.Header.Set("X-GitHub-Delivery", "deliv-1")
	badReq.Header.Set("X-Hub-Signature-256", "sha256=deadbeef")
	badRec := httptest.NewRecorder()
	ghHandler.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on invalid HMAC, got %d", badRec.Code)
	}

	goodReq := httptest.NewRequest(http.MethodPost, "/github", strings.NewReader(string(ghBody)))
	goodReq.Header.Set("X-GitHub-Event", "pull_request")
	goodReq.Header.Set("X-GitHub-Delivery", "deliv-1")
	goodReq.Header.Set("X-Hub-Signature-256", webhook.ComputeSignature(secret, ghBody))
	goodRec := httptest.NewRecorder()
	ghHandler.ServeHTTP(goodRec, goodReq)
	if goodRec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 on valid GitHub HMAC, got %d", goodRec.Code)
	}

	// 2. Email webhook normalization.
	emailAdapter := webhook.NewAdapter("email", secret)
	emailHandler := emailAdapter.HTTPHandler(sink)
	emailBody := []byte(`{"message_id":"msg-99","from":"user@example.invalid","thread_id":"th-7","subject":"Spec","text":"Attached"}`)
	emailReq := httptest.NewRequest(http.MethodPost, "/email", strings.NewReader(string(emailBody)))
	emailReq.Header.Set("X-Webhook-Signature-256", webhook.ComputeSignature(secret, emailBody))
	emailRec := httptest.NewRecorder()
	emailHandler.ServeHTTP(emailRec, emailReq)
	if emailRec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 on email webhook, got %d: %s", emailRec.Code, emailRec.Body.String())
	}

	if len(captured) != 2 {
		t.Fatalf("expected 2 captured signals, got %d", len(captured))
	}
	if captured[0].Source != "github" || captured[0].EventID != "deliv-1" || captured[0].Kind != "github.pull_request" {
		t.Fatalf("unexpected github signal: %+v", captured[0])
	}
	if captured[1].Source != "email" || captured[1].EventID != "msg-99" || captured[1].ReplyTarget.Address != "thread:th-7" {
		t.Fatalf("unexpected email signal: %+v", captured[1])
	}
}

func TestHTTPSinkSubmission(t *testing.T) {
	calls := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok-1" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		calls++
		w.Header().Set("Content-Type", "application/json")
		if calls == 1 {
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"inserted": true})
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"inserted": false})
	}))
	defer ts.Close()

	sink := emitters.NewHTTPSink(ts.URL, "tok-1")
	sig := contracts.Signal{Source: "cron", EventID: "e1", Kind: "cron.daily_digest", Payload: json.RawMessage(`{}`)}

	ins1, err := sink.Submit(context.Background(), sig)
	if err != nil || !ins1 {
		t.Fatalf("expected first submit inserted=true, got %v err=%v", ins1, err)
	}
	ins2, err := sink.Submit(context.Background(), sig)
	if err != nil || ins2 {
		t.Fatalf("expected second submit inserted=false, got %v err=%v", ins2, err)
	}
}
