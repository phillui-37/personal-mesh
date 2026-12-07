package consumers_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/consumers/comfyui"
	"github.com/phillui-37/personal-mesh/adapters/consumers/dagu"
	"github.com/phillui-37/personal-mesh/adapters/consumers/reply"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func makeAction(actionID, taskID, consumer, op string, input any) contracts.OutboxAction {
	inBytes, _ := json.Marshal(input)
	intent := contracts.WorkIntent{
		SchemaVersion: "1",
		ActionID:      actionID,
		TaskID:        taskID,
		Consumer:      consumer,
		Operation:     op,
		Constraints:   contracts.ConsumerConstraints{DataPolicy: "local_only"},
		Input:         inBytes,
	}
	payload, _ := json.Marshal(intent)
	return contracts.OutboxAction{
		ActionID:  actionID,
		TaskID:    taskID,
		Consumer:  consumer,
		Operation: op,
		Payload:   payload,
		Status:    contracts.OutboxPending,
	}
}

func TestDaguConsumerEnqueuePollAndIdempotency(t *testing.T) {
	var enqueueCalls atomic.Int32
	var pollCalls atomic.Int32
	var gotRunID string

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/dags/build-app/enqueue":
			n := enqueueCalls.Add(1)
			var body struct {
				DAGRunID string `json:"dagRunId"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			gotRunID = body.DAGRunID
			if n > 1 {
				w.WriteHeader(http.StatusConflict)
				return
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"dagRunId": body.DAGRunID, "status": "queued"})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/dag-runs/build-app/act-dagu-1":
			p := pollCalls.Add(1)
			w.WriteHeader(http.StatusOK)
			if p == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{"dagRunId": "act-dagu-1", "status": "running"})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"dagRunId": "act-dagu-1",
				"status":   "succeeded",
				"workerId": "worker-xps",
				"summary":  "All checks green",
				"artifacts": []map[string]string{
					{"path": "report.json", "sha256": "abc123"},
				},
			})

		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	c := dagu.NewConsumer(dagu.Config{
		BaseURL:      ts.URL,
		PollStatus:   true,
		PollInterval: 5 * time.Millisecond,
		PollTimeout:  2 * time.Second,
	})

	action := makeAction("act-dagu-1", "task-1", dagu.ConsumerName, "enqueue_dag", map[string]any{
		"dag":    "build-app",
		"params": map[string]string{"env": "test"},
	})

	res, err := c.Dispatch(context.Background(), action)
	if err != nil {
		t.Fatalf("dagu dispatch failed: %v", err)
	}
	if gotRunID != "act-dagu-1" || res.ExternalRunID != "act-dagu-1" {
		t.Fatalf("expected dagRunId=act-dagu-1, got %q / %q", gotRunID, res.ExternalRunID)
	}
	if res.Status != "succeeded" || len(res.Artifacts) != 1 {
		t.Fatalf("unexpected dagu result: %+v", res)
	}

	// Retry after crash -> server returns 409 Conflict -> consumer handles idempotently and reads terminal status.
	res2, err := c.Dispatch(context.Background(), action)
	if err != nil || res2.Status != "succeeded" {
		t.Fatalf("expected idempotent retry success, got res=%+v err=%v", res2, err)
	}
}

func TestComfyUIConsumerGamingGuardDeferAndReadyArtifactHash(t *testing.T) {
	var guardState atomic.Value
	guardState.Store(contracts.GuardBusy)

	var promptCalls atomic.Int32
	artifactPayload := []byte("fake-png-binary-image-data-for-sha256")
	expectedSum := sha256.Sum256(artifactPayload)
	expectedHash := hex.EncodeToString(expectedSum[:])

	guardServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/guard/status" {
			http.NotFound(w, r)
			return
		}
		st := guardState.Load().(contracts.GuardState)
		if st != contracts.GuardReady {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(contracts.GuardStatus{
				State:     contracts.GuardBusy,
				Reason:    "gaming_guard_active",
				CheckedAt: time.Now().UTC(),
			})
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(contracts.GuardStatus{
			State:     contracts.GuardReady,
			CheckedAt: time.Now().UTC(),
		})
	}))
	defer guardServer.Close()

	comfyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prompt" {
			http.NotFound(w, r)
			return
		}
		promptCalls.Add(1)
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"prompt_id":       "prompt-42",
			"output_path":     "outputs/sprite_01.png",
			"artifact_base64": base64.StdEncoding.EncodeToString(artifactPayload),
			"summary":         "Rendered sprite_01.png",
		})
	}))
	defer comfyServer.Close()

	c := comfyui.NewConsumer(comfyui.Config{
		ComfyBaseURL: comfyServer.URL,
		GuardBaseURL: guardServer.URL,
		WorkerID:     "gpu-workstation",
	})

	action := makeAction("act-comfy-1", "task-img", comfyui.ConsumerName, "generate_image", map[string]any{
		"workflow": "sprite_v1",
	})

	// 1. Gaming guard busy -> deferred WITHOUT invoking ComfyUI /prompt.
	resBusy, err := c.Dispatch(context.Background(), action)
	if err != nil {
		t.Fatalf("unexpected error on busy guard: %v", err)
	}
	if resBusy.Status != "deferred" {
		t.Fatalf("expected deferred when guard busy, got %+v", resBusy)
	}
	if promptCalls.Load() != 0 {
		t.Fatalf("expected 0 ComfyUI /prompt calls while busy, got %d", promptCalls.Load())
	}

	// 2. Gaming guard flips to ready -> runs workflow and computes SHA-256.
	guardState.Store(contracts.GuardReady)
	resReady, err := c.Dispatch(context.Background(), action)
	if err != nil {
		t.Fatalf("expected ready dispatch success, got err=%v", err)
	}
	if resReady.Status != "succeeded" || len(resReady.Artifacts) != 1 {
		t.Fatalf("unexpected ready result: %+v", resReady)
	}
	if resReady.Artifacts[0].SHA256 != expectedHash {
		t.Fatalf("artifact sha256 mismatch: got %q want %q", resReady.Artifacts[0].SHA256, expectedHash)
	}
	if promptCalls.Load() != 1 {
		t.Fatalf("expected 1 ComfyUI /prompt call when ready, got %d", promptCalls.Load())
	}
}

func TestComfyUIHistory(t *testing.T) {
	for _, tc := range []struct{ id, history, wantError string }{
		{"p1", `{"status":{"completed":true},"outputs":{"z":{"images":[{"filename":"other.png"}]},"a":{"images":[{},{"filename":"a & b.png","subfolder":"set/one","type":"output"}]}}}`, ""},
		{"p2", `{"status":{"status_str":"error"},"outputs":{"a":{"images":[{"filename":"partial.png"}]}}}`, "failed"},
		{"p3", `{"status":{"completed":true},"outputs":{}}`, "without output artifacts"},
	} {
		t.Run(tc.id, func(t *testing.T) {
			var polls atomic.Int32
			image := []byte{0x89, 'P', 'N', 'G', 0, 0xff}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer test" {
					t.Error("missing ComfyUI authorization")
				}
				switch r.Method + " " + r.URL.Path {
				case "POST /prompt":
					fmt.Fprintf(w, `{"prompt_id":%q}`, tc.id)
				case "GET /history/" + tc.id:
					if polls.Add(1) == 1 {
						fmt.Fprint(w, "{}")
						return
					}
					fmt.Fprintf(w, "{%q:%s}", tc.id, tc.history)
				case "GET /view":
					q := r.URL.Query()
					if q.Get("filename") != "a & b.png" || q.Get("subfolder") != "set/one" || q.Get("type") != "output" {
						t.Errorf("unexpected view query %v", q)
					}
					w.Write(image)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			c := comfyui.NewConsumer(comfyui.Config{ComfyBaseURL: server.URL, BearerToken: "test", PollInterval: time.Millisecond, HistoryTimeout: 2 * time.Second})
			res, err := c.Dispatch(context.Background(), makeAction("act", "task", comfyui.ConsumerName, "generate_image", nil))
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) || res != nil {
					t.Fatalf("expected %q, got result=%+v err=%v", tc.wantError, res, err)
				}
				return
			}
			if err != nil || res.Status != "succeeded" || len(res.Artifacts) != 1 || polls.Load() != 2 {
				t.Fatalf("unexpected dispatch result=%+v err=%v polls=%d", res, err, polls.Load())
			}
			if artifact := res.Artifacts[0]; artifact.Path != "comfyui/set/one/a & b.png" || artifact.SHA256 != fmt.Sprintf("%x", sha256.Sum256(image)) {
				t.Fatalf("unexpected artifact %+v", artifact)
			}
		})
	}
}

func TestComfyUIHistoryPrefersOutputOverPreviewAndRetriesTransientPollError(t *testing.T) {
	finalBytes := []byte("real-saved-png-bytes")
	var historyCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/prompt":
			_, _ = w.Write([]byte(`{"prompt_id":"p-pref"}`))
		case "/history/p-pref":
			if historyCalls.Add(1) == 1 {
				http.Error(w, "transient gateway blip", http.StatusBadGateway)
				return
			}
			_, _ = w.Write([]byte(`{"p-pref":{"status":{"completed":true,"status_str":"success"},"outputs":{"3":{"images":[{"filename":"preview.png","subfolder":"","type":"temp"}]},"9":{"images":[{"filename":"final.png","subfolder":"saved","type":"output"}]}}}}`))
		case "/view":
			if r.URL.Query().Get("filename") != "final.png" || r.URL.Query().Get("type") != "output" {
				t.Errorf("expected saved output artifact, got query %s", r.URL.RawQuery)
			}
			_, _ = w.Write(finalBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	c := comfyui.NewConsumer(comfyui.Config{
		ComfyBaseURL:   server.URL,
		PollInterval:   5 * time.Millisecond,
		HistoryTimeout: time.Second,
	})
	res, err := c.Dispatch(context.Background(), makeAction("act-pref", "task-pref", comfyui.ConsumerName, "generate_image", nil))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != "succeeded" || len(res.Artifacts) != 1 ||
		res.Artifacts[0].Path != "comfyui/saved/final.png" ||
		res.Artifacts[0].SHA256 != fmt.Sprintf("%x", sha256.Sum256(finalBytes)) {
		t.Fatalf("unexpected result: %+v", res)
	}
	if historyCalls.Load() != 2 {
		t.Fatalf("expected 2 history polls, got %d", historyCalls.Load())
	}
}

func TestComfyUICrossOriginArtifact(t *testing.T) {
	foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("cross-origin artifact server received a request")
	}))
	defer foreign.Close()
	for _, redirect := range []bool{false, true} {
		t.Run(fmt.Sprintf("redirect=%t", redirect), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				target := foreign.URL
				if r.URL.Path == "/image" {
					http.Redirect(w, r, target, http.StatusFound)
					return
				}
				if redirect {
					target = "/image"
				}
				fmt.Fprintf(w, `{"artifact_url":%q}`, target)
			}))
			defer server.Close()
			c := comfyui.NewConsumer(comfyui.Config{ComfyBaseURL: server.URL, BearerToken: "test"})
			res, err := c.Dispatch(context.Background(), makeAction("act", "task", comfyui.ConsumerName, "generate_image", nil))
			if err == nil || res != nil {
				t.Fatalf("expected rejection, got result=%+v err=%v", res, err)
			}
		})
	}
}

func TestReplyConsumerQuietHoursAndUrgency(t *testing.T) {
	var sent atomic.Int32
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sent.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer hook.Close()

	quietTime := time.Date(2026, 11, 24, 23, 30, 0, 0, time.UTC)
	dayTime := time.Date(2026, 11, 24, 14, 0, 0, 0, time.UTC)
	now := quietTime

	c := reply.NewConsumer(reply.Config{
		ConsumerName: reply.WebhookConsumerName,
		WebhookURL:   hook.URL,
		QuietHours:   reply.QuietHours{Start: "23:00", End: "07:00"},
		Now:          func() time.Time { return now },
	})

	normalAct := makeAction("act-r1", "task-r", reply.WebhookConsumerName, "send_reply", map[string]any{
		"channel": "webhook",
		"address": "user",
		"text":    "Daily digest",
		"urgency": "normal",
	})

	// 1. Normal urgency during quiet hours is deferred with zero HTTP calls.
	res1, err := c.Dispatch(context.Background(), normalAct)
	if err != nil || res1.Status != "deferred" || sent.Load() != 0 {
		t.Fatalf("expected deferred during quiet hours, got res=%+v err=%v sent=%d", res1, err, sent.Load())
	}

	// 2. Urgent message bypasses quiet hours.
	urgentAct := makeAction("act-r2", "task-r", reply.WebhookConsumerName, "send_reply", map[string]any{
		"channel": "webhook",
		"address": "user",
		"text":    "Disk full alert",
		"urgency": "urgent",
	})
	res2, err := c.Dispatch(context.Background(), urgentAct)
	if err != nil || res2.Status != "succeeded" || sent.Load() != 1 {
		t.Fatalf("expected urgent delivery during quiet hours, got res=%+v err=%v sent=%d", res2, err, sent.Load())
	}

	// 3. Normal urgency outside quiet hours delivers normally.
	now = dayTime
	res3, err := c.Dispatch(context.Background(), normalAct)
	if err != nil || res3.Status != "succeeded" || sent.Load() != 2 {
		t.Fatalf("expected daytime delivery, got res=%+v err=%v sent=%d", res3, err, sent.Load())
	}
}

func TestReplyTelegramStickerPairedAndFailureSemantics(t *testing.T) {
	stickerDir := t.TempDir()
	stickerPath := filepath.Join(stickerDir, "stk_0123456789abcdef.png")
	if err := os.WriteFile(stickerPath, []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 1, 2, 3}, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("text and sticker both succeed in order", func(t *testing.T) {
		var calls []string
		tg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls = append(calls, r.URL.Path)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer tg.Close()

		c := reply.NewConsumer(reply.Config{
			ConsumerName:      reply.TelegramConsumerName,
			TelegramAPIBase:   tg.URL,
			TelegramToken:     "tok",
			AllowedStickerDir: stickerDir,
		})
		act := makeAction("act-s1", "task-s1", reply.TelegramConsumerName, "send", map[string]any{
			"channel":      "telegram",
			"address":      "12345",
			"text":         "haha",
			"sticker_id":   "stk_0123456789abcdef",
			"sticker_path": stickerPath,
		})
		res, err := c.Dispatch(context.Background(), act)
		if err != nil || res.Status != "succeeded" {
			t.Fatalf("expected succeeded, got res=%+v err=%v", res, err)
		}
		if len(calls) != 2 || calls[0] != "/bottok/sendMessage" || calls[1] != "/bottok/sendSticker" {
			t.Fatalf("unexpected telegram call order: %v", calls)
		}
	})

	t.Run("sendMessage failure suppresses sendSticker", func(t *testing.T) {
		var calls []string
		tg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls = append(calls, r.URL.Path)
			w.WriteHeader(http.StatusBadGateway)
		}))
		defer tg.Close()

		c := reply.NewConsumer(reply.Config{
			ConsumerName:      reply.TelegramConsumerName,
			TelegramAPIBase:   tg.URL,
			TelegramToken:     "tok",
			AllowedStickerDir: stickerDir,
		})
		act := makeAction("act-s2", "task-s2", reply.TelegramConsumerName, "send", map[string]any{
			"channel":      "telegram",
			"address":      "12345",
			"text":         "hello",
			"sticker_path": stickerPath,
		})
		if _, err := c.Dispatch(context.Background(), act); err == nil {
			t.Fatalf("expected sendMessage error")
		}
		if len(calls) != 1 || calls[0] != "/bottok/sendMessage" {
			t.Fatalf("sendSticker must not run when sendMessage fails, calls=%v", calls)
		}
	})

	t.Run("paired sendSticker failure does not fail delivered text", func(t *testing.T) {
		var calls []string
		tg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls = append(calls, r.URL.Path)
			if r.URL.Path == "/bottok/sendSticker" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer tg.Close()

		c := reply.NewConsumer(reply.Config{
			ConsumerName:      reply.TelegramConsumerName,
			TelegramAPIBase:   tg.URL,
			TelegramToken:     "tok",
			AllowedStickerDir: stickerDir,
		})
		act := makeAction("act-s3", "task-s3", reply.TelegramConsumerName, "send", map[string]any{
			"channel":      "telegram",
			"address":      "12345",
			"text":         "delivered once",
			"sticker_path": stickerPath,
		})
		res, err := c.Dispatch(context.Background(), act)
		if err != nil || res.Status != "succeeded" {
			t.Fatalf("expected succeeded after text delivered, got res=%+v err=%v", res, err)
		}
		if len(calls) != 2 {
			t.Fatalf("expected both endpoints attempted, calls=%v", calls)
		}
	})

	t.Run("sticker-only delivery works and rejects path escape", func(t *testing.T) {
		var calls []string
		tg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls = append(calls, r.URL.Path)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer tg.Close()

		c := reply.NewConsumer(reply.Config{
			ConsumerName:      reply.TelegramConsumerName,
			TelegramAPIBase:   tg.URL,
			TelegramToken:     "tok",
			AllowedStickerDir: stickerDir,
		})
		act := makeAction("act-s4", "task-s4", reply.TelegramConsumerName, "send", map[string]any{
			"channel":      "telegram",
			"address":      "12345",
			"sticker_path": stickerPath,
		})
		res, err := c.Dispatch(context.Background(), act)
		if err != nil || res.Status != "succeeded" || len(calls) != 1 || calls[0] != "/bottok/sendSticker" {
			t.Fatalf("sticker-only failed: res=%+v err=%v calls=%v", res, err, calls)
		}

		evilAct := makeAction("act-s5", "task-s5", reply.TelegramConsumerName, "send", map[string]any{
			"channel":      "telegram",
			"address":      "12345",
			"sticker_path": filepath.Join(stickerDir, "..", "outside.png"),
		})
		if _, err := c.Dispatch(context.Background(), evilAct); err == nil {
			t.Fatalf("expected path escape rejection")
		}
	})
}
