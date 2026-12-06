package assistant

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func minimalPNGBytes() []byte {
	return []byte{
		0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a,
		0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
		0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
		0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53,
		0xde, 0x00, 0x00, 0x00, 0x0c, 0x49, 0x44, 0x41,
		0x54, 0x08, 0xd7, 0x63, 0xf8, 0xcf, 0xc0, 0x00,
		0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xdd, 0x8d,
		0xb0, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e,
		0x44, 0xae, 0x42, 0x60, 0x82,
	}
}

func TestVisionAndImageGenConfigValidation(t *testing.T) {
	cfg := Config{
		ListenAddr:  "127.0.0.1:14300",
		ModelHubURL: "http://127.0.0.1:3425",
		Vision: VisionConfig{
			Enabled: true,
		},
		ImageGen: ImageGenConfig{
			Enabled:        true,
			ComfyUIURL:     "http://127.0.0.1:48188",
			MagpieFallback: true,
		},
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid vision+image_gen config, got %v", err)
	}
	if len(cfg.Vision.Models) != 1 || cfg.Vision.Models[0] != "group/workhorse" {
		t.Fatalf("unexpected default vision models: %+v", cfg.Vision.Models)
	}

	noBackend := cfg
	noBackend.ImageGen.ComfyUIURL = ""
	noBackend.ImageGen.MagpieFallback = false
	if err := noBackend.Validate(); err == nil {
		t.Fatal("expected error when image_gen has neither comfyui_url nor magpie_fallback")
	}
}

func TestVisionFallbackToWorkhorseAndReceptionistInjection(t *testing.T) {
	pngData := minimalPNGBytes()
	tgSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/bottg-secret/getFile"):
			_, _ = w.Write([]byte(`{"ok":true,"result":{"file_path":"stickers/cat.png","file_size":69}}`))
		case r.URL.Path == "/file/bottg-secret/stickers/cat.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngData)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer tgSrv.Close()

	var attemptedModels []string
	hubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		attemptedModels = append(attemptedModels, body.Model)
		if body.Model == "mac-ollama/qwen4" {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"A smug purple-haired catgirl sticker smirking."}}]}`))
	}))
	defer hubSrv.Close()

	fetcher := NewTelegramMediaFetcher(tgSrv.URL, "tg-secret", nil)
	vision := NewOpenAIVisionAnalyzer(hubSrv.URL, "", VisionConfig{
		Enabled:        true,
		Models:         []string{"mac-ollama/qwen4", "group/workhorse"},
		TimeoutSeconds: 5,
		MaxImageBytes:  1 << 20,
		MaxOutputBytes: 1000,
	}, fetcher)

	model := &sequenceTriageModel{
		decisions: []TriageDecision{
			{Decision: DecisionFastReply, ReplyText: "哈哈隻貓貓個奸笑樣好正喎😼"},
		},
	}
	rec := DefaultReceptionistWithOptions(NewMemoryStore(), model, nil, nil, ReceptionistOptions{
		Vision: vision,
	})
	payload, _ := json.Marshal(map[string]any{
		"text": "[sticker: 😼 (pack: gemini_cat)]",
		"metadata": map[string]any{
			"media": map[string]any{
				"kind":     "sticker",
				"file_id":  "st-1",
				"emoji":    "😼",
				"set_name": "gemini_cat",
			},
		},
	})
	out, err := rec(context.Background(), StoredSignal{
		Seq: 1,
		Signal: contracts.Signal{
			Source:         "telegram:bot",
			Actor:          "100001",
			EventID:        "tg-st-1",
			ConversationID: "telegram:bot:100001",
			ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
			Lane:           contracts.LaneInteractive,
			Payload:        payload,
		},
	})
	if err != nil {
		t.Fatalf("receptionist error: %v", err)
	}
	if strings.Join(attemptedModels, ",") != "mac-ollama/qwen4,group/workhorse" {
		t.Fatalf("expected fallback order mac-ollama/qwen4 -> group/workhorse, got %v", attemptedModels)
	}
	joinedNotes := strings.Join(model.requests[0].ContextNotes, "\n")
	if !strings.Contains(joinedNotes, "INBOUND MEDIA DESCRIPTION") || !strings.Contains(joinedNotes, "smug purple-haired catgirl") || !strings.Contains(joinedNotes, "group/workhorse") {
		t.Fatalf("missing vision note in triage request: %s", joinedNotes)
	}
	if out.Reply == nil || !strings.Contains(out.Reply.Text, "😼") {
		t.Fatalf("unexpected reply: %+v", out.Reply)
	}
}

func TestChainedImageGeneratorPrimaryComfyUIAndFallbackMagpie(t *testing.T) {
	pngData := minimalPNGBytes()

	t.Run("primary B ComfyUI succeeds when guard is ready", func(t *testing.T) {
		guardSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"ok":true,"guard_blocked":false,"tunnel_running":true}`))
		}))
		defer guardSrv.Close()

		comfySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/prompt":
				_, _ = w.Write([]byte(`{"prompt_id":"p-123"}`))
			case r.URL.Path == "/history/p-123":
				_, _ = w.Write([]byte(`{"p-123":{"outputs":{"9":{"images":[{"filename":"out.png","subfolder":"","type":"output"}]}}}}`))
			case r.URL.Path == "/view":
				w.Header().Set("Content-Type", "image/png")
				_, _ = w.Write(pngData)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer comfySrv.Close()

		mediaDir := t.TempDir()
		magpieCalled := false
		gen := NewChainedImageGenerator(ImageGenConfig{
			Enabled:         true,
			ComfyUIURL:      comfySrv.URL,
			ComfyUIGuardURL: guardSrv.URL + "/health",
			MagpieFallback:  true,
			TimeoutSeconds:  10,
		}, "", mediaDir, "http://127.0.0.1:3425")
		gen.pollInterval = 10 * time.Millisecond
		gen.runCmd = func(_ context.Context, _ string, _, _ []string) ([]byte, []byte, error) {
			magpieCalled = true
			return nil, nil, nil
		}

		res, err := gen.Generate(context.Background(), ImageGenRequest{TaskID: "task-b-1", Prompt: "cute purple catgirl"})
		if err != nil {
			t.Fatalf("Generate failed: %v", err)
		}
		if res.Backend != "comfyui" || res.FallbackReason != "" || magpieCalled {
			t.Fatalf("expected primary comfyui without fallback, got %+v magpieCalled=%v", res, magpieCalled)
		}
		if filepath.Dir(res.PhotoPath) != mediaDir {
			t.Fatalf("unexpected photo path: %q", res.PhotoPath)
		}
	})

	t.Run("primary B blocked by gaming guard automatically falls back to A Magpie", func(t *testing.T) {
		guardSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"ok":true,"guard_blocked":true,"guard_reason":"fullscreen-active:chrome","tunnel_running":true}`))
		}))
		defer guardSrv.Close()

		mediaDir := t.TempDir()
		var gotArgs []string
		gen := NewChainedImageGenerator(ImageGenConfig{
			Enabled:         true,
			ComfyUIURL:      "http://127.0.0.1:1", // must not even be contacted when guard blocks
			ComfyUIGuardURL: guardSrv.URL + "/health",
			MagpieFallback:  true,
			MagpieBin:       "/opt/magpie/magpie",
			TimeoutSeconds:  10,
		}, "", mediaDir, "http://127.0.0.1:3425")
		gen.runCmd = func(_ context.Context, _ string, args, _ []string) ([]byte, []byte, error) {
			gotArgs = append([]string(nil), args...)
			for i := 0; i < len(args)-1; i++ {
				if args[i] == "-o" {
					_ = os.WriteFile(args[i+1], pngData, 0o600)
				}
			}
			return []byte("saved"), nil, nil
		}

		res, err := gen.Generate(context.Background(), ImageGenRequest{TaskID: "task-fb-1", Prompt: "cyberpunk cat", Size: "1024x1024"})
		if err != nil {
			t.Fatalf("expected magpie fallback to succeed, got %v", err)
		}
		if res.Backend != "magpie" || !strings.Contains(res.FallbackReason, "fullscreen-active:chrome") {
			t.Fatalf("unexpected fallback result: %+v", res)
		}
		if !strings.Contains(strings.Join(gotArgs, " "), "--prompt=cyberpunk cat") || !strings.Contains(strings.Join(gotArgs, " "), "--size=1024x1024") {
			t.Fatalf("unexpected magpie args: %v", gotArgs)
		}
	})
}
