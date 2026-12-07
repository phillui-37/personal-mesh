package main

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type stubStickerImageGen struct {
	dir string
}

func (g *stubStickerImageGen) Generate(_ context.Context, req assistant.ImageGenRequest) (assistant.ImageGenResult, error) {
	img := image.NewNRGBA(image.Rect(0, 0, 768, 512))
	for y := 0; y < 512; y++ {
		for x := 0; x < 768; x++ {
			img.SetNRGBA(x, y, color.NRGBA{230, 140, 60, 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		return assistant.ImageGenResult{}, err
	}
	outPath := filepath.Join(g.dir, "gen_tmp.png")
	if err := os.WriteFile(outPath, buf.Bytes(), 0o600); err != nil {
		return assistant.ImageGenResult{}, err
	}
	return assistant.ImageGenResult{
		PhotoPath:     outPath,
		PhotoFilename: "gen_tmp.png",
		Backend:       "comfyui",
	}, nil
}

func TestHandleLane2StickerGenNormalizesStoresAndEmitsStickerReply(t *testing.T) {
	ctx := context.Background()
	stDir := filepath.Join(t.TempDir(), "stickers")
	st := assistant.NewStickerStore(nil, stDir)
	cfg := assistant.DefaultStickerSettings("owner-1")
	cfg.Enabled = true
	cfg.SelfGenEnabled = true
	if _, err := st.SaveSettings(ctx, cfg); err != nil {
		t.Fatal(err)
	}

	gen := &stubStickerImageGen{dir: t.TempDir()}
	now := time.Date(2026, 12, 8, 5, 30, 0, 0, time.UTC)
	sig := contracts.Signal{
		Source:         "assistant:offload",
		EventID:        "off-sgen-1",
		ConversationID: "telegram:12345",
		ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: "12345"},
	}

	out, err := handleLane2StickerGen(ctx, sig, nil, "owner-1", "happy chibi cat", "generated", "开心猫猫", []string{"happy", "cat"}, false, gen, st, now)
	if err != nil {
		t.Fatalf("handleLane2StickerGen failed: %v", err)
	}
	if out.Task == nil || out.Task.Status != contracts.TaskCompleted {
		t.Fatalf("expected completed task, got %+v", out.Task)
	}
	if len(out.Outbox) != 1 || out.Outbox[0].Consumer != "reply.telegram" {
		t.Fatalf("expected 1 reply.telegram outbox action, got %+v", out.Outbox)
	}
	var intent contracts.WorkIntent
	if err := json.Unmarshal(out.Outbox[0].Payload, &intent); err != nil {
		t.Fatal(err)
	}
	var rp assistant.ReplyPayload
	if err := json.Unmarshal(intent.Input, &rp); err != nil {
		t.Fatal(err)
	}
	if rp.StickerID == "" || rp.StickerPath == "" || rp.Text != "" {
		t.Fatalf("expected sticker-only reply payload, got %+v", rp)
	}

	saved, err := st.Get(ctx, "owner-1", rp.StickerID)
	if err != nil {
		t.Fatalf("expected saved sticker %s: %v", rp.StickerID, err)
	}
	if saved.Source != assistant.StickerSourceGenerated || saved.Width != 512 || saved.Height != 512 || saved.Pack != "generated" {
		t.Fatalf("unexpected saved sticker: %+v", saved)
	}
}
