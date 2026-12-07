package assistant

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"image/color"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

type stubAutoTagger struct {
	calls atomic.Int32
	fn    func(ctx context.Context, pngBytes []byte, hint string) ([]string, string, error)
}

func (s *stubAutoTagger) AutoTagSticker(ctx context.Context, pngBytes []byte, hint string) ([]string, string, error) {
	s.calls.Add(1)
	if s.fn != nil {
		return s.fn(ctx, pngBytes, hint)
	}
	return []string{"meme", "cat"}, "auto tagged " + hint, nil
}

func makeTestZIP(t *testing.T, files map[string][]byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, content := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("create zip entry %s: %v", name, err)
		}
		if _, err := w.Write(content); err != nil {
			t.Fatalf("write zip entry %s: %v", name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	return buf.Bytes()
}

func TestStickerStoreSQLiteCRUDDedupSearchAndQuota(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "stickers.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	dir := filepath.Join(t.TempDir(), "stickers")
	st := NewStickerStore(db, dir)
	baseTime := time.Date(2026, 12, 8, 5, 0, 0, 0, time.UTC)
	st.SetClock(func() time.Time { return baseTime })

	// Default settings are fail-closed opt-in.
	cfg, err := st.GetSettings(ctx, "owner-1")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Enabled || cfg.SelfGenEnabled || cfg.TargetSize != 512 {
		t.Fatalf("unexpected default settings: %+v", cfg)
	}
	cfg.Enabled = true
	cfg.SelfGenEnabled = true
	cfg.SelfGenDailyLimit = 2
	cfg.SelfGenCooldownMinutes = 10
	if _, err := st.SaveSettings(ctx, cfg); err != nil {
		t.Fatal(err)
	}

	// Import first sticker with Vision auto-tag fallback.
	tagger := &stubAutoTagger{
		fn: func(_ context.Context, _ []byte, hint string) ([]string, string, error) {
			return []string{"shocked", "猫猫震惊"}, "震惊猫猫表情包", nil
		},
	}
	st.SetAutoTagger(tagger)
	img1 := makeTestPNG(t, 600, 600, color.NRGBA{255, 100, 50, 255})
	res1, err := st.ImportImage(ctx, "owner-1", StickerImportRequest{
		RawBytes: img1,
		Filename: "03 · 猫猫震惊.png",
		Pack:     "gemini",
	})
	if err != nil {
		t.Fatalf("import 1 failed: %v", err)
	}
	if res1.Duplicate || !res1.VisionApplied || res1.Sticker.Width != 512 || res1.Sticker.Pack != "gemini" {
		t.Fatalf("unexpected import 1 result: %+v", res1)
	}

	// Re-importing identical image returns Duplicate=true without creating a second row.
	resDup, err := st.ImportImage(ctx, "owner-1", StickerImportRequest{
		RawBytes: img1,
		Filename: "copy.png",
		Pack:     "gemini",
	})
	if err != nil || !resDup.Duplicate || resDup.Sticker.ID != res1.Sticker.ID {
		t.Fatalf("expected duplicate match, got %+v err=%v", resDup, err)
	}

	// Import second distinct sticker.
	autoFalse := false
	img2 := makeTestPNG(t, 400, 400, color.NRGBA{40, 180, 220, 255})
	res2, err := st.ImportImage(ctx, "owner-1", StickerImportRequest{
		RawBytes:  img2,
		Filename:  "05 · 优雅无语.png",
		Pack:      "claude",
		Tags:      []string{"speechless", "优雅无语", "tea"},
		ShortDesc: "优雅地喝茶无语看着你",
		AutoTag:   &autoFalse,
	})
	if err != nil {
		t.Fatalf("import 2 failed: %v", err)
	}

	// Search by tag and CJK description.
	hits, err := st.Search(ctx, "owner-1", StickerSearchQuery{Query: "无语", Limit: 5})
	if err != nil || len(hits) != 1 || hits[0].ID != res2.Sticker.ID {
		t.Fatalf("expected claude sticker for 无语, got %+v err=%v", hits, err)
	}
	hits2, err := st.Search(ctx, "owner-1", StickerSearchQuery{Tags: []string{"shocked"}, Limit: 5})
	if err != nil || len(hits2) != 1 || hits2[0].ID != res1.Sticker.ID {
		t.Fatalf("expected gemini sticker for shocked, got %+v err=%v", hits2, err)
	}

	// ReadImage returns stored PNG bytes confined inside stickers dir.
	rawPNG, gotSt, err := st.ReadImage(ctx, "owner-1", res1.Sticker.ID)
	if err != nil || len(rawPNG) == 0 || gotSt.ID != res1.Sticker.ID {
		t.Fatalf("ReadImage failed: len=%d err=%v", len(rawPNG), err)
	}

	// Quota checks: daily limit + cooldown.
	ok, reason, err := st.CheckGenQuota(ctx, "owner-1", true)
	if err != nil || !ok {
		t.Fatalf("expected quota ok, got ok=%v reason=%q err=%v", ok, reason, err)
	}
	if err := st.RecordGenEvent(ctx, StickerGenEvent{OwnerID: "owner-1", Prompt: "cat", Status: "succeeded"}); err != nil {
		t.Fatal(err)
	}
	// Immediately within 10m cooldown -> blocked for autonomous, allowed for manual.
	if ok, _, _ := st.CheckGenQuota(ctx, "owner-1", true); ok {
		t.Fatalf("expected autonomous cooldown block")
	}
	if ok, reason, _ := st.CheckGenQuota(ctx, "owner-1", false); !ok {
		t.Fatalf("expected manual generation allowed during cooldown, got %q", reason)
	}
	// Advance 15m and record second gen -> hits daily limit 2/2.
	st.SetClock(func() time.Time { return baseTime.Add(15 * time.Minute) })
	if err := st.RecordGenEvent(ctx, StickerGenEvent{OwnerID: "owner-1", Prompt: "dog", Status: "succeeded"}); err != nil {
		t.Fatal(err)
	}
	if ok, _, _ := st.CheckGenQuota(ctx, "owner-1", false); ok {
		t.Fatalf("expected daily limit block at 2/2")
	}

	// DeletePack removes claude pack and file.
	deleted, err := st.DeletePack(ctx, "owner-1", "claude")
	if err != nil || deleted != 1 {
		t.Fatalf("DeletePack got %d err=%v", deleted, err)
	}
	if _, err := st.Get(ctx, "owner-1", res2.Sticker.ID); !errors.Is(err, ErrStickerNotFound) {
		t.Fatalf("expected ErrStickerNotFound after DeletePack, got %v", err)
	}
}

func TestStickerStoreImportZIPSecurityAndReferenceSkip(t *testing.T) {
	ctx := context.Background()
	st := NewStickerStore(nil, filepath.Join(t.TempDir(), "stickers"))
	autoFalse := false
	zipData := makeTestZIP(t, map[string][]byte{
		"01 · 暗中观察（无字）.png":      makeTestPNG(t, 300, 300, color.NRGBA{10, 20, 30, 255}),
		"02 · 拿来吧你！.png":         makeTestPNG(t, 300, 300, color.NRGBA{40, 50, 60, 255}),
		"人物参考.png":               makeTestPNG(t, 300, 300, color.NRGBA{70, 80, 90, 255}),
		"__MACOSX/._01.png":      makeTestPNG(t, 100, 100, color.NRGBA{1, 1, 1, 255}),
		"../evil_traversal.png":  makeTestPNG(t, 100, 100, color.NRGBA{2, 2, 2, 255}),
		"README.txt":             []byte("pack info"),
	})

	rep, err := st.ImportZIP(ctx, "owner-1", zipData, StickerZIPImportOptions{
		Pack:          "Gemini Pack.zip",
		AutoTag:       &autoFalse,
		SkipReference: true,
	})
	if err != nil {
		t.Fatalf("ImportZIP failed: %v", err)
	}
	if rep.Pack != "gemini-pack" {
		t.Fatalf("pack = %q, want gemini-pack", rep.Pack)
	}
	if rep.Imported != 2 {
		t.Fatalf("imported = %d, want 2 (report=%+v)", rep.Imported, rep)
	}
	if len(rep.Skipped) < 3 {
		t.Fatalf("expected reference, traversal, and README skipped, got %v", rep.Skipped)
	}
}
