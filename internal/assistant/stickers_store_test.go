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

func TestStickerSearchBilingualTradSimpPackAndFallback(t *testing.T) {
	ctx := context.Background()
	st := NewStickerStore(nil, filepath.Join(t.TempDir(), "stickers"))
	autoFalse := false

	mustImport := func(seed byte, pack string, tags []string, desc string) Sticker {
		t.Helper()
		res, err := st.ImportImage(ctx, "owner-1", StickerImportRequest{
			RawBytes:  makeTestPNG(t, 256, 256, color.NRGBA{seed, seed + 20, seed + 40, 255}),
			Filename:  pack + ".png",
			Pack:      pack,
			Tags:      tags,
			ShortDesc: desc,
			AutoTag:   &autoFalse,
		})
		if err != nil {
			t.Fatalf("import %s: %v", pack, err)
		}
		return res.Sticker
	}

	sGeminiTest := mustImport(10, "bluefatfish-gemini", []string{"猫娘", "测试全绿通过"}, "高举对勾欢呼测试全绿通过")
	sGeminiShock := mustImport(30, "bluefatfish-gemini", []string{"猫娘", "震惊"}, "猫娘大脑过载震惊")
	sClaudeTea := mustImport(50, "aicubby-claude", []string{"喝茶", "无语"}, "优雅喝茶看戏无语")
	sQwenLove := mustImport(70, "aicubby-qwen", []string{"贴贴", "开心"}, "抱住贴贴比心")
	sQwenAngry := mustImport(90, "aicubby-qwen", []string{"气死我了", "哼"}, "气鼓鼓炸毛")

	// Traditional Chinese queries match Simplified tags/descriptions.
	tradCases := []struct {
		name   string
		query  StickerSearchQuery
		wantID string
	}{
		{"trad_wuyu", StickerSearchQuery{Query: "無語"}, sClaudeTea.ID},
		{"trad_catgirl", StickerSearchQuery{Query: "貓娘"}, ""}, // matches either gemini sticker
		{"trad_tietie", StickerSearchQuery{Query: "貼貼"}, sQwenLove.ID},
		{"trad_test", StickerSearchQuery{Query: "測試"}, sGeminiTest.ID},
		{"trad_shock", StickerSearchQuery{Query: "震驚"}, sGeminiShock.ID},
	}
	for _, tc := range tradCases {
		t.Run(tc.name, func(t *testing.T) {
			hits, err := st.Search(ctx, "owner-1", tc.query)
			if err != nil || len(hits) == 0 {
				t.Fatalf("expected hits for %+v, got %v err=%v", tc.query, hits, err)
			}
			if tc.wantID != "" && hits[0].ID != tc.wantID {
				t.Fatalf("top hit = %s (%v), want %s", hits[0].ID, hits[0].Tags, tc.wantID)
			}
		})
	}

	// English mood tags/queries match Simplified Chinese stickers via synonyms.
	enCases := []struct {
		name   string
		query  StickerSearchQuery
		wantID string
	}{
		{"en_cat", StickerSearchQuery{Query: "cat"}, ""},
		{"en_speechless", StickerSearchQuery{Tags: []string{"speechless"}}, sClaudeTea.ID},
		{"en_happy", StickerSearchQuery{Query: "happy"}, sQwenLove.ID},
		{"en_love", StickerSearchQuery{Tags: []string{"love"}}, sQwenLove.ID},
		{"en_angry", StickerSearchQuery{Query: "angry"}, sQwenAngry.ID},
	}
	for _, tc := range enCases {
		t.Run(tc.name, func(t *testing.T) {
			hits, err := st.Search(ctx, "owner-1", tc.query)
			if err != nil || len(hits) == 0 {
				t.Fatalf("expected synonym hits for %+v, got %v err=%v", tc.query, hits, err)
			}
			if tc.wantID != "" && hits[0].ID != tc.wantID {
				t.Fatalf("top hit = %s (%v), want %s", hits[0].ID, hits[0].Tags, tc.wantID)
			}
		})
	}

	// Partial pack filter ("gemini") matches "bluefatfish-gemini"; wildcard/unknown pack falls back safely.
	resPartPack, err := st.SearchWithMeta(ctx, "owner-1", StickerSearchQuery{Query: "震驚", Pack: "gemini"})
	if err != nil || len(resPartPack.Matches) == 0 || resPartPack.Matches[0].ID != sGeminiShock.ID {
		t.Fatalf("partial pack match failed: %+v err=%v", resPartPack, err)
	}
	for _, packName := range []string{"all", "*", "default"} {
		resFallback, err := st.SearchWithMeta(ctx, "owner-1", StickerSearchQuery{Query: "無語", Pack: packName})
		if err != nil || len(resFallback.Matches) == 0 || resFallback.Matches[0].ID != sClaudeTea.ID {
			t.Fatalf("pack %q fallback failed: %+v err=%v", packName, resFallback, err)
		}
	}

	// Generic browse queries return diverse samples across packs instead of 0 hits.
	for _, q := range []StickerSearchQuery{
		{},
		{Query: "sticker", Limit: 6},
		{Query: "new", Limit: 6},
		{Query: "貼圖", Limit: 6},
	} {
		res, err := st.SearchWithMeta(ctx, "owner-1", q)
		if err != nil {
			t.Fatalf("browse %+v err=%v", q, err)
		}
		if !res.BrowseMode || res.LibraryTotal != 5 || len(res.Matches) != 5 {
			t.Fatalf("browse %+v got browse=%v total=%d matches=%d", q, res.BrowseMode, res.LibraryTotal, len(res.Matches))
		}
		if len(res.PackCounts) != 3 {
			t.Fatalf("expected 3 packs in PackCounts, got %+v", res.PackCounts)
		}
	}

	// Unmatched nonsense query returns empty Matches on Search/SearchWithMeta, while SearchWithMeta populates Samples & Packs.
	plainHits, err := st.Search(ctx, "owner-1", StickerSearchQuery{Query: "xyznonexistent"})
	if err != nil || len(plainHits) != 0 {
		t.Fatalf("expected 0 Search hits for nonsense query, got %+v err=%v", plainHits, err)
	}
	missRes, err := st.SearchWithMeta(ctx, "owner-1", StickerSearchQuery{Query: "xyznonexistent", Limit: 4})
	if err != nil {
		t.Fatal(err)
	}
	if len(missRes.Matches) != 0 || missRes.LibraryTotal != 5 || len(missRes.Samples) != 4 || len(missRes.Packs) != 3 {
		t.Fatalf("unexpected miss SearchWithMeta result: %+v", missRes)
	}
	samplePacks := map[string]bool{}
	for _, s := range missRes.Samples {
		samplePacks[s.Pack] = true
	}
	if len(samplePacks) < 3 {
		t.Fatalf("expected diverse samples across all 3 packs, got %+v", samplePacks)
	}

	// Cockpit List substring search also supports Traditional Chinese against Simplified metadata.
	listItems, _, listTotal, err := st.List(ctx, "owner-1", StickerListFilter{Query: "貓娘"})
	if err != nil || listTotal != 2 || len(listItems) != 2 {
		t.Fatalf("expected 2 List hits for 貓娘, got total=%d items=%d err=%v", listTotal, len(listItems), err)
	}
}
