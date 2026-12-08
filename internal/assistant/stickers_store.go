package assistant

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
)

const (
	StickerSourceImported  = "imported"
	StickerSourceGenerated = "generated"
	StickerSourceTelegram  = "telegram"

	MaxStickerZIPBytes             = 60 << 20  // 60 MiB
	MaxStickerZIPEntries           = 100       // max images per ZIP
	MaxStickerZIPEntryUncompressed = 15 << 20  // 15 MiB per entry
	MaxStickerZIPTotalUncompressed = 150 << 20 // 150 MiB total uncompressed
	MaxStickerDescRunes            = 200
	DefaultStickerSearchLimit      = 8
	MaxStickerSearchLimit          = 12
)

var (
	ErrStickerInvalid   = errors.New("assistant: invalid sticker request")
	ErrStickerNotFound  = errors.New("assistant: sticker not found")
	safeStickerIDRe     = regexp.MustCompile(`^stk_[0-9a-f]{16}$`)
	safeStickerFileRe   = regexp.MustCompile(`^stk_[0-9a-f]{16}\.png$`)
)

// StickerSettings holds per-owner Cockpit-managed runtime settings for the sticker library.
type StickerSettings struct {
	OwnerID                string    `json:"owner_id"`
	Enabled                bool      `json:"enabled"`
	SelfGenEnabled         bool      `json:"self_gen_enabled"`
	AutoTagVision          bool      `json:"auto_tag_vision"`
	TargetSize             int       `json:"target_size"`
	SelfGenDailyLimit      int       `json:"self_gen_daily_limit"`
	SelfGenCooldownMinutes int       `json:"self_gen_cooldown_minutes"`
	UpdatedAt              time.Time `json:"updated_at,omitempty"`
}

// DefaultStickerSettings returns fail-closed opt-in defaults for a deployment owner.
func DefaultStickerSettings(ownerID string) StickerSettings {
	return StickerSettings{
		OwnerID:                strings.TrimSpace(ownerID),
		Enabled:                false,
		SelfGenEnabled:         false,
		AutoTagVision:          true,
		TargetSize:             DefaultStickerTargetSize,
		SelfGenDailyLimit:      5,
		SelfGenCooldownMinutes: 15,
	}
}

// Sticker represents one normalized fixed-size sticker stored in the owner's library.
type Sticker struct {
	ID         string     `json:"id"`
	OwnerID    string     `json:"owner_id"`
	Pack       string     `json:"pack"`
	Source     string     `json:"source"`
	Tags       []string   `json:"tags"`
	ShortDesc  string     `json:"short_desc"`
	SHA256     string     `json:"sha256"`
	Filename   string     `json:"filename"`
	Width      int        `json:"width"`
	Height     int        `json:"height"`
	SizeBytes  int        `json:"size_bytes"`
	Enabled    bool       `json:"enabled"`
	UseCount   int        `json:"use_count"`
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
}

// StickerGenEvent tracks one sticker generation attempt for daily-cap and cooldown checks.
type StickerGenEvent struct {
	ID        string    `json:"id"`
	OwnerID   string    `json:"owner_id"`
	TaskID    string    `json:"task_id,omitempty"`
	StickerID string    `json:"sticker_id,omitempty"`
	Prompt    string    `json:"prompt"`
	Status    string    `json:"status"` // queued | succeeded | failed
	CreatedAt time.Time `json:"created_at"`
}

// StickerAutoTagger optionally inspects a normalized sticker PNG to propose tags & short_desc.
type StickerAutoTagger interface {
	AutoTagSticker(ctx context.Context, pngBytes []byte, hint string) (tags []string, shortDesc string, err error)
}

// StickerImportRequest specifies a single sticker import operation.
type StickerImportRequest struct {
	RawBytes  []byte
	Filename  string
	Pack      string
	Source    string // imported | generated | telegram
	Tags      []string
	ShortDesc string
	AutoTag   *bool
}

// StickerImportResult reports the saved or deduplicated sticker record.
type StickerImportResult struct {
	Sticker       Sticker `json:"sticker"`
	Duplicate     bool    `json:"duplicate"`
	Quantized     bool    `json:"quantized,omitempty"`
	VisionError   string  `json:"vision_error,omitempty"`
	VisionApplied bool    `json:"vision_applied,omitempty"`
}

// StickerZIPImportOptions configures a batch ZIP pack import.
type StickerZIPImportOptions struct {
	Pack          string
	ZipFilename   string
	AutoTag       *bool
	SkipReference bool
}

// StickerZIPImportReport summarizes a batch ZIP pack import.
type StickerZIPImportReport struct {
	Pack       string    `json:"pack"`
	Imported   int       `json:"imported"`
	Duplicates int       `json:"duplicates"`
	Skipped    []string  `json:"skipped,omitempty"`
	Failed     []string  `json:"failed,omitempty"`
	VisionErrs int       `json:"vision_errors,omitempty"`
	Stickers   []Sticker `json:"stickers"`
}

// StickerListFilter narrows GET /v1/stickers results.
type StickerListFilter struct {
	Query   string
	Pack    string
	Tag     string
	Source  string
	Enabled *bool
	Limit   int
	Offset  int
}

// StickerSearchQuery is used by Lane 1 sticker_search tool calls.
type StickerSearchQuery struct {
	Query string   `json:"query,omitempty"`
	Tags  []string `json:"tags,omitempty"`
	Pack  string   `json:"pack,omitempty"`
	Limit int      `json:"limit,omitempty"`
}

// StickerUpdateRequest updates editable sticker metadata.
type StickerUpdateRequest struct {
	Pack      *string   `json:"pack,omitempty"`
	Tags      *[]string `json:"tags,omitempty"`
	ShortDesc *string   `json:"short_desc,omitempty"`
	Enabled   *bool     `json:"enabled,omitempty"`
}

// StickerStore manages sticker metadata (Postgres/SQLite or in-memory) and root-confined PNG files.
type StickerStore struct {
	db        *sql.DB
	dir       string
	autoTag   StickerAutoTagger
	nowFn     func() time.Time
	mu        sync.RWMutex
	memCfg    map[string]StickerSettings
	memItems  map[string]Sticker
	memEvents []StickerGenEvent
}

// NewStickerStore constructs a StickerStore backed by db (or in-memory if nil) and file directory dir.
func NewStickerStore(db *sql.DB, dir string) *StickerStore {
	return &StickerStore{
		db:       db,
		dir:      strings.TrimSpace(dir),
		nowFn:    func() time.Time { return time.Now().UTC() },
		memCfg:   make(map[string]StickerSettings),
		memItems: make(map[string]Sticker),
	}
}

// SetAutoTagger attaches an optional Vision-based auto-tagger for imports missing tags/short_desc.
func (s *StickerStore) SetAutoTagger(tagger StickerAutoTagger) {
	s.mu.Lock()
	s.autoTag = tagger
	s.mu.Unlock()
}

// SetClock overrides the store clock for deterministic testing.
func (s *StickerStore) SetClock(fn func() time.Time) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	s.nowFn = fn
	s.mu.Unlock()
}

// Dir returns the root directory where normalized PNG sticker files are persisted.
func (s *StickerStore) Dir() string {
	return s.dir
}

func (s *StickerStore) now() time.Time {
	s.mu.RLock()
	fn := s.nowFn
	s.mu.RUnlock()
	if fn == nil {
		return time.Now().UTC()
	}
	return fn().UTC()
}

func (s *StickerStore) getAutoTagger() StickerAutoTagger {
	s.mu.RLock()
	t := s.autoTag
	s.mu.RUnlock()
	return t
}

func newStickerID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "stk_" + hex.EncodeToString(b[:]), nil
}

func newStickerGenEventID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "sge_" + hex.EncodeToString(b[:]), nil
}

// GetSettings returns the owner's sticker settings or opt-in defaults when unconfigured.
func (s *StickerStore) GetSettings(ctx context.Context, ownerID string) (StickerSettings, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return StickerSettings{}, fmt.Errorf("%w: owner_id is required", ErrStickerInvalid)
	}
	if s.db == nil {
		s.mu.RLock()
		cfg, ok := s.memCfg[owner]
		s.mu.RUnlock()
		if !ok {
			return DefaultStickerSettings(owner), nil
		}
		return cfg, nil
	}
	var cfg StickerSettings
	err := s.db.QueryRowContext(ctx, `
		SELECT owner_id, enabled, self_gen_enabled, auto_tag_vision, target_size,
		       self_gen_daily_limit, self_gen_cooldown_minutes, updated_at
		FROM sticker_settings
		WHERE owner_id = $1`,
		owner,
	).Scan(
		&cfg.OwnerID, &cfg.Enabled, &cfg.SelfGenEnabled, &cfg.AutoTagVision, &cfg.TargetSize,
		&cfg.SelfGenDailyLimit, &cfg.SelfGenCooldownMinutes, &cfg.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return DefaultStickerSettings(owner), nil
	}
	if err != nil {
		return StickerSettings{}, err
	}
	return cfg, nil
}

// SaveSettings validates and persists per-owner sticker settings.
func (s *StickerStore) SaveSettings(ctx context.Context, cfg StickerSettings) (StickerSettings, error) {
	cfg.OwnerID = strings.TrimSpace(cfg.OwnerID)
	if cfg.OwnerID == "" {
		return StickerSettings{}, fmt.Errorf("%w: owner_id is required", ErrStickerInvalid)
	}
	if cfg.TargetSize == 0 {
		cfg.TargetSize = DefaultStickerTargetSize
	}
	if !ValidateStickerTargetSize(cfg.TargetSize) {
		return StickerSettings{}, fmt.Errorf("%w: target_size must be 256, 384, or 512", ErrStickerInvalid)
	}
	if cfg.SelfGenDailyLimit < 0 || cfg.SelfGenDailyLimit > 50 {
		return StickerSettings{}, fmt.Errorf("%w: self_gen_daily_limit must be between 0 and 50", ErrStickerInvalid)
	}
	if cfg.SelfGenCooldownMinutes < 0 || cfg.SelfGenCooldownMinutes > 1440 {
		return StickerSettings{}, fmt.Errorf("%w: self_gen_cooldown_minutes must be between 0 and 1440", ErrStickerInvalid)
	}
	cfg.UpdatedAt = s.now()
	if s.db == nil {
		s.mu.Lock()
		s.memCfg[cfg.OwnerID] = cfg
		s.mu.Unlock()
		return cfg, nil
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO sticker_settings (
			owner_id, enabled, self_gen_enabled, auto_tag_vision, target_size,
			self_gen_daily_limit, self_gen_cooldown_minutes, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (owner_id) DO UPDATE SET
			enabled = excluded.enabled,
			self_gen_enabled = excluded.self_gen_enabled,
			auto_tag_vision = excluded.auto_tag_vision,
			target_size = excluded.target_size,
			self_gen_daily_limit = excluded.self_gen_daily_limit,
			self_gen_cooldown_minutes = excluded.self_gen_cooldown_minutes,
			updated_at = excluded.updated_at`,
		cfg.OwnerID, cfg.Enabled, cfg.SelfGenEnabled, cfg.AutoTagVision, cfg.TargetSize,
		cfg.SelfGenDailyLimit, cfg.SelfGenCooldownMinutes, cfg.UpdatedAt,
	)
	if err != nil {
		return StickerSettings{}, err
	}
	return cfg, nil
}

func (s *StickerStore) writeStickerFile(filename string, data []byte) error {
	if s.dir == "" {
		return errors.New("sticker directory is not configured")
	}
	if !safeStickerFileRe.MatchString(filename) {
		return fmt.Errorf("%w: unsafe sticker filename", ErrStickerInvalid)
	}
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return fmt.Errorf("create sticker dir: %w", err)
	}
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return fmt.Errorf("open sticker root: %w", err)
	}
	defer root.Close()
	f, err := root.OpenFile(filename, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("create sticker file: %w", err)
	}
	_, werr := f.Write(data)
	cerr := f.Close()
	if werr != nil {
		_ = root.Remove(filename)
		return fmt.Errorf("write sticker file: %w", werr)
	}
	if cerr != nil {
		_ = root.Remove(filename)
		return fmt.Errorf("close sticker file: %w", cerr)
	}
	return nil
}

func (s *StickerStore) removeStickerFile(filename string) {
	if s.dir == "" || !safeStickerFileRe.MatchString(filename) {
		return
	}
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return
	}
	defer root.Close()
	_ = root.Remove(filename)
}

// ReadImage loads a sticker's normalized PNG bytes safely via os.OpenRoot.
func (s *StickerStore) ReadImage(ctx context.Context, ownerID, id string) ([]byte, Sticker, error) {
	st, err := s.Get(ctx, ownerID, id)
	if err != nil {
		return nil, Sticker{}, err
	}
	if s.dir == "" || !safeStickerFileRe.MatchString(st.Filename) {
		return nil, Sticker{}, ErrStickerNotFound
	}
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return nil, Sticker{}, err
	}
	defer root.Close()
	f, err := root.Open(st.Filename)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, Sticker{}, ErrStickerNotFound
		}
		return nil, Sticker{}, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, MaxStickerOutputBytes+1))
	if err != nil {
		return nil, Sticker{}, err
	}
	if len(data) == 0 || len(data) > MaxStickerOutputBytes {
		return nil, Sticker{}, ErrStickerOutputTooBig
	}
	return data, st, nil
}

// StickerFilePath resolves the confined absolute path for an existing sticker record.
func (s *StickerStore) StickerFilePath(st Sticker) (string, error) {
	if s.dir == "" || !safeStickerFileRe.MatchString(st.Filename) {
		return "", fmt.Errorf("%w: invalid sticker file path", ErrStickerInvalid)
	}
	return filepath.Join(s.dir, st.Filename), nil
}

// ImportImage normalizes one image, deduplicates by (owner_id, sha256), optionally runs Vision auto-tagging,
// writes the confined PNG file, and persists metadata.
func (s *StickerStore) ImportImage(ctx context.Context, ownerID string, req StickerImportRequest) (StickerImportResult, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return StickerImportResult{}, fmt.Errorf("%w: owner_id is required", ErrStickerInvalid)
	}
	src := strings.ToLower(strings.TrimSpace(req.Source))
	if src == "" {
		src = StickerSourceImported
	}
	if src != StickerSourceImported && src != StickerSourceGenerated && src != StickerSourceTelegram {
		return StickerImportResult{}, fmt.Errorf("%w: invalid source %q", ErrStickerInvalid, src)
	}
	settings, err := s.GetSettings(ctx, owner)
	if err != nil {
		return StickerImportResult{}, err
	}

	pngBytes, meta, err := NormalizeStickerImage(req.RawBytes, settings.TargetSize)
	if err != nil {
		return StickerImportResult{}, err
	}

	if existing, found, err := s.findBySHA256(ctx, owner, meta.SHA256); err != nil {
		return StickerImportResult{}, err
	} else if found {
		return StickerImportResult{
			Sticker:   existing,
			Duplicate: true,
			Quantized: meta.Quantized,
		}, nil
	}

	hintDesc, hintTags, _ := ParseStickerFilenameHint(req.Filename)
	shortDesc := strings.TrimSpace(req.ShortDesc)
	if shortDesc == "" {
		shortDesc = hintDesc
	}
	tags := NormalizeStickerTags(req.Tags)
	if len(tags) == 0 {
		tags = hintTags
	}

	autoTag := settings.AutoTagVision
	if req.AutoTag != nil {
		autoTag = *req.AutoTag
	}
	var visionErrStr string
	visionApplied := false
	needVision := autoTag && s.getAutoTagger() != nil && (len(req.Tags) == 0 || strings.TrimSpace(req.ShortDesc) == "")
	if needVision {
		vTags, vDesc, vErr := s.getAutoTagger().AutoTagSticker(ctx, pngBytes, shortDesc)
		if vErr != nil {
			visionErrStr = truncateRunes(strings.TrimSpace(vErr.Error()), 160)
		} else {
			if len(req.Tags) == 0 && len(vTags) > 0 {
				tags = NormalizeStickerTags(append(vTags, tags...))
				visionApplied = true
			}
			if strings.TrimSpace(req.ShortDesc) == "" && strings.TrimSpace(vDesc) != "" {
				shortDesc = strings.TrimSpace(vDesc)
				visionApplied = true
			}
		}
	}

	shortDesc = sanitizeStickerDesc(shortDesc)
	pack := SanitizeStickerPack(req.Pack)
	id, err := newStickerID()
	if err != nil {
		return StickerImportResult{}, err
	}
	filename := id + ".png"
	if err := s.writeStickerFile(filename, pngBytes); err != nil {
		return StickerImportResult{}, err
	}

	now := s.now()
	st := Sticker{
		ID:        id,
		OwnerID:   owner,
		Pack:      pack,
		Source:    src,
		Tags:      tags,
		ShortDesc: shortDesc,
		SHA256:    meta.SHA256,
		Filename:  filename,
		Width:     meta.Width,
		Height:    meta.Height,
		SizeBytes: meta.SizeBytes,
		Enabled:   true,
		UseCount:  0,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := s.insertSticker(ctx, st); err != nil {
		s.removeStickerFile(filename)
		// Handle concurrent duplicate race gracefully.
		if existing, found, ferr := s.findBySHA256(ctx, owner, meta.SHA256); ferr == nil && found {
			return StickerImportResult{
				Sticker:   existing,
				Duplicate: true,
				Quantized: meta.Quantized,
			}, nil
		}
		return StickerImportResult{}, err
	}
	return StickerImportResult{
		Sticker:       st,
		Duplicate:     false,
		Quantized:     meta.Quantized,
		VisionError:   visionErrStr,
		VisionApplied: visionApplied,
	}, nil
}

// ImportZIP extracts and imports static image entries from a ZIP archive with strict zip-slip,
// decompression-bomb, and memory bounds: decode/resize runs sequentially (1 worker), while optional
// Vision auto-tagging runs with at most 2 concurrent HTTP calls against the normalized <=512 KiB PNGs.
func (s *StickerStore) ImportZIP(ctx context.Context, ownerID string, zipBytes []byte, opts StickerZIPImportOptions) (StickerZIPImportReport, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return StickerZIPImportReport{}, fmt.Errorf("%w: owner_id is required", ErrStickerInvalid)
	}
	if len(zipBytes) == 0 {
		return StickerZIPImportReport{}, fmt.Errorf("%w: empty zip archive", ErrStickerInvalid)
	}
	if len(zipBytes) > MaxStickerZIPBytes {
		return StickerZIPImportReport{}, fmt.Errorf("%w: zip archive exceeds %d bytes", ErrStickerImageTooLarge, MaxStickerZIPBytes)
	}
	zr, err := zip.NewReader(bytes.NewReader(zipBytes), int64(len(zipBytes)))
	if err != nil {
		return StickerZIPImportReport{}, fmt.Errorf("%w: invalid zip archive: %v", ErrStickerImageInvalid, err)
	}

	pack := strings.TrimSpace(opts.Pack)
	if pack == "" {
		pack = opts.ZipFilename
	}
	pack = SanitizeStickerPack(pack)
	settings, err := s.GetSettings(ctx, owner)
	if err != nil {
		return StickerZIPImportReport{}, err
	}
	autoTag := settings.AutoTagVision
	if opts.AutoTag != nil {
		autoTag = *opts.AutoTag
	}

	report := StickerZIPImportReport{
		Pack:     pack,
		Stickers: make([]Sticker, 0),
	}

	type preparedEntry struct {
		name     string
		pngBytes []byte
		meta     StickerImageMeta
		hintDesc string
		hintTags []string
	}
	var prepared []preparedEntry
	var totalUncompressed int64
	seenSHA := make(map[string]bool)

	// Pass 1 (sequential): validate paths/sizes, decode & resize one image at a time to cap RAM.
	for _, f := range zr.File {
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
		if f.FileInfo().IsDir() {
			continue
		}
		// Reject symlinks and traversal paths.
		if f.Mode()&os.ModeSymlink != 0 {
			report.Skipped = append(report.Skipped, f.Name+" (symlink)")
			continue
		}
		cleanedName := filepath.ToSlash(f.Name)
		if strings.HasPrefix(cleanedName, "/") || strings.Contains(cleanedName, "..") {
			report.Skipped = append(report.Skipped, f.Name+" (unsafe path)")
			continue
		}
		if strings.HasPrefix(cleanedName, "__MACOSX/") || strings.Contains(cleanedName, "/__MACOSX/") {
			continue
		}
		base := filepath.Base(cleanedName)
		if strings.HasPrefix(base, ".") {
			continue
		}
		ext := strings.ToLower(filepath.Ext(base))
		if ext != ".png" && ext != ".jpg" && ext != ".jpeg" && ext != ".webp" && ext != ".gif" {
			report.Skipped = append(report.Skipped, base+" (non-image)")
			continue
		}

		hintDesc, hintTags, isRef := ParseStickerFilenameHint(base)
		if opts.SkipReference && isRef {
			report.Skipped = append(report.Skipped, base+" (reference sheet)")
			continue
		}
		if len(prepared) >= MaxStickerZIPEntries {
			report.Skipped = append(report.Skipped, base+" (max entries reached)")
			continue
		}
		if f.UncompressedSize64 > uint64(MaxStickerZIPEntryUncompressed) {
			report.Failed = append(report.Failed, base+": exceeds per-entry uncompressed limit")
			continue
		}

		rc, oerr := f.Open()
		if oerr != nil {
			report.Failed = append(report.Failed, base+": open failed")
			continue
		}
		raw, rerr := io.ReadAll(io.LimitReader(rc, MaxStickerZIPEntryUncompressed+1))
		_ = rc.Close()
		if rerr != nil {
			report.Failed = append(report.Failed, base+": read failed")
			continue
		}
		if int64(len(raw)) > MaxStickerZIPEntryUncompressed {
			report.Failed = append(report.Failed, base+": exceeds per-entry uncompressed limit")
			continue
		}
		totalUncompressed += int64(len(raw))
		if totalUncompressed > MaxStickerZIPTotalUncompressed {
			report.Failed = append(report.Failed, base+": archive total uncompressed limit exceeded")
			break
		}

		pngBytes, meta, nerr := NormalizeStickerImage(raw, settings.TargetSize)
		if nerr != nil {
			report.Failed = append(report.Failed, fmt.Sprintf("%s: %v", base, nerr))
			continue
		}
		if seenSHA[meta.SHA256] {
			report.Duplicates++
			continue
		}
		if existing, found, derr := s.findBySHA256(ctx, owner, meta.SHA256); derr == nil && found {
			seenSHA[meta.SHA256] = true
			report.Duplicates++
			report.Stickers = append(report.Stickers, existing)
			continue
		}
		seenSHA[meta.SHA256] = true
		prepared = append(prepared, preparedEntry{
			name:     base,
			pngBytes: pngBytes,
			meta:     meta,
			hintDesc: hintDesc,
			hintTags: hintTags,
		})
	}

	// Pass 2 (optional Vision auto-tagging, bounded concurrency = 2 over already-resized <=512 KiB PNGs).
	tagger := s.getAutoTagger()
	type tagResult struct {
		tags []string
		desc string
		err  error
	}
	tagResults := make([]tagResult, len(prepared))
	if autoTag && tagger != nil && len(prepared) > 0 {
		sem := make(chan struct{}, 2)
		var wg sync.WaitGroup
		for i := range prepared {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-ctx.Done():
					tagResults[idx].err = ctx.Err()
					return
				}
				tCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
				defer cancel()
				vt, vd, verr := tagger.AutoTagSticker(tCtx, prepared[idx].pngBytes, prepared[idx].hintDesc)
				tagResults[idx] = tagResult{tags: vt, desc: vd, err: verr}
			}(i)
		}
		wg.Wait()
	}

	// Pass 3: persist normalized PNGs and metadata.
	for i, item := range prepared {
		tags := item.hintTags
		desc := item.hintDesc
		if autoTag && tagger != nil {
			tr := tagResults[i]
			if tr.err != nil {
				report.VisionErrs++
			} else {
				if len(tr.tags) > 0 {
					tags = NormalizeStickerTags(append(tr.tags, tags...))
				}
				if strings.TrimSpace(tr.desc) != "" {
					desc = strings.TrimSpace(tr.desc)
				}
			}
		}
		id, err := newStickerID()
		if err != nil {
			report.Failed = append(report.Failed, item.name+": id generation failed")
			continue
		}
		filename := id + ".png"
		if err := s.writeStickerFile(filename, item.pngBytes); err != nil {
			report.Failed = append(report.Failed, fmt.Sprintf("%s: %v", item.name, err))
			continue
		}
		now := s.now()
		st := Sticker{
			ID:        id,
			OwnerID:   owner,
			Pack:      pack,
			Source:    StickerSourceImported,
			Tags:      NormalizeStickerTags(tags),
			ShortDesc: sanitizeStickerDesc(desc),
			SHA256:    item.meta.SHA256,
			Filename:  filename,
			Width:     item.meta.Width,
			Height:    item.meta.Height,
			SizeBytes: item.meta.SizeBytes,
			Enabled:   true,
			UseCount:  0,
			CreatedAt: now,
			UpdatedAt: now,
		}
		if err := s.insertSticker(ctx, st); err != nil {
			s.removeStickerFile(filename)
			report.Failed = append(report.Failed, fmt.Sprintf("%s: save failed: %v", item.name, err))
			continue
		}
		report.Imported++
		report.Stickers = append(report.Stickers, st)
	}

	return report, nil
}

func sanitizeStickerDesc(s string) string {
	cleaned := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != ' ' {
			return ' '
		}
		return r
	}, strings.TrimSpace(s))
	cleaned = strings.Join(strings.Fields(cleaned), " ")
	return truncateRunes(cleaned, MaxStickerDescRunes)
}

func (s *StickerStore) insertSticker(ctx context.Context, st Sticker) error {
	tagsJSON, err := json.Marshal(nonNilStrings(st.Tags))
	if err != nil {
		return err
	}
	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, ex := range s.memItems {
			if ex.OwnerID == st.OwnerID && ex.SHA256 == st.SHA256 {
				return errors.New("duplicate sticker sha256")
			}
		}
		st.Tags = nonNilStrings(st.Tags)
		s.memItems[st.ID] = st
		return nil
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO stickers (
			id, owner_id, pack, source, tags, short_desc, sha256, filename,
			width, height, size_bytes, enabled, use_count, last_used_at, created_at, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`,
		st.ID, st.OwnerID, st.Pack, st.Source, string(tagsJSON), st.ShortDesc, st.SHA256, st.Filename,
		st.Width, st.Height, st.SizeBytes, st.Enabled, st.UseCount, st.LastUsedAt, st.CreatedAt, st.UpdatedAt,
	)
	return err
}

func (s *StickerStore) findBySHA256(ctx context.Context, ownerID, sha string) (Sticker, bool, error) {
	if s.db == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		for _, item := range s.memItems {
			if item.OwnerID == ownerID && item.SHA256 == sha {
				return cloneSticker(item), true, nil
			}
		}
		return Sticker{}, false, nil
	}
	row := s.db.QueryRowContext(ctx, `
		SELECT id, owner_id, pack, source, tags, short_desc, sha256, filename,
		       width, height, size_bytes, enabled, use_count, last_used_at, created_at, updated_at
		FROM stickers
		WHERE owner_id = $1 AND sha256 = $2`,
		ownerID, sha,
	)
	st, err := scanSticker(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Sticker{}, false, nil
	}
	if err != nil {
		return Sticker{}, false, err
	}
	return st, true, nil
}

// Get retrieves a single sticker by owner_id and id.
func (s *StickerStore) Get(ctx context.Context, ownerID, id string) (Sticker, error) {
	owner := strings.TrimSpace(ownerID)
	sid := strings.TrimSpace(id)
	if owner == "" || !safeStickerIDRe.MatchString(sid) {
		return Sticker{}, ErrStickerNotFound
	}
	if s.db == nil {
		s.mu.RLock()
		st, ok := s.memItems[sid]
		s.mu.RUnlock()
		if !ok || st.OwnerID != owner {
			return Sticker{}, ErrStickerNotFound
		}
		return cloneSticker(st), nil
	}
	row := s.db.QueryRowContext(ctx, `
		SELECT id, owner_id, pack, source, tags, short_desc, sha256, filename,
		       width, height, size_bytes, enabled, use_count, last_used_at, created_at, updated_at
		FROM stickers
		WHERE owner_id = $1 AND id = $2`,
		owner, sid,
	)
	st, err := scanSticker(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Sticker{}, ErrStickerNotFound
	}
	return st, err
}

func (s *StickerStore) listAllForOwner(ctx context.Context, ownerID string) ([]Sticker, error) {
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return nil, fmt.Errorf("%w: owner_id is required", ErrStickerInvalid)
	}
	if s.db == nil {
		s.mu.RLock()
		out := make([]Sticker, 0, len(s.memItems))
		for _, item := range s.memItems {
			if item.OwnerID == owner {
				out = append(out, cloneSticker(item))
			}
		}
		s.mu.RUnlock()
		sort.Slice(out, func(i, j int) bool {
			if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
				return out[i].CreatedAt.After(out[j].CreatedAt)
			}
			return out[i].ID < out[j].ID
		})
		return out, nil
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, owner_id, pack, source, tags, short_desc, sha256, filename,
		       width, height, size_bytes, enabled, use_count, last_used_at, created_at, updated_at
		FROM stickers
		WHERE owner_id = $1
		ORDER BY created_at DESC, id ASC`,
		owner,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Sticker
	for rows.Next() {
		st, err := scanSticker(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

// List returns filtered stickers, all distinct pack names for the owner, and total matched count.
func (s *StickerStore) List(ctx context.Context, ownerID string, filter StickerListFilter) ([]Sticker, []string, int, error) {
	all, err := s.listAllForOwner(ctx, ownerID)
	if err != nil {
		return nil, nil, 0, err
	}
	packSet := make(map[string]bool)
	for _, st := range all {
		packSet[st.Pack] = true
	}
	packs := make([]string, 0, len(packSet))
	for p := range packSet {
		packs = append(packs, p)
	}
	sort.Strings(packs)

	wantPack := strings.ToLower(strings.TrimSpace(filter.Pack))
	wantTag := strings.ToLower(strings.TrimSpace(filter.Tag))
	wantSource := strings.ToLower(strings.TrimSpace(filter.Source))
	wantQuery := strings.ToLower(strings.TrimSpace(filter.Query))

	matched := make([]Sticker, 0, len(all))
	for _, st := range all {
		if wantPack != "" && strings.ToLower(st.Pack) != wantPack {
			continue
		}
		if wantSource != "" && strings.ToLower(st.Source) != wantSource {
			continue
		}
		if filter.Enabled != nil && st.Enabled != *filter.Enabled {
			continue
		}
		if wantTag != "" && !stickerHasTag(st.Tags, wantTag) {
			continue
		}
		if wantQuery != "" && !stickerMatchesSubstring(st, wantQuery) {
			continue
		}
		matched = append(matched, st)
	}

	total := len(matched)
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}
	if offset > total {
		offset = total
	}
	limit := filter.Limit
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	end := offset + limit
	if end > total {
		end = total
	}
	return matched[offset:end], packs, total, nil
}

// StickerSearchResult carries matched stickers alongside library inventory metadata
// so callers never mistake an unmatched query for an empty sticker library.
type StickerSearchResult struct {
	Matches      []Sticker
	Samples      []Sticker
	LibraryTotal int
	Packs        []string
	PackCounts   map[string]int
	BrowseMode   bool
}

// Search scores enabled stickers deterministically by tags, short_desc, and pack, with a mild
// least-recently-used tie-breaker so the assistant avoids repeating the exact same sticker.
func (s *StickerStore) Search(ctx context.Context, ownerID string, q StickerSearchQuery) ([]Sticker, error) {
	res, err := s.SearchWithMeta(ctx, ownerID, q)
	if err != nil {
		return nil, err
	}
	return res.Matches, nil
}

// SearchWithMeta searches enabled stickers with Traditional/Simplified folding, bilingual synonyms,
// partial/wildcard pack matching, generic browse fallback, and library pack metadata.
func (s *StickerStore) SearchWithMeta(ctx context.Context, ownerID string, q StickerSearchQuery) (StickerSearchResult, error) {
	all, err := s.listAllForOwner(ctx, ownerID)
	if err != nil {
		return StickerSearchResult{}, err
	}
	limit := q.Limit
	if limit <= 0 {
		limit = DefaultStickerSearchLimit
	}
	if limit > MaxStickerSearchLimit {
		limit = MaxStickerSearchLimit
	}

	enabled := make([]Sticker, 0, len(all))
	packCounts := make(map[string]int)
	for _, st := range all {
		if !st.Enabled {
			continue
		}
		enabled = append(enabled, st)
		packCounts[st.Pack]++
	}
	packs := make([]string, 0, len(packCounts))
	for p := range packCounts {
		packs = append(packs, p)
	}
	sort.Strings(packs)

	res := StickerSearchResult{
		LibraryTotal: len(enabled),
		Packs:        packs,
		PackCounts:   packCounts,
	}
	if len(enabled) == 0 {
		return res, nil
	}

	pool := enabled
	wantPack := foldStickerCJK(q.Pack)
	if !isWildcardStickerPack(wantPack) {
		filtered := make([]Sticker, 0, len(enabled))
		for _, st := range enabled {
			pLower := strings.ToLower(st.Pack)
			if pLower == wantPack || strings.Contains(pLower, wantPack) {
				filtered = append(filtered, st)
			}
		}
		if len(filtered) > 0 {
			pool = filtered
		}
	}

	queryTokens := tokenizeStickerQuery(q.Query)
	rawTags := NormalizeStickerTags(q.Tags)
	wantTags := make([]string, 0, len(rawTags))
	seenTags := make(map[string]bool, len(rawTags))
	for _, wt := range rawTags {
		folded := foldStickerCJK(wt)
		if folded == "" || seenTags[folded] {
			continue
		}
		seenTags[folded] = true
		wantTags = append(wantTags, folded)
	}

	if isGenericStickerBrowseQuery(queryTokens, wantTags) {
		res.BrowseMode = true
		res.Matches = selectDiverseStickers(pool, limit)
		return res, nil
	}

	type scoredSticker struct {
		sticker Sticker
		score   int
	}
	candidates := make([]scoredSticker, 0, len(pool))
	for _, st := range pool {
		score := scoreStickerMatch(st, queryTokens, wantTags)
		if score > 0 {
			candidates = append(candidates, scoredSticker{sticker: st, score: score})
		}
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].score != candidates[j].score {
			return candidates[i].score > candidates[j].score
		}
		// Prefer less recently used (nil LastUsedAt beats non-nil, older beats newer).
		li, lj := candidates[i].sticker.LastUsedAt, candidates[j].sticker.LastUsedAt
		if (li == nil) != (lj == nil) {
			return li == nil
		}
		if li != nil && lj != nil && !li.Equal(*lj) {
			return li.Before(*lj)
		}
		if candidates[i].sticker.UseCount != candidates[j].sticker.UseCount {
			return candidates[i].sticker.UseCount < candidates[j].sticker.UseCount
		}
		return candidates[i].sticker.ID < candidates[j].sticker.ID
	})

	if len(candidates) > limit {
		candidates = candidates[:limit]
	}
	matches := make([]Sticker, 0, len(candidates))
	for _, c := range candidates {
		matches = append(matches, c.sticker)
	}
	res.Matches = matches
	if len(matches) == 0 {
		res.Samples = selectDiverseStickers(pool, min(limit, 6))
	}
	return res, nil
}

func tokenizeStickerQuery(q string) []string {
	folded := foldStickerCJK(q)
	if folded == "" {
		return nil
	}
	parts := strings.FieldsFunc(folded, func(r rune) bool {
		return unicode.IsSpace(r) || r == ',' || r == '，' || r == ';' || r == '；' || r == '/' || r == '|' || r == '、'
	})
	seen := make(map[string]bool)
	var out []string
	add := func(tok string) {
		tok = strings.Trim(strings.TrimSpace(tok), "！!？?。.,-_—~～()（）[]【】\"'#")
		if tok == "" || seen[tok] {
			return
		}
		seen[tok] = true
		out = append(out, tok)
	}
	for _, p := range parts {
		add(p)
		// Also emit 2-rune CJK bigrams for longer CJK phrases so "貓貓震驚" matches "震惊".
		runes := []rune(p)
		if len(runes) >= 3 && hasCJK(runes) {
			for i := 0; i+2 <= len(runes); i++ {
				seg := runes[i : i+2]
				if hasCJK(seg) {
					add(string(seg))
				}
			}
		}
	}
	return out
}

func hasCJK(runes []rune) bool {
	for _, r := range runes {
		if unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana) {
			return true
		}
	}
	return false
}

func stickerFieldContains(foldedField, foldedTok string) bool {
	if foldedField == "" || foldedTok == "" {
		return false
	}
	if !hasCJK([]rune(foldedTok)) && len(foldedTok) <= 3 {
		// Avoid short ASCII tokens like "no" or "ok" matching substrings inside unrelated English words.
		start := 0
		for {
			idx := strings.Index(foldedField[start:], foldedTok)
			if idx < 0 {
				return false
			}
			pos := start + idx
			end := pos + len(foldedTok)
			leftOK := pos == 0 || !isASCIIAlphaNumRune(rune(foldedField[pos-1]))
			rightOK := end == len(foldedField) || !isASCIIAlphaNumRune(rune(foldedField[end]))
			if leftOK && rightOK {
				return true
			}
			start = pos + len(foldedTok)
		}
	}
	return strings.Contains(foldedField, foldedTok)
}

func scoreStickerMatch(st Sticker, queryTokens, wantTags []string) int {
	score := 0
	descLower := foldStickerCJK(st.ShortDesc)
	packLower := foldStickerCJK(st.Pack)
	foldedTags := make([]string, 0, len(st.Tags))
	for _, tag := range st.Tags {
		if f := foldStickerCJK(tag); f != "" {
			foldedTags = append(foldedTags, f)
		}
	}

	for _, wt := range wantTags {
		for _, tag := range foldedTags {
			if tag == wt {
				score += 5
			} else if stickerFieldContains(tag, wt) || stickerFieldContains(wt, tag) {
				score += 3
			}
		}
		if stickerFieldContains(descLower, wt) {
			score += 2
		}
	}
	for _, tok := range queryTokens {
		matchedTag := false
		for _, tag := range foldedTags {
			if tag == tok {
				score += 4
				matchedTag = true
				break
			}
			if stickerFieldContains(tag, tok) || (len([]rune(tag)) >= 2 && stickerFieldContains(tok, tag)) {
				score += 2
				matchedTag = true
			}
		}
		if stickerFieldContains(descLower, tok) {
			score += 2
		} else if !matchedTag && stickerFieldContains(packLower, tok) {
			score += 1
		}
	}

	combined := make([]string, 0, len(queryTokens)+len(wantTags))
	combined = append(combined, queryTokens...)
	combined = append(combined, wantTags...)
	syns := expandStickerSynonyms(combined)
	synScore := 0
	for _, syn := range syns {
		for _, tag := range foldedTags {
			if tag == syn {
				synScore = max(synScore, 2)
				break
			}
			if stickerFieldContains(tag, syn) {
				synScore = max(synScore, 1)
			}
		}
		if synScore < 2 && stickerFieldContains(descLower, syn) {
			synScore = max(synScore, 1)
		}
		if synScore >= 2 {
			break
		}
	}
	score += synScore
	return score
}

func stickerHasTag(tags []string, want string) bool {
	wantFolded := foldStickerCJK(want)
	for _, t := range tags {
		if foldStickerCJK(t) == wantFolded {
			return true
		}
	}
	return false
}

func stickerMatchesSubstring(st Sticker, q string) bool {
	qFolded := foldStickerCJK(q)
	if qFolded == "" {
		return true
	}
	if strings.Contains(foldStickerCJK(st.ShortDesc), qFolded) ||
		strings.Contains(foldStickerCJK(st.Pack), qFolded) ||
		strings.Contains(strings.ToLower(st.ID), qFolded) {
		return true
	}
	for _, t := range st.Tags {
		if strings.Contains(foldStickerCJK(t), qFolded) {
			return true
		}
	}
	return false
}

// Update edits a sticker's pack, tags, short_desc, and/or enabled flag.
func (s *StickerStore) Update(ctx context.Context, ownerID, id string, req StickerUpdateRequest) (Sticker, error) {
	cur, err := s.Get(ctx, ownerID, id)
	if err != nil {
		return Sticker{}, err
	}
	if req.Pack != nil {
		cur.Pack = SanitizeStickerPack(*req.Pack)
	}
	if req.Tags != nil {
		cur.Tags = NormalizeStickerTags(*req.Tags)
	}
	if req.ShortDesc != nil {
		cur.ShortDesc = sanitizeStickerDesc(*req.ShortDesc)
	}
	if req.Enabled != nil {
		cur.Enabled = *req.Enabled
	}
	cur.UpdatedAt = s.now()
	tagsJSON, err := json.Marshal(nonNilStrings(cur.Tags))
	if err != nil {
		return Sticker{}, err
	}
	if s.db == nil {
		s.mu.Lock()
		s.memItems[cur.ID] = cur
		s.mu.Unlock()
		return cloneSticker(cur), nil
	}
	_, err = s.db.ExecContext(ctx, `
		UPDATE stickers
		SET pack = $1, tags = $2, short_desc = $3, enabled = $4, updated_at = $5
		WHERE owner_id = $6 AND id = $7`,
		cur.Pack, string(tagsJSON), cur.ShortDesc, cur.Enabled, cur.UpdatedAt, cur.OwnerID, cur.ID,
	)
	if err != nil {
		return Sticker{}, err
	}
	return cur, nil
}

// Delete removes one sticker row and its normalized PNG file.
func (s *StickerStore) Delete(ctx context.Context, ownerID, id string) error {
	st, err := s.Get(ctx, ownerID, id)
	if err != nil {
		return err
	}
	if s.db == nil {
		s.mu.Lock()
		delete(s.memItems, st.ID)
		s.mu.Unlock()
	} else {
		if _, err := s.db.ExecContext(ctx, `DELETE FROM stickers WHERE owner_id = $1 AND id = $2`, st.OwnerID, st.ID); err != nil {
			return err
		}
	}
	s.removeStickerFile(st.Filename)
	return nil
}

// DeletePack deletes all stickers belonging to a pack for ownerID and removes their PNG files.
func (s *StickerStore) DeletePack(ctx context.Context, ownerID, pack string) (int, error) {
	owner := strings.TrimSpace(ownerID)
	targetPack := SanitizeStickerPack(pack)
	if owner == "" || strings.TrimSpace(pack) == "" {
		return 0, fmt.Errorf("%w: owner_id and pack are required", ErrStickerInvalid)
	}
	items, _, _, err := s.List(ctx, owner, StickerListFilter{Pack: targetPack, Limit: 200})
	if err != nil {
		return 0, err
	}
	if len(items) == 0 {
		return 0, ErrStickerNotFound
	}
	if s.db == nil {
		s.mu.Lock()
		for _, item := range items {
			delete(s.memItems, item.ID)
		}
		s.mu.Unlock()
	} else {
		if _, err := s.db.ExecContext(ctx, `DELETE FROM stickers WHERE owner_id = $1 AND pack = $2`, owner, targetPack); err != nil {
			return 0, err
		}
	}
	for _, item := range items {
		s.removeStickerFile(item.Filename)
	}
	return len(items), nil
}

// RecordUsage increments use_count and updates last_used_at when a sticker is sent.
func (s *StickerStore) RecordUsage(ctx context.Context, ownerID, id string) error {
	now := s.now()
	if s.db == nil {
		s.mu.Lock()
		if st, ok := s.memItems[id]; ok && st.OwnerID == ownerID {
			st.UseCount++
			t := now
			st.LastUsedAt = &t
			st.UpdatedAt = now
			s.memItems[id] = st
		}
		s.mu.Unlock()
		return nil
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE stickers
		SET use_count = use_count + 1, last_used_at = $1, updated_at = $1
		WHERE owner_id = $2 AND id = $3`,
		now, strings.TrimSpace(ownerID), strings.TrimSpace(id),
	)
	return err
}

// RecordGenEvent persists a sticker generation event for daily-cap and cooldown tracking.
func (s *StickerStore) RecordGenEvent(ctx context.Context, ev StickerGenEvent) error {
	ev.OwnerID = strings.TrimSpace(ev.OwnerID)
	if ev.OwnerID == "" {
		return fmt.Errorf("%w: owner_id is required", ErrStickerInvalid)
	}
	if ev.ID == "" {
		id, err := newStickerGenEventID()
		if err != nil {
			return err
		}
		ev.ID = id
	}
	if ev.Status == "" {
		ev.Status = "queued"
	}
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = s.now()
	}
	ev.Prompt = truncateRunes(strings.TrimSpace(ev.Prompt), 400)
	if s.db == nil {
		s.mu.Lock()
		s.memEvents = append(s.memEvents, ev)
		s.mu.Unlock()
		return nil
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO sticker_gen_events (id, owner_id, task_id, sticker_id, prompt, status, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		ev.ID, ev.OwnerID, ev.TaskID, ev.StickerID, ev.Prompt, ev.Status, ev.CreatedAt,
	)
	return err
}

// CheckGenQuota checks settings + 24h daily limit (+ cooldown when enforceCooldown is true).
func (s *StickerStore) CheckGenQuota(ctx context.Context, ownerID string, enforceCooldown bool) (bool, string, error) {
	settings, err := s.GetSettings(ctx, ownerID)
	if err != nil {
		return false, "", err
	}
	if !settings.Enabled {
		return false, "sticker library is disabled", nil
	}
	if !settings.SelfGenEnabled {
		return false, "sticker self-generation is disabled", nil
	}
	if settings.SelfGenDailyLimit == 0 {
		return false, "sticker self-generation daily limit is 0", nil
	}
	now := s.now()
	since := now.Add(-24 * time.Hour)
	count, latest, err := s.recentGenStats(ctx, ownerID, since)
	if err != nil {
		return false, "", err
	}
	if count >= settings.SelfGenDailyLimit {
		return false, fmt.Sprintf("daily sticker generation limit reached (%d/%d)", count, settings.SelfGenDailyLimit), nil
	}
	if enforceCooldown && settings.SelfGenCooldownMinutes > 0 && latest != nil {
		cooldown := time.Duration(settings.SelfGenCooldownMinutes) * time.Minute
		if now.Sub(*latest) < cooldown {
			return false, fmt.Sprintf("sticker self-generation cooldown active (%dm)", settings.SelfGenCooldownMinutes), nil
		}
	}
	return true, "", nil
}

func (s *StickerStore) recentGenStats(ctx context.Context, ownerID string, since time.Time) (int, *time.Time, error) {
	owner := strings.TrimSpace(ownerID)
	if s.db == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		count := 0
		var latest *time.Time
		for _, ev := range s.memEvents {
			if ev.OwnerID != owner || ev.Status == "failed" {
				continue
			}
			if !ev.CreatedAt.Before(since) {
				count++
			}
			if latest == nil || ev.CreatedAt.After(*latest) {
				t := ev.CreatedAt
				latest = &t
			}
		}
		return count, latest, nil
	}
	var count int
	if err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM sticker_gen_events
		WHERE owner_id = $1 AND status <> 'failed' AND created_at >= $2`,
		owner, since,
	).Scan(&count); err != nil {
		return 0, nil, err
	}
	var latest sql.NullTime
	if err := s.db.QueryRowContext(ctx, `
		SELECT created_at FROM sticker_gen_events
		WHERE owner_id = $1 AND status <> 'failed'
		ORDER BY created_at DESC LIMIT 1`,
		owner,
	).Scan(&latest); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, nil, err
	}
	if latest.Valid {
		t := latest.Time.UTC()
		return count, &t, nil
	}
	return count, nil, nil
}

type stickerScanner interface {
	Scan(dest ...any) error
}

func scanSticker(sc stickerScanner) (Sticker, error) {
	var st Sticker
	var tagsRaw string
	var lastUsed sql.NullTime
	err := sc.Scan(
		&st.ID, &st.OwnerID, &st.Pack, &st.Source, &tagsRaw, &st.ShortDesc, &st.SHA256, &st.Filename,
		&st.Width, &st.Height, &st.SizeBytes, &st.Enabled, &st.UseCount, &lastUsed, &st.CreatedAt, &st.UpdatedAt,
	)
	if err != nil {
		return Sticker{}, err
	}
	if err := json.Unmarshal([]byte(tagsRaw), &st.Tags); err != nil || st.Tags == nil {
		st.Tags = []string{}
	}
	if lastUsed.Valid {
		t := lastUsed.Time.UTC()
		st.LastUsedAt = &t
	}
	st.CreatedAt = st.CreatedAt.UTC()
	st.UpdatedAt = st.UpdatedAt.UTC()
	return st, nil
}

func cloneSticker(st Sticker) Sticker {
	cp := st
	cp.Tags = append([]string(nil), nonNilStrings(st.Tags)...)
	if st.LastUsedAt != nil {
		t := *st.LastUsedAt
		cp.LastUsedAt = &t
	}
	return cp
}
