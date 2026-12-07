package assistant

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	_ "image/gif"
	_ "image/jpeg"
	"image/png"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"unicode"

	xdraw "golang.org/x/image/draw"
	_ "golang.org/x/image/webp"
)

const (
	DefaultStickerTargetSize = 512
	MaxStickerUploadBytes    = 10 << 20 // 10 MiB
	MaxStickerOutputBytes    = 512 << 10 // 512 KiB (Telegram sendSticker static limit)
	MaxStickerSourceDim      = 4096
	MaxStickerSourcePixels   = 16_777_216 // 4096 x 4096 (~64 MiB NRGBA worst case)
)

var (
	ErrStickerImageTooLarge = errors.New("sticker image exceeds allowed size or dimension limits")
	ErrStickerImageInvalid  = errors.New("unsupported or corrupt sticker image")
	ErrStickerOutputTooBig  = errors.New("normalized sticker PNG exceeds 512 KiB limit")

	leadingStickerIndexRe = regexp.MustCompile(`^\s*\d+\s*[-_.·•:：\s]+\s*`)
	parenNoTextRe         = regexp.MustCompile(`[（(]\s*(无字|無字|no\s*text|textless)\s*[)）]`)
)

// StickerImageMeta describes the normalized output PNG image.
type StickerImageMeta struct {
	Width     int
	Height    int
	SizeBytes int
	SHA256    string
	Quantized bool
}

// ValidateStickerTargetSize reports whether size is one of the supported square presets.
func ValidateStickerTargetSize(size int) bool {
	return size == 256 || size == 384 || size == 512
}

// NormalizeStickerImage decodes PNG/JPEG/WebP/GIF input with pre-decode dimension bounds,
// aspect-fits it centered onto a transparent targetSize x targetSize NRGBA canvas, and
// encodes a PNG guaranteed to fit within MaxStickerOutputBytes (512 KiB).
func NormalizeStickerImage(raw []byte, targetSize int) ([]byte, StickerImageMeta, error) {
	if targetSize <= 0 {
		targetSize = DefaultStickerTargetSize
	}
	if !ValidateStickerTargetSize(targetSize) {
		return nil, StickerImageMeta{}, fmt.Errorf("%w: target_size must be 256, 384, or 512", ErrStickerImageInvalid)
	}
	if len(raw) == 0 {
		return nil, StickerImageMeta{}, fmt.Errorf("%w: empty image data", ErrStickerImageInvalid)
	}
	if len(raw) > MaxStickerUploadBytes {
		return nil, StickerImageMeta{}, fmt.Errorf("%w: upload exceeds %d bytes", ErrStickerImageTooLarge, MaxStickerUploadBytes)
	}

	cfg, _, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil {
		return nil, StickerImageMeta{}, fmt.Errorf("%w: %v", ErrStickerImageInvalid, err)
	}
	if cfg.Width <= 0 || cfg.Height <= 0 {
		return nil, StickerImageMeta{}, fmt.Errorf("%w: invalid dimensions %dx%d", ErrStickerImageInvalid, cfg.Width, cfg.Height)
	}
	if cfg.Width > MaxStickerSourceDim || cfg.Height > MaxStickerSourceDim || int64(cfg.Width)*int64(cfg.Height) > MaxStickerSourcePixels {
		return nil, StickerImageMeta{}, fmt.Errorf("%w: source dimensions %dx%d exceed %dx%d limit", ErrStickerImageTooLarge, cfg.Width, cfg.Height, MaxStickerSourceDim, MaxStickerSourceDim)
	}

	src, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return nil, StickerImageMeta{}, fmt.Errorf("%w: %v", ErrStickerImageInvalid, err)
	}

	srcBounds := src.Bounds()
	srcW := srcBounds.Dx()
	srcH := srcBounds.Dy()
	if srcW <= 0 || srcH <= 0 {
		return nil, StickerImageMeta{}, fmt.Errorf("%w: decoded empty image", ErrStickerImageInvalid)
	}

	// Aspect-fit scaling so max(newW, newH) == targetSize.
	var newW, newH int
	if srcW >= srcH {
		newW = targetSize
		newH = int(float64(srcH)*float64(targetSize)/float64(srcW) + 0.5)
	} else {
		newH = targetSize
		newW = int(float64(srcW)*float64(targetSize)/float64(srcH) + 0.5)
	}
	if newW < 1 {
		newW = 1
	}
	if newH < 1 {
		newH = 1
	}

	canvas := image.NewNRGBA(image.Rect(0, 0, targetSize, targetSize))
	offX := (targetSize - newW) / 2
	offY := (targetSize - newH) / 2
	dstRect := image.Rect(offX, offY, offX+newW, offY+newH)
	xdraw.CatmullRom.Scale(canvas, dstRect, src, srcBounds, draw.Over, nil)

	enc := png.Encoder{CompressionLevel: png.BestCompression}
	var out bytes.Buffer
	if err := enc.Encode(&out, canvas); err != nil {
		return nil, StickerImageMeta{}, fmt.Errorf("encode sticker png: %w", err)
	}

	quantized := false
	data := out.Bytes()
	if len(data) > MaxStickerOutputBytes {
		paletted := quantizeNRGBATo256(canvas)
		out.Reset()
		if err := enc.Encode(&out, paletted); err != nil {
			return nil, StickerImageMeta{}, fmt.Errorf("encode quantized sticker png: %w", err)
		}
		data = out.Bytes()
		quantized = true
	}
	if len(data) > MaxStickerOutputBytes {
		return nil, StickerImageMeta{}, fmt.Errorf("%w: encoded %d bytes", ErrStickerOutputTooBig, len(data))
	}

	sum := sha256.Sum256(data)
	return append([]byte(nil), data...), StickerImageMeta{
		Width:     targetSize,
		Height:    targetSize,
		SizeBytes: len(data),
		SHA256:    hex.EncodeToString(sum[:]),
		Quantized: quantized,
	}, nil
}

// quantizeNRGBATo256 converts an NRGBA image to an adaptive 256-color paletted image
// preserving full transparency (index 0) and choosing the most populated 5-bit quantized
// opaque color buckets, then applying Floyd-Steinberg dithering.
func quantizeNRGBATo256(src *image.NRGBA) *image.Paletted {
	b := src.Bounds()
	type bucket struct {
		rSum, gSum, bSum, aSum uint64
		count                  uint64
	}
	buckets := make(map[uint32]*bucket, 1024)
	for y := b.Min.Y; y < b.Max.Y; y++ {
		for x := b.Min.X; x < b.Max.X; x++ {
			c := src.NRGBAAt(x, y)
			if c.A < 32 {
				continue
			}
			// 5 bits per RGB channel + 2 bits alpha = 17-bit key.
			key := (uint32(c.R>>3) << 12) | (uint32(c.G>>3) << 7) | (uint32(c.B>>3) << 2) | uint32(c.A>>6)
			bk := buckets[key]
			if bk == nil {
				bk = &bucket{}
				buckets[key] = bk
			}
			bk.rSum += uint64(c.R)
			bk.gSum += uint64(c.G)
			bk.bSum += uint64(c.B)
			bk.aSum += uint64(c.A)
			bk.count++
		}
	}

	type scored struct {
		c     color.NRGBA
		count uint64
	}
	ranked := make([]scored, 0, len(buckets))
	for _, bk := range buckets {
		ranked = append(ranked, scored{
			c: color.NRGBA{
				R: uint8(bk.rSum / bk.count),
				G: uint8(bk.gSum / bk.count),
				B: uint8(bk.bSum / bk.count),
				A: uint8(bk.aSum / bk.count),
			},
			count: bk.count,
		})
	}
	sort.Slice(ranked, func(i, j int) bool { return ranked[i].count > ranked[j].count })

	palette := make(color.Palette, 0, 256)
	palette = append(palette, color.NRGBA{0, 0, 0, 0})
	for _, item := range ranked {
		if len(palette) >= 256 {
			break
		}
		palette = append(palette, item.c)
	}
	if len(palette) == 1 {
		palette = append(palette, color.NRGBA{0, 0, 0, 255})
	}

	dst := image.NewPaletted(b, palette)
	draw.FloydSteinberg.Draw(dst, b, src, b.Min)
	// Preserve hard transparency for fully transparent background pixels.
	for y := b.Min.Y; y < b.Max.Y; y++ {
		for x := b.Min.X; x < b.Max.X; x++ {
			if src.NRGBAAt(x, y).A < 16 {
				dst.SetColorIndex(x, y, 0)
			}
		}
	}
	return dst
}

// ParseStickerFilenameHint extracts a clean short_desc, seed tags, and whether the filename
// looks like a character reference sheet (e.g., AI Cubby packs include "人物参考.png").
func ParseStickerFilenameHint(name string) (shortDesc string, tags []string, isReference bool) {
	base := filepath.Base(strings.TrimSpace(name))
	ext := filepath.Ext(base)
	stem := strings.TrimSpace(strings.TrimSuffix(base, ext))
	if stem == "" {
		return "", nil, false
	}

	lower := strings.ToLower(stem)
	for _, marker := range []string{"参考", "參考", "reference", "ref_sheet", "ref-sheet", "char_sheet", "charsheet", "character_sheet", "turnaround"} {
		if strings.Contains(lower, marker) {
			isReference = true
			break
		}
	}

	cleaned := leadingStickerIndexRe.ReplaceAllString(stem, "")
	cleaned = strings.ReplaceAll(cleaned, "_", " ")
	cleaned = strings.TrimSpace(cleaned)
	if cleaned == "" {
		cleaned = stem
	}
	shortDesc = truncateRunes(cleaned, 120)

	// Derive seed tags from cleaned stem (stripping "(无字)" noise).
	tagSource := strings.TrimSpace(parenNoTextRe.ReplaceAllString(cleaned, ""))
	tagSource = strings.Trim(tagSource, "！!？?。.,，·•-_— ")
	if tagSource != "" {
		tags = NormalizeStickerTags(splitStickerHintTokens(tagSource))
	}
	return shortDesc, tags, isReference
}

func splitStickerHintTokens(s string) []string {
	parts := strings.FieldsFunc(s, func(r rune) bool {
		return unicode.IsSpace(r) || r == ',' || r == '，' || r == '/' || r == '|' || r == '·' || r == '•' || r == '、'
	})
	var out []string
	seen := make(map[string]bool)
	add := func(tok string) {
		tok = strings.Trim(strings.TrimSpace(tok), "！!？?。.,，-_—~～()（）[]【】\"'")
		if tok == "" {
			return
		}
		k := strings.ToLower(tok)
		if !seen[k] {
			seen[k] = true
			out = append(out, tok)
		}
	}
	add(s)
	for _, p := range parts {
		add(p)
	}
	return out
}

// NormalizeStickerTags trims, deduplicates, lowercases ASCII, and caps tag count/length.
func NormalizeStickerTags(raw []string) []string {
	const (
		maxTags     = 16
		maxTagRunes = 32
	)
	out := make([]string, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	for _, item := range raw {
		for _, piece := range strings.FieldsFunc(item, func(r rune) bool {
			return r == ',' || r == '，' || r == ';' || r == '；' || r == '\n' || r == '\r'
		}) {
			t := strings.TrimSpace(piece)
			t = strings.TrimPrefix(t, "#")
			t = strings.TrimSpace(t)
			if t == "" {
				continue
			}
			t = truncateRunes(t, maxTagRunes)
			t = strings.ToLower(t)
			if seen[t] {
				continue
			}
			seen[t] = true
			out = append(out, t)
			if len(out) >= maxTags {
				return out
			}
		}
	}
	return out
}

// SanitizeStickerPack normalizes a pack name to a safe concise identifier.
func SanitizeStickerPack(pack string) string {
	p := strings.TrimSpace(pack)
	if p == "" {
		return "default"
	}
	// Strip .zip suffix if caller passed an archive filename.
	if strings.HasSuffix(strings.ToLower(p), ".zip") {
		p = strings.TrimSpace(p[:len(p)-4])
	}
	var b strings.Builder
	for _, r := range p {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '-' || r == '_' || r == ' ' {
			b.WriteRune(unicode.ToLower(r))
		}
		if b.Len() >= 48 {
			break
		}
	}
	res := strings.TrimSpace(strings.ReplaceAll(b.String(), " ", "-"))
	res = strings.Trim(res, "-_")
	if res == "" {
		return "default"
	}
	return res
}
