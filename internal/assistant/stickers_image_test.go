package assistant

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"math/rand/v2"
	"testing"
)

func makeTestPNG(t *testing.T, w, h int, c color.NRGBA) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.SetNRGBA(x, y, c)
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode test png: %v", err)
	}
	return buf.Bytes()
}

func makeFakeDimensionPNGHeader(w, h uint32) []byte {
	var buf bytes.Buffer
	// PNG signature
	buf.Write([]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'})
	// IHDR chunk (13 bytes)
	ihdr := make([]byte, 13)
	binary.BigEndian.PutUint32(ihdr[0:4], w)
	binary.BigEndian.PutUint32(ihdr[4:8], h)
	ihdr[8] = 8 // bit depth
	ihdr[9] = 6 // color type RGBA
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], 13)
	buf.Write(lenBuf[:])
	buf.WriteString("IHDR")
	buf.Write(ihdr)
	crc := crc32.NewIEEE()
	crc.Write([]byte("IHDR"))
	crc.Write(ihdr)
	var crcBuf [4]byte
	binary.BigEndian.PutUint32(crcBuf[:], crc.Sum32())
	buf.Write(crcBuf[:])
	return buf.Bytes()
}

func TestStickerImageNormalizeAspectFitAndTransparentPadding(t *testing.T) {
	// Non-square 800x400 JPEG -> 512x512 PNG with transparent vertical bars (top & bottom).
	src := image.NewRGBA(image.Rect(0, 0, 800, 400))
	for y := 0; y < 400; y++ {
		for x := 0; x < 800; x++ {
			src.SetRGBA(x, y, color.RGBA{220, 80, 40, 255})
		}
	}
	var jpg bytes.Buffer
	if err := jpeg.Encode(&jpg, src, &jpeg.Options{Quality: 90}); err != nil {
		t.Fatal(err)
	}

	out, meta, err := NormalizeStickerImage(jpg.Bytes(), 512)
	if err != nil {
		t.Fatalf("NormalizeStickerImage failed: %v", err)
	}
	if meta.Width != 512 || meta.Height != 512 {
		t.Fatalf("got dimensions %dx%d, want 512x512", meta.Width, meta.Height)
	}
	if meta.SizeBytes != len(out) || meta.SizeBytes > MaxStickerOutputBytes {
		t.Fatalf("invalid output size: %d", meta.SizeBytes)
	}
	if len(meta.SHA256) != 64 {
		t.Fatalf("expected 64-char sha256, got %q", meta.SHA256)
	}

	decoded, err := png.Decode(bytes.NewReader(out))
	if err != nil {
		t.Fatalf("decode normalized png: %v", err)
	}
	if decoded.Bounds().Dx() != 512 || decoded.Bounds().Dy() != 512 {
		t.Fatalf("decoded bounds %v, want 512x512", decoded.Bounds())
	}
	// Top padding pixel (y=10) must be transparent; center pixel (256, 256) must be opaque.
	_, _, _, topA := decoded.At(256, 10).RGBA()
	if topA != 0 {
		t.Fatalf("expected transparent top padding, got alpha %d", topA)
	}
	_, _, _, midA := decoded.At(256, 256).RGBA()
	if midA == 0 {
		t.Fatalf("expected opaque center pixel")
	}
}

func TestStickerImageRejectsDecompressionBombBeforeDecode(t *testing.T) {
	// Fake 6000x6000 IHDR-only PNG: DecodeConfig reads dimensions and rejects immediately.
	bomb := makeFakeDimensionPNGHeader(6000, 6000)
	_, _, err := NormalizeStickerImage(bomb, 512)
	if !errors.Is(err, ErrStickerImageTooLarge) {
		t.Fatalf("expected ErrStickerImageTooLarge, got %v", err)
	}
}

func TestStickerImageQuantizesWhenRGBAExceeds512KiB(t *testing.T) {
	// High-entropy random RGBA 512x512 PNG exceeds 512 KiB uncompressed/best-compression RGBA
	// and must trigger the 256-color paletted quantization fallback while preserving transparency.
	rng := rand.New(rand.NewPCG(42, 99))
	img := image.NewNRGBA(image.Rect(0, 0, 512, 512))
	for y := 0; y < 512; y++ {
		for x := 0; x < 512; x++ {
			if y < 16 {
				img.SetNRGBA(x, y, color.NRGBA{0, 0, 0, 0})
				continue
			}
			img.SetNRGBA(x, y, color.NRGBA{
				R: uint8(rng.IntN(256)),
				G: uint8(rng.IntN(256)),
				B: uint8(rng.IntN(256)),
				A: 255,
			})
		}
	}
	var raw bytes.Buffer
	if err := png.Encode(&raw, img); err != nil {
		t.Fatal(err)
	}

	out, meta, err := NormalizeStickerImage(raw.Bytes(), 512)
	if err != nil {
		t.Fatalf("NormalizeStickerImage high-entropy failed: %v", err)
	}
	if !meta.Quantized {
		t.Fatalf("expected Quantized=true for high-entropy 512x512 PNG (len=%d)", len(out))
	}
	if len(out) > MaxStickerOutputBytes {
		t.Fatalf("quantized output %d exceeds %d", len(out), MaxStickerOutputBytes)
	}
	decoded, err := png.Decode(bytes.NewReader(out))
	if err != nil {
		t.Fatalf("decode quantized png: %v", err)
	}
	_, _, _, topA := decoded.At(100, 4).RGBA()
	if topA != 0 {
		t.Fatalf("expected transparent border preserved after quantization, got alpha %d", topA)
	}
}

func TestParseStickerFilenameHint(t *testing.T) {
	desc, tags, isRef := ParseStickerFilenameHint("01 · 暗中观察（无字）.png")
	if isRef {
		t.Fatalf("did not expect reference flag")
	}
	if desc != "暗中观察（无字）" {
		t.Fatalf("shortDesc = %q, want %q", desc, "暗中观察（无字）")
	}
	if len(tags) == 0 || tags[0] != "暗中观察" {
		t.Fatalf("unexpected tags: %v", tags)
	}

	_, _, ref := ParseStickerFilenameHint("gemini_人物参考.png")
	if !ref {
		t.Fatalf("expected isReference=true for 人物参考")
	}
	_, _, refEn := ParseStickerFilenameHint("character_reference_sheet.png")
	if !refEn {
		t.Fatalf("expected isReference=true for english reference sheet")
	}
}
