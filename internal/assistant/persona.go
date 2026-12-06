package assistant

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"
)

const maxPersonaFileBytes = 32 << 10 // 32 KiB safety ceiling

var (
	ErrPersonaNotConfigured = errors.New("persona_file is not configured on this server")
	ErrPersonaInvalid       = errors.New("invalid persona content")
	ErrPersonaConflict      = errors.New("persona base file changed concurrently; reload and retry")
)

// PersonaDocument represents the private Lane-1 base persona card served to the owner Web Portal.
// It intentionally omits full server filesystem paths.
type PersonaDocument struct {
	Editable  bool      `json:"editable"`
	Content   string    `json:"content"`
	SHA256    string    `json:"sha256"`
	Bytes     int       `json:"bytes"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

func personaDigest(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

func resolvePersonaRoot(path string, createDir bool) (*os.Root, string, string, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return nil, "", "", ErrPersonaNotConfigured
	}
	absPath, err := filepath.Abs(trimmed)
	if err != nil {
		return nil, "", "", fmt.Errorf("resolve persona path: %w", err)
	}
	dir := filepath.Dir(absPath)
	base := filepath.Base(absPath)
	if base == "" || base == "." || base == ".." || strings.ContainsAny(base, `/\`) {
		return nil, "", "", fmt.Errorf("%w: invalid persona filename", ErrPersonaInvalid)
	}
	if createDir {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, "", "", fmt.Errorf("create persona directory: %w", err)
		}
	}
	// Reject symlinked parent directories so reads/writes cannot be redirected outside the directory.
	resolvedDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, "", "", err
		}
		return nil, "", "", fmt.Errorf("verify persona directory: %w", err)
	}
	if filepath.Clean(resolvedDir) != filepath.Clean(dir) {
		return nil, "", "", errors.New("persona_file parent directory must not contain symlinks")
	}
	root, err := os.OpenRoot(resolvedDir)
	if err != nil {
		return nil, "", "", fmt.Errorf("open persona root directory: %w", err)
	}
	return root, resolvedDir, base, nil
}

// LoadPrivatePersona reads an optional local persona card (e.g. /var/lib/assistant/persona/base.md)
// for Lane 1 interactive user replies ONLY. Never inject persona text into Lane 2 classifiers,
// Dagu coding workers, commits, or pull requests.
func LoadPrivatePersona(path string) (string, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return "", nil
	}
	doc, err := ReadPrivatePersonaDoc(trimmed)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(doc.Content), nil
}

// ReadPrivatePersonaDoc reads the private base persona file through a symlink-safe directory root
// handle together with its SHA-256 revision for safe display and optimistic-concurrency editing.
func ReadPrivatePersonaDoc(path string) (PersonaDocument, error) {
	root, _, base, err := resolvePersonaRoot(path, false)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return PersonaDocument{
				Editable: true,
				Content:  "",
				SHA256:   personaDigest(""),
				Bytes:    0,
			}, nil
		}
		return PersonaDocument{}, err
	}
	defer root.Close()

	f, err := root.Open(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return PersonaDocument{
				Editable: true,
				Content:  "",
				SHA256:   personaDigest(""),
				Bytes:    0,
			}, nil
		}
		return PersonaDocument{}, fmt.Errorf("open persona file: %w", err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return PersonaDocument{}, fmt.Errorf("stat persona file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return PersonaDocument{}, errors.New("persona_file must be a regular file")
	}
	if info.Size() > maxPersonaFileBytes {
		return PersonaDocument{}, fmt.Errorf("persona_file exceeds %d byte limit", maxPersonaFileBytes)
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxPersonaFileBytes+1))
	if err != nil {
		return PersonaDocument{}, fmt.Errorf("read persona file: %w", err)
	}
	if len(raw) > maxPersonaFileBytes {
		return PersonaDocument{}, fmt.Errorf("persona_file exceeds %d byte limit", maxPersonaFileBytes)
	}
	content := string(raw)
	return PersonaDocument{
		Editable:  true,
		Content:   content,
		SHA256:    personaDigest(content),
		Bytes:     len(raw),
		UpdatedAt: info.ModTime().UTC(),
	}, nil
}

// SavePrivatePersona validates and atomically persists an updated private base persona card
// with 0600 permissions inside a verified non-symlink directory root. expectedSHA256 is required
// and must match the current on-disk digest (otherwise ErrPersonaConflict is returned).
func SavePrivatePersona(path, content, expectedSHA256 string) (PersonaDocument, error) {
	exp := strings.TrimSpace(expectedSHA256)
	if exp == "" {
		return PersonaDocument{}, fmt.Errorf("%w: expected_sha256 is required", ErrPersonaInvalid)
	}
	normalized, err := normalizePersona(content)
	if err != nil {
		return PersonaDocument{}, err
	}

	root, resolvedDir, base, err := resolvePersonaRoot(path, true)
	if err != nil {
		return PersonaDocument{}, err
	}
	defer root.Close()

	current, err := ReadPrivatePersonaDoc(filepath.Join(resolvedDir, base))
	if err != nil {
		return PersonaDocument{}, err
	}
	if !strings.EqualFold(exp, current.SHA256) {
		return PersonaDocument{}, ErrPersonaConflict
	}

	if err := writePrivatePersonaFile(root, resolvedDir, base, normalized); err != nil {
		return PersonaDocument{}, err
	}

	return ReadPrivatePersonaDoc(filepath.Join(resolvedDir, base))
}

func normalizePersona(content string) (string, error) {
	normalized := strings.ReplaceAll(content, "\r\n", "\n")
	if !utf8.ValidString(normalized) {
		return "", fmt.Errorf("%w: content must be valid UTF-8", ErrPersonaInvalid)
	}
	if len(normalized) > maxPersonaFileBytes {
		return "", fmt.Errorf("%w: content exceeds %d byte limit", ErrPersonaInvalid, maxPersonaFileBytes)
	}
	return normalized, nil
}

func writePrivatePersonaFile(root *os.Root, resolvedDir, base, content string) error {
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return fmt.Errorf("generate temp persona name: %w", err)
	}
	tmpName := ".persona-" + hex.EncodeToString(rnd[:]) + ".tmp"
	tmp, err := root.OpenFile(tmpName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create temp persona file: %w", err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = root.Remove(tmpName)
		}
	}()
	if _, err := tmp.WriteString(content); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp persona file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp persona file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp persona file: %w", err)
	}
	// Verify target path is not a symlink right before atomic replace inside the verified directory.
	if st, lerr := root.Lstat(base); lerr == nil && !st.Mode().IsRegular() {
		return errors.New("persona_file target must be a regular file")
	}
	if err := os.Rename(filepath.Join(resolvedDir, tmpName), filepath.Join(resolvedDir, base)); err != nil {
		return fmt.Errorf("replace persona file: %w", err)
	}
	cleanup = false
	return nil
}
