package assistant

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
)

// Supported write-only Cockpit secret keys. Bootstrap auth/DB/hub credentials are intentionally excluded.
const (
	SecretTelegramBotToken       = "telegram_bot_token"
	SecretReplyWebhookToken      = "reply_webhook_token"
	SecretReplyEmailWebhookToken = "reply_email_webhook_token"
	SecretReplyWebhookURL        = "reply_webhook_url"
	SecretReplyEmailWebhookURL   = "reply_email_webhook_url"
	SecretXBearerToken           = "x_bearer_token"
	SecretGitHubWebhookSecret    = "github_webhook_secret"
	SecretComfyUIToken           = "comfyui_token"
	SecretCalendarFeed           = "calendar_feed"
)

var allowedRuntimeSecretKeys = []string{
	SecretTelegramBotToken,
	SecretReplyWebhookToken,
	SecretReplyEmailWebhookToken,
	SecretReplyWebhookURL,
	SecretReplyEmailWebhookURL,
	SecretXBearerToken,
	SecretGitHubWebhookSecret,
	SecretComfyUIToken,
	SecretCalendarFeed,
}

func secretRestartRequired(name string) []string {
	if name == SecretCalendarFeed {
		return []string{} // Resolved at each read, together with its credentials.
	}
	return []string{"secret." + name}
}

// AllowedRuntimeSecretKeys returns the sorted list of write-only secret names managed by Cockpit.
func AllowedRuntimeSecretKeys() []string {
	out := append([]string(nil), allowedRuntimeSecretKeys...)
	sort.Strings(out)
	return out
}

// IsAllowedRuntimeSecretKey reports whether name is an allowlisted Cockpit-managed secret key.
func IsAllowedRuntimeSecretKey(name string) bool {
	return slices.Contains(allowedRuntimeSecretKeys, strings.TrimSpace(name))
}

// RuntimeSecretStatus describes the non-secret presence metadata of one secret slot.
// Plaintext secret values are never exposed via this struct.
type RuntimeSecretStatus struct {
	Configured   bool   `json:"configured"`
	Source       string `json:"source"` // "cockpit" | "env" | "none"
	MaskedSuffix string `json:"masked_suffix,omitempty"`
}

// RuntimeSecretStore persists Cockpit-managed write-only secrets in a server-side
// owner-only file (0600 on Unix, protected owner-only DACL on Windows).
type RuntimeSecretStore struct {
	mu       sync.RWMutex
	path     string
	values   map[string]string
	retired  []string
	onSecret func(string)
}

// NewRuntimeSecretStore initializes and loads the write-only secret store inside stateDir.
// When stateDir is empty, secrets are kept in memory only (for tests/ephemeral runs).
func NewRuntimeSecretStore(stateDir string, onSecret func(string)) (*RuntimeSecretStore, error) {
	s := &RuntimeSecretStore{
		values:   map[string]string{},
		onSecret: onSecret,
	}
	if dir := strings.TrimSpace(stateDir); dir != "" {
		s.path = filepath.Join(dir, "runtime-secrets.json")
		if err := s.loadLocked(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *RuntimeSecretStore) loadLocked() error {
	if s.path == "" {
		return nil
	}
	raw, err := readOwnerOnlyRuntimeSecretFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read runtime secrets: %w", err)
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	var parsed map[string]string
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return fmt.Errorf("parse runtime secrets: %w", err)
	}
	for k, v := range parsed {
		if !IsAllowedRuntimeSecretKey(k) {
			continue
		}
		v = strings.TrimSpace(v)
		if v != "" {
			s.values[k] = v
			s.rememberRetiredLocked(v)
			if s.onSecret != nil {
				s.onSecret(v)
			}
		}
	}
	return nil
}

func (s *RuntimeSecretStore) rememberRetiredLocked(val string) {
	val = strings.TrimSpace(val)
	if val == "" || slices.Contains(s.retired, val) {
		return
	}
	s.retired = append(s.retired, val)
	if len(s.retired) > 64 {
		s.retired = s.retired[len(s.retired)-64:]
	}
}

// Get returns the active Cockpit-managed secret for key, or "" if unset.
func (s *RuntimeSecretStore) Get(key string) string {
	if s == nil {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.values[strings.TrimSpace(key)]
}

// Set validates and atomically persists a write-only secret value.
func (s *RuntimeSecretStore) Set(key, value string) error {
	if s == nil {
		return errors.New("runtime secret store is not configured")
	}
	key = strings.TrimSpace(key)
	if !IsAllowedRuntimeSecretKey(key) {
		return fmt.Errorf("%w: secret key %q is not allowed", ErrInvalidMutation, key)
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return fmt.Errorf("%w: secret value must not be empty", ErrInvalidMutation)
	}
	if len(value) > 4096 || strings.ContainsAny(value, "\x00\r\n") {
		return fmt.Errorf("%w: secret value is invalid", ErrInvalidMutation)
	}
	if key == SecretReplyWebhookURL || key == SecretReplyEmailWebhookURL {
		if err := validateCockpitURL(key, value, true); err != nil {
			return err
		}
	}
	if key == SecretCalendarFeed {
		if _, err := parseCalendarFeed(value); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	prev := s.values[key]
	if prev != "" {
		s.rememberRetiredLocked(prev)
	}
	next := make(map[string]string, len(s.values)+1)
	for k, v := range s.values {
		next[k] = v
	}
	next[key] = value
	if err := s.persistLocked(next); err != nil {
		return err
	}
	s.values = next
	s.rememberRetiredLocked(value)
	if s.onSecret != nil {
		s.onSecret(value)
	}
	return nil
}

// Delete removes a Cockpit-managed secret while keeping its retired value registered for log redaction.
func (s *RuntimeSecretStore) Delete(key string) error {
	if s == nil {
		return errors.New("runtime secret store is not configured")
	}
	key = strings.TrimSpace(key)
	if !IsAllowedRuntimeSecretKey(key) {
		return fmt.Errorf("%w: secret key %q is not allowed", ErrInvalidMutation, key)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if prev := s.values[key]; prev != "" {
		s.rememberRetiredLocked(prev)
	}
	next := make(map[string]string, len(s.values))
	for k, v := range s.values {
		if k != key {
			next[k] = v
		}
	}
	if err := s.persistLocked(next); err != nil {
		return err
	}
	s.values = next
	return nil
}

func (s *RuntimeSecretStore) persistLocked(values map[string]string) error {
	if s.path == "" {
		return nil
	}
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create runtime secrets dir: %w", err)
	}
	raw, err := json.Marshal(values)
	if err != nil {
		return fmt.Errorf("encode runtime secrets: %w", err)
	}
	f, err := createOwnerOnlyRuntimeSecretFile(dir)
	if err != nil {
		return fmt.Errorf("create runtime secrets temp file: %w", err)
	}
	tmpPath := f.Name()
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmpPath)
	}
	if _, err := f.Write(raw); err != nil {
		cleanup()
		return fmt.Errorf("write runtime secrets: %w", err)
	}
	if err := f.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("sync runtime secrets: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close runtime secrets: %w", err)
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("replace runtime secrets: %w", err)
	}
	return nil
}

// RedactionSecrets returns all active and retired secret values for log scrubbing.
func (s *RuntimeSecretStore) RedactionSecrets() []string {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.values)+len(s.retired))
	for _, v := range s.values {
		if v != "" && !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	for _, old := range s.retired {
		if old != "" && !slices.Contains(out, old) {
			out = append(out, old)
		}
	}
	return out
}

// Status returns non-secret presence metadata for every allowed secret key.
func (s *RuntimeSecretStore) Status(envValues map[string]string) map[string]RuntimeSecretStatus {
	out := make(map[string]RuntimeSecretStatus, len(allowedRuntimeSecretKeys))
	if s != nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
	}
	for _, key := range allowedRuntimeSecretKeys {
		if s != nil {
			if val := strings.TrimSpace(s.values[key]); val != "" {
				if key == SecretCalendarFeed {
					out[key] = RuntimeSecretStatus{Configured: true, Source: "cockpit"}
					continue
				}
				out[key] = RuntimeSecretStatus{
					Configured:   true,
					Source:       "cockpit",
					MaskedSuffix: maskSecretSuffix(val),
				}
				continue
			}
		}
		if envVal := strings.TrimSpace(envValues[key]); envVal != "" {
			out[key] = RuntimeSecretStatus{
				Configured:   true,
				Source:       "env",
				MaskedSuffix: maskSecretSuffix(envVal),
			}
			continue
		}
		out[key] = RuntimeSecretStatus{
			Configured: false,
			Source:     "none",
		}
	}
	return out
}

func maskSecretSuffix(val string) string {
	val = strings.TrimSpace(val)
	if len(val) < 8 {
		return ""
	}
	return val[len(val)-4:]
}
