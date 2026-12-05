package companion

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

var (
	ErrStateProfileMismatch = errors.New("companion state directory is bound to a different profile")
	ErrUnscopedLegacyState  = errors.New("companion state directory contains legacy unscoped memory state without profile binding")
)

type StateProfile struct {
	ServerURL string `json:"server_url"`
	OwnerID   string `json:"owner_id"`
	DeviceID  string `json:"device_id"`
}

func (p StateProfile) normalized() (StateProfile, error) {
	p.ServerURL = strings.TrimRight(strings.TrimSpace(p.ServerURL), "/")
	p.OwnerID = strings.TrimSpace(p.OwnerID)
	p.DeviceID = strings.TrimSpace(p.DeviceID)
	if p.ServerURL == "" || p.OwnerID == "" || p.DeviceID == "" {
		return StateProfile{}, errors.New("state profile requires server_url, owner_id and device_id")
	}
	return p, nil
}

type LocalStore struct {
	dir string
	mu  sync.Mutex
}

func NewLocalStore(dir string) (*LocalStore, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	return &LocalStore{dir: dir}, nil
}

func NewScopedLocalStore(dir string, profile StateProfile) (*LocalStore, error) {
	s, err := NewLocalStore(dir)
	if err != nil {
		return nil, err
	}
	if err := s.BindProfile(profile); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *LocalStore) BindProfile(profile StateProfile) error {
	return s.bindProfile(profile, false)
}

// AdoptLegacyProfile explicitly attributes unscoped memory files to profile.
func (s *LocalStore) AdoptLegacyProfile(profile StateProfile) error {
	return s.bindProfile(profile, true)
}

func (s *LocalStore) bindProfile(profile StateProfile, adopt bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	profile, err := profile.normalized()
	if err != nil {
		return err
	}
	path := filepath.Join(s.dir, "profile.json")
	for {
		data, err := os.ReadFile(path)
		if err == nil {
			var stored StateProfile
			if err := json.Unmarshal(data, &stored); err != nil {
				return fmt.Errorf("read profile.json: %w", err)
			}
			stored, err = stored.normalized()
			if err != nil {
				return fmt.Errorf("invalid profile.json: %w", err)
			}
			if stored != profile {
				return fmt.Errorf("%s: %w", path, ErrStateProfileMismatch)
			}
			return nil
		}
		if !os.IsNotExist(err) {
			return err
		}
		if !adopt {
			for _, name := range []string{"outbox.json", "cache.json", "candidates.json"} {
				_, err := os.Lstat(filepath.Join(s.dir, name))
				if err == nil {
					return fmt.Errorf("%s: %w", name, ErrUnscopedLegacyState)
				}
				if !os.IsNotExist(err) {
					return err
				}
			}
		}
		err = s.write("profile.json", profile)
		if !os.IsExist(err) {
			return err
		}
		// Another store bound the directory first. Check its binding.
		if _, err := os.Stat(path); err != nil {
			return err
		}
	}
}

func (s *LocalStore) read(name string, value any) error {
	data, err := os.ReadFile(filepath.Join(s.dir, name))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(data, value)
}

func (s *LocalStore) write(name string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}

	path := filepath.Join(s.dir, name)
	file, err := os.CreateTemp(s.dir, filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tempPath := file.Name()
	defer os.Remove(tempPath)
	if err := file.Chmod(0600); err != nil {
		_ = file.Close()
		return err
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if name == "profile.json" {
		// Publish the complete binding without replacing a concurrent winner.
		err := os.Link(tempPath, path)
		if err == nil || os.IsExist(err) {
			return err
		}
		// Fallback when the state_dir filesystem does not support hard links.
		dst, openErr := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if openErr != nil {
			return openErr
		}
		if _, writeErr := dst.Write(data); writeErr != nil {
			_ = dst.Close()
			_ = os.Remove(path)
			return writeErr
		}
		if syncErr := dst.Sync(); syncErr != nil {
			_ = dst.Close()
			_ = os.Remove(path)
			return syncErr
		}
		if closeErr := dst.Close(); closeErr != nil {
			_ = os.Remove(path)
			return closeErr
		}
		return nil
	}
	return os.Rename(tempPath, path)
}

func (s *LocalStore) LoadOutbox() ([]LocalOutboxItem, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var items []LocalOutboxItem
	err := s.read("outbox.json", &items)
	if items == nil {
		items = []LocalOutboxItem{}
	}
	return items, err
}

func (s *LocalStore) SaveOutbox(items []LocalOutboxItem) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.write("outbox.json", items)
}

func (s *LocalStore) LoadCache() (DisposableCache, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cache := DisposableCache{
		Claims:       map[string]contracts.SharedMemoryClaim{},
		Tombstones:   map[string]contracts.MemoryTombstone{},
		Conflicts:    []contracts.MemoryConflict{},
		DeviceOutbox: []contracts.DeviceOutboxEvent{},
	}
	err := s.read("cache.json", &cache)
	if cache.Claims == nil {
		cache.Claims = map[string]contracts.SharedMemoryClaim{}
	}
	if cache.Tombstones == nil {
		cache.Tombstones = map[string]contracts.MemoryTombstone{}
	}
	if cache.Conflicts == nil {
		cache.Conflicts = []contracts.MemoryConflict{}
	}
	if cache.DeviceOutbox == nil {
		cache.DeviceOutbox = []contracts.DeviceOutboxEvent{}
	}
	return cache, err
}

func (s *LocalStore) SaveCache(cache DisposableCache) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.write("cache.json", cache)
}

func (s *LocalStore) LoadCandidates() ([]CandidateCard, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var candidates []CandidateCard
	err := s.read("candidates.json", &candidates)
	if candidates == nil {
		candidates = []CandidateCard{}
	}
	return candidates, err
}

func (s *LocalStore) SaveCandidates(candidates []CandidateCard) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.write("candidates.json", candidates)
}
