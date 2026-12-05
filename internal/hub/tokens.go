package hub

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"unicode"
)

const maxClusterTokenFileBytes = 64 << 10

type ClusterTokenRing struct {
	mu       sync.RWMutex
	primary  string
	previous string
}

func NewClusterTokenRing(primary string, previous ...string) *ClusterTokenRing {
	ring := &ClusterTokenRing{primary: primary}
	for _, token := range previous {
		if token != "" && token != primary {
			ring.previous = token
			break
		}
	}
	return ring
}

func (r *ClusterTokenRing) Primary() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.primary
}

func (r *ClusterTokenRing) Accepted() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	accepted := make([]string, 0, 2)
	if r.primary != "" {
		accepted = append(accepted, r.primary)
	}
	if r.previous != "" && r.previous != r.primary {
		accepted = append(accepted, r.previous)
	}
	return accepted
}

func validClusterToken(token string) bool {
	return len(token) >= 4 && strings.TrimSpace(token) == token && strings.IndexFunc(token, unicode.IsControl) < 0
}

func ValidateClusterToken(token string) error {
	if !validClusterToken(token) {
		return errors.New("cluster token must be at least 4 bytes and contain no surrounding whitespace or control characters")
	}
	return nil
}

func (r *ClusterTokenRing) Rotate(newPrimary string, keepPrevious bool) error {
	if err := ValidateClusterToken(newPrimary); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if newPrimary == r.primary {
		if !keepPrevious {
			r.previous = ""
		}
		return nil
	}
	oldPrimary := r.primary
	r.primary = newPrimary
	r.previous = ""
	if keepPrevious && oldPrimary != "" {
		r.previous = oldPrimary
	}
	return nil
}

func (r *ClusterTokenRing) DropPrevious() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.previous = ""
}

func (r *ClusterTokenRing) ReloadFromFile(path string, keepPrevious bool) (string, error) {
	token, err := ReadClusterTokenFile(path)
	if err != nil {
		return "", err
	}
	if err := r.Rotate(token, keepPrevious); err != nil {
		return "", err
	}
	return token, nil
}

func ReadClusterTokenFile(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open cluster token file %q: %w", path, err)
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxClusterTokenFileBytes+1))
	if err != nil {
		return "", fmt.Errorf("read cluster token file %q: %w", path, err)
	}
	if len(raw) > maxClusterTokenFileBytes {
		return "", fmt.Errorf("cluster token file %q exceeds 64 KiB", path)
	}
	token := string(raw)
	if strings.HasSuffix(token, "\r\n") {
		token = strings.TrimSuffix(token, "\r\n")
	} else {
		token = strings.TrimSuffix(token, "\n")
	}
	if !validClusterToken(token) {
		return "", errors.New("cluster token file must contain a non-empty token without surrounding whitespace or control characters")
	}
	return token, nil
}
