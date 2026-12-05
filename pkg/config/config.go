package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
)

// LoadStrictJSON decodes a JSON configuration file and rejects unknown fields or trailing tokens.
func LoadStrictJSON[T any](path string) (T, error) {
	var zero T
	if strings.TrimSpace(path) == "" {
		return zero, errors.New("config path is required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return zero, fmt.Errorf("read config %q: %w", path, err)
	}
	return DecodeStrictJSON[T](raw)
}

// DecodeStrictJSON decodes JSON bytes while rejecting unknown fields and trailing data.
func DecodeStrictJSON[T any](raw []byte) (T, error) {
	var out T
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&out); err != nil {
		var zero T
		return zero, fmt.Errorf("decode strict config: %w", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		var zero T
		return zero, errors.New("decode strict config: unexpected trailing data")
	}
	return out, nil
}

// ResolveSecret loads a secret using file-first injection (<envKey>_FILE), falling back to <envKey>.
// Returns empty string and nil error when neither is set unless required is true.
func ResolveSecret(envKey string, required bool) (string, error) {
	fileKey := envKey + "_FILE"
	if filePath := strings.TrimSpace(os.Getenv(fileKey)); filePath != "" {
		raw, err := os.ReadFile(filePath)
		if err != nil {
			return "", fmt.Errorf("read secret %s from %q: %w", fileKey, filePath, err)
		}
		val := strings.TrimRight(string(raw), "\r\n")
		if val == "" && required {
			return "", fmt.Errorf("secret %s at %q is empty", fileKey, filePath)
		}
		return val, nil
	}
	val := strings.TrimSpace(os.Getenv(envKey))
	if val == "" && required {
		return "", fmt.Errorf("required secret %s (or %s) is not set", envKey, fileKey)
	}
	return val, nil
}

// ValidateBindAddr ensures listenAddr is valid host:port and rejects non-loopback binds unless allowNonLoopback is true.
func ValidateBindAddr(listenAddr string, allowNonLoopback bool) error {
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", listenAddr, err)
	}
	if port == "" {
		return fmt.Errorf("invalid listen address %q: missing port", listenAddr)
	}
	if allowNonLoopback {
		return nil
	}
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("non-loopback bind address %q rejected without explicit opt-in", listenAddr)
	}
	return nil
}
