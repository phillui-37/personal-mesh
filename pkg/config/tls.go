package config

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode"
)

const maxTLSCABytes = 1 << 20

type TLSConfig struct {
	CAFile            string `json:"ca_file,omitempty"`
	CertFile          string `json:"cert_file,omitempty"`
	KeyFile           string `json:"key_file,omitempty"`
	RequireClientCert bool   `json:"require_client_cert,omitempty"`
	MinVersion        string `json:"min_version,omitempty"`
}

func (c *TLSConfig) validatePaths() error {
	for name, path := range map[string]string{"ca_file": c.CAFile, "cert_file": c.CertFile, "key_file": c.KeyFile} {
		if path == "" {
			continue
		}
		if strings.TrimSpace(path) != path || strings.IndexFunc(path, unicode.IsControl) >= 0 {
			return fmt.Errorf("tls %s must not contain surrounding whitespace or control characters", name)
		}
	}
	if (c.CertFile == "") != (c.KeyFile == "") {
		return errors.New("tls cert_file and key_file must be configured together")
	}
	if c.MinVersion != "" && c.MinVersion != "1.2" && c.MinVersion != "1.3" {
		return fmt.Errorf("invalid tls min_version %q", c.MinVersion)
	}
	return nil
}

func (c *TLSConfig) ValidateServer() error {
	if c == nil {
		return nil
	}
	if err := c.validatePaths(); err != nil {
		return err
	}
	if c.CAFile != "" && !c.ServerEnabled() {
		return errors.New("server tls ca_file requires cert_file and key_file")
	}
	if c.MinVersion != "" && !c.ServerEnabled() {
		return errors.New("server tls min_version requires cert_file and key_file")
	}
	if c.RequireClientCert && (c.CAFile == "" || c.CertFile == "" || c.KeyFile == "") {
		return errors.New("server tls require_client_cert requires ca_file, cert_file, and key_file")
	}
	return nil
}

func (c *TLSConfig) ValidateClient() error {
	if c == nil {
		return nil
	}
	if err := c.validatePaths(); err != nil {
		return err
	}
	if c.RequireClientCert {
		return errors.New("require_client_cert is only valid for server TLS")
	}
	return nil
}

func (c *TLSConfig) ServerEnabled() bool {
	return c != nil && c.CertFile != "" && c.KeyFile != ""
}

func (c *TLSConfig) ClientEnabled() bool {
	return c != nil && (c.CAFile != "" || c.MinVersion != "" || (c.CertFile != "" && c.KeyFile != ""))
}

func (c *TLSConfig) minVersion() uint16 {
	if c.MinVersion == "1.2" {
		return tls.VersionTLS12
	}
	return tls.VersionTLS13
}

func readBoundedPEMFile(kind, path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open tls %s file %q: %w", kind, path, err)
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxTLSCABytes+1))
	if err != nil {
		return nil, fmt.Errorf("read tls %s file %q: %w", kind, path, err)
	}
	if len(raw) > maxTLSCABytes {
		return nil, fmt.Errorf("tls %s file %q exceeds 1 MiB", kind, path)
	}
	return raw, nil
}

func loadTLSCAPool(path string) (*x509.CertPool, error) {
	raw, err := readBoundedPEMFile("CA", path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	rest := raw
	certificates := 0
	const certHeader = "-----BEGIN CERTIFICATE-----"
	for {
		trimmed := bytes.TrimLeft(rest, " \t\r\n")
		if len(trimmed) == 0 {
			break
		}
		if !bytes.HasPrefix(trimmed, []byte(certHeader)) {
			return nil, fmt.Errorf("tls CA file %q contains invalid PEM data", path)
		}
		block, next := pem.Decode(trimmed)
		if block == nil {
			return nil, fmt.Errorf("tls CA file %q contains invalid PEM data", path)
		}
		consumed := trimmed[:len(trimmed)-len(next)]
		if bytes.Count(consumed, []byte("-----BEGIN ")) != 1 {
			return nil, fmt.Errorf("tls CA file %q contains malformed PEM block", path)
		}
		if block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, fmt.Errorf("tls CA file %q contains invalid PEM data", path)
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("tls CA file %q contains invalid PEM data: %w", path, err)
		}
		pool.AddCert(certificate)
		certificates++
		rest = next
	}
	if certificates == 0 {
		return nil, fmt.Errorf("tls CA file %q contains no valid certificates", path)
	}
	return pool, nil
}

func loadTLSKeyPair(certPath, keyPath string) (tls.Certificate, error) {
	certPEM, err := readBoundedPEMFile("cert", certPath)
	if err != nil {
		return tls.Certificate{}, err
	}
	keyPEM, err := readBoundedPEMFile("key", keyPath)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.X509KeyPair(certPEM, keyPEM)
}

func (c *TLSConfig) BuildServerTLSConfig() (*tls.Config, error) {
	if err := c.ValidateServer(); err != nil {
		return nil, err
	}
	if !c.ServerEnabled() {
		return nil, nil
	}
	certificate, err := loadTLSKeyPair(c.CertFile, c.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("load server TLS keypair: %w", err)
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: c.minVersion()}
	if c.CAFile != "" {
		pool, err := loadTLSCAPool(c.CAFile)
		if err != nil {
			return nil, err
		}
		cfg.ClientCAs = pool
	}
	if c.RequireClientCert {
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	} else {
		cfg.ClientAuth = tls.NoClientCert
	}
	return cfg, nil
}

func (c *TLSConfig) BuildClientTLSConfig() (*tls.Config, error) {
	if err := c.ValidateClient(); err != nil {
		return nil, err
	}
	if !c.ClientEnabled() {
		return nil, nil
	}
	cfg := &tls.Config{MinVersion: c.minVersion()}
	if c.CAFile != "" {
		pool, err := loadTLSCAPool(c.CAFile)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = pool
	}
	if c.CertFile != "" && c.KeyFile != "" {
		certificate, err := loadTLSKeyPair(c.CertFile, c.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load client TLS keypair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{certificate}
	}
	return cfg, nil
}
