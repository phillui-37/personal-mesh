package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestConfigValidateLayer1TLS(t *testing.T) {
	for _, test := range []struct {
		name, kind, raw string
		valid           bool
	}{
		{"valid hub", "hub", `{"listen_addr":"127.0.0.1:14100","tls":{"ca_file":"ca.pem","cert_file":"cert.pem","key_file":"key.pem","require_client_cert":true},"cluster_previous_token_env":"HUB_PREVIOUS_CLUSTER_TOKEN"}`, true},
		{"valid edge", "edge", `{"node_id":"node-target","client_tls":{"ca_file":"ca.pem"},"cluster_previous_token_env":"EDGE_PREVIOUS_CLUSTER_TOKEN"}`, true},
		{"invalid hub TLS", "hub", `{"listen_addr":"127.0.0.1:14100","tls":{"cert_file":"cert.pem"}}`, false},
		{"invalid edge cleartext", "edge", `{"node_id":"node-target","lan_endpoint":"http://192.0.2.50:14200"}`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(test.raw), 0o600); err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			err := runConfig([]string{"validate", "--file", path, "--kind", test.kind}, &stdout, &stderr)
			if test.valid && err != nil {
				t.Fatalf("config validate: %v", err)
			}
			if !test.valid && err == nil {
				t.Fatal("expected config validation failure")
			}
		})
	}
}
