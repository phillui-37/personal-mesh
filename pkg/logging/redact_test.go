package logging

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

func TestRedactorAddSecrets(t *testing.T) {
	redactor := NewRedactor("first-secret")
	redactor.AddSecrets("rotated-secret", "rotated-secret", "abc")
	if got := redactor.ScrubString("first-secret rotated-secret abc"); got != "[REDACTED] [REDACTED] abc" {
		t.Fatalf("unexpected redaction result %q", got)
	}
}

func TestRedactorOverlappingTokensPreserveNoSuffix(t *testing.T) {
	redactor := NewRedactor("cluster-token")
	redactor.AddSecrets("cluster-token-v2")
	if got := redactor.ScrubString("cluster-token-v2"); got != "[REDACTED]" {
		t.Fatalf("overlapping prefix leaked suffix: got %q", got)
	}
	if got := redactor.ScrubString("old=cluster-token new=cluster-token-v2"); got != "old=[REDACTED] new=[REDACTED]" {
		t.Fatalf("unexpected overlapping redaction result: %q", got)
	}
}

func TestRedactorAddSecretsConcurrentScrubbing(t *testing.T) {
	redactor := NewRedactor("initial-secret")
	var wait sync.WaitGroup
	for index := 0; index < 16; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for iteration := 0; iteration < 100; iteration++ {
				redactor.AddSecrets("rotated-secret")
				if got := redactor.ScrubString("initial-secret rotated-secret"); got != "[REDACTED] [REDACTED]" {
					t.Errorf("unexpected redaction result %q", got)
					return
				}
			}
		}()
	}
	wait.Wait()
}

func TestRedactingLoggerMasksSecretsAndSensitiveKeys(t *testing.T) {
	var buf bytes.Buffer
	secret := "super-secret-bearer-token-999"
	logger := NewJSONLogger(&buf, slog.LevelInfo, secret)

	logger.Info("calling upstream with "+secret,
		slog.String("authorization", "Bearer "+secret),
		slog.String("note", "leaked "+secret+" inline"),
		slog.String("node_id", "node-a"),
	)

	out := buf.String()
	if strings.Contains(out, secret) {
		t.Fatalf("secret leaked into log output: %s", out)
	}
	if !strings.Contains(out, RedactedValue) {
		t.Fatalf("expected %s marker in log output: %s", RedactedValue, out)
	}
	if !strings.Contains(out, "node-a") {
		t.Fatalf("expected non-sensitive field preserved: %s", out)
	}
}
