package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/open-personal-ai/framework/adapters/emitters"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

// ErrInvalidSignature is returned when HMAC-SHA256 verification fails.
var ErrInvalidSignature = errors.New("invalid webhook HMAC-SHA256 signature")

// EmailPayload models a normalized inbound email webhook body.
type EmailPayload struct {
	MessageID   string          `json:"message_id"`
	From        string          `json:"from"`
	ThreadID    string          `json:"thread_id,omitempty"`
	Subject     string          `json:"subject,omitempty"`
	Text        string          `json:"text"`
	Attachments json.RawMessage `json:"attachments,omitempty"`
	ReceivedAt  *time.Time      `json:"received_at,omitempty"`
}

// Adapter normalizes Email, GitHub, or generic webhooks into contracts.Signal envelopes.
type Adapter struct {
	Source     string
	HMACSecret string
}

// NewAdapter constructs a webhook emitter for source (e.g. "email", "github", or custom).
func NewAdapter(source, hmacSecret string) *Adapter {
	if strings.TrimSpace(source) == "" {
		source = "webhook"
	}
	return &Adapter{
		Source:     source,
		HMACSecret: hmacSecret,
	}
}

// ComputeSignature computes the GitHub/standard "sha256=<hex>" HMAC header value.
func ComputeSignature(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// VerifySignature checks an incoming signature header ("sha256=<hex>" or raw hex) in constant time.
func (a *Adapter) VerifySignature(headerVal string, body []byte) error {
	if a.HMACSecret == "" {
		return nil
	}
	sigHex := strings.TrimPrefix(strings.TrimSpace(headerVal), "sha256=")
	got, err := hex.DecodeString(sigHex)
	if err != nil {
		return ErrInvalidSignature
	}
	mac := hmac.New(sha256.New, []byte(a.HMACSecret))
	mac.Write(body)
	expected := mac.Sum(nil)
	if !hmac.Equal(got, expected) {
		return ErrInvalidSignature
	}
	return nil
}

// NormalizeEmail converts an inbound email webhook payload into a contracts.Signal.
func (a *Adapter) NormalizeEmail(body []byte) (contracts.Signal, error) {
	var email EmailPayload
	if err := json.Unmarshal(body, &email); err != nil {
		return contracts.Signal{}, fmt.Errorf("decode email payload: %w", err)
	}
	if strings.TrimSpace(email.MessageID) == "" {
		return contracts.Signal{}, errors.New("email message_id is required")
	}

	emittedAt := time.Now().UTC()
	if email.ReceivedAt != nil && !email.ReceivedAt.IsZero() {
		emittedAt = email.ReceivedAt.UTC()
	}

	addr := email.From
	if email.ThreadID != "" {
		addr = "thread:" + email.ThreadID
	}

	source := a.Source
	if source == "" || source == "webhook" {
		source = "email"
	}

	return contracts.Signal{
		SchemaVersion: "1",
		Source:        source,
		EventID:       email.MessageID,
		EmittedAt:     emittedAt,
		Actor:         email.From,
		ReplyTarget: &contracts.ReplyTarget{
			Channel: "email",
			Address: addr,
		},
		Kind:    "message",
		Payload: append(json.RawMessage(nil), body...),
	}, nil
}

// NormalizeGitHub converts a GitHub webhook request (headers + JSON body) into a contracts.Signal.
func (a *Adapter) NormalizeGitHub(eventType, deliveryID string, body []byte) (contracts.Signal, error) {
	if !json.Valid(body) {
		return contracts.Signal{}, errors.New("github webhook payload must be valid JSON")
	}
	if strings.TrimSpace(deliveryID) == "" {
		sum := sha256.Sum256(body)
		deliveryID = "gh-" + hex.EncodeToString(sum[:12])
	}
	if strings.TrimSpace(eventType) == "" {
		eventType = "webhook"
	}

	var meta struct {
		Sender struct {
			Login string `json:"login"`
		} `json:"sender"`
	}
	_ = json.Unmarshal(body, &meta)

	actor := "github:unknown"
	if meta.Sender.Login != "" {
		actor = "github:" + meta.Sender.Login
	}

	source := a.Source
	if source == "" || source == "webhook" {
		source = "github"
	}

	return contracts.Signal{
		SchemaVersion: "1",
		Source:        source,
		EventID:       deliveryID,
		EmittedAt:     time.Now().UTC(),
		Actor:         actor,
		Kind:          "github." + eventType,
		Payload:       append(json.RawMessage(nil), body...),
	}, nil
}

// NormalizeGeneric converts an arbitrary JSON webhook body into a contracts.Signal.
func (a *Adapter) NormalizeGeneric(eventID, kind, actor string, body []byte) (contracts.Signal, error) {
	if !json.Valid(body) {
		return contracts.Signal{}, errors.New("webhook payload must be valid JSON")
	}
	if strings.TrimSpace(eventID) == "" {
		sum := sha256.Sum256(body)
		eventID = "wh-" + hex.EncodeToString(sum[:12])
	}
	if strings.TrimSpace(kind) == "" {
		kind = "webhook"
	}
	return contracts.Signal{
		SchemaVersion: "1",
		Source:        a.Source,
		EventID:       eventID,
		EmittedAt:     time.Now().UTC(),
		Actor:         actor,
		Kind:          kind,
		Payload:       append(json.RawMessage(nil), body...),
	}, nil
}

// HTTPHandler handles inbound Email, GitHub, or generic webhooks with optional HMAC-SHA256 verification.
func (a *Adapter) HTTPHandler(sink emitters.Sink) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
		if err != nil {
			http.Error(w, "failed to read body", http.StatusBadRequest)
			return
		}

		sigHeader := r.Header.Get("X-Hub-Signature-256")
		if sigHeader == "" {
			sigHeader = r.Header.Get("X-Webhook-Signature-256")
		}
		if err := a.VerifySignature(sigHeader, body); err != nil {
			http.Error(w, "invalid signature", http.StatusUnauthorized)
			return
		}

		var sig contracts.Signal
		switch {
		case a.Source == "github" || r.Header.Get("X-GitHub-Event") != "":
			sig, err = a.NormalizeGitHub(r.Header.Get("X-GitHub-Event"), r.Header.Get("X-GitHub-Delivery"), body)
		case a.Source == "email":
			sig, err = a.NormalizeEmail(body)
		default:
			sig, err = a.NormalizeGeneric(
				r.Header.Get("X-Event-ID"),
				r.Header.Get("X-Event-Kind"),
				r.Header.Get("X-Event-Actor"),
				body,
			)
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		inserted, err := sink.Submit(r.Context(), sig)
		if err != nil {
			http.Error(w, "failed to submit signal", http.StatusBadGateway)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"source":   sig.Source,
			"event_id": sig.EventID,
			"inserted": inserted,
		})
	})
}
