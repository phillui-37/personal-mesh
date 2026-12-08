package assistant

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type stubEmbeddingClient struct {
	mu      sync.Mutex
	delay   time.Duration
	err     error
	vectors map[string][]float32
	inputs  []string
	models  []string
}

func (c *stubEmbeddingClient) Embed(ctx context.Context, model, input string) ([]float32, error) {
	if c.delay > 0 {
		select {
		case <-time.After(c.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.models = append(c.models, model)
	c.inputs = append(c.inputs, input)
	if c.err != nil {
		return nil, c.err
	}
	if v, ok := c.vectors[input]; ok {
		return v, nil
	}
	for k, v := range c.vectors {
		if strings.Contains(input, k) {
			return v, nil
		}
	}
	return []float32{0.1, 0.1, 0.1, 0.1}, nil
}

func TestMemoryEmbeddingsSQLiteSchemaVectorsPrivacyAndHTTP(t *testing.T) {
	ctx := context.Background()
	migration, err := os.ReadFile("../../migrations/016_memory_embeddings.sql")
	if err != nil {
		t.Fatal(err)
	}
	normMig := strings.Join(strings.Fields(strings.ToLower(string(migration))), " ")
	for _, want := range []string{
		"create table if not exists memory_embedding_settings",
		"create table if not exists memory_claim_embeddings",
		"idx_memory_claim_embeddings_owner_model",
	} {
		if !strings.Contains(normMig, want) {
			t.Fatalf("016_memory_embeddings.sql missing %q", want)
		}
	}

	// Float32 encode/decode & cosine sanity + NaN rejection.
	vec := []float32{0.6, 0.8, 0.0, 0.0}
	raw := EncodeFloat32Vector(vec)
	decoded, err := DecodeFloat32Vector(raw)
	if err != nil || len(decoded) != len(vec) || math.Abs(CosineSimilarity(vec, decoded)-1.0) > 1e-6 {
		t.Fatalf("float32 vector round-trip failed: %v %v", decoded, err)
	}
	if _, err := DecodeFloat32Vector([]byte{1, 2, 3}); err == nil {
		t.Fatal("expected error for invalid vector byte length")
	}
	if _, err := DecodeFloat32Vector(EncodeFloat32Vector([]float32{float32(math.NaN())})); err == nil {
		t.Fatal("expected error for NaN vector")
	}

	// Real SQLite DB + SQLLedger + MemoryEmbeddingStore.
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "emb.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tbl := range []string{"memory_embedding_settings", "memory_claim_embeddings"} {
		var name string
		if err := db.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name=$1`, tbl).Scan(&name); err != nil || name != tbl {
			t.Fatalf("SQLite missing table %s: %v", tbl, err)
		}
	}
	ledger, err := NewSQLLedger(db)
	if err != nil {
		t.Fatal(err)
	}
	seedClaims := []contracts.MemoryMutationRequest{
		{
			OwnerID: "owner-1", DeviceID: "dev", ClientMutationID: "emb-1", Actor: "owner-1",
			Operation: contracts.MutationCreate, MemoryID: "mem-cloud-ok", RecordType: contracts.ClaimRecordPreference,
			ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
			DataClass: contracts.DataClassPublic, Scope: "core", Subject: "reply_style",
			ContentBody: "Owner prefers concise direct replies.", SourceType: "companion_explicit",
			PermittedRoutes: []string{"pool/local-fast", "cloud/embed"},
		},
		{
			OwnerID: "owner-1", DeviceID: "dev", ClientMutationID: "emb-2", Actor: "owner-1",
			Operation: contracts.MutationCreate, MemoryID: "mem-local-only", RecordType: contracts.ClaimRecordFact,
			ClaimStatus: contracts.ClaimSupported, VerificationState: contracts.VerifyUserVerified,
			DataClass: contracts.DataClassPersonal, Scope: "private", Subject: "secret_diary",
			ContentBody: "Strictly local-only personal note.", SourceType: "companion_explicit",
			PermittedRoutes: []string{"pool/local-fast"},
		},
	}
	for _, req := range seedClaims {
		if _, err := ledger.ApplyMutation(ctx, req); err != nil {
			t.Fatal(err)
		}
	}

	embStore := NewMemoryEmbeddingStore(db)
	client := &stubEmbeddingClient{
		vectors: map[string][]float32{
			"Owner prefers concise direct replies.": {1, 0, 0, 0},
			"Strictly local-only personal note.":    {0, 1, 0, 0},
		},
	}

	// HTTP endpoints bound to owner + route privacy check (cloud embedding route must NOT embed local-only claim!).
	srv := NewServerWithOptions(NewMemoryStore(), ledger, "admin-tok", map[string]DeviceIdentity{
		"owner-tok": {OwnerID: "owner-1", DeviceID: "web", Role: "user"},
		"other-tok": {OwnerID: "owner-2", DeviceID: "web2", Role: "user"},
	}, nil)
	srv.SetMemoryEmbeddings(embStore, client, "owner-1")

	call := func(tok, method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	if rec := call("other-tok", http.MethodGet, "/v1/memory/embeddings", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("other owner GET /v1/memory/embeddings = %d, want 403", rec.Code)
	}
	if rec := call("owner-tok", http.MethodPut, "/v1/memory/embeddings/settings", `{"enabled":true,"model":"cloud/embed","min_similarity":0.35}`); rec.Code != http.StatusOK {
		t.Fatalf("PUT settings = %d: %s", rec.Code, rec.Body.String())
	}
	rec := call("owner-tok", http.MethodPost, "/v1/memory/embeddings/reindex", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("POST reindex = %d: %s", rec.Code, rec.Body.String())
	}
	var report BackfillReport
	if err := json.Unmarshal(rec.Body.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Embedded != 1 {
		t.Fatalf("expected exactly 1 route-permitted claim embedded, got %+v", report)
	}
	for _, inp := range client.inputs {
		if strings.Contains(inp, "Strictly local-only") {
			t.Fatalf("local-only claim leaked to cloud embedding model: %q", inp)
		}
	}

	// Timeout graceful fallback: slow embedding client (>350ms) must not break Lane 1 BM25 recall.
	slowClient := &stubEmbeddingClient{delay: 600 * time.Millisecond}
	notes, err := BuildSharedMemoryContextNotesForQuery(ctx, SharedMemoryContextConfig{
		Ledger:          ledger,
		OwnerID:         "owner-1",
		ModelRoute:      "cloud/embed",
		Embeddings:      embStore,
		EmbeddingClient: slowClient,
	}, "concise replies")
	if err != nil || len(notes) == 0 || !strings.Contains(notes[0], "Owner prefers concise direct replies.") {
		t.Fatalf("expected BM25 fallback when embedding times out, got notes=%v err=%v", notes, err)
	}
}
