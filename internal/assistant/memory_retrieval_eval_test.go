package assistant

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// TestBilingualMemoryRetrievalEvalHarness evaluates BM25-only vs Hybrid RRF (BM25 + embeddings)
// across 20 realistic Cantonese/English/mixed personal-memory queries, including 10 cross-script
// paraphrases where lexical overlap is zero.
func TestBilingualMemoryRetrievalEvalHarness(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "eval.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ledger, err := NewSQLLedger(db)
	if err != nil {
		t.Fatal(err)
	}

	type docSpec struct {
		id      string
		scope   string
		subject string
		body    string
		vec     []float32
	}
	docs := []docSpec{
		{"m01", "core", "reply_style", "Owner prefers concise direct replies without boilerplate", []float32{1, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
		{"m02", "core", "timezone", "Home timezone is Asia/Hong_Kong GMT+8", []float32{0, 1, 0, 0, 0, 0, 0, 0, 0, 0}},
		{"m03", "work", "git_flow", "Always use task branch with DCO sign-off and PR against main", []float32{0, 0, 1, 0, 0, 0, 0, 0, 0, 0}},
		{"m04", "core", "coffee", "Drinks iced Americano without sugar every morning", []float32{0, 0, 0, 1, 0, 0, 0, 0, 0, 0}},
		{"m05", "infra", "containers", "Uses Podman on macOS instead of Docker Desktop for local Go tests", []float32{0, 0, 0, 0, 1, 0, 0, 0, 0, 0}},
		{"m06", "core", "quiet_hours", "Do not send non-urgent notifications after midnight until 8am", []float32{0, 0, 0, 0, 0, 1, 0, 0, 0, 0}},
		{"m07", "work", "db_parity", "Every schema migration must keep PostgreSQL and SQLite parity", []float32{0, 0, 0, 0, 0, 0, 1, 0, 0, 0}},
		{"m08", "life", "location", "我住喺香港島，鍾意涼爽天氣", []float32{0, 0, 0, 0, 0, 0, 0, 1, 0, 0}},
		{"m09", "core", "language", "對話用自然港式廣東話，技術名詞保持英文", []float32{0, 0, 0, 0, 0, 0, 0, 0, 1, 0}},
		{"m10", "work", "security", "Never put plaintext secrets in browser localStorage or GET responses", []float32{0, 0, 0, 0, 0, 0, 0, 0, 0, 1}},
	}
	vecByText := map[string][]float32{}
	for i, d := range docs {
		if _, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
			OwnerID: "eval-owner", DeviceID: "eval", ClientMutationID: fmt.Sprintf("eval-doc-%d", i),
			Actor: "eval-owner", Operation: contracts.MutationCreate, MemoryID: d.id,
			RecordType: contracts.ClaimRecordPreference, ClaimStatus: contracts.ClaimSupported,
			VerificationState: contracts.VerifyUserVerified, DataClass: contracts.DataClassPersonal,
			Scope: d.scope, Subject: d.subject, ContentBody: d.body, SourceType: "companion_explicit",
		}); err != nil {
			t.Fatal(err)
		}
		vecByText[d.body] = d.vec
	}

	type evalCase struct {
		query       string
		wantID      string
		queryVec    []float32
		crossScript bool
	}
	cases := []evalCase{
		// 10 lexical CJK / English / mixed cases (BM25 + Hybrid should both hit)
		{"concise direct replies", "m01", docs[0].vec, false},
		{"Asia/Hong_Kong timezone", "m02", docs[1].vec, false},
		{"DCO sign-off PR", "m03", docs[2].vec, false},
		{"iced Americano", "m04", docs[3].vec, false},
		{"Podman macOS Go tests", "m05", docs[4].vec, false},
		{"midnight notifications", "m06", docs[5].vec, false},
		{"PostgreSQL SQLite parity", "m07", docs[6].vec, false},
		{"香港島天氣", "m08", docs[7].vec, false},
		{"港式廣東話 技術名詞", "m09", docs[8].vec, false},
		{"plaintext secrets localStorage", "m10", docs[9].vec, false},
		// 10 cross-script Cantonese <-> English paraphrase cases (zero lexical overlap -> Hybrid RRF rescues!)
		{"我平時鍾意點覆唔好咁長氣", "m01", docs[0].vec, true},
		{"我而家喺邊個時區", "m02", docs[1].vec, true},
		{"提交程式碼合併流程規矩", "m03", docs[2].vec, true},
		{"朝早飲咩提神走甜", "m04", docs[3].vec, true},
		{"部蘋果機點樣用容器跑測試", "m05", docs[4].vec, true},
		{"半夜唔好嘈醒我靜音設定", "m06", docs[5].vec, true},
		{"兩個資料庫結構要保持一致", "m07", docs[6].vec, true},
		{"where do I live and weather preference", "m08", docs[7].vec, true},
		{"preferred chat language and jargon style", "m09", docs[8].vec, true},
		{"瀏覽器儲存機密金鑰安全規範", "m10", docs[9].vec, true},
	}
	for _, tc := range cases {
		vecByText[tc.query] = tc.queryVec
	}

	embStore := NewMemoryEmbeddingStore(db)
	if err := embStore.SaveSettings(ctx, MemoryEmbeddingSettings{
		OwnerID: "eval-owner", Enabled: true, Model: "pool/local-embed", MinSimilarity: 0.35,
	}); err != nil {
		t.Fatal(err)
	}
	client := &stubEmbeddingClient{vectors: vecByText}
	rep, err := embStore.BackfillOwnerClaims(ctx, "eval-owner", ledger, client, 50)
	if err != nil || rep.Embedded != len(docs) {
		t.Fatalf("BackfillOwnerClaims = %+v (%v), want %d embedded", rep, err, len(docs))
	}

	bm25Hits, hybridHits, crossBM25, crossHybrid := 0, 0, 0, 0
	for _, tc := range cases {
		bm25Notes, err := BuildSharedMemoryContextNotesForQuery(ctx, SharedMemoryContextConfig{
			Ledger: ledger, OwnerID: "eval-owner", ModelRoute: "pool/local-fast",
		}, tc.query)
		if err != nil {
			t.Fatalf("BM25 query %q failed: %v", tc.query, err)
		}
		bm25Hit := len(bm25Notes) > 0 && strings.Contains(bm25Notes[0], "id="+tc.wantID)
		if bm25Hit {
			bm25Hits++
			if tc.crossScript {
				crossBM25++
			}
		}

		hybNotes, err := BuildSharedMemoryContextNotesForQuery(ctx, SharedMemoryContextConfig{
			Ledger: ledger, OwnerID: "eval-owner", ModelRoute: "pool/local-fast",
			Embeddings: embStore, EmbeddingClient: client,
		}, tc.query)
		if err != nil {
			t.Fatalf("Hybrid query %q failed: %v", tc.query, err)
		}
		hybHit := len(hybNotes) > 0 && strings.Contains(hybNotes[0], "id="+tc.wantID)
		if hybHit {
			hybridHits++
			if tc.crossScript {
				crossHybrid++
			}
		}
	}

	t.Logf("20-case bilingual eval: BM25=%d/20 (cross-script=%d/10), Hybrid RRF=%d/20 (cross-script=%d/10)",
		bm25Hits, crossBM25, hybridHits, crossHybrid)
	if hybridHits < 19 {
		t.Fatalf("Hybrid RRF recall too low: %d/20", hybridHits)
	}
	if crossHybrid <= crossBM25+5 {
		t.Fatalf("expected Hybrid RRF to substantially lift cross-script recall over BM25: hybrid=%d bm25=%d", crossHybrid, crossBM25)
	}
}
