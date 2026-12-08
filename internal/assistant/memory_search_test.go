package assistant

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestTokenizeBilingualAndCleanRetrievalQuery(t *testing.T) {
	tests := []struct {
		input string
		want  []string
	}{
		{"香港", []string{"香港"}},
		{"記憶", []string{"記憶"}},
		{"我住喺香港島", []string{"我住", "住喺", "喺香", "香港", "港島"}},
		{"concise Cantonese", []string{"concise", "cantonese"}},
	}
	for _, test := range tests {
		if got := TokenizeBilingual(test.input); !reflect.DeepEqual(got, test.want) {
			t.Errorf("TokenizeBilingual(%q) = %v, want %v", test.input, got, test.want)
		}
	}
	if cleaned, ok := CleanRetrievalQuery("請記住 ```secret code``` 香港 https://example.invalid/x"); !ok || cleaned == "" {
		t.Fatalf("clean query = %q, %v", cleaned, ok)
	}
	for _, input := range []string{"ok", "收到", "👍", "/status"} {
		if cleaned, ok := CleanRetrievalQuery(input); ok || cleaned != "" {
			t.Errorf("CleanRetrievalQuery(%q) = %q, %v", input, cleaned, ok)
		}
	}
	if cleaned, ok := CleanRetrievalQuery("香港"); !ok || cleaned != "香港" {
		t.Errorf("CJK query = %q, %v", cleaned, ok)
	}
}

func TestBilingualSearchSQLiteAndMemory(t *testing.T) {
	ctx := context.Background()
	db, _, err := OpenDatabase(ctx, filepath.Join(t.TempDir(), "assistant.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sqlLedger, err := NewSQLLedger(db)
	if err != nil {
		t.Fatal(err)
	}
	memoryLedger := NewMemoryLedger()
	for _, ledger := range []SharedMemoryStore{memoryLedger, sqlLedger} {
		for i, seed := range []contracts.MemoryMutationRequest{
			{MemoryID: "personal", Scope: "personal", Subject: "personal memory", ContentBody: "I like concise replies with red apples."},
			{MemoryID: "hongkong", Scope: "personal", Subject: "香港生活", ContentBody: "我住喺香港島"},
			{MemoryID: "memory", Scope: "personal", Subject: "記憶", ContentBody: "記憶偏好"},
			{MemoryID: "mixed", Scope: "personal", Subject: "回覆風格", ContentBody: "精簡 concise 回覆"},
			{MemoryID: "multi", Scope: "personal", Subject: "topic", ContentBody: "alpha unrelated beta"},
			{MemoryID: "irrelevant", Scope: "personal", Subject: "other", ContentBody: "green pears"},
		} {
			seed.OwnerID, seed.DeviceID, seed.Actor = "owner", "device", "owner"
			seed.ClientMutationID = fmt.Sprintf("seed-%d", i)
			seed.Operation, seed.RecordType, seed.ClaimStatus = contracts.MutationCreate, contracts.ClaimRecordFact, contracts.ClaimSupported
			seed.VerificationState, seed.DataClass = contracts.VerifyUserVerified, contracts.DataClassPersonal
			seed.SourceType = "companion_explicit"
			if _, err := ledger.ApplyMutation(ctx, seed); err != nil {
				t.Fatal(err)
			}
		}
		for i, test := range []struct{ query, want string }{
			{"香港", "hongkong"}, {"記憶", "memory"}, {"香港島", "hongkong"},
			{"精簡 concise 回覆", "mixed"}, {"alpha beta", "multi"},
		} {
			resp, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
				RequestID: fmt.Sprintf("query-%d", i), OwnerID: "owner", Purpose: "assistant_context",
				ModelRoute: "local", Keyword: test.query, MaxItems: 5,
			})
			if err != nil || len(resp.Items) == 0 || resp.Items[0].MemoryID != test.want {
				t.Fatalf("search %q: %+v, %v (expected %s)", test.query, resp, err, test.want)
			}
		}
	}
}
