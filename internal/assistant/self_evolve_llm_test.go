package assistant_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/phillui-37/personal-mesh/internal/assistant"
)

func TestLLMSleepConsolidatorETLValidationAndFallback(t *testing.T) {
	entry := assistant.SelfEvolveDiaryEntry{ID: "diary-known", DiaryDate: "2026-12-06", Content: "Owner prefers concise summaries."}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&request)
		if !strings.Contains(request.Messages[1].Content, "<diary_entries>") {
			t.Error("expected diary XML wrapper")
		}
		content, _ := json.Marshal(map[string]any{
			"drop_entry_ids": []string{entry.ID},
			"persona_notes":  map[string]any{"diary_summary": "Concise preference.", "observations": []string{"- Prefers concise summaries."}, "source_diary_ids": []string{entry.ID, "diary-fabricated"}},
			"world_memory":   []any{map[string]any{"scope": "core", "subject": "summary_style", "statement": "Owner prefers concise summaries.", "source_diary_ids": []string{entry.ID}}},
		})
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": map[string]string{"content": string(content)}}}})
	}))
	defer server.Close()
	consolidator := assistant.NewLLMSleepConsolidator(server.URL, "", func() string { return "pool/local-fast" }, nil, server.Client())
	results, err := consolidator.Consolidate(context.Background(), assistant.SelfEvolvePersonaState{}, []assistant.SelfEvolveDiaryEntry{entry})
	if err != nil || len(results) != 2 || results[0].TargetLayer != "persona_notes" || results[1].TargetLayer != "world_memory" || len(results[0].SourceDiaryIDs) != 1 {
		t.Fatalf("unexpected validated ETL output: %+v (%v)", results, err)
	}

	statusServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }))
	defer statusServer.Close()
	fallback := assistant.NewLLMSleepConsolidator(statusServer.URL, "", func() string { return "pool/local-fast" }, nil, statusServer.Client())
	fallbackResults, err := fallback.Consolidate(context.Background(), assistant.SelfEvolvePersonaState{}, []assistant.SelfEvolveDiaryEntry{entry})
	if err != nil || len(fallbackResults) != 1 {
		t.Fatalf("expected rule fallback: %+v (%v)", fallbackResults, err)
	}
}
