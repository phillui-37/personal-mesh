package companion

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestLocalMemoriesTagsAndQueryFilters(t *testing.T) {
	store, err := NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	client := NewClient("http://127.0.0.1:1", "tok", time.Second)
	daemon := NewDaemon(Config{
		OwnerID:  "owner-1",
		DeviceID: "dev-1",
		Actor:    "owner-1",
	}, store, client)
	srv := NewServer(daemon)

	postMem := func(body map[string]any) {
		t.Helper()
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/local/memories?sync=true", bytes.NewReader(raw))
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted && rec.Code != http.StatusOK {
			t.Fatalf("POST /local/memories status=%d body=%s", rec.Code, rec.Body.String())
		}
	}

	postMem(map[string]any{
		"operation":    "create",
		"scope":        "infra",
		"subject":      "VPS DB",
		"record_type":  "fact",
		"tags":         []string{"#Postgres", "VPS", "postgres"},
		"content_body": "Daily vacuum runs at 04:45",
	})
	postMem(map[string]any{
		"operation":    "create",
		"scope":        "daily",
		"subject":      "Tea",
		"record_type":  "preference",
		"tags":         []string{"drinks"},
		"content_body": "Prefers oolong tea",
	})

	getMems := func(query string) []MemoryView {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/local/memories"+query, nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /local/memories%s status=%d", query, rec.Code)
		}
		var out struct {
			Memories []MemoryView `json:"memories"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out.Memories
	}

	all := getMems("")
	if len(all) != 2 {
		t.Fatalf("expected 2 memories, got %d", len(all))
	}
	byTag := getMems("?tag=postgres")
	if len(byTag) != 1 || byTag[0].Subject != "VPS DB" || len(byTag[0].Tags) != 2 {
		t.Fatalf("expected 1 memory for tag=postgres, got %+v", byTag)
	}
	bySearch := getMems("?q=oolong")
	if len(bySearch) != 1 || bySearch[0].Subject != "Tea" {
		t.Fatalf("expected 1 memory for q=oolong, got %+v", bySearch)
	}
	byType := getMems("?record_type=preference")
	if len(byType) != 1 || byType[0].Subject != "Tea" {
		t.Fatalf("expected 1 memory for record_type=preference, got %+v", byType)
	}
}
