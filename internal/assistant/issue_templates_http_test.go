package assistant

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestIssueTemplatesHTTP_LifecycleAndAuth(t *testing.T) {
	store := NewMemoryStore()
	tokens := map[string]DeviceIdentity{
		"tok-owner": {OwnerID: "owner-1", DeviceID: "dev-1", Role: "user"},
		"tok-other": {OwnerID: "owner-2", DeviceID: "dev-2", Role: "user"},
	}
	srv := NewServerWithOptions(store, NewMemoryLedger(), "", tokens, nil)
	tplStore := NewIssueTemplateStore(nil)
	srv.SetIssueTemplateStore(tplStore, "owner-1")

	// 1. Unauthenticated / non-owner rejected fail closed.
	reqNoAuth := httptest.NewRequest(http.MethodGet, "/v1/cockpit/github/issue-templates", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, reqNoAuth)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}
	reqOther := httptest.NewRequest(http.MethodGet, "/v1/cockpit/github/issue-templates", nil)
	reqOther.Header.Set("Authorization", "Bearer tok-other")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqOther)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for other owner, got %d", rec.Code)
	}

	// 2. GET seeds defaults and returns 3 templates.
	reqList := httptest.NewRequest(http.MethodGet, "/v1/cockpit/github/issue-templates", nil)
	reqList.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqList)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET status=%d body=%s", rec.Code, rec.Body.String())
	}
	var listRes struct {
		Templates      []IssueTemplate `json:"templates"`
		DefaultsSeeded bool            `json:"defaults_seeded"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listRes); err != nil {
		t.Fatal(err)
	}
	if !listRes.DefaultsSeeded || len(listRes.Templates) != 3 {
		t.Fatalf("expected seeded=true and 3 templates, got %+v", listRes)
	}

	// 3. POST creates a repo-scoped template; duplicate returns 409.
	createPayload := map[string]any{
		"slug":           "custom-bug",
		"name":           "Custom App Bug",
		"description":    "Custom app bug template",
		"repo_scope":     "example/app",
		"title_prefix":   "fix(app): ",
		"default_labels": []string{"bug", "app"},
		"body_template":  "## Summary\n",
		"enabled":        true,
		"sort_order":     5,
	}
	rawCreate, _ := json.Marshal(createPayload)
	reqCreate := httptest.NewRequest(http.MethodPost, "/v1/cockpit/github/issue-templates", bytes.NewReader(rawCreate))
	reqCreate.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqCreate)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST status=%d body=%s", rec.Code, rec.Body.String())
	}
	var created IssueTemplate
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}

	// Duplicate POST -> 409 Conflict.
	reqDup := httptest.NewRequest(http.MethodPost, "/v1/cockpit/github/issue-templates", bytes.NewReader(rawCreate))
	reqDup.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqDup)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 on duplicate, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 4. Filter ?repo=example/app&enabled=true includes global + repo-scoped (4 total).
	reqFilter := httptest.NewRequest(http.MethodGet, "/v1/cockpit/github/issue-templates?repo=example/app&enabled=true", nil)
	reqFilter.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqFilter)
	if rec.Code != http.StatusOK {
		t.Fatalf("filtered GET status=%d", rec.Code)
	}
	var filtered struct {
		Templates []IssueTemplate `json:"templates"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &filtered)
	if len(filtered.Templates) != 4 {
		t.Fatalf("expected 4 filtered templates, got %d", len(filtered.Templates))
	}

	// 5. PUT updates existing template; missing ID -> 404.
	createPayload["name"] = "Custom App Bug v2"
	rawPut, _ := json.Marshal(createPayload)
	reqPut := httptest.NewRequest(http.MethodPut, "/v1/cockpit/github/issue-templates/"+created.ID, bytes.NewReader(rawPut))
	reqPut.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqPut)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT status=%d body=%s", rec.Code, rec.Body.String())
	}
	reqPutMissing := httptest.NewRequest(http.MethodPut, "/v1/cockpit/github/issue-templates/igt_0000000000000000", bytes.NewReader(rawPut))
	reqPutMissing.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqPutMissing)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on missing PUT, got %d", rec.Code)
	}

	// 6. DELETE removes created template, then delete built-ins and POST reset-defaults restores them.
	reqDel := httptest.NewRequest(http.MethodDelete, "/v1/cockpit/github/issue-templates/"+created.ID, nil)
	reqDel.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqDel)
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE status=%d body=%s", rec.Code, rec.Body.String())
	}
	for _, it := range listRes.Templates {
		dReq := httptest.NewRequest(http.MethodDelete, "/v1/cockpit/github/issue-templates/"+it.ID, nil)
		dReq.Header.Set("Authorization", "Bearer tok-owner")
		dRec := httptest.NewRecorder()
		srv.ServeHTTP(dRec, dReq)
		if dRec.Code != http.StatusOK {
			t.Fatalf("DELETE default %s status=%d", it.ID, dRec.Code)
		}
	}
	reqReset := httptest.NewRequest(http.MethodPost, "/v1/cockpit/github/issue-templates/reset-defaults", bytes.NewReader([]byte(`{}`)))
	reqReset.Header.Set("Authorization", "Bearer tok-owner")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, reqReset)
	if rec.Code != http.StatusOK {
		t.Fatalf("reset-defaults status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resetRes struct {
		Restored  int             `json:"restored"`
		Templates []IssueTemplate `json:"templates"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &resetRes)
	if resetRes.Restored != 3 || len(resetRes.Templates) != 3 {
		t.Fatalf("unexpected reset-defaults response: %+v", resetRes)
	}
}
