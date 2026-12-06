package assistant

import (
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestPersonaTemplateLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "base.md")
	active := ""
	start := func() *Server {
		srv := NewServerWithOptions(NewMemoryStore(), NewMemoryLedger(), "", map[string]DeviceIdentity{
			"owner": {OwnerID: "owner", Role: "user"}, "foreign": {OwnerID: "other", Role: "user"}, "worker": {OwnerID: "owner", Role: "worker"},
		}, nil)
		srv.SetPersonaStore(path, "owner", func(content string) { active = content })
		return srv
	}
	srv := start()
	call := func(identity, method, suffix, body string, status int) string {
		t.Helper()
		r := httptest.NewRequest(method, "/v1/persona/templates"+suffix, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+identity)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s %s: got %d %s, want %d", method, suffix, w.Code, w.Body.String(), status)
		}
		return w.Body.String()
	}
	call("owner", "POST", "", `{"name":"brief","content":"first"}`, 201)
	call("owner", "POST", "", `{"name":"brief","content":"duplicate"}`, 409)
	call("owner", "PUT", "/brief", `{"content":"second"}`, 200)
	srv = start()
	call("foreign", "GET", "", "", 403)
	call("worker", "DELETE", "/brief", "", 403)
	apply := func(version, expected string, status int) {
		call("owner", "POST", "/brief/versions/"+version+"/apply", `{"expected_sha256":"`+expected+`"}`, status)
	}
	apply("2", personaDigest(""), 200)
	apply("1", personaDigest(""), 409)
	if active != "second" {
		t.Fatal("stale apply changed live persona")
	}
	apply("1", personaDigest("second"), 200)
	call("owner", "DELETE", "/brief/versions/2", "", 204)
	call("owner", "PUT", "/brief", `{"content":"third"}`, 200)
	var history personaTemplate
	if err := json.Unmarshal([]byte(call("owner", "GET", "/brief", "", 200)), &history); err != nil {
		t.Fatal(err)
	}
	if len(history.Versions) != 2 || history.Versions[0] != (personaVersion{1, "first"}) || history.Versions[1] != (personaVersion{3, "third"}) {
		t.Fatalf("unexpected history %+v", history)
	}
	apply("2", personaDigest("first"), 404)
	call("owner", "DELETE", "/brief", "", 204)
	call("owner", "GET", "/brief", "", 404)
	doc, err := ReadPrivatePersonaDoc(path)
	if err != nil || doc.Content != "first" || active != "first" {
		t.Fatalf("rollback: %+v, %v, active %q", doc, err, active)
	}
}
