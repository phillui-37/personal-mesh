package assistant

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestManagedDeviceLifecycle(t *testing.T) {
	dir := t.TempDir()
	tokens := map[string]DeviceIdentity{
		"caller":  {OwnerID: "owner", DeviceID: "console", Role: "user"},
		"agent":   {OwnerID: "owner", DeviceID: "edge-worker", Role: "worker"},
		"foreign": {OwnerID: "other", DeviceID: "other-console", Role: "user"},
	}
	cfg := []DeviceTokenConfig{{DeviceID: "edge-worker", OwnerID: "owner", Role: "worker", DeviceProfile: contracts.DeviceProfile{Name: "Configured"}}}
	open := func(owner string) *Server {
		srv := NewServerWithOptions(NewMemoryStore(), NewMemoryLedger(), "legacy", tokens, nil)
		if err := srv.ConfigureDeviceProfiles(dir, owner, cfg, map[string]string{"edge": ""}); err != nil {
			t.Fatal(err)
		}
		return srv
	}
	srv := open("owner")
	const base = "/v1/devices/managed"
	call := func(method, path, caller, body string, code int) string {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+caller)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != code {
			t.Fatalf("%s %s: %d, want %d: %s", method, path, rec.Code, code, rec.Body.String())
		}
		return rec.Body.String()
	}
	list := func() map[string]DeviceInfo {
		t.Helper()
		var snap DeviceFleetSnapshot
		if err := json.Unmarshal([]byte(call("GET", "/v1/devices", "caller", "", 200)), &snap); err != nil {
			t.Fatal(err)
		}
		result := map[string]DeviceInfo{}
		for _, d := range snap.Devices {
			result[d.ID] = d
		}
		return result
	}
	for _, caller := range []string{"legacy", "foreign", "agent"} {
		call("POST", base, caller, `{"device_id":"added"}`, 403)
	}
	for _, body := range []string{`{"device_id":"../node"}`, `{"device_id":"added","ip":"https://example.org"}`, `{"device_id":"added","os":"macos","aur_helpers":["yay"]}`, `{"device_id":"added","role":"worker"}`, `{"device_id":"added","worker_capabilities":{"sandbox_runtime":"host"}}`} {
		call("POST", base, "caller", body, 400)
	}
	call("POST", base, "caller", `{"device_id":"edge-worker"}`, 409)
	call("POST", base, "caller", `{"device_id":"added","ip":"2001:db8::1"}`, 201)
	call("PUT", base+"/edge-worker", "caller", `{"os":"linux","linux_distro":"arch","package_managers":["pacman","Pacman"],"aur_helpers":["yay"],"name":"Edited"}`, 200)
	call("POST", base+"/edge-worker/detach", "caller", "", 200)
	srv = open("owner")
	info := list()["edge-worker"]
	if info.Name != "Edited" || !info.CodeWorker || info.Role != "worker" || !info.Detached || !info.Managed || info.UpdatedAt == nil || strings.Join(info.PackageManagers, ",") != "pacman" || strings.Join(info.AURHelpers, ",") != "yay" {
		t.Fatalf("merged device %+v", info)
	}
	if !srv.RouteDetached("edge") {
		t.Fatal("detached worker retained route")
	}
	if _, err := srv.SelectAttachedWorker(nil); err == nil {
		t.Fatal("unrestricted default dispatch")
	}
	if _, err := srv.SelectAttachedWorker(map[string]string{"node": "edge"}); err == nil {
		t.Fatal("explicit selection accepted detached route")
	}
	cfg = append(cfg, DeviceTokenConfig{DeviceID: "spare", OwnerID: "owner", Role: "worker"})
	srv = open("owner")
	original := map[string]string{"os": "linux"}
	selected, err := srv.SelectAttachedWorker(original)
	if err != nil || selected["node"] != "spare" || selected["os"] != "linux" || original["node"] != "" {
		t.Fatalf("unexpected attached worker selector %v, error %v", selected, err)
	}
	file, err := os.Stat(filepath.Join(dir, "devices.json"))
	if err != nil || file.Mode().Perm() != 0600 {
		t.Fatalf("overlay permissions: %v %v", file, err)
	}
	call("POST", base+"/edge-worker/attach", "caller", "", 200)
	if sel, err := srv.SelectAttachedWorker(nil); err != nil || sel != nil || srv.RouteDetached("edge") {
		t.Fatal("reattachment did not restore scheduling")
	}
	call("DELETE", base+"/edge-worker", "caller", "", 200)
	if d := list()["edge-worker"]; d.Name != "Configured" || d.Managed || !d.CodeWorker {
		t.Fatalf("failed to restore config: %+v", d)
	}
	if list()["added"].IP != "2001:db8::1" {
		t.Fatal("missing persisted device")
	}
	call("DELETE", base+"/added", "caller", "", 200)
	if _, ok := list()["added"]; ok {
		t.Fatal("deleted device remains")
	}
	cfg = append(cfg, DeviceTokenConfig{DeviceID: "foreign-node", OwnerID: "other", Role: "worker"})
	srv = open("owner")
	call("POST", base, "caller", `{"device_id":"another"}`, 403)
}
