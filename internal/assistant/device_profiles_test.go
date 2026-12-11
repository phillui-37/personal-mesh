package assistant

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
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
	if _, err := srv.SelectAttachedWorker(context.Background(), nil); err == nil {
		t.Fatal("unrestricted default dispatch")
	}
	if _, err := srv.SelectAttachedWorker(context.Background(), map[string]string{"node": "edge"}); err == nil {
		t.Fatal("explicit selection accepted detached route")
	}
	cfg = append(cfg, DeviceTokenConfig{DeviceID: "spare", OwnerID: "owner", Role: "worker", WorkerLabels: map[string]string{"os": "linux"}})
	srv = open("owner")
	original := map[string]string{"os": "linux"}
	selected, err := srv.SelectAttachedWorker(context.Background(), original)
	if err != nil || selected["node"] != "spare" || selected["os"] != "linux" || original["node"] != "" {
		t.Fatalf("unexpected attached worker selector %v, error %v", selected, err)
	}
	file, err := os.Stat(filepath.Join(dir, "devices.json"))
	if err != nil {
		t.Fatalf("stat overlay: %v", err)
	}
	if runtime.GOOS != "windows" && file.Mode().Perm() != 0600 {
		t.Fatalf("overlay permissions: %o (want 0600)", file.Mode().Perm())
	}
	call("POST", base+"/edge-worker/attach", "caller", "", 200)
	if sel, err := srv.SelectAttachedWorker(context.Background(), nil); err != nil || sel != nil || srv.RouteDetached("edge") {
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

func TestSelectAttachedWorkerIgnoresMetadataOnlyDetach(t *testing.T) {
	srv := NewServerWithOptions(NewMemoryStore(), NewMemoryLedger(), "", nil, nil)
	if err := srv.ConfigureDeviceProfiles(t.TempDir(), "owner", nil, nil); err != nil {
		t.Fatal(err)
	}
	srv.profiles.entries["metadata-only"] = contracts.DeviceProfileInfo{Detached: true}
	for _, selector := range []map[string]string{nil, {"os": "linux"}} {
		got, err := srv.SelectAttachedWorker(context.Background(), selector)
		if err != nil || !maps.Equal(got, selector) || (got == nil) != (selector == nil) {
			t.Fatalf("selector %v: got %v, error %v", selector, got, err)
		}
	}
}

func TestSelectAttachedWorkerMatchesEveryLabel(t *testing.T) {
	srv := NewServerWithOptions(NewMemoryStore(), NewMemoryLedger(), "", nil, nil)
	devices := []DeviceTokenConfig{
		{DeviceID: "first-worker", OwnerID: "owner", Role: "worker", WorkerLabels: map[string]string{"os": "windows", "coding": "true"}},
		{DeviceID: "second-worker", OwnerID: "owner", Role: "worker", WorkerLabels: map[string]string{"os": "linux"}},
		{DeviceID: "third-worker", OwnerID: "owner", Role: "worker", WorkerLabels: map[string]string{"os": "linux", "coding": "true"}},
	}
	routes := map[string]string{"first": "", "second": "", "third": "", "detached": ""}
	if err := srv.ConfigureDeviceProfiles(t.TempDir(), "owner", devices, routes); err != nil {
		t.Fatal(err)
	}
	srv.profiles.entries["detached"] = contracts.DeviceProfileInfo{Detached: true}
	selector := map[string]string{"os": "linux", "coding": "true"}
	want := map[string]string{"node": "third", "os": "linux", "coding": "true"}
	got, err := srv.SelectAttachedWorker(context.Background(), selector)
	if err != nil || !maps.Equal(got, want) || len(selector) != 2 {
		t.Fatalf("got %v, error %v, original %v, want %v", got, err, selector, want)
	}
	if got, err := srv.SelectAttachedWorker(context.Background(), map[string]string{"os": "linux", "coding": ""}); err == nil {
		t.Fatalf("accepted a worker without the requested coding label: %v", got)
	}
}

func TestFleetReadKeepsOwnerWhenProfilesDisabled(t *testing.T) {
	tokens := map[string]DeviceIdentity{
		"caller": {OwnerID: "owner", DeviceID: "console", Role: "user"},
		"agent":  {OwnerID: "other", DeviceID: "foreign-node", Role: "worker"},
	}
	srv := NewServerWithOptions(NewMemoryStore(), NewMemoryLedger(), "", tokens, nil)
	srv.SetDeviceStatusProvider(func(context.Context) (DeviceFleetSnapshot, error) {
		return DeviceFleetSnapshot{Devices: []DeviceInfo{{ID: "console"}}}, nil
	}, "owner")
	devices := []DeviceTokenConfig{{DeviceID: "foreign-node", OwnerID: "other", Role: "worker"}}
	if err := srv.ConfigureDeviceProfiles(t.TempDir(), "owner", devices, nil); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path, caller string
		status               int
	}{
		{http.MethodGet, "/v1/devices", "caller", http.StatusOK},
		{http.MethodGet, "/v1/devices", "agent", http.StatusForbidden},
		{http.MethodPost, "/v1/devices/managed", "caller", http.StatusForbidden},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(`{"device_id":"new-device"}`))
		req.Header.Set("Authorization", "Bearer "+tc.caller)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Errorf("%s %s as %s: got %d, want %d", tc.method, tc.path, tc.caller, rec.Code, tc.status)
		}
	}
}

func TestSelectAttachedWorkerUsesConfiguredNodeLabels(t *testing.T) {
	srv := NewServerWithOptions(NewMemoryStore(), NewMemoryLedger(), "", nil, nil)
	devices := []DeviceTokenConfig{
		{DeviceID: "edge-worker", OwnerID: "owner", Role: "worker", WorkerLabels: map[string]string{"node": "edge"}},
		{DeviceID: "reserve-worker", OwnerID: "owner", Role: "worker", WorkerLabels: map[string]string{"node": "reserve", "os": "linux"}},
		{DeviceID: "shared-worker", OwnerID: "owner", Role: "worker", WorkerLabels: map[string]string{"node": "edge", "os": "linux"}},
	}
	if err := srv.ConfigureDeviceProfiles(t.TempDir(), "owner", devices, nil); err != nil {
		t.Fatal(err)
	}
	srv.profiles.entries["edge-worker"] = contracts.DeviceProfileInfo{Detached: true}
	if !srv.RouteDetached("edge") {
		t.Fatal("configured node label retained its route")
	}
	for _, node := range []string{"edge", "edge-worker"} {
		if _, err := srv.SelectAttachedWorker(context.Background(), map[string]string{"node": node}); err == nil {
			t.Errorf("accepted explicit selection for detached node %q", node)
		}
	}
	want := map[string]string{"node": "reserve", "os": "linux"}
	if got, err := srv.SelectAttachedWorker(context.Background(), map[string]string{"os": "linux"}); err != nil || !maps.Equal(got, want) {
		t.Fatalf("selected %v, error %v, want %v", got, err, want)
	}
	// A second device sharing the detached node must also be skipped.
	srv.profiles.entries["reserve-worker"] = contracts.DeviceProfileInfo{Detached: true}
	if got, err := srv.SelectAttachedWorker(context.Background(), map[string]string{"os": "linux"}); err == nil {
		t.Fatalf("selected a shared detached node: %v", got)
	}
}

func TestManageDeviceRejectsDetachOfUnmappedDiscoveredWorker(t *testing.T) {
	tokens := map[string]DeviceIdentity{"caller": {OwnerID: "owner", DeviceID: "console", Role: "user"}}
	srv := NewServerWithOptions(NewMemoryStore(), NewMemoryLedger(), "", tokens, nil)
	dir := t.TempDir()
	if err := srv.ConfigureDeviceProfiles(dir, "owner", nil, nil); err != nil {
		t.Fatal(err)
	}
	srv.SetDeviceStatusProvider(func(context.Context) (DeviceFleetSnapshot, error) {
		return DeviceFleetSnapshot{Devices: []DeviceInfo{{ID: "discovered", Role: "worker"}}}, nil
	}, "owner")
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{http.MethodGet, "/v1/devices", http.StatusOK},
		{http.MethodPost, "/v1/devices/managed/discovered/detach", http.StatusConflict},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("Authorization", "Bearer caller")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Fatalf("%s %s: got %d, want %d: %s", tc.method, tc.path, rec.Code, tc.status, rec.Body.String())
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "devices.json")); !os.IsNotExist(err) {
		t.Fatalf("rejected detach wrote an overlay: %v", err)
	}
}

func TestDetachRefreshesFleetBeforeChangingMetadataProfile(t *testing.T) {
	tokens := map[string]DeviceIdentity{"caller": {OwnerID: "owner", DeviceID: "console", Role: "user"}}
	srv := NewServerWithOptions(NewMemoryStore(), NewMemoryLedger(), "", tokens, nil)
	dir := t.TempDir()
	if err := srv.ConfigureDeviceProfiles(dir, "owner", nil, nil); err != nil {
		t.Fatal(err)
	}
	var fleet DeviceFleetSnapshot
	srv.SetDeviceStatusProvider(func(context.Context) (DeviceFleetSnapshot, error) { return fleet, nil }, "owner")
	call := func(method, path, body string, want int) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer caller")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s %s: got %d, want %d", method, path, rec.Code, want)
		}
	}
	call("POST", "/v1/devices/managed", `{"device_id":"discovered"}`, 201)
	call("GET", "/v1/devices", "", 200)
	fleet.Devices = []DeviceInfo{{ID: "discovered", CodeWorker: true}}
	call("POST", "/v1/devices/managed/discovered/detach", "", 409)
	// Reload the overlay after the run ages out of Dagu's history.
	call("GET", "/v1/devices", "", 200)
	fleet = DeviceFleetSnapshot{daguDiscovery: true}
	srv = NewServerWithOptions(NewMemoryStore(), NewMemoryLedger(), "", tokens, nil)
	if err := srv.ConfigureDeviceProfiles(dir, "owner", nil, nil); err != nil {
		t.Fatal(err)
	}
	srv.SetDeviceStatusProvider(func(context.Context) (DeviceFleetSnapshot, error) { return fleet, nil }, "owner")
	call("POST", "/v1/devices/managed/discovered/detach", "", 409)
	if srv.profiles.entries["discovered"].Detached {
		t.Fatal("unmapped worker was marked detached")
	}
}

func TestSelectionPrefersLiveMatchingWorker(t *testing.T) {
	srv := NewServerWithOptions(NewMemoryStore(), NewMemoryLedger(), "", nil, nil)
	var devices []DeviceTokenConfig
	for _, id := range []string{"detached", "first", "second"} {
		devices = append(devices, DeviceTokenConfig{DeviceID: id, OwnerID: "owner", Role: "worker", WorkerLabels: map[string]string{"os": "linux"}})
	}
	if err := srv.ConfigureDeviceProfiles(t.TempDir(), "owner", devices, nil); err != nil {
		t.Fatal(err)
	}
	srv.profiles.entries["detached"] = contracts.DeviceProfileInfo{Detached: true}
	srv.SetDeviceStatusProvider(func(context.Context) (DeviceFleetSnapshot, error) {
		return DeviceFleetSnapshot{Devices: []DeviceInfo{{ID: "first", Status: DeviceOffline}, {ID: "second", Status: DeviceIdle}}}, nil
	}, "owner")
	got, err := srv.SelectAttachedWorker(context.Background(), map[string]string{"os": "linux"})
	if err != nil || got["node"] != "second" {
		t.Fatalf("got %v, %v; want second", got, err)
	}
}
