package assistant

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

var profileID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$`)
var hostLabel = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$`)

type deviceProfiles struct {
	mu           sync.RWMutex
	path, owner  string
	base         map[string]contracts.DeviceProfile
	reserved     map[string]bool
	observed     map[string]bool // IDs in the most recent owner-scoped fleet snapshot
	nodes        []string        // Route labels first, followed by configured worker device IDs.
	workerLabels map[string]map[string]string
	routes       map[string]string
	entries      map[string]contracts.DeviceProfileInfo
}

type profileFile struct {
	Owner   string                                 `json:"owner_id"`
	Devices map[string]contracts.DeviceProfileInfo `json:"devices"`
}

// ConfigureDeviceProfiles loads the owner-scoped overlay before serving requests.
func (s *Server) ConfigureDeviceProfiles(dir, owner string, devices []DeviceTokenConfig, routes map[string]string) error {
	// The overlay and routing policy are shared across the fleet.
	for _, d := range devices {
		if strings.TrimSpace(d.OwnerID) != owner {
			owner = ""
			break
		}
	}
	p := &deviceProfiles{
		owner:        owner,
		base:         make(map[string]contracts.DeviceProfile),
		reserved:     make(map[string]bool),
		routes:       make(map[string]string),
		entries:      make(map[string]contracts.DeviceProfileInfo),
		workerLabels: make(map[string]map[string]string),
	}
	known := map[string]*DeviceInfo{}
	var workers []string
	for _, d := range devices {
		d.DeviceID = strings.TrimSpace(d.DeviceID)
		d.OwnerID = strings.TrimSpace(d.OwnerID)
		d.Role = strings.TrimSpace(d.Role)
		p.reserved[d.DeviceID] = true
		if d.OwnerID != owner || d.Role == "verifier" || d.Role == "scheduler" {
			continue
		}
		if err := validProfile(&d.DeviceProfile); err != nil {
			return fmt.Errorf("configured device %q: %w", d.DeviceID, err)
		}
		p.base[d.DeviceID] = d.DeviceProfile
		p.workerLabels[d.DeviceID] = maps.Clone(d.WorkerLabels)
		known[d.DeviceID] = &DeviceInfo{Role: d.Role}
		if d.CodeWorker || d.Role == "worker" {
			workers = append(workers, d.DeviceID)
		}
	}
	for route := range routes {
		id := matchRouteToDevice(known, route)
		p.routes[route] = id
		if !p.reserved[id] {
			p.base[id] = contracts.DeviceProfile{}
		}
	}
	slices.Sort(workers)
	p.nodes = append(slices.Sorted(maps.Keys(p.routes)), workers...)
	if dir != "" && owner != "" {
		p.path = filepath.Join(dir, "devices.json")
		raw, err := os.ReadFile(p.path)
		if err == nil {
			var file profileFile
			if err = json.Unmarshal(raw, &file); err != nil {
				return fmt.Errorf("load devices.json: %w", err)
			}
			if file.Owner != owner || file.Devices == nil {
				return errors.New("devices.json owner or device map invalid")
			}
			for id, entry := range file.Devices {
				if !profileID.MatchString(id) || validProfile(&entry.DeviceProfile) != nil {
					return errors.New("invalid device profile in devices.json")
				}
				entry.Managed = true
				p.entries[id] = entry
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	s.profiles = p
	return nil
}

func validProfile(p *contracts.DeviceProfile) error {
	if len(p.Name) > 128 || len(p.Notes) > 4096 || len(p.LinuxDistro) > 64 {
		return errors.New("device text too long")
	}
	if !slices.Contains([]string{"", "linux", "windows", "macos"}, p.OS) || (p.OS != "linux" && p.LinuxDistro != "") {
		return errors.New("invalid OS or Linux distribution")
	}
	if len(p.AURHelpers) > 0 && (p.OS != "linux" || !strings.EqualFold(p.LinuxDistro, "arch")) {
		return errors.New("AUR helpers require Arch Linux")
	}
	if p.IP != "" && net.ParseIP(p.IP) == nil {
		if len(p.IP) > 253 || strings.Trim(p.IP, "0123456789.") == "" {
			return errors.New("invalid IP or hostname")
		}
		for _, part := range strings.Split(p.IP, ".") {
			if !hostLabel.MatchString(part) {
				return errors.New("invalid hostname")
			}
		}
	}
	for _, list := range []*[]string{&p.PackageManagers, &p.AURHelpers, &p.ModelProviders, &p.HeadlessClients} {
		if len(*list) > 32 {
			return errors.New("too many tags")
		}
		seen := map[string]bool{}
		out := (*list)[:0]
		for _, tag := range *list {
			tag = strings.TrimSpace(tag)
			if len(tag) > 64 || !profileID.MatchString(tag) {
				return errors.New("invalid tag")
			}
			key := strings.ToLower(tag)
			if !seen[key] {
				out = append(out, tag)
				seen[key] = true
			}
		}
		*list = out
	}
	if c := p.WorkerCapabilities; c != nil {
		if !slices.Contains([]string{"", "docker", "podman", "none"}, c.SandboxRuntime) || !slices.Contains([]string{"", "worktree", "clone-branch-push-prune"}, c.GitWorkspaceMode) || c.MaxActiveRuns < 0 || c.MaxActiveRuns > 65535 {
			return errors.New("invalid worker capabilities")
		}
	}
	return nil
}

func (s *Server) mergeDeviceProfiles(snap *DeviceFleetSnapshot) {
	p := s.profiles
	if p == nil || p.owner == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	snap.Devices = slices.Clone(snap.Devices)
	seen := map[string]bool{}
	for i := range snap.Devices {
		d := &snap.Devices[i]
		seen[d.ID] = true
		if entry, ok := p.entries[d.ID]; ok {
			d.DeviceProfileInfo = entry
		} else {
			d.DeviceProfile = p.base[d.ID]
		}
	}
	p.observed = seen
	var added []DeviceInfo
	for id, entry := range p.entries {
		if !seen[id] && !p.reserved[id] {
			added = append(added, DeviceInfo{ID: id, Status: DeviceOffline, Health: "offline", DeviceProfileInfo: entry})
		}
	}
	sort.Slice(added, func(i, j int) bool { return added[i].ID < added[j].ID })
	snap.Devices = append(snap.Devices, added...)
}

func (p *deviceProfiles) save(next map[string]contracts.DeviceProfileInfo) error {
	dir := filepath.Dir(p.path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".devices-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(profileFile{Owner: p.owner, Devices: next})
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(f.Name(), p.path); err != nil {
		return err
	}
	p.entries = next
	return nil
}

func (s *Server) manageDevice(w http.ResponseWriter, r *http.Request) {
	fail := func(code int, msg string) { writeJSON(w, code, map[string]string{"error": msg}) }
	p := s.profiles
	actor, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity)
	if p == nil || !bound || p.owner == "" || actor.OwnerID != p.owner {
		fail(403, "device management requires owning principal")
		return
	}
	if p.path == "" {
		fail(503, "device state directory unavailable")
		return
	}
	id := r.PathValue("id")
	create := id == ""
	edit := create || r.Method == http.MethodPut
	var req *struct {
		DeviceID string `json:"device_id"`
		contracts.DeviceProfile
	}
	if edit {
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil || req == nil || dec.Decode(new(any)) != io.EOF {
			fail(400, "invalid device profile JSON")
			return
		}
		if create {
			id = req.DeviceID
		} else if req.DeviceID != "" && id != req.DeviceID {
			fail(400, "device ID is immutable")
			return
		}
		if err := validProfile(&req.DeviceProfile); err != nil {
			fail(400, err.Error())
			return
		}
	}
	if !profileID.MatchString(id) {
		fail(400, "invalid device ID")
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	entry, managed := p.entries[id]
	base, static := p.base[id]
	if create && (managed || static || p.observed[id] || p.reserved[id]) {
		fail(409, "device already exists")
		return
	}
	if !create && !static && ((!managed && !p.observed[id]) || p.reserved[id]) {
		fail(404, "unknown device")
		return
	}
	next := maps.Clone(p.entries)
	if r.Method == http.MethodDelete {
		delete(next, id)
	} else {
		if !managed {
			entry.DeviceProfile = base
		}
		if edit {
			entry.DeviceProfile = req.DeviceProfile
		} else {
			entry.Detached = strings.HasSuffix(r.URL.Path, "/detach")
		}
		now := s.clock().UTC()
		entry.UpdatedAt = &now
		entry.Managed = true
		next[id] = entry
	}
	if err := p.save(next); err != nil {
		fail(500, "failed to save device profiles")
		return
	}
	code := 200
	if create {
		code = 201
	}
	writeJSON(w, code, map[string]string{"device_id": id})
}

func (p *deviceProfiles) detached(route string) bool {
	return p.entries[route].Detached || p.entries[p.routes[route]].Detached
}

func (s *Server) RouteDetached(route string) bool {
	p := s.profiles
	if p == nil {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.detached(route)
}

// SelectAttachedWorker preserves Dagu's default scheduling until a worker is detached.
func (s *Server) SelectAttachedWorker(selector map[string]string) (map[string]string, error) {
	p := s.profiles
	if p == nil {
		return selector, nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if node := selector["node"]; node != "" {
		if p.detached(node) {
			return nil, errors.New("selected worker is detached")
		}
		return selector, nil
	}
	if !slices.ContainsFunc(p.nodes, p.detached) {
		return selector, nil
	}
	for _, node := range p.nodes {
		if p.detached(node) {
			continue
		}
		id := node
		if routeID, ok := p.routes[node]; ok {
			id = routeID
		}
		matches := true
		for key, value := range selector {
			if key == "node" {
				continue // An empty node selector is unpinned.
			}
			if label, ok := p.workerLabels[id][key]; !ok || label != value {
				matches = false
				break
			}
		}
		if !matches {
			continue
		}
		out := maps.Clone(selector)
		if out == nil {
			out = map[string]string{}
		}
		out["node"] = node
		return out, nil
	}
	return nil, errors.New("no attached worker available")
}
