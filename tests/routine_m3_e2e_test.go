package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/internal/assistant"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

func TestM3RoutineVersioningTZDstAndBacklog(t *testing.T) {
	h := newM23Harness(t)
	defer h.b.Close()
	t.Cleanup(func() { if h.b != nil { h.b.Close() } })

	h.clock.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	def := routineDefinition(h, "bogus", "UTC", "catch_up", "skip", "defer")
	if status, _ := h.post(t, "user-token", "/v1/routines", def); status != 422 {
		t.Fatalf("invalid schedule status=%d", status)
	}
	def = routineDefinition(h, "daily 09:00", "Mars/Olympus", "catch_up", "skip", "defer")
	if status, _ := h.post(t, "user-token", "/v1/routines", def); status != 422 {
		t.Fatalf("invalid timezone status=%d", status)
	}
	def = routineDefinition(h, "daily 09:00", "America/New_York", "catch_up", "skip", "defer")
	status, body := h.post(t, "user-token", "/v1/routines", def)
	if status != 201 { t.Fatalf("create=%d %s", status, body) }
	var routine contracts.Routine
	if err := json.Unmarshal(body, &routine); err != nil { t.Fatal(err) }
	if routine.Version != 1 { t.Fatalf("version=%d", routine.Version) }

	if status, _ := m3PutRoutine(t, h, routine.RoutineID, "", def); status != 428 { t.Fatalf("missing If-Match=%d", status) }
	if status, _ := m3PutRoutine(t, h, routine.RoutineID, `"99"`, def); status != 409 { t.Fatalf("stale If-Match=%d", status) }
	h.clock.Add(int64(2 * time.Second))
	def.Schedule = "daily 10:00"
	status, body = m3PutRoutine(t, h, routine.RoutineID, `"1"`, def)
	if status != 200 { t.Fatalf("update=%d %s", status, body) }
	if err := json.Unmarshal(body, &routine); err != nil { t.Fatal(err) }
	if routine.Version != 2 { t.Fatalf("updated version=%d", routine.Version) }
	status, body = h.get(t, "user-token", "/v1/routines/"+routine.RoutineID)
	if status != 200 || !bytes.Contains(body, []byte(`"schedule":"daily 10:00"`)) || !bytes.Contains(body, []byte(`"version":2`)) {
		t.Fatalf("get updated routine=%d %s", status, body)
	}

	for _, tc := range []struct {
		name, schedule string
		start, end time.Time
		want int
		wantSlot time.Time
	}{
		{"spring-gap", "daily 02:30", time.Date(2026, 3, 8, 0, 0, 0, 0, time.UTC), time.Date(2026, 3, 9, 0, 0, 0, 0, time.UTC), 0, time.Time{}},
		{"fall-fold", "daily 01:30", time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC), 1, time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newM23Harness(t); defer h.b.Close()
			h.clock.Store(tc.start.UnixNano())
			r := m3CreateRoutine(t, h, routineDefinition(h, tc.schedule, "America/New_York", "catch_up", "skip", "defer"))
			h.clock.Store(tc.end.UnixNano())
			occ := m3TickRoutine(t, h, r.RoutineID)
			if len(occ) != tc.want { t.Fatalf("occurrences=%d, want %d: %+v", len(occ), tc.want, occ) }
			if tc.want == 1 && !occ[0].ScheduledFor.Equal(tc.wantSlot) { t.Fatalf("scheduled=%s want %s", occ[0].ScheduledFor, tc.wantSlot) }
		})
	}

	t.Run("backlog", func(t *testing.T) {
		h := newM23Harness(t); defer h.b.Close()
		h.clock.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
		r := m3CreateRoutine(t, h, routineDefinition(h, "daily 00:00", "UTC", "catch_up", "skip", "defer"))
		h.clock.Store(time.Date(2026, 2, 10, 0, 0, 0, 0, time.UTC).UnixNano())
		first := m3TickRoutine(t, h, r.RoutineID)
		second := m3TickRoutine(t, h, r.RoutineID)
		slots := map[string]bool{}
		for _, occurrence := range append(first, second...) { slots[occurrence.ScheduledFor.UTC().Format(time.RFC3339)] = true }
		if len(first) != 40 || len(second) != 0 || len(slots) != 40 {
			t.Fatalf("distinct slots=%d, want 40 (ticks %d + %d)", len(slots), len(first), len(second))
		}
	})

	for _, policy := range []string{"skip", "run_once", "catch_up"} {
		t.Run("missed-"+policy, func(t *testing.T) {
			h := newM23Harness(t); defer h.b.Close()
			h.clock.Store(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC).UnixNano())
			def := routineDefinition(h, "daily 09:00", "UTC", policy, "queue", "defer")
			def.DeadlineSeconds = 3600
			r := m3CreateRoutine(t, h, def)
			h.clock.Store(time.Date(2026, 5, 3, 12, 0, 0, 0, time.UTC).UnixNano())
			occ := m3TickRoutine(t, h, r.RoutineID)
			states := map[string]int{}
			for _, item := range occ { states[item.State]++ }
			switch policy {
			case "skip":
				if states["skipped"] != 3 { t.Fatalf("states=%v", states) }
			case "run_once":
				if states["skipped"] != 2 || states["expired"] != 1 { t.Fatalf("states=%v", states) }
			case "catch_up":
				if states["expired"] != 3 { t.Fatalf("states=%v", states) }
			}
		})
	}
}

func TestM3OverlapAndWorkerUnavailablePolicies(t *testing.T) {
	for _, policy := range []string{"skip", "queue", "cancel_previous"} {
		t.Run("overlap-"+policy, func(t *testing.T) {
			h := newM23Harness(t); defer h.b.Close()
			h.clock.Store(time.Date(2026, 6, 1, 8, 0, 0, 0, time.UTC).UnixNano())
			def := routineDefinition(h, "daily 09:00", "UTC", "catch_up", policy, "defer")
			def.DeadlineSeconds = 172800
			r := m3CreateRoutine(t, h, def)
			h.clock.Store(time.Date(2026, 6, 1, 9, 5, 0, 0, time.UTC).UnixNano())
			one := m3TickRoutine(t, h, r.RoutineID)
			first := m3FindOccurrence(t, one, time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC))
			if first.HandoffID == nil || h.dagu.posts.Load() != 1 { t.Fatalf("first=%+v posts=%d", first, h.dagu.posts.Load()) }
			h.clock.Store(time.Date(2026, 6, 2, 9, 5, 0, 0, time.UTC).UnixNano())
			two := m3TickRoutine(t, h, r.RoutineID)
			second := m3FindOccurrence(t, two, time.Date(2026, 6, 2, 9, 0, 0, 0, time.UTC))
			switch policy {
			case "skip":
				if second.State != "skipped" || h.dagu.posts.Load() != 1 { t.Fatalf("second=%+v posts=%d", second, h.dagu.posts.Load()) }
			case "queue":
				if second.HandoffID != nil || h.dagu.posts.Load() != 1 { t.Fatalf("second=%+v posts=%d", second, h.dagu.posts.Load()) }
			case "cancel_previous":
				if second.HandoffID != nil || h.dagu.posts.Load() != 1 { t.Fatalf("external dispatched run was superseded: %+v", second) }
				status, body := h.get(t, "user-token", "/v1/handoffs/"+*first.HandoffID)
				if status != 200 || !bytes.Contains(body, []byte(`"state":"dispatched"`)) { t.Fatalf("previous handoff=%d %s", status, body) }
			}
		})
	}

	t.Run("cancel-accepted-child", func(t *testing.T) {
		h := newM23Harness(t); defer h.b.Close()
		h.clock.Store(time.Date(2026, 6, 1, 8, 0, 0, 0, time.UTC).UnixNano())
		def := routineDefinition(h, "daily 09:00", "UTC", "catch_up", "cancel_previous", "defer")
		def.DeadlineSeconds = 172800
		r := m3CreateRoutine(t, h, def)
		h.clock.Store(time.Date(2026, 6, 1, 9, 5, 0, 0, time.UTC).UnixNano())
		identity := assistant.DeviceIdentity{OwnerID: "owner-a", DeviceID: "scheduler-1", Role: "scheduler"}
		if _, err := h.ledger.Materialize(context.Background(), identity, r.RoutineID, h.now()); err != nil { t.Fatal(err) }
		dayOneSlot := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
		first, err := h.ledger.PrepareOccurrence(context.Background(), identity, r.RoutineID, dayOneSlot, true, false, h.now())
		if err != nil { t.Fatal(err) }
		if first.HandoffID == nil { t.Fatal("first child missing") }
		status, body := h.get(t, "user-token", "/v1/handoffs/"+*first.HandoffID)
		if status != 200 || !bytes.Contains(body, []byte(`"state":"accepted"`)) || h.dagu.posts.Load() != 0 {
			t.Fatalf("prepared child=%d %s posts=%d", status, body, h.dagu.posts.Load())
		}
		h.dagu.mainGuard503.Store(true)
		h.clock.Store(time.Date(2026, 6, 2, 9, 5, 0, 0, time.UTC).UnixNano())
		dayTwo := m3TickRoutine(t, h, r.RoutineID)
		if m3FindOccurrence(t, dayTwo, time.Date(2026, 6, 2, 9, 0, 0, 0, time.UTC)).HandoffID != nil { t.Fatal("new occurrence prepared while unavailable") }
		status, body = h.get(t, "user-token", "/v1/handoffs/"+*first.HandoffID)
		if status != 200 || !bytes.Contains(body, []byte(`"state":"cancelled"`)) { t.Fatalf("accepted child=%d %s", status, body) }
	})

	for _, policy := range []string{"defer", "fail", "fallback"} {
		t.Run("unavailable-"+policy, func(t *testing.T) {
			h := newM23Harness(t); defer h.b.Close()
			h.clock.Store(time.Date(2026, 6, 1, 8, 0, 0, 0, time.UTC).UnixNano())
			def := routineDefinition(h, "daily 09:00", "UTC", "catch_up", "skip", policy)
			if policy == "defer" { def.DeadlineSeconds = 3600 }
			if policy == "fallback" { route := "worker-2"; def.PermittedFallback = &route }
			r := m3CreateRoutine(t, h, def)
			h.dagu.mainGuard503.Store(true)
			h.clock.Store(time.Date(2026, 6, 1, 9, 5, 0, 0, time.UTC).UnixNano())
			occ := m3TickRoutine(t, h, r.RoutineID)
			if policy == "fail" {
				if len(occ) == 0 || occ[0].State != "failed" || h.dagu.posts.Load() != 0 { t.Fatalf("occ=%+v posts=%d", occ, h.dagu.posts.Load()) }
				return
			}
			if policy == "fallback" {
				h.dagu.mu.Lock(); route := h.dagu.last.route; h.dagu.mu.Unlock()
				if route != "route-fallback" || h.dagu.posts.Load() != 1 { t.Fatalf("route=%q posts=%d", route, h.dagu.posts.Load()) }
				return
			}
			if len(occ) == 0 || occ[0].State != "deferred" || h.dagu.posts.Load() != 0 { t.Fatalf("deferred=%+v posts=%d", occ, h.dagu.posts.Load()) }
			h.clock.Add(int64(2 * time.Hour))
			expired := m3TickRoutine(t, h, r.RoutineID)
			if len(expired) != 0 || h.dagu.posts.Load() != 0 {
				t.Fatalf("expired tick result=%+v posts=%d", expired, h.dagu.posts.Load())
			}
			status, body := h.get(t, "user-token", "/v1/devices/device-pc/outbox")
			if status != 200 || !bytes.Contains(body, []byte("routine_result:")) ||
				!bytes.Contains(body, []byte("expired")) || !bytes.Contains(body, []byte("deadline")) {
				t.Fatalf("expired result outbox=%d %s", status, body)
			}
			return
		})
	}
	t.Run("unavailable-defer-recovery", func(t *testing.T) {
		h := newM23Harness(t); defer h.b.Close()
		h.clock.Store(time.Date(2026, 6, 1, 8, 0, 0, 0, time.UTC).UnixNano())
		def := routineDefinition(h, "daily 09:00", "UTC", "catch_up", "skip", "defer")
		def.DeadlineSeconds = 3600
		r := m3CreateRoutine(t, h, def)
		h.dagu.mainGuard503.Store(true)
		h.clock.Store(time.Date(2026, 6, 1, 9, 5, 0, 0, time.UTC).UnixNano())
		occ := m3TickRoutine(t, h, r.RoutineID)
		if len(occ) == 0 || occ[0].State != "deferred" || h.dagu.posts.Load() != 0 { t.Fatalf("deferred=%+v posts=%d", occ, h.dagu.posts.Load()) }
		h.dagu.mainGuard503.Store(false)
			h.dagu.mainGuard503.Store(false)
			h.clock.Add(int64(5 * time.Minute))
			if got := m3TickRoutine(t, h, r.RoutineID); len(got) == 0 || h.dagu.posts.Load() != 1 { t.Fatalf("recovery=%+v posts=%d", got, h.dagu.posts.Load()) }
	})
	t.Run("fallback-unavailable", func(t *testing.T) {
		h := newM23Harness(t); defer h.b.Close()
		h.clock.Store(time.Date(2026, 6, 1, 8, 0, 0, 0, time.UTC).UnixNano())
		def := routineDefinition(h, "daily 09:00", "UTC", "catch_up", "skip", "fallback")
		route := "worker-2"; def.PermittedFallback = &route
		r := m3CreateRoutine(t, h, def)
		h.dagu.mainGuard503.Store(true); h.dagu.fallbackGuard503.Store(true)
		h.clock.Store(time.Date(2026, 6, 1, 9, 5, 0, 0, time.UTC).UnixNano())
		occ := m3TickRoutine(t, h, r.RoutineID)
		if len(occ) == 0 || occ[0].State != "deferred" || h.dagu.posts.Load() != 0 { t.Fatalf("fallback unavailable=%+v posts=%d", occ, h.dagu.posts.Load()) }
	})
}

func TestM3OfflineRoutineTwoDeviceDeliveryAndCompanionUI(t *testing.T) {
	exerciseOfflineRoutine(t, newM23Harness(t))
}

func exerciseOfflineRoutine(t *testing.T, h *m23Harness) {
	t.Helper()
	h.clock.Store(time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC).UnixNano())
	var current atomic.Pointer[http.Handler]
	handler := http.Handler(h.b.Config.Handler)
	current.Store(&handler)
	proxyOnline := atomic.Bool{}; proxyOnline.Store(true)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !proxyOnline.Load() { http.Error(w, "offline", http.StatusServiceUnavailable); return }
		(*current.Load()).ServeHTTP(w, r)
	}))
	defer proxy.Close()
	t.Cleanup(func() { if h.b != nil { h.b.Close() } })
	pc := createCompanion(t, proxy.URL, "device-pc", "user-token", t.TempDir()); defer pc.Close()
	mac := createCompanion(t, proxy.URL, "device-mac", "mac-token", t.TempDir()); defer mac.Close()
	def := routineDefinition(h, "daily 09:00", "UTC", "catch_up", "skip", "defer"); def.DeadlineSeconds = 3600
	status, body := companionPost(t, pc.URL, "/local/routines", def)
	if status != 201 { t.Fatalf("routine create=%d %s", status, body) }
	var routine contracts.Routine
	if err := json.Unmarshal(body, &routine); err != nil { t.Fatal(err) }
	status, body = companionGet(t, pc.URL, "/local/routines")
	if status != 200 || !bytes.Contains(body, []byte(`"stale":false`)) || !bytes.Contains(body, []byte(`"routine_id"`)) { t.Fatalf("warm cache=%d %s", status, body) }
	proxyOnline.Store(false)
	status, body = companionGet(t, pc.URL, "/local/routines")
	if status != 200 || !bytes.Contains(body, []byte(`"stale":true`)) || !bytes.Contains(body, []byte(routine.RoutineID)) { t.Fatalf("stale routines=%d %s", status, body) }
	if status, _ = companionPost(t, pc.URL, "/local/routines", def); status != 503 { t.Fatalf("offline post=%d", status) }
	status, body = companionGet(t, pc.URL, "/")
	if status != 200 { t.Fatalf("UI=%d", status) }
	for _, phrase := range []string{"Handoffs", "Routines", "Routine result", "Handoff result"} {
		if !bytes.Contains(body, []byte(phrase)) { t.Fatalf("UI missing %q", phrase) }
	}
	h.clock.Store(time.Date(2026, 7, 1, 9, 5, 0, 0, time.UTC).UnixNano())
	occ := m3TickRoutine(t, h, routine.RoutineID)
	item := m3FindOccurrence(t, occ, time.Date(2026, 7, 1, 9, 0, 0, 0, time.UTC))
	if item.HandoffID == nil || h.dagu.posts.Load() != 1 { t.Fatalf("routine dispatch=%+v posts=%d", item, h.dagu.posts.Load()) }
	h.dagu.mu.Lock()
	run := h.dagu.last
	run.status = "succeeded"
	h.dagu.runs[run.runID] = run
	h.dagu.mu.Unlock()
	if h.sqlite != nil {
		h.b.Close()
		h.startB(t, h.daguURL)
	}
	if status, body = h.post(t, "worker-token", "/v1/handoffs/"+*item.HandoffID+"/worker-claim", contracts.WorkerClaim{DaguDAG: run.dag, DaguRunID: run.runID, WorkerID: "worker-1", OutputRefs: []contracts.ArtifactHashRef{}}); status != 200 {
		t.Fatalf("claim=%d %s", status, body)
	}
	verification := contracts.Verification{Verdict: "verified", Checks: []contracts.CheckEvidence{{Check: "check-a", Passed: true, Evidence: []contracts.ArtifactHashRef{{URI: "artifact://result", SHA256: strings.Repeat("a", 64)}}}}}
	if status, body = h.post(t, "verifier-token", "/v1/handoffs/"+*item.HandoffID+"/verification", verification); status != 200 || !bytes.Contains(body, []byte(`"state":"verified"`)) {
		t.Fatalf("verification=%d %s", status, body)
	}
	h.b.Close()
	h.startB(t, h.daguURL)
	handler = http.Handler(h.b.Config.Handler)
	current.Store(&handler)
	proxyOnline.Store(true)
	for _, base := range []string{pc.URL, mac.URL} {
		if status, body = companionPost(t, base, "/local/sync/now", map[string]any{}); status != 200 { t.Fatalf("sync=%d %s", status, body) }
	}
	pcEvents := m3Outbox(t, pc.URL)
	macEvents := m3Outbox(t, mac.URL)
	m3AssertEvents(t, pcEvents)
	m3AssertEvents(t, macEvents)
	before := len(pcEvents)
	if status, _ = companionPost(t, pc.URL, "/local/sync/now", map[string]any{}); status != 200 { t.Fatalf("second sync=%d", status) }
	pcEvents = m3Outbox(t, pc.URL)
	if len(pcEvents) != before { t.Fatalf("dedupe event count %d -> %d", before, len(pcEvents)) }
	for _, event := range pcEvents {
		seq := fmt.Sprint(event["event_seq"])
		if status, body = companionPost(t, pc.URL, "/local/outbox/"+seq+"/ack", map[string]any{}); status != 200 { t.Fatalf("ack=%d %s", status, body) }
	}
	pcEvents = m3Outbox(t, pc.URL)
	macEvents = m3Outbox(t, mac.URL)
	for _, event := range pcEvents { if event["acked"] != true { t.Fatalf("pc event not acked: %v", event) } }
	for _, event := range macEvents { if event["acked"] == true { t.Fatalf("mac event unexpectedly acked: %v", event) } }
	status, body = h.get(t, "user-token", "/v1/memory/sync?since=0")
	if status != 200 || bytes.Contains(body, []byte(`"memories":[`)) && !bytes.Contains(body, []byte(`"memories":[]`)) { t.Fatalf("memory sync=%d %s", status, body) }
	status, body = h.get(t, "user-token", "/v1/memory/conflicts")
	if status != 200 || !bytes.Contains(body, []byte(`"conflicts":[]`)) { t.Fatalf("memory conflicts=%d %s", status, body) }
}

func m3PutRoutine(t *testing.T, h *m23Harness, id, match string, definition contracts.RoutineDefinition) (int, []byte) {
	t.Helper()
	raw, err := json.Marshal(definition); if err != nil { t.Fatal(err) }
	req, err := http.NewRequest(http.MethodPut, h.b.URL+"/v1/routines/"+id, bytes.NewReader(raw)); if err != nil { t.Fatal(err) }
	req.Header.Set("Authorization", "Bearer user-token"); req.Header.Set("Content-Type", "application/json")
	if match != "" { req.Header.Set("If-Match", match) }
	resp, err := http.DefaultClient.Do(req); if err != nil { t.Fatal(err) }; defer resp.Body.Close()
	var out bytes.Buffer; _, _ = out.ReadFrom(resp.Body)
	return resp.StatusCode, out.Bytes()
}

func m3CreateRoutine(t *testing.T, h *m23Harness, definition contracts.RoutineDefinition) contracts.Routine {
	t.Helper()
	status, body := h.post(t, "user-token", "/v1/routines", definition)
	if status != 201 { t.Fatalf("create routine=%d %s", status, body) }
	var routine contracts.Routine
	if err := json.Unmarshal(body, &routine); err != nil { t.Fatal(err) }
	return routine
}

func m3TickRoutine(t *testing.T, h *m23Harness, id string) []contracts.Occurrence {
	t.Helper()
	status, body := h.post(t, "scheduler-token", "/v1/routines/"+id+"/tick", map[string]any{})
	if status != 200 { t.Fatalf("tick=%d %s", status, body) }
	var result struct { Occurrences []contracts.Occurrence `json:"occurrences"` }
	if err := json.Unmarshal(body, &result); err != nil { t.Fatal(err) }
	return result.Occurrences
}

func m3FindOccurrence(t *testing.T, occurrences []contracts.Occurrence, slot time.Time) contracts.Occurrence {
	t.Helper()
	for _, occurrence := range occurrences { if occurrence.ScheduledFor.Equal(slot) { return occurrence } }
	t.Fatalf("slot %s missing from %+v", slot, occurrences)
	return contracts.Occurrence{}
}

func m3Outbox(t *testing.T, base string) []map[string]any {
	t.Helper()
	status, body := companionGet(t, base, "/local/outbox")
	if status != 200 { t.Fatalf("outbox=%d %s", status, body) }
	var result struct { Events []map[string]any `json:"events"` }
	if err := json.Unmarshal(body, &result); err != nil { t.Fatal(err) }
	return result.Events
}

func m3AssertEvents(t *testing.T, events []map[string]any) {
	t.Helper()
	found := map[string]int{}
	ids := map[string]bool{}
	for _, event := range events {
		id, _ := event["event_id"].(string)
		if ids[id] { t.Fatalf("duplicate event id %q", id) }
		ids[id] = true
		found[fmt.Sprint(event["source_label"])]++
	}
	if found["routine"] == 0 || found["handoff"] == 0 { t.Fatalf("missing routine/handoff events: %v", found) }
}
