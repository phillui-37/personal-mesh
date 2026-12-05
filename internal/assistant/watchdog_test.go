package assistant

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

func TestWorkerCircuitBreakerLifecycleAndMeltdown(t *testing.T) {
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	cb := NewWorkerCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 2,
		Cooldown:         5 * time.Minute,
	})

	if !cb.Allow("worker-a", now) {
		t.Fatal("fresh worker should be allowed")
	}
	st := cb.RecordFailure("worker-a", "timeout", now)
	if st.Health != "degraded" || st.CircuitOpen || !cb.Allow("worker-a", now) {
		t.Fatalf("expected degraded after 1 failure, got %+v", st)
	}
	st = cb.RecordFailure("worker-a", "timeout again", now.Add(time.Second))
	if st.Health != "unhealthy" || !st.CircuitOpen || cb.Allow("worker-a", now.Add(2*time.Second)) {
		t.Fatalf("expected unhealthy open circuit after 2 failures, got %+v", st)
	}

	// After cooldown elapses -> half-open (degraded, allowed).
	afterCooldown := now.Add(6 * time.Minute)
	if !cb.Allow("worker-a", afterCooldown) {
		t.Fatal("worker should be allowed in half-open state after cooldown")
	}
	if half := cb.State("worker-a", afterCooldown); half.Health != "degraded" || half.CircuitOpen {
		t.Fatalf("expected degraded half-open state, got %+v", half)
	}

	// Success resets back to healthy.
	cb.RecordSuccess("worker-a", afterCooldown)
	if okSt := cb.State("worker-a", afterCooldown); okSt.Health != "healthy" || okSt.ConsecutiveFailures != 0 {
		t.Fatalf("expected healthy after success, got %+v", okSt)
	}

	// Immediate meltdown trip opens circuit regardless of prior failure count.
	melt := cb.TripMeltdown("worker-b", "thermal guard >95C", now)
	if melt.Health != "unhealthy" || !melt.CircuitOpen || cb.Allow("worker-b", now.Add(time.Minute)) {
		t.Fatalf("expected immediate open circuit on meltdown, got %+v", melt)
	}

	// Probe-only failure self-heals on RecordProbeSuccess, while execution failure is preserved.
	cb.RecordProbeFailure("worker-probe", "health probe failed", now)
	if st := cb.State("worker-probe", now); st.Health != "degraded" {
		t.Fatalf("expected degraded on probe failure, got %+v", st)
	}
	cb.RecordProbeSuccess("worker-probe")
	if st := cb.State("worker-probe", now); st.Health != "healthy" {
		t.Fatalf("expected probe-only failure to self-heal, got %+v", st)
	}
	cb.RecordProbeSuccess("worker-b")
	if st := cb.State("worker-b", now); st.Health != "unhealthy" || !st.CircuitOpen {
		t.Fatalf("probe success must NOT clear meltdown/execution circuit, got %+v", st)
	}
}

func TestStallWatchdogDetectsStalledTasksAndTripsBreaker(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)

	_, _, err := store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1",
		Source:        "test",
		EventID:       "ev-stall-1",
		Lane:          contracts.LaneBackend,
		Payload:       []byte(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	leased, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, time.Now().UTC().Add(time.Second))
	if err != nil || leased == nil {
		t.Fatalf("claim seed: %v %v", leased, err)
	}
	staleTime := now.Add(-45 * time.Minute)
	if _, err := store.CompleteLeasedSignal(ctx, leased.Seq, "w1", DecisionCommit{
		SignalSource:  leased.Signal.Source,
		SignalEventID: leased.Signal.EventID,
		Task: &contracts.Task{
			ID:        "task-stalled-1",
			Title:     "Hung coding job",
			Status:    contracts.TaskWaitingConsumer,
			Summary:   "consumer=consumer.dagu status=running | worker=edge-worker-1",
			Revision:  1,
			CreatedAt: staleTime,
			UpdatedAt: staleTime,
		},
		IsNewTask:   true,
		CommittedAt: staleTime,
	}, nil); err != nil {
		t.Fatal(err)
	}

	cb := NewWorkerCircuitBreaker(CircuitBreakerConfig{FailureThreshold: 1, Cooldown: 10 * time.Minute})
	wd := &StallWatchdog{Breaker: cb}
	reports, err := wd.CheckStalledTasks(ctx, store, 30*time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(reports) != 1 || reports[0].TaskID != "task-stalled-1" || reports[0].WorkerID != "edge-worker-1" {
		t.Fatalf("unexpected stall reports: %+v", reports)
	}
	if cb.Allow("edge-worker-1", now) {
		t.Fatal("expected stall watchdog to trip circuit breaker for edge-worker-1")
	}
}

func TestFormatDevicesSummaryIncludesUnhealthyReason(t *testing.T) {
	out := FormatDevicesSummary(DeviceFleetSnapshot{
		TotalWorking: 0,
		TotalPending: 1,
		Devices: []DeviceInfo{{
			ID:           "edge-1",
			Status:       "offline",
			Health:       "unhealthy",
			HealthReason: "probe failed",
		}},
	})
	if !strings.Contains(out, "[unhealthy: probe failed]") {
		t.Fatalf("expected unhealthy reason in summary, got:\n%s", out)
	}
}
