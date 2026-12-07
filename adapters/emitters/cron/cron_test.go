package cron

import (
	"context"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/emitters"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestEmitterSetJobsAndTriggerNow(t *testing.T) {
	var emitted []contracts.Signal
	sink := emitters.FuncSink(func(_ context.Context, sig contracts.Signal) (bool, error) {
		emitted = append(emitted, sig)
		return true, nil
	})
	em := NewEmitter(sink, nil, nil)
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	em.SetClock(func() time.Time { return now })

	if _, err := em.TriggerNow(context.Background(), "missing_job"); err == nil {
		t.Fatal("expected error for unknown cron job")
	}

	em.SetJobs([]Job{{Name: "dream_cycle", Interval: time.Hour}})
	inserted, err := em.TriggerNow(context.Background(), "dream_cycle")
	if err != nil || !inserted {
		t.Fatalf("TriggerNow failed: inserted=%v err=%v", inserted, err)
	}
	if len(emitted) != 1 || emitted[0].Kind != "dream_cycle" || emitted[0].Actor != "system:cron:manual" {
		t.Fatalf("unexpected emitted signal: %+v", emitted)
	}
}
