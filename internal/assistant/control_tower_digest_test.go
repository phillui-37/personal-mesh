package assistant

import (
	"context"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/consumers/reply"
)

func TestDailyDigestOvernightQuietHoursDedup(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	feed := NewWebReplyFeed(t.TempDir())

	s := NewServerWithOptions(store, NewMemoryLedger(), "operator", map[string]DeviceIdentity{
		"owner-device": {OwnerID: "owner", DeviceID: "d", Role: "user"},
	}, nil)
	if err := s.ConfigureDeviceProfiles("", "owner", nil, nil); err != nil {
		t.Fatal(err)
	}
	s.SetWebReplyFeed(feed)
	// All workers offline -> Ops digest severity is Critical (bypasses quiet hours),
	// while Personal digest stays strictly deferred until quiet hours end.
	s.SetDeviceStatusProvider(func(context.Context) (DeviceFleetSnapshot, error) {
		return DeviceFleetSnapshot{
			Devices: []DeviceInfo{{Role: "worker", Status: DeviceOffline}},
		}, nil
	}, "owner")

	scheduleTime := "23:00"
	quietHours := reply.QuietHours{Start: "22:00", End: "07:00", Timezone: "UTC"}
	s.runtimeSettings = &RuntimeSettingsController{
		ownerID: "owner",
		digestSchedule: func() (string, reply.QuietHours) {
			return scheduleTime, quietHours
		},
	}

	countByKind := func(kind string) int {
		n := 0
		for _, r := range feed.ListForOwner("owner", "", 50) {
			if r.Kind == kind {
				n++
			}
		}
		return n
	}

	var run digestRun

	// 1. Day 1 at 23:00 (inside quiet hours 22:00-07:00): critical Ops bypasses quiet hours; Personal deferred.
	tDay1Evening := time.Date(2026, 12, 20, 23, 0, 0, 0, time.UTC)
	if err := run.tick(ctx, s, tDay1Evening); err != nil {
		t.Fatalf("day1 23:00 tick: %v", err)
	}
	if got := countByKind("daily_digest_ops"); got != 1 {
		t.Fatalf("expected 1 ops digest at 23:00 critical bypass, got %d", got)
	}
	if got := countByKind("daily_digest_personal"); got != 0 {
		t.Fatalf("expected personal digest deferred during quiet hours, got %d", got)
	}

	// 2. Day 2 at 01:00 (past midnight, still inside quiet hours): slot stays on Day 1; neither duplicates.
	tDay2Night := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	if err := run.tick(ctx, s, tDay2Night); err != nil {
		t.Fatalf("day2 01:00 tick: %v", err)
	}
	if got := countByKind("daily_digest_ops"); got != 1 {
		t.Fatalf("ops digest duplicated at 01:00: got %d", got)
	}
	if got := countByKind("daily_digest_personal"); got != 0 {
		t.Fatalf("personal digest leaked during 01:00 quiet hours: got %d", got)
	}

	// 3. Day 2 at 08:00 (after quiet hours end): deferred Personal delivers once, Ops MUST NOT duplicate.
	tDay2Morning := time.Date(2026, 12, 21, 8, 0, 0, 0, time.UTC)
	if err := run.tick(ctx, s, tDay2Morning); err != nil {
		t.Fatalf("day2 08:00 tick: %v", err)
	}
	if got := countByKind("daily_digest_ops"); got != 1 {
		t.Fatalf("ops digest duplicated after quiet hours ended at 08:00: got %d", got)
	}
	if got := countByKind("daily_digest_personal"); got != 1 {
		t.Fatalf("expected 1 deferred personal digest at 08:00, got %d", got)
	}

	// 4. Restart at Day 2 09:00 (fresh digestRun): durable feed dedup prevents re-sending either section.
	var restarted digestRun
	if err := restarted.tick(ctx, s, time.Date(2026, 12, 21, 9, 0, 0, 0, time.UTC)); err != nil {
		t.Fatalf("day2 09:00 post-restart tick: %v", err)
	}
	if got := countByKind("daily_digest_ops"); got != 1 || countByKind("daily_digest_personal") != 1 {
		t.Fatalf("post-restart duplicate delivery: ops=%d personal=%d",
			countByKind("daily_digest_ops"), countByKind("daily_digest_personal"))
	}

	// 5. Day 2 at 23:00: new logical occurrence starts cleanly.
	if err := restarted.tick(ctx, s, time.Date(2026, 12, 21, 23, 0, 0, 0, time.UTC)); err != nil {
		t.Fatalf("day2 23:00 tick: %v", err)
	}
	if got := countByKind("daily_digest_ops"); got != 2 {
		t.Fatalf("expected day 2 critical ops digest at 23:00, got %d", got)
	}
	if got := countByKind("daily_digest_personal"); got != 1 {
		t.Fatalf("expected day 2 personal digest still deferred at 23:00, got %d", got)
	}

	// 6. Late-night non-wrapping quiet hours (22:00-23:59) with 23:00 schedule:
	// deferred digest must still deliver at 00:05 the next morning without being dropped.
	quietHours = reply.QuietHours{Start: "22:00", End: "23:59", Timezone: "UTC"}
	var lateRun digestRun
	if err := lateRun.tick(ctx, s, time.Date(2026, 12, 22, 23, 0, 0, 0, time.UTC)); err != nil {
		t.Fatalf("day3 23:00 tick: %v", err)
	}
	if got := countByKind("daily_digest_ops"); got != 3 {
		t.Fatalf("expected day3 critical ops at 23:00, got %d", got)
	}
	if err := lateRun.tick(ctx, s, time.Date(2026, 12, 23, 0, 5, 0, 0, time.UTC)); err != nil {
		t.Fatalf("day4 00:05 tick: %v", err)
	}
	if got := countByKind("daily_digest_ops"); got != 3 {
		t.Fatalf("day3 ops duplicated at 00:05: got %d", got)
	}
	if got := countByKind("daily_digest_personal"); got != 2 {
		t.Fatalf("expected day3 deferred personal digest at 00:05, got %d", got)
	}

	// 7. Daytime schedule (09:00) outside quiet hours (22:00-07:00):
	// ticking at 08:00 must NOT spuriously send yesterday's digest.
	scheduleTime = "09:00"
	quietHours = reply.QuietHours{Start: "22:00", End: "07:00", Timezone: "UTC"}
	var daytimeRun digestRun
	beforeOps := countByKind("daily_digest_ops")
	beforePersonal := countByKind("daily_digest_personal")
	if err := daytimeRun.tick(ctx, s, time.Date(2026, 12, 25, 8, 0, 0, 0, time.UTC)); err != nil {
		t.Fatalf("daytime 08:00 tick: %v", err)
	}
	if countByKind("daily_digest_ops") != beforeOps || countByKind("daily_digest_personal") != beforePersonal {
		t.Fatalf("08:00 tick spuriously sent digest for 09:00 schedule")
	}
}
