package assistant

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/config"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func grantCalendar(t *testing.T, store PrivilegeStore, level contracts.PrivilegeLevel) {
	t.Helper()
	if _, err := store.SetPrivilege(t.Context(), "default", "calendar.read", contracts.DomainPersonal, level, "owner"); err != nil {
		t.Fatal(err)
	}
}

const calendarFixture = `BEGIN:VCALENDAR
VERSION:2.0
BEGIN:VEVENT
UID:private-id
DTSTART:20260412T123000Z
DTEND:20260412T133000Z
SUMMARY:Private\, meet
 ing
LOCATION:Room\; 4
DESCRIPTION:discard this
BEGIN:VALARM
SUMMARY:discard alarm
END:VALARM
END:VEVENT
END:VCALENDAR
`

func TestCalendarAdapterPrivilegeAndTelemetry(t *testing.T) {
	testPrivilegeStores(t, func(t *testing.T, store PrivilegeStore) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer from-file" {
				t.Error("expected an authenticated GET")
			}
			io.WriteString(w, strings.ReplaceAll(calendarFixture, "\n", "\r\n"))
		}))
		defer srv.Close()
		const key = "TEST_CALENDAR_TOKEN"
		path := filepath.Join(t.TempDir(), "credential")
		t.Setenv(key, "ignored")
		t.Setenv(key+"_FILE", path)
		cfg := CalendarConfig{URL: srv.URL + "/private-url.ics", TokenEnv: key, AllowPrivateHosts: true}
		from := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
		read := func(c CalendarConfig, owner bool) CalendarSchedule {
			t.Helper()
			view, err := (CalendarAdapter{Config: c, Store: store}).Read(t.Context(), from, from.AddDate(0, 0, 1), owner)
			if err != nil {
				t.Fatal(err)
			}
			return view
		}
		// Missing grants must not touch the provider, credentials or telemetry.
		if read(cfg, true).Enabled || read(cfg, false).Enabled || calls.Load() != 0 {
			t.Fatal("L0 attempted a read")
		}
		if rows, err := store.ListCapabilities(t.Context()); err != nil || len(rows) != 0 {
			t.Fatalf("unexpected enrollment: %v, %v", rows, err)
		}
		grantCalendar(t, store, contracts.PrivilegeL1)
		if read(CalendarConfig{}, false).Enabled || calls.Load() != 0 {
			t.Fatal("unconfigured source attempted a read")
		}
		if _, err := (CalendarAdapter{Config: cfg, Store: store}).Read(t.Context(), from, from.Add(time.Hour), false); err == nil ||
			strings.Contains(err.Error(), path) || calls.Load() != 0 {
			t.Fatalf("missing credential file did not fail closed: %v", err)
		}
		if err := os.WriteFile(path, []byte("from-file\n"), 0600); err != nil {
			t.Fatal(err)
		}
		ops := WithDomain(t.Context(), contracts.DomainOps)
		if _, err := (CalendarAdapter{Config: cfg, Store: store}).Read(ops, from, from.Add(time.Hour), true); err != ErrForbidden || calls.Load() != 0 {
			t.Fatalf("ops read escaped personal boundary: %v", err)
		}
		for _, owner := range []bool{false, false, true} {
			view := read(cfg, owner)
			if !view.Enabled || len(view.Events) != 1 {
				t.Fatalf("unexpected view: %+v", view)
			}
			event := view.Events[0]
			if event.UID != "private-id" || event.Summary != "Private, meeting" || event.Location != "Room; 4" ||
				event.AllDay || !event.Start.Equal(from.Add(750*time.Minute)) || event.End.Sub(event.Start) != time.Hour {
				t.Fatalf("event: %+v", event)
			}
		}
		grantCalendar(t, store, contracts.PrivilegeL0)
		if read(cfg, true).Enabled || calls.Load() != 3 {
			t.Fatal("revoked grant did not stop reads")
		}
		rows, err := store.ListCapabilities(t.Context())
		if err != nil || len(rows) != 1 || rows[0].Telemetry.PollCount != 2 || rows[0].Telemetry.OwnerActions != 1 {
			t.Fatalf("unexpected telemetry: %+v, %v", rows, err)
		}
		data, err := json.Marshal(rows)
		if err != nil || strings.Contains(strings.ToLower(string(data)), "private") || strings.Contains(string(data), "from-file") {
			t.Fatalf("unexpected provider content in telemetry")
		}
	})
}

func TestCalendarAdapterLocalDay(t *testing.T) {
	const feed = `BEGIN:VCALENDAR
BEGIN:VEVENT
UID:last-day
DTSTART;VALUE=DATE:20260328
DTEND;VALUE=DATE:20260329
END:VEVENT
BEGIN:VEVENT
UID:today
DTSTART;VALUE=DATE:20260329
END:VEVENT
BEGIN:VEVENT
UID:tomorrow
DTSTART;VALUE=DATE:20260330
END:VEVENT
BEGIN:VEVENT
UID:overlap
DTSTART:20260328T225500Z
DTEND:20260328T231000Z
END:VEVENT
BEGIN:VEVENT
UID:cancelled
STATUS:CANCELLED
DTSTART:20260329T010000
END:VEVENT
BEGIN:VEVENT
UID:instant
DTSTART:20260329T000000
END:VEVENT
END:VCALENDAR`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, feed)
	}))
	defer srv.Close()
	store := NewMemoryStore()
	grantCalendar(t, store, contracts.PrivilegeL1)
	loc, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Fatal(err)
	}
	from := time.Date(2026, 3, 29, 0, 0, 0, 0, loc)
	to := from.AddDate(0, 0, 1)
	a := CalendarAdapter{Store: store, Config: CalendarConfig{URL: srv.URL, AllowPrivateHosts: true}}
	view, err := a.Read(t.Context(), from, to, false)
	events := view.Events
	if err != nil || len(events) != 3 || events[0].UID != "overlap" || events[1].UID != "instant" ||
		!events[1].Start.Equal(from) || !events[1].End.Equal(from) || events[2].UID != "today" ||
		!events[2].AllDay || !events[2].Start.Equal(from) || !events[2].End.Equal(to) {
		t.Fatalf("DST day schedule: %+v, %v", events, err)
	}
}

func TestCalendarAdapterCalDAV(t *testing.T) {
	const multi = `<?xml version="1.0" encoding="utf-8"?>
<D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
<D:response><D:href>/one.ics</D:href><D:propstat><D:prop>
<C:calendar-data><![CDATA[` + calendarFixture + `]]></C:calendar-data>
</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
<D:response><D:href>/two.ics</D:href><D:propstat><D:prop>
<C:calendar-data>BEGIN:VCALENDAR
BEGIN:VEVENT
UID:workshop
DTSTART;TZID="Europe/Berlin":20260412T100000
DTEND;TZID=Europe/Berlin:20260412T103000
SUMMARY:Q&amp;A
END:VEVENT
END:VCALENDAR</C:calendar-data>
</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
</D:multistatus>`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		body, err := io.ReadAll(r.Body)
		if !ok || user != "reader" || pass != "fixture" || r.Method != "REPORT" || r.Header.Get("Depth") != "1" ||
			err != nil || !strings.Contains(string(body), `time-range start="20260412T000000Z" end="20260413T000000Z"`) {
			t.Error("expected bounded authenticated CalDAV query")
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusMultiStatus)
		io.WriteString(w, multi)
	}))
	defer srv.Close()
	store := NewMemoryStore()
	grantCalendar(t, store, contracts.PrivilegeL3)
	a := CalendarAdapter{Config: CalendarConfig{
		URL: srv.URL, Mode: "caldav", Username: "reader", Token: "fixture", AllowPrivateHosts: true,
	}, Store: store}
	from := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	v, err := a.Read(t.Context(), from, from.AddDate(0, 0, 1), true)
	if err != nil || len(v.Events) != 2 || v.Events[0].Summary != "Q&A" || !v.Events[0].Start.Equal(from.Add(8*time.Hour)) ||
		v.Events[0].End.Sub(v.Events[0].Start) != 30*time.Minute || v.Events[1].UID != "private-id" {
		t.Fatalf("CalDAV schedule: %+v, %v", v, err)
	}
}

func TestCalendarAdapterStrictConfig(t *testing.T) {
	for _, raw := range []string{`{"allow_private_hosts":true}`, `{"token":"test"}`, `{"password":"test"}`} {
		if _, err := config.DecodeStrictJSON[CalendarConfig]([]byte(raw)); err == nil {
			t.Fatalf("accepted forbidden field: %s", raw)
		}
	}
	for _, cfg := range []CalendarConfig{
		{URL: "file:///test"}, {URL: "https://localhost./feed"}, {URL: "https://[::1]/"},
		{URL: "https://" + net.IPv4(10, 0, 0, 1).String()}, {URL: "https://[fe80::1]/"},
		{URL: "https://" + net.IPv4(100, 64, 0, 1).String()},
		{URL: "https://reader@example.org/"}, {URL: "https://example.org/", Mode: "write"},
		{URL: "http://example.org/", TokenEnv: "TEST_CREDENTIAL"},
		{URL: "http://example.org/", Token: "fixture"},
		{URL: "https://example.org/", Username: "reader"},
	} {
		if err := cfg.Validate(); err == nil {
			t.Errorf("accepted unsafe calendar config for %q", cfg.URL)
		}
	}
	for _, raw := range []string{"", "https://calendar.example.org/private/basic.ics", "http://example.org/public.ics"} {
		if err := (CalendarConfig{URL: raw}).Validate(); err != nil {
			t.Errorf("unexpected error for %q: %v", raw, err)
		}
	}
}

func TestCalendarAdapterInvalidFeed(t *testing.T) {
	const empty = `<multistatus xmlns="DAV:"/>`
	const denied = `<multistatus xmlns="DAV:"><response><propstat>
<prop/><status>HTTP/1.1 403 Forbidden</status></propstat></response></multistatus>`
	from := time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC)
	to := from.AddDate(0, 0, 1)
	if events, err := parseCalendar([]byte(empty), true, from, to); err != nil || len(events) != 0 {
		t.Fatalf("empty CalDAV result: %+v, %v", events, err)
	}
	for _, raw := range []string{
		denied, "<error/>", "<multistatus", "BEGIN:VCALENDAR\nBEGIN:VEVENT",
		strings.Replace(calendarFixture, "20260412T123000Z", "sensitive", 1),
		strings.Replace(calendarFixture, "DTSTART:20260412T123000Z", "DTSTART;TZID=Bad/sensitive:20260412T123000", 1),
	} {
		if _, err := parseCalendar([]byte(raw), true, from, to); err == nil || strings.Contains(err.Error(), "sensitive") {
			t.Errorf("expected sanitized parse error, got %v", err)
		}
	}
}

func TestCalendarAdapterRejectsRedirectsAndRedactsErrors(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/leaked", http.StatusFound)
		case "/error":
			http.Error(w, "sensitive", http.StatusUnauthorized)
		default:
			fmt.Fprint(w, "invalid sensitive content")
		}
	}))
	defer srv.Close()
	store := NewMemoryStore()
	grantCalendar(t, store, contracts.PrivilegeL2)
	from := time.Now()
	a := CalendarAdapter{Store: store, Config: CalendarConfig{URL: srv.URL}}
	if _, err := a.Read(t.Context(), from, from.Add(time.Hour), false); err == nil || hits.Load() != 0 {
		t.Fatal("loopback was reachable by default")
	}
	a.Config.AllowPrivateHosts = true
	for _, path := range []string{"/redirect", "/error", "/invalid"} {
		a.Config.URL = srv.URL + path + "?secret=sensitive"
		if _, err := a.Read(t.Context(), from, from.Add(time.Hour), false); err == nil || strings.Contains(err.Error(), "sensitive") {
			t.Fatalf("missing or unsafe error: %v", err)
		}
	}
	if hits.Load() != 3 {
		t.Fatal("followed calendar redirect")
	}
}
