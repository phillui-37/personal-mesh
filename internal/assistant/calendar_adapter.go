package assistant

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/internal/sources"
	"github.com/phillui-37/personal-mesh/pkg/config"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// CalendarConfig selects one read-only feed. URLs may contain private share
// tokens, so this entire config stays server-side. A username selects Basic
// authentication, otherwise a configured credential is sent as a bearer token.
type CalendarConfig struct {
	URL      string `json:"url,omitempty"`
	Mode     string `json:"mode,omitempty"` // "ics" (default) or "caldav"
	Username string `json:"username,omitempty"`
	TokenEnv string `json:"token_env,omitempty"`

	Token             string `json:"-"` // resolved by the Cockpit secret store
	AllowPrivateHosts bool   `json:"-"` // local httptest servers only
}

var calendarEnvName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func (c CalendarConfig) Validate() error {
	if c.Mode != "" && c.Mode != "ics" && c.Mode != "caldav" {
		return errors.New("calendar mode must be ics or caldav")
	}
	if c.TokenEnv != "" && !calendarEnvName.MatchString(c.TokenEnv) {
		return errors.New("invalid calendar credential environment variable")
	}
	auth := c.Token != "" || c.TokenEnv != ""
	if strings.ContainsAny(c.Username, ":\r\n\x00") || (c.Username != "" && !auth) || strings.ContainsAny(c.Token, "\r\n\x00") {
		return errors.New("invalid calendar credentials")
	}
	if c.URL == "" {
		if auth {
			return errors.New("calendar credentials require a URL")
		}
		return nil
	}
	// Do not propagate errors that include private URL components.
	u, err := url.Parse(c.URL)
	if err != nil || strings.Contains(c.URL, "#") || validateCockpitURL("calendar", c.URL, true) != nil {
		return errors.New("invalid calendar URL")
	}
	if !c.AllowPrivateHosts {
		if sources.ValidatePublicURL(c.URL) != nil {
			return errors.New("calendar requires a public URL")
		}
		if auth && u.Scheme != "https" {
			return errors.New("calendar credentials require HTTPS")
		}
	}
	return nil
}

type CalendarEvent struct {
	UID      string    `json:"uid"`
	Summary  string    `json:"summary"`
	Location string    `json:"location"`
	Start    time.Time `json:"start"`
	End      time.Time `json:"end"`
	AllDay   bool      `json:"all_day"`
}

type CalendarSchedule struct {
	Enabled bool            `json:"enabled"`
	Events  []CalendarEvent `json:"events"`
}

type CalendarAdapter struct {
	Config CalendarConfig
	Store  PrivilegeStore
}

// Read returns events overlapping [from, to). The caller supplies the owner's
// location in from for floating and date-only values. Nothing is cached.
func (a CalendarAdapter) Read(ctx context.Context, from, to time.Time, ownerView bool) (CalendarSchedule, error) {
	view := CalendarSchedule{Events: []CalendarEvent{}}
	if DomainFromContext(ctx) == contracts.DomainOps {
		return view, ErrForbidden
	}
	if a.Config.URL == "" {
		return view, nil
	}
	if a.Store == nil {
		return view, ErrPrivilegeStore
	}
	p, err := a.Store.GetPrivilege(ctx, defaultCalendarAccount, defaultCalendarAction)
	if err != nil {
		return view, err
	}
	if p.Account != defaultCalendarAccount || p.Action != defaultCalendarAction || p.Domain != contracts.DomainPersonal || p.BreakerTripped ||
		(p.Level != contracts.PrivilegeL1 && p.Level != contracts.PrivilegeL2 && p.Level != contracts.PrivilegeL3) {
		return view, nil
	}
	if !from.Before(to) {
		return view, errors.New("invalid calendar interval")
	}
	if err := a.Config.Validate(); err != nil {
		return view, err
	}
	req, err := a.Config.request(ctx, from, to)
	if err != nil {
		return view, err
	}
	record := a.Store.RecordPoll
	if ownerView {
		record = a.Store.RecordOwnerAction
	}
	if err := record(ctx, defaultCalendarAccount, defaultCalendarAction); err != nil {
		return view, err
	}
	view.Enabled = true
	data, err := a.Config.fetch(req)
	if err != nil {
		return view, err
	}
	events, err := parseCalendar(data, a.Config.Mode == "caldav", from, to)
	if err != nil {
		return view, errors.New("invalid calendar response")
	}
	slices.SortFunc(events, func(a, b CalendarEvent) int {
		return cmp.Or(a.Start.Compare(b.Start), cmp.Compare(a.UID, b.UID), cmp.Compare(a.Summary, b.Summary),
			cmp.Compare(a.Location, b.Location), a.End.Compare(b.End))
	})
	view.Events = events
	return view, nil
}

const calendarQuery = `<?xml version="1.0" encoding="utf-8"?>
<c:calendar-query xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
  <d:prop><c:calendar-data><c:expand start="%[1]s" end="%[2]s"/></c:calendar-data></d:prop>
  <c:filter><c:comp-filter name="VCALENDAR"><c:comp-filter name="VEVENT">
    <c:time-range start="%[1]s" end="%[2]s"/>
  </c:comp-filter></c:comp-filter></c:filter>
</c:calendar-query>`

func (c CalendarConfig) request(ctx context.Context, from, to time.Time) (*http.Request, error) {
	method := http.MethodGet
	var body io.Reader
	if c.Mode == "caldav" {
		const layout = "20060102T150405Z"
		method = "REPORT"
		body = strings.NewReader(fmt.Sprintf(calendarQuery, from.UTC().Format(layout), to.UTC().Format(layout)))
	}
	req, err := http.NewRequestWithContext(ctx, method, c.URL, body)
	if err != nil {
		return nil, errors.New("invalid calendar request")
	}
	if c.Mode == "caldav" {
		req.Header.Set("Depth", "1")
		req.Header.Set("Content-Type", "application/xml; charset=utf-8")
	}
	token := c.Token
	if token == "" && c.TokenEnv != "" {
		token, err = config.ResolveSecret(c.TokenEnv, true)
		if err != nil || strings.ContainsAny(token, "\r\n\x00") {
			return nil, errors.New("calendar credentials unavailable")
		}
	}
	if c.Username != "" {
		req.SetBasicAuth(c.Username, token)
	} else if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return req, nil
}

func (c CalendarConfig) fetch(req *http.Request) ([]byte, error) {
	client := sources.PublicHTTPClient()
	if c.AllowPrivateHosts {
		// Test-only loopback opt-in retains bounded requests while bypassing
		// the public destination dial guard.
		client.Transport = &http.Transport{}
		client.Timeout = 15 * time.Second
	}
	// Private feed URLs and credentials may only go to the configured endpoint.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("calendar request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("calendar returned HTTP %d", resp.StatusCode)
	}
	const maxResponse = 8 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil || len(body) > maxResponse {
		return nil, errors.New("calendar response unreadable or too large")
	}
	return body, nil
}
