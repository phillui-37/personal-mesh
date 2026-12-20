package assistant

import (
	"bytes"
	"encoding/xml"
	"errors"
	"strings"
	"time"
	"unicode/utf8"
)

var errCalendarData = errors.New("invalid calendar data")

// CalDAV calendar-query returns DAV:multistatus. Read inline calendar-data
// only. In particular, never fetch arbitrary hrefs supplied in the response.
type calendarMultiStatus struct {
	XMLName   xml.Name `xml:"DAV: multistatus"`
	Responses []struct {
		Status string `xml:"DAV: status"`
		Props  []struct {
			Status string `xml:"DAV: status"`
			Prop   struct {
				Data *string `xml:"urn:ietf:params:xml:ns:caldav calendar-data"`
			} `xml:"DAV: prop"`
		} `xml:"DAV: propstat"`
	} `xml:"DAV: response"`
}

func parseCalendar(data []byte, caldav bool, from, to time.Time) ([]CalendarEvent, error) {
	data = bytes.TrimSpace(bytes.TrimPrefix(data, []byte("\xef\xbb\xbf")))
	p := calendarParser{from: from, to: to, zones: make(map[string]*time.Location), events: []CalendarEvent{}}
	if !caldav || !bytes.HasPrefix(data, []byte("<")) {
		if err := p.parseICS(string(data)); err != nil {
			return nil, err
		}
		return p.events, nil
	}
	var multi calendarMultiStatus
	if err := xml.Unmarshal(data, &multi); err != nil {
		return nil, errCalendarData
	}
	for _, resp := range multi.Responses {
		if !davSuccess(resp.Status) {
			return nil, errCalendarData
		}
		found := false
		for _, stat := range resp.Props {
			if stat.Prop.Data == nil {
				continue
			}
			if !davSuccess(stat.Status) || p.parseICS(*stat.Prop.Data) != nil {
				return nil, errCalendarData
			}
			found = true
		}
		if !found {
			// A 207 can contain per-resource authorization or property failures.
			return nil, errCalendarData
		}
	}
	return p.events, nil
}

func davSuccess(status string) bool {
	fields := strings.Fields(status)
	return len(fields) == 0 || len(fields) >= 2 && fields[1] == "200"
}

type calendarParser struct {
	from, to time.Time
	zones    map[string]*time.Location
	events   []CalendarEvent
}

var calendarText = strings.NewReplacer(`\n`, "\n", `\N`, "\n", `\,`, ",", `\;`, ";", `\\`, `\`)

func (p *calendarParser) parseICS(raw string) error {
	// Unfold before decoding text. A physical line may break inside a UTF-8
	// code point. XML decoders normalize CRLF to LF in calendar-data.
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	raw = strings.ReplaceAll(strings.ReplaceAll(raw, "\n ", ""), "\n\t", "")
	if !utf8.ValidString(raw) {
		return errCalendarData
	}
	var components []string
	var ev CalendarEvent
	var seen, cancelled, endDate bool
	for line := range strings.SplitSeq(raw, "\n") {
		if line == "" {
			continue
		}
		key, params, value := calendarProperty(line)
		switch key {
		case "BEGIN":
			name := strings.ToUpper(value)
			if len(components) == 0 {
				if name != "VCALENDAR" {
					return errCalendarData
				}
				seen = true
			} else if len(components) == 1 && name == "VEVENT" {
				ev, cancelled, endDate = CalendarEvent{}, false, false
			}
			components = append(components, name)
			continue
		case "END":
			n := len(components)
			if n == 0 || !strings.EqualFold(components[n-1], value) {
				return errCalendarData
			}
			if n == 2 && components[1] == "VEVENT" && !cancelled {
				if ev.Start.IsZero() || !ev.End.IsZero() && (ev.AllDay != endDate || ev.End.Before(ev.Start)) {
					return errCalendarData
				}
				if ev.End.IsZero() {
					ev.End = ev.Start
					if ev.AllDay {
						ev.End = ev.Start.AddDate(0, 0, 1)
					}
				}
				// DTEND is exclusive. A timed event without an end is an instant.
				if ev.Start.Before(p.to) && (ev.End.After(p.from) || !ev.Start.Before(p.from)) {
					p.events = append(p.events, ev)
				}
			}
			components = components[:n-1]
			continue
		}
		// Ignore other components, including nested VALARM properties.
		if len(components) != 2 || components[1] != "VEVENT" {
			continue
		}
		var err error
		switch key {
		case "SUMMARY":
			ev.Summary = calendarText.Replace(value)
		case "UID":
			ev.UID = calendarText.Replace(value)
		case "LOCATION":
			ev.Location = calendarText.Replace(value)
		case "STATUS":
			cancelled = strings.EqualFold(value, "CANCELLED")
		case "DTSTART":
			ev.Start, ev.AllDay, err = p.parseTime(params, value)
		case "DTEND":
			ev.End, endDate, err = p.parseTime(params, value)
		}
		if err != nil {
			return errCalendarData
		}
	}
	if !seen || len(components) != 0 {
		return errCalendarData
	}
	return nil
}

// A quoted parameter (e.g. ALTREP="cid:...") can itself contain a colon.
func calendarProperty(line string) (string, string, string) {
	quoted := false
	for i, ch := range line {
		switch ch {
		case '"':
			quoted = !quoted
		case ':':
			if !quoted {
				name, params, _ := strings.Cut(line[:i], ";")
				return strings.ToUpper(name), params, line[i+1:]
			}
		}
	}
	return "", "", ""
}

func (p *calendarParser) parseTime(params, value string) (time.Time, bool, error) {
	loc := p.from.Location()
	dateOnly := len(value) == 8
	var zone string
	for param := range strings.SplitSeq(params, ";") {
		k, v, _ := strings.Cut(param, "=")
		v = strings.Trim(v, `"`)
		switch strings.ToUpper(k) {
		case "VALUE":
			dateOnly = strings.EqualFold(v, "DATE")
		case "TZID":
			zone = strings.TrimPrefix(v, "/")
		}
	}
	if dateOnly {
		t, err := time.ParseInLocation("20060102", value, loc)
		return t, true, err
	}
	if strings.HasSuffix(value, "Z") {
		value, loc = strings.TrimSuffix(value, "Z"), time.UTC
	} else if zone != "" {
		loc = p.zones[zone]
		if loc == nil {
			var err error
			loc, err = time.LoadLocation(zone)
			if err != nil {
				return time.Time{}, false, err
			}
			p.zones[zone] = loc
		}
	}
	t, err := time.ParseInLocation("20060102T150405", value, loc)
	return t, false, err
}
