package assistant

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/internal/sources"
)

var errInfoSourcesConflict = errors.New("info sources modified concurrently; reload and retry")

func hashInfoSources(list []sources.Source) string {
	if list == nil {
		list = []sources.Source{}
	}
	raw, _ := json.Marshal(list)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:12])
}

// InfoSourcesRunner manages private personal info source definitions and triggers
// idempotent crawls into the shared memory ledger.
type InfoSourcesRunner interface {
	ListSources() ([]sources.Source, error)
	SaveSources(list []sources.Source) ([]sources.Source, error)
	MutateSources(fn func(current []sources.Source) ([]sources.Source, error)) ([]sources.Source, error)
	CrawlNow(ctx context.Context) (sources.CrawlReport, error)
}

// InfoSourcesDueRunner is an optional extension for runners that track per-source
// crawl schedules and support due-only scheduled crawls.
type InfoSourcesDueRunner interface {
	HasDueSources(now time.Time) (bool, error)
	CrawlDue(ctx context.Context) (sources.CrawlReport, error)
}

// InfoSourcesStatusProvider is an optional extension exposing per-source schedule
// and last-crawl status metadata to Cockpit and IM.
type InfoSourcesStatusProvider interface {
	SourceStatuses(now time.Time) (map[string]sources.SourceStatus, error)
}

// SetInfoSourcesRunner binds the personal info-sources runner and owning OwnerID.
func (s *Server) SetInfoSourcesRunner(runner InfoSourcesRunner, ownerID string) {
	s.personaMu.Lock()
	s.infoSourcesRunner = runner
	s.infoSourcesOwnerID = strings.TrimSpace(ownerID)
	s.personaMu.Unlock()
}

func (s *Server) getInfoSourcesRunner() (InfoSourcesRunner, string) {
	s.personaMu.Lock()
	defer s.personaMu.Unlock()
	return s.infoSourcesRunner, s.infoSourcesOwnerID
}

func (s *Server) handleGetInfoSources(w http.ResponseWriter, r *http.Request) {
	runner, ownerID := s.getInfoSourcesRunner()
	if !s.authorizePersonaOwner(w, r, ownerID) {
		return
	}
	if runner == nil {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "sources": []sources.Source{}, "sha256": hashInfoSources(nil)})
		return
	}
	list, err := runner.ListSources()
	if err != nil {
		s.logger.Error("list info sources failed", "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load info sources"})
		return
	}
	payload := map[string]any{"enabled": true, "sources": list, "sha256": hashInfoSources(list)}
	if sp, ok := runner.(InfoSourcesStatusProvider); ok {
		if statuses, serr := sp.SourceStatuses(time.Now().UTC()); serr == nil {
			payload["statuses"] = statuses
		}
	}
	writeJSON(w, http.StatusOK, payload)
}

func (s *Server) handlePutInfoSources(w http.ResponseWriter, r *http.Request) {
	runner, ownerID := s.getInfoSourcesRunner()
	if !s.authorizePersonaOwner(w, r, ownerID) {
		return
	}
	if runner == nil {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "info_sources_disabled", "error": "info_sources is not configured"})
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 256<<10))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read request body"})
		return
	}
	var req struct {
		Sources        []sources.Source `json:"sources"`
		ExpectedSHA256 string           `json:"expected_sha256,omitempty"`
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.Sources == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "sources array is required (use [] to clear)"})
		return
	}
	expected := strings.TrimSpace(req.ExpectedSHA256)
	saved, err := runner.MutateSources(func(current []sources.Source) ([]sources.Source, error) {
		if expected != "" && hashInfoSources(current) != expected {
			return nil, errInfoSourcesConflict
		}
		return req.Sources, nil
	})
	if err != nil {
		if errors.Is(err, errInfoSourcesConflict) {
			writeJSON(w, http.StatusConflict, map[string]string{"code": "sources_conflict", "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	payload := map[string]any{"enabled": true, "sources": saved, "sha256": hashInfoSources(saved)}
	if sp, ok := runner.(InfoSourcesStatusProvider); ok {
		if statuses, serr := sp.SourceStatuses(time.Now().UTC()); serr == nil {
			payload["statuses"] = statuses
		}
	}
	writeJSON(w, http.StatusOK, payload)
}

func (s *Server) handleCrawlInfoSources(w http.ResponseWriter, r *http.Request) {
	runner, ownerID := s.getInfoSourcesRunner()
	if !s.authorizePersonaOwner(w, r, ownerID) {
		return
	}
	if runner == nil {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "info_sources_disabled", "error": "info_sources is not configured"})
		return
	}
	dueOnly := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("due_only")), "true") ||
		strings.TrimSpace(r.URL.Query().Get("due_only")) == "1"
	var (
		rep sources.CrawlReport
		err error
	)
	if dueOnly {
		if dr, ok := runner.(InfoSourcesDueRunner); ok {
			rep, err = dr.CrawlDue(r.Context())
		} else {
			rep, err = runner.CrawlNow(r.Context())
		}
	} else {
		rep, err = runner.CrawlNow(r.Context())
	}
	if err != nil {
		s.logger.Error("info sources crawl failed", "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, rep)
}
