package assistant

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/phillui-37/personal-mesh/internal/sources"
)

// InfoSourcesRunner manages private personal info source definitions and triggers
// idempotent crawls into the shared memory ledger.
type InfoSourcesRunner interface {
	ListSources() ([]sources.Source, error)
	SaveSources(list []sources.Source) ([]sources.Source, error)
	MutateSources(fn func(current []sources.Source) ([]sources.Source, error)) ([]sources.Source, error)
	CrawlNow(ctx context.Context) (sources.CrawlReport, error)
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
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "sources": []sources.Source{}})
		return
	}
	list, err := runner.ListSources()
	if err != nil {
		s.logger.Error("list info sources failed", "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load info sources"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"enabled": true, "sources": list})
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
	var req sources.RegistryFile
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
	saved, err := runner.SaveSources(req.Sources)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"enabled": true, "sources": saved})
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
	rep, err := runner.CrawlNow(r.Context())
	if err != nil {
		s.logger.Error("info sources crawl failed", "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, rep)
}
