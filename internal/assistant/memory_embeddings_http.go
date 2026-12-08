package assistant

import (
	"encoding/json"
	"net/http"
	"strings"
)

type embeddingHTTPConfig struct {
	store  *MemoryEmbeddingStore
	client EmbeddingClient
	owner  string
	ledger SharedMemoryStore
}

func (s *Server) SetMemoryEmbeddings(store *MemoryEmbeddingStore, client EmbeddingClient, owner string) {
	s.embeddingCfg = embeddingHTTPConfig{store: store, client: client, owner: strings.TrimSpace(owner), ledger: s.ledger}
}
func (s *Server) handleMemoryEmbeddings(w http.ResponseWriter, r *http.Request) {
	cfg := s.embeddingCfg
	if cfg.store == nil || cfg.owner == "" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "memory embeddings unavailable"})
		return
	}
	if !s.authorizePersonaOwner(w, r, cfg.owner) {
		return
	}
	switch r.Method {
	case http.MethodGet:
		out, err := cfg.store.Stats(r.Context(), cfg.owner)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": "embedding stats unavailable"})
			return
		}
		writeJSON(w, 200, out)
	case http.MethodPut:
		var body struct {
			Enabled       bool    `json:"enabled"`
			Model         string  `json:"model"`
			MinSimilarity float64 `json:"min_similarity"`
		}
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&body) != nil {
			writeJSON(w, 400, map[string]string{"error": "invalid settings"})
			return
		}
		if cfg.store.SaveSettings(r.Context(), MemoryEmbeddingSettings{OwnerID: cfg.owner, Enabled: body.Enabled, Model: body.Model, MinSimilarity: body.MinSimilarity}) != nil {
			writeJSON(w, 400, map[string]string{"error": "invalid settings"})
			return
		}
		out, _ := cfg.store.Stats(r.Context(), cfg.owner)
		writeJSON(w, 200, out)
	case "POST":
		if cfg.client == nil {
			writeJSON(w, 503, map[string]string{"error": "embedding client unavailable"})
			return
		}
		out, err := cfg.store.BackfillOwnerClaims(r.Context(), cfg.owner, cfg.ledger, cfg.client, 50)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": "embedding reindex failed"})
			return
		}
		writeJSON(w, 200, out)
	}
}
