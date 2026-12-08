package assistant

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func EncodeFloat32Vector(vec []float32) []byte {
	out := make([]byte, 4*len(vec))
	for i, v := range vec {
		binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(v))
	}
	return out
}
func DecodeFloat32Vector(raw []byte) ([]float32, error) {
	if len(raw)%4 != 0 {
		return nil, errors.New("invalid float32 vector length")
	}
	out := make([]float32, len(raw)/4)
	for i := range out {
		out[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[i*4:]))
		if math.IsNaN(float64(out[i])) || math.IsInf(float64(out[i]), 0) {
			return nil, errors.New("non-finite vector value")
		}
	}
	return out, nil
}
func CosineSimilarity(a, b []float32) float64 {
	if len(a) != len(b) || len(a) == 0 {
		return 0
	}
	var dot, aa, bb float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		aa += float64(a[i]) * float64(a[i])
		bb += float64(b[i]) * float64(b[i])
	}
	if aa == 0 || bb == 0 {
		return 0
	}
	return dot / math.Sqrt(aa*bb)
}

type EmbeddingClient interface {
	Embed(context.Context, string, string) ([]float32, error)
}
type HubEmbeddingClient struct {
	BaseURL, Token string
	Client         *http.Client
}

func NewHubEmbeddingClient(baseURL, token string) *HubEmbeddingClient {
	return &HubEmbeddingClient{BaseURL: strings.TrimRight(baseURL, "/"), Token: token, Client: &http.Client{Timeout: 500 * time.Millisecond}}
}
func (c *HubEmbeddingClient) Embed(ctx context.Context, model, input string) ([]float32, error) {
	body, _ := json.Marshal(map[string]string{"model": model, "input": input})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/embeddings", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	client := c.Client
	if client == nil {
		client = &http.Client{Timeout: 500 * time.Millisecond}
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, fmt.Errorf("embedding hub status %d", res.StatusCode)
	}
	var payload struct {
		Data []struct {
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err = json.NewDecoder(res.Body).Decode(&payload); err != nil {
		return nil, err
	}
	if len(payload.Data) == 0 {
		return nil, errors.New("empty embedding response")
	}
	return payload.Data[0].Embedding, nil
}

type MemoryEmbeddingSettings struct {
	OwnerID       string    `json:"owner_id"`
	Enabled       bool      `json:"enabled"`
	Model         string    `json:"model"`
	MinSimilarity float64   `json:"min_similarity"`
	UpdatedAt     time.Time `json:"updated_at"`
}
type MemoryEmbeddingStats struct {
	Settings                MemoryEmbeddingSettings `json:"settings"`
	IndexedCount            int                     `json:"indexed_count"`
	ActiveModelIndexedCount int                     `json:"active_model_indexed_count"`
}
type EmbeddingMatch struct {
	MemoryID string
	Score    float64
}
type BackfillReport struct {
	Embedded int    `json:"embedded"`
	Skipped  int    `json:"skipped"`
	Errors   int    `json:"errors"`
	Message  string `json:"message,omitempty"`
}
type storedEmbedding struct {
	owner, model, id, hash string
	vec                    []float32
}
type MemoryEmbeddingStore struct {
	db       *sql.DB
	mu       sync.RWMutex
	settings map[string]MemoryEmbeddingSettings
	vectors  map[string]storedEmbedding
}

func NewMemoryEmbeddingStore(db *sql.DB) *MemoryEmbeddingStore {
	return &MemoryEmbeddingStore{db: db, settings: map[string]MemoryEmbeddingSettings{}, vectors: map[string]storedEmbedding{}}
}
func (s *MemoryEmbeddingStore) GetSettings(ctx context.Context, owner string) (MemoryEmbeddingSettings, error) {
	owner = strings.TrimSpace(owner)
	if owner == "" {
		return MemoryEmbeddingSettings{}, ErrAffectInvalid
	}
	def := MemoryEmbeddingSettings{OwnerID: owner, MinSimilarity: .35}
	if s.db == nil {
		s.mu.RLock()
		v, ok := s.settings[owner]
		s.mu.RUnlock()
		if ok {
			return v, nil
		}
		return def, nil
	}
	err := s.db.QueryRowContext(ctx, "SELECT owner_id,enabled,model,min_similarity,updated_at FROM memory_embedding_settings WHERE owner_id=$1", owner).Scan(&def.OwnerID, &def.Enabled, &def.Model, &def.MinSimilarity, &def.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return def, nil
	}
	return def, err
}
func (s *MemoryEmbeddingStore) SaveSettings(ctx context.Context, v MemoryEmbeddingSettings) error {
	v.OwnerID = strings.TrimSpace(v.OwnerID)
	v.Model = strings.TrimSpace(v.Model)
	if v.OwnerID == "" || v.MinSimilarity < 0 || v.MinSimilarity > 1 || strings.ContainsAny(v.Model, "\r\n\x00") {
		return errors.New("invalid embedding settings")
	}
	v.UpdatedAt = time.Now().UTC()
	if s.db == nil {
		s.mu.Lock()
		s.settings[v.OwnerID] = v
		s.mu.Unlock()
		return nil
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO memory_embedding_settings(owner_id,enabled,model,min_similarity,updated_at) VALUES($1,$2,$3,$4,$5) ON CONFLICT(owner_id) DO UPDATE SET enabled=excluded.enabled,model=excluded.model,min_similarity=excluded.min_similarity,updated_at=excluded.updated_at`, v.OwnerID, v.Enabled, v.Model, v.MinSimilarity, v.UpdatedAt)
	return err
}
func (s *MemoryEmbeddingStore) UpsertVector(ctx context.Context, owner, id, model, hash string, vec []float32) error {
	if len(vec) == 0 {
		return errors.New("empty embedding")
	}
	for _, v := range vec {
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return errors.New("non-finite embedding")
		}
	}
	raw := EncodeFloat32Vector(vec)
	now := time.Now().UTC()
	if s.db == nil {
		s.mu.Lock()
		s.vectors[id] = storedEmbedding{owner, model, id, hash, vec}
		s.mu.Unlock()
		return nil
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO memory_claim_embeddings(memory_id,owner_id,model,dims,vector,content_sha256,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(memory_id) DO UPDATE SET owner_id=excluded.owner_id,model=excluded.model,dims=excluded.dims,vector=excluded.vector,content_sha256=excluded.content_sha256,updated_at=excluded.updated_at`, id, owner, model, len(vec), raw, hash, now)
	return err
}
func (s *MemoryEmbeddingStore) Search(ctx context.Context, owner, model string, q []float32, minScore float64, limit int) ([]EmbeddingMatch, error) {
	var all []storedEmbedding
	if s.db == nil {
		s.mu.RLock()
		for _, v := range s.vectors {
			if v.owner == owner && v.model == model {
				all = append(all, v)
			}
		}
		s.mu.RUnlock()
	} else {
		rows, err := s.db.QueryContext(ctx, "SELECT memory_id,content_sha256,vector FROM memory_claim_embeddings WHERE owner_id=$1 AND model=$2", owner, model)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var v storedEmbedding
			var raw []byte
			if err = rows.Scan(&v.id, &v.hash, &raw); err != nil {
				return nil, err
			}
			v.owner = owner
			v.model = model
			v.vec, err = DecodeFloat32Vector(raw)
			if err != nil {
				return nil, err
			}
			all = append(all, v)
		}
		if err = rows.Err(); err != nil {
			return nil, err
		}
	}
	out := []EmbeddingMatch{}
	for _, v := range all {
		score := CosineSimilarity(q, v.vec)
		if score >= minScore {
			out = append(out, EmbeddingMatch{v.id, score})
		}
	}
	sortEmbeddingMatches(out)
	if limit >= 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
func sortEmbeddingMatches(v []EmbeddingMatch) {
	for i := 1; i < len(v); i++ {
		for j := i; j > 0 && (v[j].Score > v[j-1].Score || (v[j].Score == v[j-1].Score && v[j].MemoryID < v[j-1].MemoryID)); j-- {
			v[j], v[j-1] = v[j-1], v[j]
		}
	}
}
func (s *MemoryEmbeddingStore) Stats(ctx context.Context, owner string) (MemoryEmbeddingStats, error) {
	st, err := s.GetSettings(ctx, owner)
	if err != nil {
		return MemoryEmbeddingStats{}, err
	}
	out := MemoryEmbeddingStats{Settings: st}
	if s.db == nil {
		s.mu.RLock()
		for _, v := range s.vectors {
			if v.owner == owner {
				out.IndexedCount++
				if v.model == st.Model {
					out.ActiveModelIndexedCount++
				}
			}
		}
		s.mu.RUnlock()
		return out, nil
	}
	err = s.db.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(SUM(CASE WHEN model=$2 THEN 1 ELSE 0 END),0) FROM memory_claim_embeddings WHERE owner_id=$1", owner, st.Model).Scan(&out.IndexedCount, &out.ActiveModelIndexedCount)
	return out, err
}
func (s *MemoryEmbeddingStore) BackfillOwnerClaims(ctx context.Context, owner string, ledger SharedMemoryStore, client EmbeddingClient, maxBatch int) (BackfillReport, error) {
	st, err := s.GetSettings(ctx, owner)
	if err != nil {
		return BackfillReport{}, err
	}
	if !st.Enabled || st.Model == "" {
		return BackfillReport{Skipped: 1, Message: "embedding indexing disabled"}, nil
	}
	if maxBatch <= 0 {
		maxBatch = 50
	}
	route := st.Model
	if IsLocalModelRoute(st.Model) {
		route = defaultLane1MemoryRoute
	}
	resp, err := ledger.Retrieve(ctx, contracts.MemoryRetrieveRequest{
		RequestID:         nextLane1MemoryRequestID("embedding-backfill"),
		OwnerID:           owner,
		Actor:             "assistant:embedding",
		DeviceID:          "assistant-core",
		Purpose:           defaultLane1MemoryPurpose,
		ModelRoute:        route,
		MaxItems:          maxBatch,
		IncludeUnverified: boolPointer(false),
	})
	if err != nil {
		return BackfillReport{}, err
	}
	report := BackfillReport{}
	for _, item := range resp.Items {
		claim, e := ledger.GetClaim(ctx, owner, item.MemoryID)
		if e != nil || claim == nil {
			report.Errors++
			continue
		}
		if !contracts.RoutePermitsClaim(route, claim.PermittedRoutes, claim.DataClass) {
			report.Skipped++
			continue
		}
		body := claim.ContentBody
		if body == "" {
			body = string(claim.ContentJSON)
		}
		text := strings.TrimSpace(claim.Subject + "\n" + body)
		sum := sha256.Sum256([]byte(text))
		hash := hex.EncodeToString(sum[:])
		if s.hasHash(ctx, owner, item.MemoryID, st.Model, hash) {
			report.Skipped++
			continue
		}
		vec, e := client.Embed(ctx, st.Model, text)
		if e != nil {
			report.Errors++
			continue
		}
		if e = s.UpsertVector(ctx, owner, item.MemoryID, st.Model, hash, vec); e != nil {
			report.Errors++
		} else {
			report.Embedded++
		}
	}
	return report, nil
}
func (s *MemoryEmbeddingStore) hasHash(ctx context.Context, owner, id, model, hash string) bool {
	if s.db == nil {
		s.mu.RLock()
		v, ok := s.vectors[id]
		s.mu.RUnlock()
		return ok && v.owner == owner && v.model == model && v.hash == hash
	}
	var count int
	return s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM memory_claim_embeddings WHERE owner_id=$1 AND memory_id=$2 AND model=$3 AND content_sha256=$4", owner, id, model, hash).Scan(&count) == nil && count > 0
}
