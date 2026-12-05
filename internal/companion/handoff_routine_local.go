package companion

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

type LocalHandoffRecord struct {
	ClientRequestID string                  `json:"client_request_id"`
	Offer           contracts.HandoffOffer  `json:"offer"`
	RequestHash     string                  `json:"request_hash"`
	Status          string                  `json:"status"`
	RejectedStatus  int                     `json:"rejected_status,omitempty"`
	HandoffID       string                  `json:"handoff_id,omitempty"`
	LastError       string                  `json:"last_error,omitempty"`
	Handoff         *contracts.Handoff      `json:"handoff,omitempty"`
	Stale           bool                    `json:"-"` // Refresh result for the current read only.
}

type LocalHandoffPartition struct {
	OwnerID   string               `json:"owner_id"`
	DeviceID  string               `json:"device_id"`
	ServerURL string               `json:"server_url"`
	Records   []LocalHandoffRecord `json:"records"`
}

type LocalHandoffStoreState struct {
	Partitions []LocalHandoffPartition `json:"partitions"`
}

type LocalRoutinePartition struct {
	OwnerID   string              `json:"owner_id"`
	DeviceID  string              `json:"device_id"`
	ServerURL string              `json:"server_url"`
	Routines  []contracts.Routine `json:"routines"`
	UpdatedAt time.Time           `json:"updated_at"`
}

type LocalRoutineCache struct {
	Partitions []LocalRoutinePartition `json:"partitions"`
}

func (s *LocalStore) loadHandoffs() (LocalHandoffStoreState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := LocalHandoffStoreState{Partitions: []LocalHandoffPartition{}}
	err := s.read("handoffs.json", &state)
	return state, err
}

func (s *LocalStore) saveHandoffs(state LocalHandoffStoreState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeJSONAtomic(s.dir, "handoffs.json", state)
}

func (s *LocalStore) loadRoutines() (LocalRoutineCache, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cache := LocalRoutineCache{Partitions: []LocalRoutinePartition{}}
	err := s.read("routines.json", &cache)
	return cache, err
}

func (s *LocalStore) saveRoutines(cache LocalRoutineCache) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeJSONAtomic(s.dir, "routines.json", cache)
}

func writeJSONAtomic(dir, name string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(dir, name)
	file, err := os.CreateTemp(dir, filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tempPath := file.Name()
	defer os.Remove(tempPath)
	if err := file.Chmod(0600); err != nil {
		_ = file.Close()
		return err
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(tempPath, path)
}

func partitionIndex[T any](partitions []T, ownerID, deviceID, serverURL string, identity func(T) (string, string, string)) int {
	for index, partition := range partitions {
		owner, device, server := identity(partition)
		if owner == ownerID && device == deviceID && server == serverURL {
			return index
		}
	}
	return -1
}

func canonicalOfferHash(offer contracts.HandoffOffer) (string, error) {
	return contracts.CanonicalOfferHash(offer)
}

var ErrLocalHandoffNotFound = errors.New("handoff not found")
var ErrLocalHandoffAmbiguous = errors.New("ID matches two local receipts; specify by=client_request_id or by=handoff_id")
var errInvalidHandoffLookup = errors.New("by must be client_request_id or handoff_id")

const (
	handoffLookupClientRequestID = "client_request_id"
	handoffLookupCanonicalID     = "handoff_id"
)
var ErrHandoffIdempotencyMismatch = errors.New("idempotency_mismatch")

func (d *Daemon) handoffPartition(state *LocalHandoffStoreState) *LocalHandoffPartition {
	index := partitionIndex(state.Partitions, d.cfg.OwnerID, d.cfg.DeviceID, d.cfg.ServerURL,
		func(item LocalHandoffPartition) (string, string, string) { return item.OwnerID, item.DeviceID, item.ServerURL })
	if index < 0 {
		state.Partitions = append(state.Partitions, LocalHandoffPartition{OwnerID: d.cfg.OwnerID, DeviceID: d.cfg.DeviceID, ServerURL: d.cfg.ServerURL, Records: []LocalHandoffRecord{}})
		return &state.Partitions[len(state.Partitions)-1]
	}
	return &state.Partitions[index]
}

func (d *Daemon) SubmitLocalHandoff(ctx context.Context, offer contracts.HandoffOffer) (LocalHandoffRecord, bool, error) {
	if offer.ClientRequestID == "" {
		id := make([]byte, 16)
		if _, err := rand.Read(id); err != nil { return LocalHandoffRecord{}, false, err }
		offer.ClientRequestID = "req_" + hex.EncodeToString(id)
	}
	hash, err := canonicalOfferHash(offer)
	if err != nil { return LocalHandoffRecord{}, false, err }

	d.mu.Lock()
	state, err := d.store.loadHandoffs()
	if err != nil { d.mu.Unlock(); return LocalHandoffRecord{}, false, err }
	partition := d.handoffPartition(&state)
	for index := range partition.Records {
		record := &partition.Records[index]
		if record.ClientRequestID == offer.ClientRequestID {
			if record.RequestHash != hash {
				existingHash, hashErr := canonicalOfferHash(record.Offer)
				if hashErr != nil || existingHash != hash {
					d.mu.Unlock()
					return *record, true, ErrHandoffIdempotencyMismatch
				}
				record.RequestHash = hash
				if err := d.store.saveHandoffs(state); err != nil {
					d.mu.Unlock()
					return LocalHandoffRecord{}, true, err
				}
			}
			result := *record
			d.mu.Unlock()
			return result, true, nil
		}
	}
	record := LocalHandoffRecord{ClientRequestID: offer.ClientRequestID, Offer: offer, RequestHash: hash, Status: "pending"}
	partition.Records = append(partition.Records, record)
	if err := d.store.saveHandoffs(state); err != nil { d.mu.Unlock(); return LocalHandoffRecord{}, false, err }
	d.mu.Unlock()
	status, flushErr := d.flushHandoff(ctx, offer.ClientRequestID)
	latest, getErr := d.readLocalHandoff(offer.ClientRequestID, handoffLookupClientRequestID)
	if getErr != nil { return record, false, getErr }
	if flushErr != nil && latest.Status == "pending" { return latest, false, nil }
	if flushErr != nil && status != http.StatusAccepted { return latest, false, flushErr }
	return latest, false, nil
}

func (d *Daemon) flushHandoff(ctx context.Context, id string) (int, error) {
	d.mu.Lock()
	state, err := d.store.loadHandoffs()
	if err != nil { d.mu.Unlock(); return 0, err }
	partition := d.handoffPartition(&state)
	var record *LocalHandoffRecord
	for index := range partition.Records { if partition.Records[index].ClientRequestID == id { record = &partition.Records[index]; break } }
	if record == nil || record.Status != "pending" { d.mu.Unlock(); return http.StatusOK, nil }
	offer := record.Offer
	d.mu.Unlock()
	if d.client == nil {
		return http.StatusServiceUnavailable, errors.New("companion client unavailable")
	}
	handoff, status, callErr := d.client.SubmitHandoff(ctx, offer)
	d.mu.Lock()
	defer d.mu.Unlock()
	state, err = d.store.loadHandoffs()
	if err != nil { return status, err }
	partition = d.handoffPartition(&state)
	for index := range partition.Records {
		if partition.Records[index].ClientRequestID != id { continue }
		current := &partition.Records[index]
		if current.Status != "pending" {
			return http.StatusOK, nil
		}
		switch {
		case callErr == nil && (status == http.StatusOK || status == http.StatusCreated):
			current.Status, current.HandoffID, current.Handoff, current.LastError = "accepted", handoff.HandoffID, &handoff, ""
		case status >= 400 && status < 500 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests:
			current.Status, current.LastError = "rejected", callErr.Error()
			current.RejectedStatus = status
		default:
			current.Status = "pending"
			if callErr != nil { current.LastError = callErr.Error() } else { current.LastError = fmt.Sprintf("handoff returned HTTP %d", status) }
		}
		if err := d.store.saveHandoffs(state); err != nil { return status, err }
		return status, callErr
	}
	return status, ErrLocalHandoffNotFound
}

func (d *Daemon) FlushPendingHandoffs(ctx context.Context) error {
	d.mu.Lock()
	state, err := d.store.loadHandoffs()
	if err != nil { d.mu.Unlock(); return err }
	partition := d.handoffPartition(&state)
	ids := []string{}
	for _, record := range partition.Records { if record.Status == "pending" { ids = append(ids, record.ClientRequestID) } }
	d.mu.Unlock()
	var firstErr error
	for _, id := range ids { if _, err := d.flushHandoff(ctx, id); err != nil && firstErr == nil { firstErr = err } }
	return firstErr
}

func (d *Daemon) ListLocalHandoffs(context.Context) ([]LocalHandoffRecord, error) {
	d.mu.Lock(); defer d.mu.Unlock()
	state, err := d.store.loadHandoffs(); if err != nil { return nil, err }
	partition := d.handoffPartition(&state)
	records := append([]LocalHandoffRecord{}, partition.Records...)
	sort.Slice(records, func(i, j int) bool { return records[i].ClientRequestID < records[j].ClientRequestID })
	return records, nil
}

func (d *Daemon) readLocalHandoff(id, by string) (LocalHandoffRecord, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	state, err := d.store.loadHandoffs()
	if err != nil {
		return LocalHandoffRecord{}, err
	}
	partition := d.handoffPartition(&state)
	var clientMatch, canonicalMatch *LocalHandoffRecord
	for i := range partition.Records {
		record := &partition.Records[i]
		if by != handoffLookupCanonicalID && record.ClientRequestID == id {
			clientMatch = record
		}
		if by != handoffLookupClientRequestID && record.HandoffID != "" && record.HandoffID == id {
			canonicalMatch = record
		}
	}
	if clientMatch != nil {
		if canonicalMatch != nil && clientMatch != canonicalMatch {
			return LocalHandoffRecord{}, ErrLocalHandoffAmbiguous
		}
		return *clientMatch, nil
	}
	if canonicalMatch != nil {
		return *canonicalMatch, nil
	}
	return LocalHandoffRecord{}, ErrLocalHandoffNotFound
}

func (d *Daemon) nextRefreshSeq() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.refreshSeq++
	return d.refreshSeq
}

// GetLocalHandoff looks up an ID in both namespaces unless lookupBy selects one.
func (d *Daemon) GetLocalHandoff(ctx context.Context, id string, lookupBy ...string) (LocalHandoffRecord, error) {
	var by string
	if len(lookupBy) != 0 {
		by = lookupBy[0]
		if len(lookupBy) != 1 || (by != handoffLookupClientRequestID && by != handoffLookupCanonicalID) {
			return LocalHandoffRecord{}, errInvalidHandoffLookup
		}
	}
	record, err := d.readLocalHandoff(id, by)
	if err != nil || record.HandoffID == "" {
		return record, err
	}
	seq := d.nextRefreshSeq()
	handoff, refreshErr := d.client.GetHandoff(ctx, record.HandoffID)

	d.mu.Lock()
	defer d.mu.Unlock()
	state, err := d.store.loadHandoffs()
	if err != nil {
		return record, err
	}
	partition := d.handoffPartition(&state)
	for i := range partition.Records {
		current := &partition.Records[i]
		if current.ClientRequestID != record.ClientRequestID {
			continue
		}
		if seq <= d.handoffRefreshSeq[current.ClientRequestID] {
			return *current, nil
		}
		if refreshErr != nil {
			if !upstreamUnavailable(refreshErr) {
				return *current, refreshErr
			}
			result := *current
			result.Stale = true
			return result, nil
		}
		current.Handoff = &handoff
		if err := d.store.saveHandoffs(state); err != nil {
			return record, err
		}
		d.handoffRefreshSeq[current.ClientRequestID] = seq
		return *current, nil
	}
	return record, ErrLocalHandoffNotFound
}

func upstreamUnavailable(err error) bool {
	if errors.Is(err, errInvalidUpstreamResponse) {
		return true
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		code := apiErr.StatusCode
		return code == http.StatusRequestTimeout || code == http.StatusTooManyRequests || code >= 500 && code < 600
	}
	var networkErr net.Error
	var opErr *net.OpError
	return errors.As(err, &opErr) ||
		(errors.As(err, &networkErr) && networkErr.Timeout()) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func (d *Daemon) ListLocalRoutines(ctx context.Context) ([]contracts.Routine, bool, error) {
	seq := d.nextRefreshSeq()
	routines, refreshErr := d.client.ListRoutines(ctx)
	stale := refreshErr != nil && upstreamUnavailable(refreshErr)

	d.mu.Lock()
	defer d.mu.Unlock()
	if seq > d.routineRefreshSeq && refreshErr != nil && !stale {
		return nil, false, refreshErr
	}
	cache, err := d.store.loadRoutines()
	if err != nil {
		return nil, stale, err
	}
	index := partitionIndex(cache.Partitions, d.cfg.OwnerID, d.cfg.DeviceID, d.cfg.ServerURL,
		func(item LocalRoutinePartition) (string, string, string) { return item.OwnerID, item.DeviceID, item.ServerURL })
	if seq <= d.routineRefreshSeq {
		return cache.Partitions[index].Routines, false, nil
	}
	if stale {
		if index < 0 || cache.Partitions[index].Routines == nil {
			return []contracts.Routine{}, true, nil
		}
		return cache.Partitions[index].Routines, true, nil
	}

	entry := LocalRoutinePartition{
		OwnerID: d.cfg.OwnerID, DeviceID: d.cfg.DeviceID, ServerURL: d.cfg.ServerURL,
		Routines: routines, UpdatedAt: time.Now().UTC(),
	}
	if index < 0 {
		cache.Partitions = append(cache.Partitions, entry)
	} else {
		cache.Partitions[index] = entry
	}
	if err := d.store.saveRoutines(cache); err != nil {
		return nil, false, err
	}
	d.routineRefreshSeq = seq
	return routines, false, nil
}

func (d *Daemon) CreateLocalRoutine(ctx context.Context, def contracts.RoutineDefinition) (contracts.Routine, int, error) {
	return d.client.CreateRoutine(ctx, def)
}

func (d *Daemon) dedupeOutboxByEventID(events []contracts.DeviceOutboxEvent) []contracts.DeviceOutboxEvent {
	byID := map[string]int{}
	result := make([]contracts.DeviceOutboxEvent, 0, len(events))
	for _, event := range events { if index, ok := byID[event.EventID]; ok { if event.EventSeq > result[index].EventSeq { result[index] = event }; continue }; byID[event.EventID] = len(result); result = append(result, event) }
	return result
}
