package hostgate

import (
	"context"
	"sync"
	"time"
)

// Direction is the direction a hold covers.
type Direction int

// Directions.
const (
	DirectionFetch Direction = iota
	DirectionDelivery
)

// HostState is one host's stored state, keyed by the bare hostname.
type HostState struct {
	Host              string
	FetchHoldUntil    time.Time
	DeliveryHoldUntil time.Time
	FetchStreak       int
}

// StateStore persists holds and the fetch 429 streak. Each save takes the
// turn's may-create policy: without it a save to a host with no stored row
// stores nothing and reports stored false with a nil error.
type StateStore interface {
	LoadHolds(ctx context.Context) ([]HostState, error)
	SaveHold(ctx context.Context, host string, direction Direction, until time.Time, mayCreate bool) (stored bool, err error)
	SaveFetchStreak(ctx context.Context, host string, streak int, mayCreate bool) (stored bool, err error)
}

// MemoryStore is an in-memory StateStore. A row exists once seeded or saved
// with mayCreate. It is safe for concurrent use; the zero value is an empty
// store.
type MemoryStore struct {
	mu   sync.Mutex
	rows map[string]HostState
}

// NewMemoryStore returns a store holding rows, each keyed on its bare
// hostname (lowercased, no trailing dot or port).
func NewMemoryStore(rows ...HostState) *MemoryStore {
	m := &MemoryStore{rows: make(map[string]HostState, len(rows))}
	for _, row := range rows {
		row.Host = parseHostKey(row.Host).stored
		m.rows[row.Host] = row
	}
	return m
}

// put stores row under host. Caller holds m.mu.
func (m *MemoryStore) put(host string, row HostState) {
	if m.rows == nil {
		m.rows = map[string]HostState{}
	}
	m.rows[host] = row
}

// LoadHolds implements StateStore.
func (m *MemoryStore) LoadHolds(ctx context.Context) ([]HostState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]HostState, 0, len(m.rows))
	for _, row := range m.rows {
		out = append(out, row)
	}
	return out, nil
}

// SaveHold implements StateStore.
func (m *MemoryStore) SaveHold(ctx context.Context, host string, direction Direction, until time.Time, mayCreate bool) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.rows[host]
	if !ok && !mayCreate {
		return false, nil
	}
	row.Host = host
	switch direction {
	case DirectionDelivery:
		row.DeliveryHoldUntil = until
	default:
		row.FetchHoldUntil = until
	}
	m.put(host, row)
	return true, nil
}

// SaveFetchStreak implements StateStore.
func (m *MemoryStore) SaveFetchStreak(ctx context.Context, host string, streak int, mayCreate bool) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.rows[host]
	if !ok && !mayCreate {
		return false, nil
	}
	row.Host = host
	row.FetchStreak = streak
	m.put(host, row)
	return true, nil
}
