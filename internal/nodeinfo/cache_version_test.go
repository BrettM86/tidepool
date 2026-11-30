package nodeinfo_test

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/nodeinfo"
	"tidepool/internal/store"
)

// recordedSoftware is one RecordSoftware call memoryInstances received.
type recordedSoftware struct {
	Host, Name, Platform, Version string
}

// memoryInstances is an in-memory store.InstanceDiscovery: Get answers the
// stored row or NotFound, RecordSoftware stores and logs its arguments, and
// RecordFetchFailure advances fetched_at keeping everything else.
type memoryInstances struct {
	mu       sync.Mutex
	rows     map[string]store.Instance
	recorded []recordedSoftware
}

func newMemoryInstances(rows ...store.Instance) *memoryInstances {
	m := &memoryInstances{rows: map[string]store.Instance{}}
	for _, row := range rows {
		m.rows[row.Host] = row
	}
	return m
}

func (m *memoryInstances) Get(_ context.Context, host string) (*store.Instance, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.rows[host]
	if !ok {
		return nil, errors.NewNotFoundError("instance", host)
	}
	return &row, nil
}

func (m *memoryInstances) RecordSoftware(_ context.Context, host, name, platform, version string, fetchedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recorded = append(m.recorded, recordedSoftware{Host: host, Name: name, Platform: platform, Version: version})
	m.rows[host] = store.Instance{Host: host, SoftwareName: name, Platform: &platform, SoftwareVersion: version, FetchedAt: fetchedAt}
	return nil
}

func (m *memoryInstances) RecordFetchFailure(_ context.Context, host string, fetchedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	row := m.rows[host]
	row.Host = host
	if row.Platform == nil {
		empty := ""
		row.Platform = &empty
	}
	row.FetchedAt = fetchedAt
	m.rows[host] = row
	return nil
}

func (m *memoryInstances) recordedSoftware() []recordedSoftware {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]recordedSoftware{}, m.recorded...)
}

func platformLabel(label string) *string { return &label }

// TestCacheSoftwareVersion: SoftwareVersion answers the stored name and
// version from a fresh row without asking the instance, keeps a stale
// row's version when the refresh fails, and records and answers a
// refreshed version.
func TestCacheSoftwareVersion(t *testing.T) {
	const host = "lemmy10.test"
	link21 := [2]string{rel21, "https://" + host + "/nodeinfo/2.1"}
	fresh := time.Now().Add(-time.Hour)
	stale := time.Now().Add(-25 * time.Hour)

	tests := []struct {
		name         string
		row          store.Instance
		docs         map[string]fixtureDocument
		wantName     string
		wantVersion  string
		wantPaths    []string
		wantRecorded []recordedSoftware
	}{
		{
			name:        "fresh Lemmy 1.0 row answers without a fetch",
			row:         store.Instance{Host: host, SoftwareName: "lemmy", Platform: platformLabel("lemmy"), SoftwareVersion: "1.0.0-beta.3", FetchedAt: fresh},
			docs:        map[string]fixtureDocument{},
			wantName:    "lemmy",
			wantVersion: "1.0.0-beta.3",
			wantPaths:   []string{},
		},
		{
			name:        "fresh PyLova row answers the raw name and its version",
			row:         store.Instance{Host: host, SoftwareName: "piefed", Platform: platformLabel("pylova"), SoftwareVersion: "0.3.0", FetchedAt: fresh},
			docs:        map[string]fixtureDocument{},
			wantName:    "piefed",
			wantVersion: "0.3.0",
			wantPaths:   []string{},
		},
		{
			name: "stale row whose refresh fails keeps its version",
			row:  store.Instance{Host: host, SoftwareName: "lemmy", Platform: platformLabel("lemmy"), SoftwareVersion: "1.0.0-beta.3", FetchedAt: stale},
			docs: map[string]fixtureDocument{
				"/.well-known/nodeinfo": {status: http.StatusInternalServerError, body: `{}`},
			},
			wantName:    "lemmy",
			wantVersion: "1.0.0-beta.3",
			wantPaths:   []string{"/.well-known/nodeinfo"},
		},
		{
			name: "stale row whose refresh succeeds records and answers the new version",
			row:  store.Instance{Host: host, SoftwareName: "lemmy", Platform: platformLabel("lemmy"), SoftwareVersion: "0.19.20", FetchedAt: stale},
			docs: map[string]fixtureDocument{
				"/.well-known/nodeinfo": {body: wellKnown(link21)},
				"/nodeinfo/2.1":         {body: nodeinfoDocWithVersion(`"1.0.0-beta.3"`)},
			},
			wantName:     "lemmy",
			wantVersion:  "1.0.0-beta.3",
			wantPaths:    []string{"/.well-known/nodeinfo", "/nodeinfo/2.1"},
			wantRecorded: []recordedSoftware{{Host: host, Name: "lemmy", Platform: "lemmy", Version: "1.0.0-beta.3"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			instance := newFixtureInstance(t, tt.docs)
			fetcher, err := nodeinfo.NewFetcher(instance.testClient(), testUserAgent)
			require.NoError(t, err)
			instances := newMemoryInstances(tt.row)
			cache, err := nodeinfo.NewCache(nodeinfo.CacheOptions{Fetcher: fetcher, Store: instances})
			require.NoError(t, err)

			name, version := cache.SoftwareVersion(context.Background(), "https", host)

			assert.Equal(t, tt.wantName, name)
			assert.Equal(t, tt.wantVersion, version)
			assert.Equal(t, tt.wantPaths, requestPaths(instance))
			if tt.wantRecorded != nil {
				assert.Equal(t, tt.wantRecorded, instances.recordedSoftware())
			}
		})
	}
}
