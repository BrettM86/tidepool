package hostgate

import (
	"context"
	"testing"
	"time"
)

// Suggestion (store.go MemoryStore): the zero value is usable.
func TestMemoryStore_ZeroValueSavesAndLoads(t *testing.T) {
	var s MemoryStore
	until := base.Add(time.Minute)
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("SaveHold on a zero MemoryStore panicked: %v", r)
			}
		}()
		if _, err := s.SaveHold(context.Background(), "lemmy.world", DirectionFetch, until, true); err != nil {
			t.Fatalf("SaveHold: %v", err)
		}
	}()
	rows, err := s.LoadHolds(context.Background())
	if err != nil {
		t.Fatalf("LoadHolds: %v", err)
	}
	if len(rows) != 1 || rows[0].Host != "lemmy.world" || !rows[0].FetchHoldUntil.Equal(until) {
		t.Fatalf("LoadHolds: got %+v, want lemmy.world fetch hold until %v", rows, until)
	}
}

// Suggestion (store.go NewMemoryStore): seeded rows are keyed on the stored
// (normalised) key, so a save under that key finds the seeded row.
func TestMemoryStore_SeededRowsNormalised(t *testing.T) {
	for _, seeded := range []string{"Lemmy.WORLD", "lemmy.world.", "lemmy.world:8443"} {
		t.Run(seeded, func(t *testing.T) {
			s := NewMemoryStore(HostState{Host: seeded, FetchStreak: 2})
			stored, err := s.SaveFetchStreak(context.Background(), "lemmy.world", 3, false)
			if err != nil {
				t.Fatalf("SaveFetchStreak: %v", err)
			}
			if !stored {
				t.Fatalf("seeded %q: a save to lemmy.world without may-create stored nothing; want the seeded row found under its normalised key", seeded)
			}
		})
	}
}
