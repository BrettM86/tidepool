package groupcache

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

const (
	groupA = "did:plc:groupa"
	groupB = "did:plc:groupb"
	groupC = "did:plc:groupc"
)

func entryWithDescription(description string) Entry {
	return Entry{Community: store.HostedCommunity{Description: description}}
}

// put stores an entry through a fill with no Invalidate since it began.
func put(cache *Cache, groupDID, description string) {
	cache.Put(cache.BeginFill(groupDID), groupDID, entryWithDescription(description))
}

// descriptionOf returns the cached entry's description and whether it hit.
func descriptionOf(cache *Cache, groupDID string) (string, bool) {
	entry, ok := cache.Get(groupDID)
	return entry.Community.Description, ok
}

func TestCache_EvictsLeastRecentlyUsedPastMaxEntries(t *testing.T) {
	cache := New(Options{MaxEntries: 2})
	put(cache, groupA, "a")
	put(cache, groupB, "b")

	description, ok := descriptionOf(cache, groupA)
	require.True(t, ok, "A is cached")
	require.Equal(t, "a", description)

	put(cache, groupC, "c")

	_, ok = descriptionOf(cache, groupB)
	assert.False(t, ok, "B, least recently used, is evicted")
	description, ok = descriptionOf(cache, groupA)
	assert.True(t, ok, "A, read after B was stored, stays")
	assert.Equal(t, "a", description)
	description, ok = descriptionOf(cache, groupC)
	assert.True(t, ok, "C stays")
	assert.Equal(t, "c", description)
}

func TestCache_EntryOlderThanTTLIsAMiss(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	cache := New(Options{TTL: time.Minute, Now: func() time.Time { return now }})
	put(cache, groupA, "a")

	now = now.Add(59 * time.Second)
	description, ok := descriptionOf(cache, groupA)
	require.True(t, ok, "an entry younger than the TTL is a hit")
	require.Equal(t, "a", description)

	now = now.Add(2 * time.Second)
	_, ok = descriptionOf(cache, groupA)
	assert.False(t, ok, "an entry older than the TTL is a miss")
}

func TestCache_FillBegunBeforeAnInvalidateOfItsGroupIsNotStored(t *testing.T) {
	cache := New(Options{})

	stale := cache.BeginFill(groupA)
	cache.Invalidate(groupA)
	assert.False(t, cache.Put(stale, groupA, entryWithDescription("stale")),
		"a fill begun before an Invalidate of its Group is not stored")
	_, ok := descriptionOf(cache, groupA)
	assert.False(t, ok, "the stale fill left no entry")

	fresh := cache.BeginFill(groupA)
	require.True(t, cache.Put(fresh, groupA, entryWithDescription("fresh")),
		"a fill begun after the Invalidate is stored")
	description, ok := descriptionOf(cache, groupA)
	assert.True(t, ok)
	assert.Equal(t, "fresh", description)
}

// S1: an Invalidate of one Group does not refuse a fill of another.
func TestCache_InvalidateOfAnotherGroupKeepsTheFill(t *testing.T) {
	cache := New(Options{})

	fill := cache.BeginFill(groupA)
	cache.Invalidate(groupB)
	assert.True(t, cache.Put(fill, groupA, entryWithDescription("a")),
		"a fill of A is stored after an Invalidate of B")
}

// A fill is stored only under the Group it was begun for.
func TestCache_FillIsStoredOnlyForItsGroup(t *testing.T) {
	cache := New(Options{})

	fill := cache.BeginFill(groupA)
	assert.False(t, cache.Put(fill, groupB, entryWithDescription("b")))
	_, ok := descriptionOf(cache, groupB)
	assert.False(t, ok)
}

// S2: the zero Fill is never stored, even before any Invalidate.
func TestCache_ZeroFillIsNotStored(t *testing.T) {
	cache := New(Options{})

	assert.False(t, cache.Put(Fill{}, groupA, entryWithDescription("a")))
	_, ok := descriptionOf(cache, groupA)
	assert.False(t, ok)
}

// The per-Group invalidation record is bounded: past its bound it is cleared,
// and a fill begun before the clearing is refused for every Group.
func TestCache_InvalidationRecordIsBounded(t *testing.T) {
	cache := New(Options{MaxEntries: 1})

	fill := cache.BeginFill(groupA)
	cache.Invalidate(groupA)
	for i := range 10 {
		cache.Invalidate(fmt.Sprintf("did:plc:other%d", i))
	}
	assert.LessOrEqual(t, len(cache.invalidatedAt), maxInvalidationsPerEntry)
	assert.False(t, cache.Put(fill, groupA, entryWithDescription("stale")),
		"a fill begun before its Group's Invalidate stays refused after the record is cleared")
	assert.True(t, cache.Put(cache.BeginFill(groupA), groupA, entryWithDescription("fresh")))
}

// S13: Invalidate on a nil *Cache is a no-op, so a nil cache passed as an
// Invalidator is safe.
func TestCache_NilInvalidateIsANoOp(t *testing.T) {
	var cache *Cache
	var invalidator Invalidator = cache
	assert.NotPanics(t, func() { invalidator.Invalidate(groupA) })
}

func TestCache_InvalidateMakesTheGroupAMiss(t *testing.T) {
	cache := New(Options{})
	put(cache, groupA, "a")
	put(cache, groupB, "b")
	_, ok := descriptionOf(cache, groupA)
	require.True(t, ok, "A is cached before the Invalidate")

	cache.Invalidate(groupA)

	_, ok = descriptionOf(cache, groupA)
	assert.False(t, ok, "the invalidated Group is a miss")
	description, ok := descriptionOf(cache, groupB)
	assert.True(t, ok, "another Group's entry stays")
	assert.Equal(t, "b", description)
}

// Chunk 14b: object entries keyed by object id, each tagged with its Group.
const (
	objectA = "https://coves.social/ap/object/did:plc:author/social.coves.community.postv2/3ma"
	objectB = "https://coves.social/ap/object/did:plc:author/social.coves.community.postv2/3mb"
)

func objectEntry(body string) ObjectEntry {
	return ObjectEntry{Status: 200, Body: []byte(body)}
}

// putObject stores an object entry through a fill with no Invalidate since it
// began, and reports whether it was stored.
func putObject(cache *Cache, groupDID, objectID, body string) bool {
	return cache.PutObject(cache.BeginObjectFill(), groupDID, objectID, objectEntry(body))
}

func TestCache_ObjectEntries(t *testing.T) {
	t.Run("a stored object is served", func(t *testing.T) {
		cache := New(Options{})
		require.True(t, putObject(cache, groupA, objectA, `{"type":"Page"}`))
		entry, ok := cache.GetObject(objectA)
		assert.True(t, ok, "the stored object is a hit")
		assert.Equal(t, ObjectEntry{Status: 200, Body: []byte(`{"type":"Page"}`)}, entry)
	})

	t.Run("Invalidate drops the Group's objects and keeps another Group's", func(t *testing.T) {
		cache := New(Options{})
		require.True(t, putObject(cache, groupA, objectA, "a"))
		require.True(t, putObject(cache, groupB, objectB, "b"))

		cache.Invalidate(groupA)

		_, ok := cache.GetObject(objectA)
		assert.False(t, ok, "the invalidated Group's object is a miss")
		entry, ok := cache.GetObject(objectB)
		assert.True(t, ok, "another Group's object stays")
		assert.Equal(t, []byte("b"), entry.Body)
	})

	t.Run("a fill begun before an Invalidate of its Group is not stored", func(t *testing.T) {
		cache := New(Options{})
		stale := cache.BeginObjectFill()
		cache.Invalidate(groupA)
		assert.False(t, cache.PutObject(stale, groupA, objectA, objectEntry("stale")))
		_, ok := cache.GetObject(objectA)
		assert.False(t, ok, "the stale fill left no entry")

		require.True(t, putObject(cache, groupA, objectA, "fresh"), "a fill begun after the Invalidate is stored")
		entry, ok := cache.GetObject(objectA)
		assert.True(t, ok)
		assert.Equal(t, []byte("fresh"), entry.Body)
	})

	t.Run("an entry older than the TTL is a miss", func(t *testing.T) {
		now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
		cache := New(Options{TTL: time.Minute, Now: func() time.Time { return now }})
		require.True(t, putObject(cache, groupA, objectA, "a"))

		now = now.Add(59 * time.Second)
		_, ok := cache.GetObject(objectA)
		require.True(t, ok, "an entry younger than the TTL is a hit")

		now = now.Add(2 * time.Second)
		_, ok = cache.GetObject(objectA)
		assert.False(t, ok, "an entry older than the TTL is a miss")

		assert.NotPanics(t, func() {
			cache.Invalidate(groupA)
			cache.Invalidate(groupA)
		}, "the expired entry left no trace in the Group's object index")
		require.True(t, putObject(cache, groupA, objectA, "fresh"))
		entry, ok := cache.GetObject(objectA)
		assert.True(t, ok)
		assert.Equal(t, []byte("fresh"), entry.Body)
	})

	t.Run("object and Group entries share the bound", func(t *testing.T) {
		cache := New(Options{MaxEntries: 2})
		put(cache, groupA, "group a")
		require.True(t, putObject(cache, groupB, objectA, "a"))
		require.True(t, putObject(cache, groupB, objectB, "b"))

		_, ok := descriptionOf(cache, groupA)
		assert.False(t, ok, "the least recently used Group entry is evicted by an object entry")
		_, ok = cache.GetObject(objectA)
		require.True(t, ok)
		_, ok = cache.GetObject(objectB)
		require.True(t, ok)

		put(cache, groupA, "group a again")
		_, ok = cache.GetObject(objectA)
		assert.False(t, ok, "the least recently used object entry is evicted by a Group entry")
		description, ok := descriptionOf(cache, groupA)
		assert.True(t, ok)
		assert.Equal(t, "group a again", description)

		assert.NotPanics(t, func() {
			cache.Invalidate(groupB)
			cache.Invalidate(groupB)
		}, "the evicted object left no trace in the Group's object index")
		_, ok = cache.GetObject(objectB)
		assert.False(t, ok, "Invalidate drops the Group's remaining object")
	})

	t.Run("a nil cache is a miss", func(t *testing.T) {
		var cache *Cache
		var entry ObjectEntry
		var ok bool
		assert.NotPanics(t, func() { entry, ok = cache.GetObject(objectA) })
		assert.False(t, ok)
		assert.Equal(t, ObjectEntry{}, entry)
	})
}
