// Package groupcache caches what the user origin serves for a hosted Group:
// the gate result (actor and hosted community, or the deleted marker), the
// outbox items and the moderators document, keyed by Group DID, and the
// object documents served for the Group's subjects, keyed by object id. Both
// kinds share one bound on entry count and age.
package groupcache

import (
	"container/list"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"tidepool/internal/store"
)

// Invalidator drops a Group's cached entry after a write that changes what
// the Group serves. Callers treat a nil Invalidator as a no-op, and a nil
// *Cache's Invalidate is one.
type Invalidator interface {
	Invalidate(groupDID string)
}

// Options configures a Cache. Zero values take the defaults.
type Options struct {
	// MaxEntries bounds the number of cached entries, Group and object
	// entries together; the least recently used is evicted past it.
	MaxEntries int
	// TTL is how long an entry is served after it was stored.
	TTL time.Duration
	// Now is the clock; nil uses time.Now.
	Now func() time.Time
}

// Entry is one Group's cached serving state.
type Entry struct {
	Actor     store.APActor
	Community store.HostedCommunity
	// Deleted marks a deleted Group, served as a Tombstone since DeletedAt.
	Deleted   bool
	DeletedAt time.Time
	// Outbox holds the outbox items of a Group that is not deleted.
	Outbox []json.RawMessage
	// Moderators holds the moderators document of a Group that is not
	// deleted.
	Moderators json.RawMessage
}

// Fill is the token a reader takes for one Group before reading the store
// for its entry. Put stores the entry only for that Group and only when no
// Invalidate of it completed since the token was taken. The zero Fill is
// never stored.
type Fill struct {
	groupDID   string
	generation uint64
}

// Default limits for a zero Options.
const (
	DefaultMaxEntries = 4096
	DefaultTTL        = 60 * time.Second
)

// maxInvalidationsPerEntry bounds the per-Group invalidation record at this
// many Groups per cache entry; past it the record is cleared and every fill
// begun before the clearing is refused.
const maxInvalidationsPerEntry = 4

// Cache is a bounded LRU + TTL cache of Group and object entries. It is safe for
// concurrent use.
type Cache struct {
	maxEntries int
	ttl        time.Duration
	now        func() time.Time

	mu sync.Mutex
	// generation counts completed Invalidate calls, from 1.
	generation uint64
	// invalidatedAt is the generation of each Group's latest Invalidate.
	invalidatedAt map[string]uint64
	// floor is the generation invalidatedAt was last cleared at: a fill
	// begun before it is refused for every Group.
	floor uint64
	// recency orders Group and object entries most recently used first.
	recency *list.List
	entries map[string]*list.Element
	// objects holds object entries by object id; groupObjects indexes them
	// by the Group they were served for.
	objects      map[string]*list.Element
	groupObjects map[string]map[string]struct{}
}

// cachedEntry is a Group entry, or an object entry when isObject is set.
type cachedEntry struct {
	groupDID string
	entry    Entry
	isObject bool
	objectID string
	object   ObjectEntry
	storedAt time.Time
}

// New returns a Cache.
func New(opts Options) *Cache {
	cache := &Cache{
		maxEntries:    opts.MaxEntries,
		ttl:           opts.TTL,
		now:           opts.Now,
		generation:    1,
		floor:         1,
		invalidatedAt: make(map[string]uint64),
		recency:       list.New(),
		entries:       make(map[string]*list.Element),
		objects:       make(map[string]*list.Element),
		groupObjects:  make(map[string]map[string]struct{}),
	}
	if cache.maxEntries <= 0 {
		cache.maxEntries = DefaultMaxEntries
	}
	if cache.ttl <= 0 {
		cache.ttl = DefaultTTL
	}
	if cache.now == nil {
		cache.now = time.Now
	}
	return cache
}

// Get returns the Group's entry and whether it is cached and fresh.
func (c *Cache) Get(groupDID string) (Entry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	element, ok := c.entries[groupDID]
	if !ok {
		return Entry{}, false
	}
	cached := element.Value.(*cachedEntry)
	if c.now().Sub(cached.storedAt) > c.ttl {
		c.remove(element)
		return Entry{}, false
	}
	c.recency.MoveToFront(element)
	return copyEntry(cached.entry), true
}

// BeginFill returns the token for a fill of groupDID about to read the
// store.
func (c *Cache) BeginFill(groupDID string) Fill {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Fill{groupDID: groupDID, generation: c.generation}
}

// Put stores entry for groupDID unless fill was taken for another Group or
// an Invalidate of groupDID completed after fill was taken, and reports
// whether it stored it.
func (c *Cache) Put(fill Fill, groupDID string, entry Entry) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if fill.groupDID != groupDID || fill.generation < c.floor || c.invalidatedAt[groupDID] > fill.generation {
		return false
	}
	cached := &cachedEntry{groupDID: groupDID, entry: copyEntry(entry), storedAt: c.now()}
	if element, ok := c.entries[groupDID]; ok {
		element.Value = cached
		c.recency.MoveToFront(element)
		return true
	}
	c.entries[groupDID] = c.recency.PushFront(cached)
	c.evictPastBound()
	return true
}

func (c *Cache) evictPastBound() {
	for c.recency.Len() > c.maxEntries {
		c.remove(c.recency.Back())
	}
}

// Invalidate drops the Group's entry and its object entries, and refuses
// every fill of either already begun. It is a no-op on a nil Cache.
func (c *Cache) Invalidate(groupDID string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if element, ok := c.entries[groupDID]; ok {
		c.remove(element)
	}
	for objectID := range c.groupObjects[groupDID] {
		c.remove(c.objects[objectID])
	}
	c.generation++
	c.invalidatedAt[groupDID] = c.generation
	if len(c.invalidatedAt) > c.maxEntries*maxInvalidationsPerEntry {
		clear(c.invalidatedAt)
		c.floor = c.generation
	}
}

func (c *Cache) remove(element *list.Element) {
	c.recency.Remove(element)
	cached := element.Value.(*cachedEntry)
	if !cached.isObject {
		delete(c.entries, cached.groupDID)
		return
	}
	delete(c.objects, cached.objectID)
	if objectIDs := c.groupObjects[cached.groupDID]; objectIDs != nil {
		delete(objectIDs, cached.objectID)
		if len(objectIDs) == 0 {
			delete(c.groupObjects, cached.groupDID)
		}
	}
}

// copyEntry copies the entry's top-level outbox and moderators slices so a
// caller cannot reorder or replace a cached entry's items.
func copyEntry(entry Entry) Entry {
	if entry.Outbox != nil {
		entry.Outbox = slices.Clone(entry.Outbox)
	}
	if entry.Moderators != nil {
		entry.Moderators = slices.Clone(entry.Moderators)
	}
	return entry
}

// ObjectEntry is one served object document: its status and its body.
// WebURL is the subject's Coves web page a browser is redirected to; empty
// when there is none (not a 200, or the page could not be built).
type ObjectEntry struct {
	Status int
	Body   []byte
	WebURL string
}

// ObjectFill is the token a reader takes before reading the store for an
// object entry. PutObject stores the entry only when no Invalidate of its
// Group completed since the token was taken, and only when the token is not
// older than the last clearing of the invalidation record (the floor). The
// zero ObjectFill is never stored.
type ObjectFill struct {
	generation uint64
}

// BeginObjectFill returns the token for an object fill about to read the
// store. A nil Cache returns the zero ObjectFill.
func (c *Cache) BeginObjectFill() ObjectFill {
	if c == nil {
		return ObjectFill{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return ObjectFill{generation: c.generation}
}

// PutObject stores entry for objectID, tagged with groupDID, unless an
// Invalidate of groupDID completed after fill was taken, and reports whether
// it stored it. A nil Cache stores nothing.
func (c *Cache) PutObject(fill ObjectFill, groupDID, objectID string, entry ObjectEntry) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if fill.generation < c.floor || c.invalidatedAt[groupDID] > fill.generation {
		return false
	}
	if element, ok := c.objects[objectID]; ok {
		c.remove(element)
	}
	cached := &cachedEntry{
		groupDID: groupDID,
		isObject: true,
		objectID: objectID,
		object:   copyObjectEntry(entry),
		storedAt: c.now(),
	}
	c.objects[objectID] = c.recency.PushFront(cached)
	if c.groupObjects[groupDID] == nil {
		c.groupObjects[groupDID] = make(map[string]struct{})
	}
	c.groupObjects[groupDID][objectID] = struct{}{}
	c.evictPastBound()
	return true
}

// GetObject returns the cached entry for objectID and whether it is cached
// and fresh. A nil Cache is a miss.
func (c *Cache) GetObject(objectID string) (ObjectEntry, bool) {
	if c == nil {
		return ObjectEntry{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	element, ok := c.objects[objectID]
	if !ok {
		return ObjectEntry{}, false
	}
	cached := element.Value.(*cachedEntry)
	if c.now().Sub(cached.storedAt) > c.ttl {
		c.remove(element)
		return ObjectEntry{}, false
	}
	c.recency.MoveToFront(element)
	return copyObjectEntry(cached.object), true
}

func copyObjectEntry(entry ObjectEntry) ObjectEntry {
	entry.Body = slices.Clone(entry.Body)
	return entry
}
