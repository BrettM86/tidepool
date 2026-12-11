package ratelimit

import (
	"sync"
	"time"
)

// WindowCounter admits at most limit events per key in a fixed window. A
// key's window opens at its first admitted event and closes window later;
// the next admitted event after that opens a fresh one. Unlike Limiter it
// grants no burst refill inside the window: a key that spends its limit
// waits for the window to close. It holds at most maxWindowCounterKeys open
// windows and refuses a new key past that (fail closed). Construct with
// NewWindowCounter.
type WindowCounter struct {
	limit   int
	maxKeys int
	window  time.Duration
	now     func() time.Time

	mutex   sync.Mutex
	windows map[string]windowCount
	// opened lists windows in the order they opened, which is the order they
	// close, so closed ones are dropped from the front. An entry whose key
	// has since opened a newer window is stale and dropped when reached.
	opened []openedWindow
}

type windowCount struct {
	start time.Time
	count int
}

type openedWindow struct {
	key   string
	start time.Time
}

// maxWindowCounterKeys bounds a WindowCounter's open windows.
const maxWindowCounterKeys = 100_000

// NewWindowCounter builds a WindowCounter admitting limit events per key per
// window, on now (nil means time.Now).
func NewWindowCounter(limit int, window time.Duration, now func() time.Time) *WindowCounter {
	return newWindowCounterCapped(limit, window, now, maxWindowCounterKeys)
}

func newWindowCounterCapped(limit int, window time.Duration, now func() time.Time, maxKeys int) *WindowCounter {
	if now == nil {
		now = time.Now
	}
	return &WindowCounter{limit: limit, maxKeys: maxKeys, window: window, now: now, windows: map[string]windowCount{}}
}

// Available reports, without charging, whether key has an event left in its
// current window (or room to open one).
func (c *WindowCounter) Available(key string) bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	now := c.now()
	c.pruneLocked(now)
	current, open := c.windows[key]
	if !open {
		return len(c.windows) < c.maxKeys && c.limit > 0
	}
	return current.count < c.limit
}

// Allow charges one event to key and reports true when its window has one
// left; otherwise it charges nothing and reports false.
func (c *WindowCounter) Allow(key string) bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	now := c.now()
	c.pruneLocked(now)
	current, open := c.windows[key]
	if !open {
		if len(c.windows) >= c.maxKeys || c.limit <= 0 {
			return false
		}
		current = windowCount{start: now}
		c.opened = append(c.opened, openedWindow{key: key, start: now})
	}
	if current.count >= c.limit {
		return false
	}
	current.count++
	c.windows[key] = current
	return true
}

// Refund returns one event charged by Allow to key's current window, for an
// admission that went no further. The window keeps its start.
func (c *WindowCounter) Refund(key string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.pruneLocked(c.now())
	current, open := c.windows[key]
	if !open || current.count == 0 {
		return
	}
	current.count--
	c.windows[key] = current
}

// pruneLocked drops the windows closed at now, oldest first.
func (c *WindowCounter) pruneLocked(now time.Time) {
	dropped := 0
	for _, entry := range c.opened {
		if now.Before(entry.start.Add(c.window)) {
			break
		}
		if current, ok := c.windows[entry.key]; ok && current.start.Equal(entry.start) {
			delete(c.windows, entry.key)
		}
		dropped++
	}
	if dropped > 0 {
		c.opened = c.opened[dropped:]
	}
}

// keys is the number of open windows (tests).
func (c *WindowCounter) keys() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return len(c.windows)
}
