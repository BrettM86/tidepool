package ratelimit

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type windowClock struct{ at time.Time }

func (c *windowClock) now() time.Time { return c.at }

func TestWindowCounter_AdmitsLimitPerKeyPerWindow(t *testing.T) {
	clock := &windowClock{at: time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)}
	counter := NewWindowCounter(2, time.Hour, clock.now)
	assert.True(t, counter.Allow("a"))
	assert.True(t, counter.Allow("a"))
	assert.False(t, counter.Allow("a"), "a's window is spent")
	assert.False(t, counter.Available("a"))
	assert.True(t, counter.Allow("b"), "each key has its own window")
	clock.at = clock.at.Add(time.Hour)
	assert.True(t, counter.Available("a"), "a's window closed an hour after it opened")
	assert.True(t, counter.Allow("a"))
}

// A refund returns the charge without moving the window's start: the window
// still closes an hour after its first admitted event.
func TestWindowCounter_RefundKeepsTheWindowStart(t *testing.T) {
	clock := &windowClock{at: time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)}
	counter := NewWindowCounter(1, time.Hour, clock.now)
	require.True(t, counter.Allow("a"))
	clock.at = clock.at.Add(50 * time.Minute)
	counter.Refund("a")
	require.True(t, counter.Allow("a"), "the refunded event is available again")
	clock.at = clock.at.Add(10 * time.Minute)
	assert.True(t, counter.Allow("a"), "the window opened at 0:00 closed at 1:00, not 1:50")
}

// Past maxKeys open windows a new key is refused (fail closed) until windows
// close; keys already open keep their counts.
func TestWindowCounter_RefusesNewKeysPastTheKeyCap(t *testing.T) {
	clock := &windowClock{at: time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)}
	counter := newWindowCounterCapped(5, time.Hour, clock.now, 3)
	for i := range 3 {
		require.True(t, counter.Allow(fmt.Sprint(i)))
	}
	assert.False(t, counter.Available("new"), "no room for a fourth key")
	assert.False(t, counter.Allow("new"), "a fourth key is refused")
	assert.True(t, counter.Allow("0"), "an open key is still counted")
	clock.at = clock.at.Add(time.Hour)
	assert.True(t, counter.Allow("new"), "closed windows make room")
	assert.Equal(t, 1, counter.keys(), "closed windows are dropped")
}
