package sync

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestPerIPCounter: reserve-then-check per key, a refused reserve rolls its
// own increment back, keys are independent, and release deletes an entry
// once its count reaches zero (the map cannot grow without bound).
func TestPerIPCounter(t *testing.T) {
	t.Run("max 2", func(t *testing.T) {
		c := newPerIPCounter(2)
		require.True(t, c.reserve("203.0.113.5"))
		require.True(t, c.reserve("203.0.113.5"))
		require.False(t, c.reserve("203.0.113.5"), "a third reservation must be refused")
		require.Equal(t, 2, c.count("203.0.113.5"), "a refused reserve rolls back")

		require.True(t, c.reserve("203.0.113.6"), "another IP has its own bucket")
		require.Equal(t, 1, c.count("203.0.113.6"))
		require.Equal(t, 2, c.len())

		c.release("203.0.113.5")
		c.release("203.0.113.5")
		require.Equal(t, 0, c.count("203.0.113.5"))
		require.Equal(t, 1, c.len(), "an entry at zero is deleted")
	})

	t.Run("max 1", func(t *testing.T) {
		c := newPerIPCounter(1)
		require.True(t, c.reserve("203.0.113.7"))
		require.False(t, c.reserve("203.0.113.7"))
		require.Equal(t, 1, c.count("203.0.113.7"))
		require.Equal(t, 1, c.len())

		c.release("203.0.113.7")
		require.Equal(t, 0, c.count("203.0.113.7"))
		require.Equal(t, 0, c.len())
	})
}
