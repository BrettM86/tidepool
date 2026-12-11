package outbound

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
)

// A host whose POSTs all finished and whose slots are all in the past is
// dropped from the pacer's map, so the map holds only hosts still pacing,
// not every host ever contacted.
func TestHostPacer_DropsIdleHosts(t *testing.T) {
	p := newHostPacer(DefaultHostConcurrency, DefaultHostRate, nil)
	start := time.Now()

	_, _, acquired := p.acquire("a.test", start, false)
	require.True(t, acquired)
	p.release("a.test") // answered within the interval: its next slot is still ahead
	p.holdUntil("b.test", start.Add(time.Second))
	_, _, acquired = p.acquire("c.test", start, false)
	require.True(t, acquired)
	p.release("c.test")

	later := start.Add(2 * hostPacerSweepInterval)
	_, _, acquired = p.acquire("d.test", later, false)
	require.True(t, acquired)

	p.mu.Lock()
	defer p.mu.Unlock()
	assert.Len(t, p.hosts, 1, "only the host with a POST open remains")
	assert.Contains(t, p.hosts, "d.test")
}

// A reserved override token is spent only near its turn. A delivery that
// comes back long after it (held behind a 429 or a full host) gives it up and
// waits on the bucket like any other request, so late tokens never add up to
// a burst above the host's override.
func TestHostPacer_OverdueReservedTokenIsDropped(t *testing.T) {
	limits := ap.NewHostLimits()
	limits.SetOverrides(map[string]float64{"slow.example": 1})
	p := newHostPacer(DefaultHostConcurrency, DefaultHostRate, limits)
	start := time.Now()
	_, ok := limits.ReserveToken("slow.example", start) // another client spends the token
	require.True(t, ok)

	parkUntil, held := p.overrideToken("slow.example", "delivery-1", start)
	require.False(t, held)
	require.False(t, parkUntil.IsZero(), "no token at hand: the delivery reserves a turn and parks")

	_, held = p.overrideToken("slow.example", "delivery-1", parkUntil)
	assert.True(t, held, "back at its turn, the delivery holds its reserved token")

	_, held = p.overrideToken("slow.example", "delivery-1", parkUntil.Add(5*time.Second))
	assert.False(t, held, "five override intervals (and past reservedTokenGrace) late, the reserved token is given up")
	p.mu.Lock()
	defer p.mu.Unlock()
	assert.NotContains(t, p.reserved, "delivery-1")
}

// A fast override's interval is shorter than a worker's idle poll (one second
// in main), so a reserved token stays spendable for at least
// reservedTokenGrace after its turn: a delivery that comes back on the next
// poll still holds it instead of giving it up every time.
func TestHostPacer_ReservedTokenOutlastsAnIdlePoll(t *testing.T) {
	limits := ap.NewHostLimits()
	limits.SetOverrides(map[string]float64{"slow.example": 5})
	p := newHostPacer(DefaultHostConcurrency, DefaultHostRate, limits)
	start := time.Now()
	for range 3 { // other clients hold the next turns
		_, ok := limits.ReserveToken("slow.example", start)
		require.True(t, ok)
	}

	parkUntil, held := p.overrideToken("slow.example", "delivery-1", start)
	require.False(t, held)
	require.False(t, parkUntil.IsZero())

	_, held = p.overrideToken("slow.example", "delivery-1", parkUntil.Add(1200*time.Millisecond))
	assert.True(t, held, "back one idle poll after its turn, the delivery still holds its token")
}
