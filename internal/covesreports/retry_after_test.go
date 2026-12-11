package covesreports

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// Final review r4 S32: a delta-seconds Retry-After too large for a Duration
// is the longest Duration, never a wrapped (negative or short) one.
func TestRetryAfter_IntegerOverflowIsTheLongestDuration(t *testing.T) {
	assert.Equal(t, time.Duration(math.MaxInt64), retryAfter("9223372036854775807"))
	assert.Equal(t, time.Duration(math.MaxInt64), retryAfter("99999999999999999999"))
	assert.Equal(t, 30*time.Second, retryAfter("30"))
	assert.Equal(t, time.Duration(-1), retryAfter(""))
	assert.Equal(t, time.Duration(-1), retryAfter("soon"))
}
