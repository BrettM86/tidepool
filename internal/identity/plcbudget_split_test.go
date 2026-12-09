package identity

import (
	"context"
	stderrors "errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// With a separate UpdateBudget, a handle update and a mint each have a slot
// at once: neither waits for the other. The update passes a nil hook, so the
// Minter's own routing picks the budget.
func TestPLCWriteBudget_SeparateUpdateBudgetDoesNotShareSlots(t *testing.T) {
	fixture := newBudgetFixture(t, budgetFixtureOptions{updatesPerMinute: 30})
	ctx, _ := cancellableContext(t)

	result := new(HandleUpdateResult)
	update := startCall("UpdateHandle", func() error {
		var err error
		*result, err = fixture.minter.UpdateHandle(ctx, budgetTestDID, budgetTestHandle, nil)
		return err
	})
	mint := fixture.startMint(ctx, budgetMintRequest)

	require.NoError(t, update.result(t))
	require.Equal(t, HandleUpdateApplied, result.Outcome)
	require.NoError(t, mint.result(t))
	require.Equal(t, []time.Time{clockStart, clockStart}, fixture.plc.postTimes(),
		"both POSTs go out at once, with no clock advance")
}

// The update budget keeps its own pace: at 30 a minute the next update slot
// is 2 seconds away, not the mint budget's 12.
func TestPLCWriteBudget_UpdateBudgetPacesAtItsOwnRate(t *testing.T) {
	fixture := newBudgetFixture(t, budgetFixtureOptions{updatesPerMinute: 30})

	_, err := fixture.minter.UpdateHandle(t.Context(), budgetTestDID, budgetTestHandle, nil)

	require.NoError(t, err)
	require.False(t, fixture.updateBudget.Allow(), "nil beforeSubmit charged the update budget")
	require.True(t, fixture.budget.Allow(), "an update charges nothing to the mint budget")
	fixture.clock.Advance(2 * time.Second)
	require.True(t, fixture.updateBudget.Allow(), "the update slot recovers after 60s/30")
}

// A 429 on an update pauses updates only: plc.directory limits If-Match
// updates separately, so mints keep going.
func TestPLCWriteBudget_UpdateRateLimitPausesOnlyUpdates(t *testing.T) {
	fixture := newBudgetFixture(t, budgetFixtureOptions{
		updatesPerMinute: 30,
		post: func(string, int) plcResponse {
			return plcResponse{status: http.StatusTooManyRequests, headers: map[string]string{"Retry-After": "300"}}
		},
	})

	// A no-op hook, so the retries after the first 429 do not wait out the
	// pause on the manual clock.
	noWait := func(context.Context) error { return nil }
	_, err := fixture.minter.UpdateHandle(t.Context(), budgetTestDID, budgetTestHandle, noWait)

	var rateLimited *PLCRateLimitedError
	require.True(t, stderrors.As(err, &rateLimited), "an update answered 429 is a rate limit: %v", err)
	require.True(t, fixture.updateBudget.Paused())
	require.False(t, fixture.budget.Paused(), "a 429 on an update must not pause mints")
	require.Contains(t, fixture.logs.String(), `"kind":"update","plc_budget":"update"`)
}

// A 429 on an update's GET of the PLC head pauses the update budget too.
func TestPLCWriteBudget_UpdateReadRateLimitPausesOnlyUpdates(t *testing.T) {
	fixture := newBudgetFixture(t, budgetFixtureOptions{
		updatesPerMinute: 30,
		get: func(int) plcResponse {
			return plcResponse{status: http.StatusTooManyRequests, headers: map[string]string{"Retry-After": "300"}}
		},
	})

	_, err := fixture.minter.UpdateHandle(t.Context(), budgetTestDID, budgetTestHandle, nil)

	require.Error(t, err)
	require.True(t, fixture.updateBudget.Paused())
	require.False(t, fixture.budget.Paused(), "a 429 on an update read must not pause mints")
}

// A 429 on a mint pauses mints only.
func TestPLCWriteBudget_MintRateLimitPausesOnlyMints(t *testing.T) {
	fixture := newBudgetFixture(t, budgetFixtureOptions{
		updatesPerMinute: 30,
		post: func(string, int) plcResponse {
			return plcResponse{status: http.StatusTooManyRequests, headers: map[string]string{"Retry-After": "300"}}
		},
	})

	_, err := fixture.minter.MintActor(t.Context(), budgetMintRequest)

	require.Error(t, err)
	require.True(t, fixture.budget.Paused())
	require.False(t, fixture.updateBudget.Paused(), "a 429 on a mint must not pause updates")
	require.Contains(t, fixture.logs.String(), `"kind":"mint","plc_budget":"mint"`)
}

// UpdateBudget is the budget updates are paced by: the mint budget when no
// UpdateBudget was given, so the rename runner shares it, and the separate one
// when it was.
func TestMinter_UpdateBudget(t *testing.T) {
	shared := newBudgetFixture(t, budgetFixtureOptions{})
	require.Same(t, shared.budget, shared.minter.UpdateBudget())

	separate := newBudgetFixture(t, budgetFixtureOptions{updatesPerMinute: 30})
	require.NotSame(t, separate.budget, separate.minter.UpdateBudget())
	require.Same(t, separate.updateBudget, separate.minter.UpdateBudget())
}
