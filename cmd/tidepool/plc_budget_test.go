package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// PLC_UPDATES_PER_MINUTE unset (0) builds no update budget, so the Minter
// falls back to the mint budget and mints and updates share one pace and one
// 429 pause, as before the setting existed. Set, it builds a separate one.
func TestNewPLCUpdateBudget(t *testing.T) {
	unset, err := newPLCUpdateBudget(0, testLogger())
	require.NoError(t, err)
	require.Nil(t, unset, "unset must share the mint budget")

	set, err := newPLCUpdateBudget(5, testLogger())
	require.NoError(t, err)
	require.NotNil(t, set, "set, even to the mint rate, builds a separate budget")
}
