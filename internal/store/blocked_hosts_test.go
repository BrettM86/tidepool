package store

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// B3: one canonical form for a blocked host, shared by operator input, the
// inbox door's signer host and the worker's follower host.
func TestNormalizeBlockedHost(t *testing.T) {
	accepted := []struct{ raw, want string }{
		{"Bad.Example.", "bad.example"},
		{" bad.example:8443 ", "bad.example"},
		{"bad.example", "bad.example"},
		{"Bücher.Example", "xn--bcher-kva.example"},
		{"bücher.example:443", "xn--bcher-kva.example"},
		{"xn--bcher-kva.example", "xn--bcher-kva.example"},
		{"\uff42\uff41\uff44.example", "bad.example"},
		{"[2001:DB8:0::1]", "2001:db8::1"},
		{"[2001:db8::1]:8443", "2001:db8::1"},
		{"2001:0db8:0000::1", "2001:db8::1"},
		{"192.0.2.7:80", "192.0.2.7"},
		{"\u0130.example", "xn--i-9bb.example"},
		{"xn--i-9bb.example", "xn--i-9bb.example"},
	}
	for _, tc := range accepted {
		t.Run(tc.raw, func(t *testing.T) {
			got, err := NormalizeBlockedHost(tc.raw)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
	for _, raw := range []string{"", "https://bad.example", "bad.example/x", "u@bad.example", "a b",
		"[2001:db8::1", "[not-an-ip]", "[2001:db8::1]x", "2001:db8::zz", "bad!.example"} {
		t.Run("rejects "+raw, func(t *testing.T) {
			got, err := NormalizeBlockedHost(raw)
			assert.Error(t, err)
			assert.Empty(t, got)
		})
	}
	t.Run("İ is not lowercased before IDNA", func(t *testing.T) {
		got, err := NormalizeBlockedHost("\u0130.example")
		require.NoError(t, err)
		assert.NotEqual(t, "i.example", got)
	})
}

func TestBlockedHostOfActorID(t *testing.T) {
	accepted := []struct{ actorID, want string }{
		{"https://Bad.Example./u/x", "bad.example"},
		{"https://bad.example:8443/u/x", "bad.example"},
		{"https://bad.example:/u/x", "bad.example"},
		{"https://bücher.example/u/x", "xn--bcher-kva.example"},
		{"https://[2001:db8:0::1]/u/x", "2001:db8::1"},
		{"https://[2001:db8::1]:8443/u/x", "2001:db8::1"},
	}
	for _, tc := range accepted {
		t.Run(tc.actorID, func(t *testing.T) {
			got, ok := BlockedHostOfActorID(tc.actorID)
			require.True(t, ok)
			assert.Equal(t, tc.want, got)
		})
	}
	for _, actorID := range []string{"", "/u/x", "https://bad!.example/u/x", "::"} {
		t.Run("rejects "+actorID, func(t *testing.T) {
			got, ok := BlockedHostOfActorID(actorID)
			assert.False(t, ok)
			assert.Empty(t, got)
		})
	}
}
