package identity

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"golang.org/x/text/unicode/norm"
)

// TestIDNALabel_OverlongUsername checks a username over 1024 bytes gets no
// label and is refused before any normalization work. The mapping deletes
// soft hyphens, so without the cap this name has the label xn--a-9fa.
func TestIDNALabel_OverlongUsername(t *testing.T) {
	username := "éa" + strings.Repeat("\u00ad", 511)
	assert.Len(t, username, 1025)
	assert.Empty(t, idnaLabel(username))
	assert.Zero(t, testing.AllocsPerRun(10, func() { idnaLabel(username) }), "allocations")
}

// TestIDNALabel_AtLimits is a guard: names inside the username cap keep their
// labels, up to the 63-byte DNS label limit.
func TestIDNALabel_AtLimits(t *testing.T) {
	const distinctSyllables = "가걔겨과교궤그까꺠껴꽈꾜꿰끄나냬녀놔뇨눼느다"
	hangulLabel := "xn--p39" + strings.Repeat("a", 56)
	cases := []struct {
		name, username, want string
	}{
		{"one rune repeated", strings.Repeat("é", 57), "xn--9c" + strings.Repeat("a", 57)},
		{"precomposed Hangul", strings.Repeat("각", 56), hangulLabel},
		{"decomposed Hangul, 504 bytes", norm.NFD.String(strings.Repeat("각", 56)), hangulLabel},
		{"distinct syllables", distinctSyllables, "xn--o39a7fjjrl4niq4s6uuxpzo0a22ah5av7a99ao0b22bh5bv6b98bowc2yc"},
		{"1024 bytes", "é" + strings.Repeat("\u00ad", 511), "xn--9ca"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, idnaLabel(tc.username))
		})
	}
}
