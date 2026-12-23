package materialize

import (
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/rivo/uniseg"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
)

func TestMarkdownFromObjectPrefersSource(t *testing.T) {
	obj := &ap.Object{
		Content: "<p>rendered <strong>HTML</strong></p>",
		Source: &ap.Source{
			Content:   "original *markdown* ",
			MediaType: "text/markdown",
		},
	}
	got, err := markdownFromObject(obj, "")
	require.NoError(t, err)
	assert.Equal(t, "original *markdown*", got,
		"the author's original markdown must win over rendered HTML")
}

func TestMarkdownFromObjectConvertsHTMLWhenNoSource(t *testing.T) {
	obj := &ap.Object{
		Content: `<p>Hello <a href="https://x.example">link</a> &amp; <em>emphasis</em></p>`,
	}
	got, err := markdownFromObject(obj, "")
	require.NoError(t, err)
	assert.Equal(t, "Hello [link](https://x.example) & *emphasis*", got)
}

func TestMarkdownFromObjectIgnoresNonMarkdownSource(t *testing.T) {
	obj := &ap.Object{
		Content: "<p>the html</p>",
		Source:  &ap.Source{Content: "<div>not markdown</div>", MediaType: "text/html"},
	}
	got, err := markdownFromObject(obj, "")
	require.NoError(t, err)
	assert.Equal(t, "the html", got,
		"a non-markdown source must fall back to converting content")
}

func TestHTMLToMarkdownStripsScriptsAndStyles(t *testing.T) {
	md, err := htmlToMarkdown(`<p>safe</p><script>alert("xss")</script><style>p{display:none}</style>`, "")
	require.NoError(t, err)
	assert.Equal(t, "safe", md)
	assert.NotContains(t, md, "alert")
	assert.NotContains(t, md, "display")
}

func TestHTMLToMarkdownEmpty(t *testing.T) {
	got, err := htmlToMarkdown("", "")
	require.NoError(t, err)
	assert.Equal(t, "", got)
	got, err = htmlToMarkdown("   \n", "")
	require.NoError(t, err)
	assert.Equal(t, "", got)
}

func TestStripTagsFallback(t *testing.T) {
	assert.Equal(t, "a b", stripTags("<p>a</p><p>b</p>"))
}

func TestTruncateGraphemes(t *testing.T) {
	assert.Equal(t, "short", truncateGraphemes("short", 10), "under the cap: untouched")

	long := strings.Repeat("ab", 200)
	got := truncateGraphemes(long, 50)
	assert.LessOrEqual(t, uniseg.GraphemeClusterCount(got), 50)
	assert.True(t, strings.HasSuffix(got, "…"))

	// Grapheme clusters, not runes/bytes: family emoji is many runes but
	// one grapheme.
	family := strings.Repeat("👨‍👩‍👧‍👦", 5)
	assert.Equal(t, family, truncateGraphemes(family, 5), "5 graphemes fit a cap of 5")
	cut := truncateGraphemes(family, 3)
	assert.LessOrEqual(t, uniseg.GraphemeClusterCount(cut), 3)
}

// After a period, sentence segmentation rescans the whole run of closing
// brackets at each one, so neither truncation loop may do sentence work.
func TestTruncateBracketRunMeetsDeadline(t *testing.T) {
	const brackets = 60000
	text := "a." + strings.Repeat(")", brackets) + "Z"

	t.Run("grapheme cap", func(t *testing.T) {
		got := within(t, 2*time.Second, func() string { return truncateGraphemes(text, brackets) })
		assert.True(t, got == "a."+strings.Repeat(")", brackets-3)+"…", "wrong output, %d bytes", len(got))
	})

	t.Run("byte cap", func(t *testing.T) {
		got := within(t, 2*time.Second, func() string { return truncateText(text, 2*brackets, brackets) })
		assert.True(t, got == "a."+strings.Repeat(")", brackets-2), "wrong output, %d bytes", len(got))
	})
}

// Segmenting only the kept clusters is about 100,000 times less work here
// than segmenting the whole text, so a tenfold margin tolerates a loaded machine.
func TestTruncateGraphemesStopsAtLimit(t *testing.T) {
	text := strings.Repeat("a", 1_000_000)
	fastest := func(run func()) time.Duration {
		best := time.Duration(1<<63 - 1)
		for range 5 {
			start := time.Now()
			run()
			best = min(best, time.Since(start))
		}
		return best
	}

	wholeText := fastest(func() { uniseg.GraphemeClusterCount(text) })
	truncation := fastest(func() { assert.Equal(t, "aaaaaaaaa…", truncateGraphemes(text, 10)) })
	assert.Less(t, truncation, wholeText/10, "truncation must not segment the discarded text")
}

// referenceTruncateGraphemes and referenceTruncateText are the original
// uniseg.Graphemes implementations, whose output must be preserved.
func referenceTruncateGraphemes(s string, max int) string {
	if max <= 0 {
		return ""
	}
	if uniseg.GraphemeClusterCount(s) <= max {
		return s
	}
	g := uniseg.NewGraphemes(s)
	var b strings.Builder
	count := 0
	for g.Next() && count < max-1 {
		b.WriteString(g.Str())
		count++
	}
	return strings.TrimRight(b.String(), " \n\t") + "…"
}

func referenceTruncateText(s string, maxGraphemes, maxBytes int) string {
	s = referenceTruncateGraphemes(s, maxGraphemes)
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	g := uniseg.NewGraphemes(s)
	var b strings.Builder
	for g.Next() {
		if b.Len()+len(g.Str()) > maxBytes {
			break
		}
		b.WriteString(g.Str())
	}
	return b.String()
}

func TestTruncateMatchesReference(t *testing.T) {
	alphabet := []string{
		"a", "Z", "7", " ", "\n", "\t", "\r", "\r\n", ".", "?", ")", "]", "(", "\"",
		"\u0301", "\u0323", "e\u0301", "\u0903", // combining and spacing marks
		"\U0001F1FA", "\U0001F1FA\U0001F1F8", "\U0001F1FA\U0001F1F8\U0001F1EB", // regional indicators
		"\u200d", "\U0001F468\u200d\U0001F469\u200d\U0001F467", "\U0001F600", "\u2764",
		"\ufe0e", "\ufe0f", "\U0001F44D", "\U0001F3FD", // variation selectors, skin tone
		"\u1100", "\u1161", "\u11a8", "\uac00", "\uac01", // Hangul L, V, T, LV, LVT
		"\u0600", "\U000110BD", // Prepend
		"\u200b", "\x80", "\xff", "\xf0\x9f", "\xe2\x80", "\xed\xa0\x80", // control, invalid UTF-8
	}
	random := rand.New(rand.NewPCG(1, 2))
	for range 5000 {
		var b strings.Builder
		for range random.IntN(24) {
			b.WriteString(alphabet[random.IntN(len(alphabet))])
		}
		text := b.String()
		clusters := uniseg.GraphemeClusterCount(text)

		for _, maxGraphemes := range []int{-1, 0, 1, 2, clusters - 1, clusters, clusters + 1, random.IntN(clusters + 1)} {
			if want, got := referenceTruncateGraphemes(text, maxGraphemes), truncateGraphemes(text, maxGraphemes); got != want {
				t.Fatalf("truncateGraphemes(%+q, %d) = %+q, want %+q", text, maxGraphemes, got, want)
			}
			for _, maxBytes := range []int{0, 1, 2, 3, 4, 8, len(text) - 1, len(text), random.IntN(len(text) + 1)} {
				if want, got := referenceTruncateText(text, maxGraphemes, maxBytes), truncateText(text, maxGraphemes, maxBytes); got != want {
					t.Fatalf("truncateText(%+q, %d, %d) = %+q, want %+q", text, maxGraphemes, maxBytes, got, want)
				}
			}
		}
	}
}

func TestBioWithProvenance(t *testing.T) {
	provenance := provenanceLine("@", "alice", "lemmy.world")

	t.Run("empty bio is just the provenance line", func(t *testing.T) {
		assert.Equal(t, provenance, bioWithProvenance("", provenance, 256, 2560))
	})

	t.Run("bio and line both fit", func(t *testing.T) {
		got := bioWithProvenance("I like turtles.", provenance, 256, 2560)
		assert.Equal(t, "I like turtles.\n\n"+provenance, got)
		assert.LessOrEqual(t, uniseg.GraphemeClusterCount(got), 256)
	})

	t.Run("long bio truncates, provenance survives intact", func(t *testing.T) {
		got := bioWithProvenance(strings.Repeat("x", 400), provenance, 256, 2560)
		assert.LessOrEqual(t, uniseg.GraphemeClusterCount(got), 256)
		assert.True(t, strings.HasSuffix(got, provenance),
			"the provenance line must never be truncated away")
	})
}

// TestRecordLangsSkipsInvalidTags pins that recordLangs only writes valid
// BCP-47 tags: an invalid contentMap key is dropped beside a valid one, and
// a `language` that yields no valid tag falls back to the contentMap keys.
func TestRecordLangsSkipsInvalidTags(t *testing.T) {
	cases := []struct {
		name string
		obj  *ap.Object
		want []any
	}{
		{
			name: "invalid contentMap key beside a valid one",
			obj:  &ap.Object{ContentMap: ap.ContentMap{"not a tag": "<p>x</p>", "de": "<p>y</p>"}},
			want: []any{"de"},
		},
		{
			name: "invalid language identifier falls back to contentMap",
			obj: &ap.Object{
				Language:   ap.Languages{{Identifier: "!!"}},
				ContentMap: ap.ContentMap{"de": "<p>y</p>"},
			},
			want: []any{"de"},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			assert.Equal(t, testCase.want, recordLangs(testCase.obj))
		})
	}
}
