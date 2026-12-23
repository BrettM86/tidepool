package materialize

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/parser"
	"github.com/yuin/goldmark/text"
	"github.com/yuin/goldmark/util"
)

// within returns run's result, failing the test when it takes longer than limit.
func within[T any](t *testing.T, limit time.Duration, run func() T) T {
	t.Helper()
	done := make(chan T, 1)
	go func() { done <- run() }()
	select {
	case result := <-done:
		return result
	case <-time.After(limit):
		require.FailNow(t, "deadline passed", "still running after %s", limit)
		panic("unreachable")
	}
}

func convertUncapped(md, platform string) richTextConversion {
	return convertRichText(md, platform, math.MaxInt32, math.MaxInt32)
}

// wantFacet spells out a wire facet; features are {"name"} or {"name", "key", value}.
func wantFacet(start, end int, features ...[]any) any {
	wire := make([]any, len(features))
	for i, feature := range features {
		m := map[string]any{"$type": "social.coves.richtext.facet#" + feature[0].(string)}
		if len(feature) == 3 {
			m[feature[1].(string)] = feature[2]
		}
		wire[i] = m
	}
	return map[string]any{"index": map[string]any{"byteStart": start, "byteEnd": end}, "features": wire}
}

// referenceSplitContainingQuotes is the original pairwise implementation.
func referenceSplitContainingQuotes(rendered string, spans []facetSpan) []facetSpan {
	isQuote := func(s facetSpan) bool {
		return s.feature["$type"] == facetTypePrefix+"blockquote"
	}
	out := make([]facetSpan, 0, len(spans))
	for i, s := range spans {
		if !isQuote(s) {
			out = append(out, s)
			continue
		}
		var holes [][2]int
		for j, inner := range spans {
			if j == i || !isQuote(inner) {
				continue
			}
			if inner.start >= s.start && inner.end <= s.end &&
				(inner.start > s.start || inner.end < s.end) {
				holes = append(holes, [2]int{inner.start, inner.end})
			}
		}
		if len(holes) == 0 {
			out = append(out, s)
			continue
		}
		sort.Slice(holes, func(a, b int) bool { return holes[a][0] < holes[b][0] })
		merged := holes[:1]
		for _, h := range holes[1:] {
			last := &merged[len(merged)-1]
			if h[0] <= last[1] {
				last[1] = max(last[1], h[1])
			} else {
				merged = append(merged, h)
			}
		}
		pieceStart := s.start
		for k := 0; k <= len(merged); k++ {
			pieceEnd := s.end
			if k < len(merged) {
				pieceEnd = merged[k][0]
			}
			ps, pe := pieceStart, pieceEnd
			for pe > ps && rendered[pe-1] == '\n' {
				pe--
			}
			for ps < pe && rendered[ps] == '\n' {
				ps++
			}
			if ps < pe {
				out = append(out, facetSpan{start: ps, end: pe, feature: s.feature})
			}
			if k < len(merged) {
				pieceStart = merged[k][1]
			}
		}
	}
	return out
}

// Short texts make random spans nest, cross, touch, coincide and be empty often.
func TestSplitContainingQuotesMatchesReference(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	features := []map[string]any{
		quoteFeature(1), quoteFeature(2), quoteFeature(3), quoteFeature(4),
		featureOf("bold"), spoilerFeature("title"),
	}
	for i := range 20000 {
		rendered := make([]byte, 1+random.IntN(30))
		for j := range rendered {
			rendered[j] = "abc\n"[random.IntN(4)]
		}
		spans := make([]facetSpan, random.IntN(13))
		for j := range spans {
			a, b := random.IntN(len(rendered)+1), random.IntN(len(rendered)+1)
			spans[j] = facetSpan{start: min(a, b), end: max(a, b), feature: features[random.IntN(len(features))]}
		}
		want := referenceSplitContainingQuotes(string(rendered), slices.Clone(spans))
		got := splitContainingQuotes(string(rendered), slices.Clone(spans))
		require.Equal(t, want, got, "case %d: text %q spans %v", i, rendered, spans)
	}
}

func TestRichTextManySeparatedQuotes(t *testing.T) {
	got := within(t, 10*time.Second, func() richTextConversion {
		return convertUncapped(strings.Repeat(">x\n\n", 100000), "")
	})
	require.False(t, got.limitExceeded)
	assert.Len(t, got.text, 299998)
	require.Len(t, got.facets, 200)
	assert.Equal(t, 99800, got.dropped)
	assert.Equal(t, wantFacet(0, 1, []any{"blockquote", "level", 1}), got.facets[0])
	assert.Equal(t, wantFacet(597, 598, []any{"blockquote", "level", 1}), got.facets[199])
}

// Comparing every pair of these quotes takes about 30 seconds.
func TestSplitContainingQuotesManyFlatQuotes(t *testing.T) {
	spans := make([]facetSpan, 400000)
	quote := quoteFeature(1)
	for i := range spans {
		spans[i] = facetSpan{start: 2 * i, end: 2*i + 1, feature: quote}
	}
	rendered := strings.Repeat("x\n", len(spans))
	got := within(t, 10*time.Second, func() []facetSpan { return splitContainingQuotes(rendered, spans) })
	require.Len(t, got, len(spans))
	assert.Equal(t, spans[0], got[0])
	assert.Equal(t, spans[399999], got[399999])
}

func TestTrimURLTail(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"", ""},
		{")]).", ""},
		{"https://h/a", "https://h/a"},
		{`https://h/a?!.,:;*_~'"`, "https://h/a"},
		{"https://h/a)", "https://h/a"},
		{"https://h/(a)", "https://h/(a)"},
		{"https://h/(a))", "https://h/(a)"},
		{"https://h/(a).", "https://h/(a)"},
		{"https://h/(a).)", "https://h/(a)"},
		{"https://h/a)(", "https://h/a)("},
		{"https://h/a)()", "https://h/a)("},
		{"https://h/a]", "https://h/a"},
		{"https://h/[a]", "https://h/[a]"},
		{"https://h/[a]]).", "https://h/[a]"},
		{"https://h/a()]", "https://h/a()"},
		{"https://h/a([)]", "https://h/a([)]"},
		{"https://h/a([)])", "https://h/a([)]"},
	} {
		assert.Equal(t, tc.want, trimURLTail(tc.in), "input %q", tc.in)
	}
	for _, bracket := range []string{")", "]"} {
		t.Run("4 MiB of "+bracket, func(t *testing.T) {
			got := within(t, 5*time.Second, func() string {
				return trimURLTail("https://h/" + strings.Repeat(bracket, 4<<20))
			})
			require.Len(t, got, 10)
			assert.Equal(t, "https://h/", got)
		})
	}
}

// wideTable has 512 columns and 1,024 rows of one cell.
func wideTable() string {
	return strings.Repeat("|h", 512) + "|\n" + strings.Repeat("|-", 512) + "|\n" + strings.Repeat("a\n", 1024)
}

func TestRichTextWorkLimit(t *testing.T) {
	var backtickRuns strings.Builder
	for length := 1; length <= 100; length++ {
		backtickRuns.WriteString(strings.Repeat("`", length) + " ")
	}
	repeat := strings.Repeat
	for _, tc := range []struct{ name, md string }{
		{"closers with no matching opener", repeat("_a ", 10000) + repeat("a* ", 10000)},
		{"closers refused by the multiple of three rule", repeat(" *a", 10000) + repeat("b**b", 10000)},
		{"one opener and many closers", "a*b " + repeat("a** ", 16000)},
		{"closers after inert delimiters", "x" + repeat(" * ", 10000) + repeat("a* ", 10000)},
		{"links with emphasis", repeat("[*a*](b) ", 8000)},
		{"undefined references on many lines", repeat("[a]\n", 20000)},
		{"unclosed destinations", repeat("[a](", 8000)},
		{"unclosed angle destinations", repeat("[a](<b", 7000)},
		{"escaped angle closers", repeat(`[a](<b\>`, 6000)},
		{"multi-line link title", `x [a](b "` + repeat("t\n", 30000) + `")`},
		{"multi-line definition title", `[a]: b "` + repeat("t\n", 30000) + "\"\n\n[a]"},
		{"indented multi-line definition title", `  [a]: b "` + repeat("t\n", 30000) + "\"\n\n[a]"},
		{"many definitions", repeat("[a]: b\n", 10000)},
		{"backtick runs of distinct lengths", backtickRuns.String() + repeat("a\n", 20000)},
		{"references to a long destination", "[a]: https://" + repeat("b", 50000) + "\n\n" + repeat("[a]", 6000)},
		{"image references to a long destination", "[a]: https://" + repeat("b", 50000) + "\n\n" + repeat("![a]", 6000)},
		{"wide header over short rows", wideTable()},
		{"nested brackets around many nodes", "x " + repeat("[", 499) + repeat("a\n", 200000) + "[l](b)" + repeat("]", 499)},
	} {
		for _, platform := range []string{"", pylovaPlatform} {
			t.Run(fmt.Sprintf("%s platform=%q", tc.name, platform), func(t *testing.T) {
				got := within(t, 10*time.Second, func() richTextConversion {
					return convertUncapped("::: spoiler\nsecret\n:::\n\n"+tc.md, platform)
				})
				require.True(t, got.limitExceeded, "limitExceeded")
				assert.Equal(t, richTextConversion{limitExceeded: true}, got)
			})
		}
	}

	// A refusal leaves nothing behind for the next conversion.
	for _, platform := range []string{"", pylovaPlatform} {
		got := convertUncapped("a [link](https://h/a)", platform)
		assert.Equal(t, "a link", got.text)
		assert.Equal(t, []any{wantFacet(2, 6, []any{"link", "uri", "https://h/a"})}, got.facets)
	}
}

// The paragraph and the text take two of the 200 render levels.
func TestRichTextRenderDepthLimit(t *testing.T) {
	strong := func(levels int, inner string) string {
		marks := strings.Repeat("**", levels)
		return marks + inner + marks
	}
	for _, platform := range []string{"", pylovaPlatform} {
		got := convertUncapped("before "+strong(198, "deep")+" after", platform)
		assert.False(t, got.limitExceeded)
		assert.Equal(t, "before deep after", got.text)
		assert.Equal(t, []any{wantFacet(7, 11, []any{"bold"})}, got.facets)

		for _, tc := range []struct{ name, md string }{
			{"one level over", strong(199, "deep")},
			{"between ordinary words", "before " + strong(205, "secret") + " after"},
			{"inside a spoiler block", "::: spoiler\n" + strong(205, "secret") + "\n:::"},
			{"around an inline spoiler", strong(205, ">!secret!<")},
		} {
			t.Run(fmt.Sprintf("%s platform=%q", tc.name, platform), func(t *testing.T) {
				assert.Equal(t, richTextConversion{limitExceeded: true}, convertUncapped(tc.md, platform))
			})
		}
	}
}

// A link with no visible text shows its destination, which references share.
func TestRichTextDestinationTextLimit(t *testing.T) {
	repeat := strings.Repeat
	refused := richTextConversion{limitExceeded: true}
	manyURLs := "[a]: <x" + repeat(" http://b.c", 100) + ">\n\n"
	for _, tc := range []struct{ name, md string }{
		{"empty references", manyURLs + repeat("[][a] ", 100)},
		{"references around invisible tags", manyURLs + repeat("[<b></b>][a] ", 100)},
		{"references inside image alt text", manyURLs + repeat("![[][a]][a] ", 100)},
		{"references in table cells", manyURLs + "|h|\n|-|\n" + repeat("|[][a]|\n", 100)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			md := "::: spoiler\nsecret\n:::\n\n" + tc.md
			assert.Equal(t, refused, convertUncapped(md, ""))
			assert.Equal(t, refused, convertRichText(md, "", 3000, 30000))
		})
	}

	// 29 copies of 2,346 bytes are the body's 2,498 bytes plus 65,536.
	atLimit := convertUncapped("[a]: "+repeat("x", 2346)+"\n\n"+repeat("[][a]", 29), "")
	assert.False(t, atLimit.limitExceeded)
	assert.True(t, atLimit.text == repeat("x", 68034), "every copy is rendered")
	assert.Equal(t, refused, convertUncapped("[a]: "+repeat("x", 2347)+"\n\n"+repeat("[][a]", 29), ""))

	inline := convertUncapped(repeat("[]("+repeat("x", 100000)+")", 5), "")
	assert.False(t, inline.limitExceeded)
	assert.True(t, inline.text == repeat("x", 500000), "inline destinations are part of the body")

	few := convertUncapped("[a]: https://h/a\n\n[][a] and [<b></b>][a]", "")
	assert.Equal(t, "https://h/a and https://h/a", few.text)
	link := []any{"link", "uri", "https://h/a"}
	assert.Equal(t, []any{wantFacet(0, 11, link), wantFacet(16, 27, link)}, few.facets)
}

type panickingInlineParser struct{}

func (panickingInlineParser) Trigger() []byte { return []byte{'*'} }

func (panickingInlineParser) Parse(ast.Node, text.Reader, parser.Context) ast.Node {
	panic("parser bug")
}

func TestParseMarkdownPropagatesOtherPanics(t *testing.T) {
	markdown := goldmark.New(goldmark.WithParser(parser.NewParser(
		parser.WithBlockParsers(parser.DefaultBlockParsers()...),
		parser.WithInlineParsers(util.Prioritized(panickingInlineParser{}, 100)),
	)))
	assert.PanicsWithValue(t, "parser bug", func() { parseMarkdown(markdown, []byte("a *b*")) })
}

func TestRichTextLongTildeRunStaysLiteral(t *testing.T) {
	md := "a" + strings.Repeat("~", 400000)
	got := within(t, 5*time.Second, func() richTextConversion { return convertUncapped(md, "") })
	require.False(t, got.limitExceeded)
	require.True(t, got.text == md, "text differs from the source")
	assert.Empty(t, got.facets)
}

type ordinaryBody struct {
	name, md       string
	length         int
	prefix, suffix string
	facets         int
	dropped        int
	first          []any
}

func ordinaryBodies() []ordinaryBody {
	var definitions, uses strings.Builder
	for i := range 500 {
		fmt.Fprintf(&definitions, "[r%d]: https://e.example/%d\n", i, i)
		fmt.Fprintf(&uses, "[r%d] ", i)
	}
	link := []any{"link", "uri", "https://e.example/p"}
	repeat := strings.Repeat
	return []ordinaryBody{
		{
			name:   "prose",
			md:     repeat("The *quick* fox reads [the docs](https://docs.example/guide) before it **jumps** over the lazy dog, and nobody minds at all.\n\n", 4000),
			length: 359998, facets: 200, dropped: 11800,
			prefix: "The quick fox reads the docs before it jumps over the lazy dog, and nobody minds at all.\n\nThe quick",
			suffix: "nobody minds at all.",
			first: []any{
				wantFacet(4, 9, []any{"italic"}),
				wantFacet(20, 28, []any{"link", "uri", "https://docs.example/guide"}),
				wantFacet(39, 44, []any{"bold"}),
			},
		},
		{
			name:   "emphasised links in one paragraph",
			md:     repeat("[*w*](https://e.example/p) ", 1000),
			length: 1999, facets: 200, dropped: 800, prefix: "w w w", suffix: "w w",
			first: []any{wantFacet(0, 1, []any{"italic"}, link), wantFacet(2, 3, []any{"italic"}, link)},
		},
		{
			name:   "20-column table",
			md:     repeat("|h", 20) + "|\n" + repeat("|-", 20) + "|\n" + repeat(repeat("|c", 20)+"|\n", 1000),
			length: 78195, facets: 1, prefix: "h | h | h", suffix: "c | c\nc" + repeat(" | c", 19),
			first: []any{wantFacet(0, 78195, []any{"codeBlock"})},
		},
		{
			name:   "table of code cells with escaped pipes",
			md:     repeat("|h", 6) + "|\n" + repeat("|-", 6) + "|\n" + repeat(repeat("|`a\\|b`", 6)+"|\n", 1000),
			length: 34055, facets: 1,
			prefix: "h | h | h | h | h | h\n--- | --- | --- | --- | --- | ---\na|b | a|b",
			suffix: "\na|b | a|b | a|b | a|b | a|b | a|b",
			first:  []any{wantFacet(0, 34055, []any{"codeBlock"})},
		},
		{
			name:   "bold and italic words in one paragraph",
			md:     repeat("*a* **b** ", 500),
			length: 1999, facets: 200, dropped: 800, prefix: "a b a b", suffix: "a b",
			first: []any{wantFacet(0, 1, []any{"italic"}), wantFacet(2, 3, []any{"bold"})},
		},
		{
			name:   "reference definitions",
			md:     definitions.String() + "\n" + uses.String(),
			length: 2389, facets: 200, dropped: 300, prefix: "r0 r1 r2 ", suffix: " r498 r499",
			first: []any{
				wantFacet(0, 2, []any{"link", "uri", "https://e.example/0"}),
				wantFacet(3, 5, []any{"link", "uri", "https://e.example/1"}),
			},
		},
		{
			name:   "one link per line",
			md:     repeat("[text](https://e.example/p)\n", 5000),
			length: 24999, facets: 200, dropped: 4800, prefix: "text\ntext\n", suffix: "\ntext",
			first: []any{wantFacet(0, 4, link), wantFacet(5, 9, link)},
		},
		{
			name:   "literal asterisks",
			md:     repeat("2 * 3 ", 500),
			length: 2999, prefix: "2 * 3 2 * 3", suffix: "3 2 * 3",
		},
	}
}

type fixtureBody struct{ path, md, platform string }

// fixtureBodies collects every Markdown source in the captured peer objects.
func fixtureBodies(t *testing.T) []fixtureBody {
	t.Helper()
	var bodies []fixtureBody
	root := filepath.Join("..", "ap", "testdata")
	require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || filepath.Ext(path) != ".json" {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		name, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		platform := ""
		if strings.HasPrefix(name, "pylova-") {
			platform = pylovaPlatform
		}
		var collect func(value any)
		collect = func(value any) {
			switch v := value.(type) {
			case map[string]any:
				if v["mediaType"] == "text/markdown" {
					if md, ok := v["content"].(string); ok {
						bodies = append(bodies, fixtureBody{filepath.ToSlash(name), md, platform})
					}
				}
				for _, child := range v {
					collect(child)
				}
			case []any:
				for _, child := range v {
					collect(child)
				}
			}
		}
		var document any
		if err := json.Unmarshal(raw, &document); err != nil {
			return err
		}
		collect(document)
		return nil
	}))
	require.NotEmpty(t, bodies)
	return bodies
}

func TestRichTextOrdinaryBodiesAccepted(t *testing.T) {
	for _, body := range ordinaryBodies() {
		t.Run(body.name, func(t *testing.T) {
			got := convertUncapped(body.md, "")
			require.False(t, got.limitExceeded)
			assert.Len(t, got.text, body.length)
			assert.True(t, strings.HasPrefix(got.text, body.prefix), "prefix")
			assert.True(t, strings.HasSuffix(got.text, body.suffix), "suffix")
			assert.Equal(t, body.dropped, got.dropped)
			require.Len(t, got.facets, body.facets)
			for i, want := range body.first {
				assert.Equal(t, want, got.facets[i])
			}
		})
	}
	t.Run("captured peer objects", func(t *testing.T) {
		got := map[string]string{}
		for _, body := range fixtureBodies(t) {
			conversion := convertUncapped(body.md, body.platform)
			require.False(t, conversion.limitExceeded, body.path)
			require.NotEmpty(t, conversion.text, body.path)
			got[body.path] = conversion.text
		}
		for path, want := range map[string]string{
			"lemmy-1.0.0-beta.3/actor_group.json":                        "Lounge and recreation facility\n\n———\n\nWelcome to the Enterprise!",
			"piefed-1.8.8/in_announce_create_note.json":                  "Agreed, good find.",
			"pylova-0.3.0/in_announce_create_page_telegram_spoiler.json": "Big reveal: the butler did it at last",
		} {
			assert.Equal(t, want, got[path], path)
		}
	})
}

func TestMarkdownWorkHeadroom(t *testing.T) {
	require.Equal(t, 67108864, maxMarkdownWork)
	spent := func(t *testing.T, md, platform string) int {
		t.Helper()
		markdown := richTextMarkdown
		if platform == pylovaPlatform {
			markdown = pylovaRichTextMarkdown
		}
		pc := parser.NewContext()
		markdown.Parser().Parse(text.NewReader([]byte(md)), parser.WithContext(pc))
		work, ok := pc.Get(markdownWorkKey).(*markdownWork)
		require.True(t, ok, "the parse must record its work")
		return work.spent
	}
	for _, body := range ordinaryBodies() {
		t.Run(body.name, func(t *testing.T) {
			got := spent(t, body.md, "")
			assert.Positive(t, got)
			assert.Less(t, got, 16777216)
		})
	}
	t.Run("captured peer objects", func(t *testing.T) {
		for _, body := range fixtureBodies(t) {
			// Bodies with no inline marker may parse without recording work.
			if strings.ContainsAny(body.md, "*[") {
				assert.Less(t, spent(t, body.md, body.platform), 16777216, body.path)
			}
		}
	})
}

func TestRichTextRefusedTableAllocation(t *testing.T) {
	md := wideTable()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got := convertUncapped(md, "")
	runtime.ReadMemStats(&after)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(32<<20))
	assert.True(t, got.limitExceeded, "limitExceeded")
}

// Decoding this destination once per reference allocates over 2 GiB in total.
func TestRichTextSharedDestinationAllocation(t *testing.T) {
	const references = 5000
	definition := "[a]: x" + strings.Repeat(strings.Repeat("&", 47)+";", 250) + "\n\n"
	for _, tc := range []struct{ name, reference string }{
		{"links", "[a] "},
		{"images", "![a] "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			md := definition + strings.Repeat(tc.reference, references)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			got := within(t, 30*time.Second, func() richTextConversion { return convertUncapped(md, "") })
			runtime.ReadMemStats(&after)
			assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(256<<20))
			require.False(t, got.limitExceeded)
			assert.Equal(t, strings.TrimSpace(strings.Repeat("a ", references)), got.text)
		})
	}
}

func TestRichTextSharedDestinationOutput(t *testing.T) {
	got := convertUncapped("[s]: https://h/a?x=1&amp;y=2\\_z\n[o]: https://h/b?x=1&amp;y=2\\_z\n\n"+
		"[one][s] [two][o] ![three][s] [four][s] ![five][o]", "")
	assert.Equal(t, "one two three four five", got.text)
	shared := []any{"link", "uri", "https://h/a?x=1&y=2_z"}
	other := []any{"link", "uri", "https://h/b?x=1&y=2_z"}
	assert.Equal(t, []any{
		wantFacet(0, 3, shared),
		wantFacet(4, 7, other),
		wantFacet(8, 13, shared),
		wantFacet(14, 18, shared),
		wantFacet(19, 23, other),
	}, got.facets)
}

func TestRichTextInlineParserOutput(t *testing.T) {
	link := []any{"link", "uri", "https://h/a"}
	for _, tc := range []struct {
		name, md, platform, text string
		facets                   []any
	}{
		{
			name:   "replacement character stops a tag match",
			md:     "x <a title=\"�\" href=\"https://h/a\">y</a>",
			text:   "x <a title=\"�\" href=\"https://h/a\">y",
			facets: []any{wantFacet(23, 34, link)},
		},
		{
			name:   "tag across lines",
			md:     "x <a\nhref=\"https://h/a\">y</a> z",
			text:   "x y z",
			facets: []any{wantFacet(2, 3, link)},
		},
		{
			name:   "unclosed tag across lines",
			md:     "x <a\nhref=\"https://h/a\" y",
			text:   "x <a\nhref=\"https://h/a\" y",
			facets: []any{wantFacet(11, 22, link)},
		},
		{
			name:     "tag before a spoiler",
			md:       "x <b>||hid||</b> y",
			platform: pylovaPlatform,
			text:     "x hid y",
			facets:   []any{wantFacet(2, 5, []any{"spoiler"})},
		},
		{
			name:   "escaped pipe in table code",
			md:     "|h|\n|-|\n|`a\\|b`|",
			text:   "h\n---\na|b",
			facets: []any{wantFacet(0, 9, []any{"codeBlock"})},
		},
		{
			name:   "backslash before an escaped pipe in table code",
			md:     "|h|\n|-|\n|`a\\\\|b`|",
			text:   "h\n---\na\\|b",
			facets: []any{wantFacet(0, 10, []any{"codeBlock"})},
		},
		{
			name:   "escaped pipe in table text",
			md:     "|h|\n|-|\n|a\\|b|",
			text:   "h\n---\na|b",
			facets: []any{wantFacet(0, 9, []any{"codeBlock"})},
		},
		{
			name:   "escaped pipe in code outside a table",
			md:     "x `a\\|b`",
			text:   "x a\\|b",
			facets: []any{wantFacet(2, 6, []any{"code"})},
		},
		{
			name:   "unclosed bracket before emphasis",
			md:     "[a *b* c",
			text:   "[a b c",
			facets: []any{wantFacet(3, 4, []any{"italic"})},
		},
		{
			name:   "unclosed image bracket ending a paragraph",
			md:     "![a\n\n*b*",
			text:   "![a\n\nb",
			facets: []any{wantFacet(5, 6, []any{"italic"})},
		},
		{
			name:   "tilde runs",
			md:     "x ~~a~~ ~b~ ~~~c~~~ y",
			text:   "x a b ~~~c~~~ y",
			facets: []any{wantFacet(2, 3, []any{"strikethrough"}), wantFacet(4, 5, []any{"strikethrough"})},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := convertUncapped(tc.md, tc.platform)
			assert.Equal(t, tc.text, got.text)
			assert.Equal(t, tc.facets, got.facets)
		})
	}
}
