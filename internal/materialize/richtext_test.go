package materialize

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/text"

	"tidepool/internal/ap"
	"tidepool/internal/apobject"
)

// todayRichText is the pre-gallery output: convert, then resolve with no gallery.
func todayRichText(md, platform string, maxGraphemes, maxBytes int) (string, []any, int) {
	r := convertRichText(md, platform, maxGraphemes, maxBytes)
	facets, resolverDropped := resolveImagePlacements(r.facets, r.placements, nil)
	return r.text, facets, r.dropped + resolverDropped
}

// --- test helpers over the wire-form facet list ---

func facetIndex(t *testing.T, f any) (int, int) {
	t.Helper()
	m, ok := f.(map[string]any)
	require.True(t, ok, "facet must be a map")
	idx, ok := m["index"].(map[string]any)
	require.True(t, ok, "facet must carry an index")
	return idx["byteStart"].(int), idx["byteEnd"].(int)
}

func facetFeatures(t *testing.T, f any) []map[string]any {
	t.Helper()
	features, ok := f.(map[string]any)["features"].([]any)
	require.True(t, ok, "facet must carry features")
	out := make([]map[string]any, len(features))
	for i, feat := range features {
		out[i] = feat.(map[string]any)
	}
	return out
}

// findFacets returns every facet carrying the given feature type suffix
// ("heading", "blockquote", ...).
func findFacets(t *testing.T, facets []any, suffix string) []any {
	t.Helper()
	var out []any
	for _, f := range facets {
		for _, feat := range facetFeatures(t, f) {
			if feat["$type"] == facetTypePrefix+suffix {
				out = append(out, f)
				break
			}
		}
	}
	return out
}

func requireOneFacet(t *testing.T, facets []any, suffix string) any {
	t.Helper()
	found := findFacets(t, facets, suffix)
	require.Len(t, found, 1, "want exactly one %s facet", suffix)
	return found[0]
}

func facetText(t *testing.T, content string, f any) string {
	t.Helper()
	start, end := facetIndex(t, f)
	require.GreaterOrEqual(t, start, 0)
	require.Less(t, start, end, "facet range must be non-empty")
	require.LessOrEqual(t, end, len(content), "facet must not slice outside content")
	return content[start:end]
}

// requireWholeLines asserts the block-facet convention: the range starts at a
// line start, ends at a line end, and excludes the trailing newline.
func requireWholeLines(t *testing.T, content string, f any) {
	t.Helper()
	start, end := facetIndex(t, f)
	if start > 0 {
		assert.Equal(t, byte('\n'), content[start-1], "block facet must start at a line start")
	}
	if end < len(content) {
		assert.Equal(t, byte('\n'), content[end], "block facet must end at a line end")
	}
	assert.NotEqual(t, byte('\n'), content[end-1], "block facet must exclude the trailing newline")
}

// --- conversion tests ---

// TestRichTextBlockConventions mirrors Coves' TestBlockFacetConventions: a
// bridged-Lemmy shape (heading, two-level nested quote, fenced code) must
// produce whole-line block ranges, DISJOINT quote ranges with increasing
// level, and marker-free canonical text.
func TestRichTextBlockConventions(t *testing.T) {
	md := "## The Button\n\n> They said\n>\n> > Do not press\n\nUse:\n\n```go\nfmt.Println(\"hi\")\n```"
	content, facets, _ := todayRichText(md, "", 10000, 100000)

	assert.Equal(t, "The Button\n\nThey said\n\nDo not press\n\nUse:\n\nfmt.Println(\"hi\")", content)

	heading := requireOneFacet(t, facets, "heading")
	assert.Equal(t, "The Button", facetText(t, content, heading))
	assert.Equal(t, 2, facetFeatures(t, heading)[0]["level"])
	requireWholeLines(t, content, heading)

	quotes := findFacets(t, facets, "blockquote")
	require.Len(t, quotes, 2)
	assert.Equal(t, "They said", facetText(t, content, quotes[0]))
	assert.Equal(t, 1, facetFeatures(t, quotes[0])[0]["level"])
	assert.Equal(t, "Do not press", facetText(t, content, quotes[1]))
	assert.Equal(t, 2, facetFeatures(t, quotes[1])[0]["level"])
	for _, q := range quotes {
		requireWholeLines(t, content, q)
	}
	// Disjoint, not containment: level 1 ends before level 2 starts.
	_, q1End := facetIndex(t, quotes[0])
	q2Start, _ := facetIndex(t, quotes[1])
	assert.LessOrEqual(t, q1End, q2Start, "nested quotes must be disjoint ranges")

	code := requireOneFacet(t, facets, "codeBlock")
	assert.Equal(t, "fmt.Println(\"hi\")", facetText(t, content, code))
	assert.Equal(t, "go", facetFeatures(t, code)[0]["language"])
	requireWholeLines(t, content, code)
}

func TestRichTextInlineFacets(t *testing.T) {
	// Multibyte text before the annotations pins byte (not rune) offsets.
	md := "héllo **bold** *ital* ~~gone~~ `x := 1` [text](https://x.example/p)"
	content, facets, _ := todayRichText(md, "", 10000, 100000)

	assert.Equal(t, "héllo bold ital gone x := 1 text", content)
	assert.Equal(t, "bold", facetText(t, content, requireOneFacet(t, facets, "bold")))
	assert.Equal(t, "ital", facetText(t, content, requireOneFacet(t, facets, "italic")))
	assert.Equal(t, "gone", facetText(t, content, requireOneFacet(t, facets, "strikethrough")))
	assert.Equal(t, "x := 1", facetText(t, content, requireOneFacet(t, facets, "code")))

	link := requireOneFacet(t, facets, "link")
	assert.Equal(t, "text", facetText(t, content, link))
	assert.Equal(t, "https://x.example/p", facetFeatures(t, link)[0]["uri"])
}

func TestRichTextBoldItalicShareOneFacet(t *testing.T) {
	content, facets, _ := todayRichText("***both***", "", 10000, 100000)
	assert.Equal(t, "both", content)
	require.Len(t, facets, 1, "identical ranges must merge into one facet")
	types := []string{}
	for _, feat := range facetFeatures(t, facets[0]) {
		types = append(types, feat["$type"].(string))
	}
	assert.ElementsMatch(t,
		[]string{facetTypePrefix + "bold", facetTypePrefix + "italic"}, types)
}

// TestRichTextUnsafeLinkSchemes: non-http(s) destinations keep their text but
// must not become link facets — the facet uri lands as a clickable in Coves
// clients, and format:"uri" alone would let javascript: through.
func TestRichTextUnsafeLinkSchemes(t *testing.T) {
	content, facets, _ := todayRichText(
		"[click](javascript:alert(1)) and [rel](/local/path) and <user@x.example>", "", 10000, 100000)
	assert.Equal(t, "click and rel and user@x.example", content)
	assert.Empty(t, findFacets(t, facets, "link"),
		"javascript:, relative, and mailto destinations must not produce link facets")
}

func TestRichTextEmptyLinkTextFallsBackToURL(t *testing.T) {
	content, facets, _ := todayRichText("[](https://x.example/only)", "", 10000, 100000)
	assert.Equal(t, "https://x.example/only", content)
	link := requireOneFacet(t, facets, "link")
	assert.Equal(t, content, facetText(t, content, link))
}

// TestRichTextEmptyLinkMidDocument pins the empty-render detection against a
// PENDING separator: mid-document the annotated node's start is taken before
// the separator flushes, so a b.Len()-based check would never fire and the
// whole paragraph would vanish.
func TestRichTextEmptyLinkMidDocument(t *testing.T) {
	content, facets, _ := todayRichText("intro\n\n[](https://x.example/p)", "", 10000, 100000)
	assert.Equal(t, "intro\n\nhttps://x.example/p", content)
	link := requireOneFacet(t, facets, "link")
	assert.Equal(t, "https://x.example/p", facetText(t, content, link))

	content, facets, _ = todayRichText("intro\n\n![](https://pictrs.example/x.png)", "", 10000, 100000)
	assert.Equal(t, "intro\n\nimage", content)
	link = requireOneFacet(t, facets, "link")
	assert.Equal(t, "image", facetText(t, content, link))
	assert.Equal(t, "https://pictrs.example/x.png", facetFeatures(t, link)[0]["uri"])
}

// TestRichTextUnescapesEscapesAndEntities: goldmark resolves backslash
// escapes and entity references at RENDER time, so ast.Text segments carry
// them verbatim — and the HTML→markdown path routinely escapes prose
// ("2 * 3" → "2 \* 3"). The stored plaintext must show what the author saw.
func TestRichTextUnescapesEscapesAndEntities(t *testing.T) {
	content, facets, _ := todayRichText(`2 \* 3 is \*not bold\*`, "", 10000, 100000)
	assert.Equal(t, "2 * 3 is *not bold*", content)
	assert.Empty(t, facets, "escaped markers must not produce facets")

	content, _, _ = todayRichText("AT&amp;T &#x2764; ok", "", 10000, 100000)
	assert.Equal(t, "AT&T ❤ ok", content)

	// Destinations carry the same source-level escapes; the stored uri must
	// be the resolved one, not the escaped bytes.
	content, facets, _ = todayRichText(`[x](https://a.example/p\(q\)?a=1&amp;b=2)`, "", 10000, 100000)
	assert.Equal(t, "x", content)
	link := requireOneFacet(t, facets, "link")
	assert.Equal(t, "https://a.example/p(q)?a=1&b=2", facetFeatures(t, link)[0]["uri"])

	// Code spans keep their bytes raw — escapes are content there.
	content, _, _ = todayRichText("`\\*raw\\*`", "", 10000, 100000)
	assert.Equal(t, `\*raw\*`, content)
}

func TestRichTextAutoLink(t *testing.T) {
	content, facets, _ := todayRichText("see https://lemmy.zip/post/1 now", "", 10000, 100000)
	assert.Equal(t, "see https://lemmy.zip/post/1 now", content)
	link := requireOneFacet(t, facets, "link")
	assert.Equal(t, "https://lemmy.zip/post/1", facetText(t, content, link))
	assert.Equal(t, "https://lemmy.zip/post/1", facetFeatures(t, link)[0]["uri"])
}

func TestRichTextImageDegradesToLinkedAltText(t *testing.T) {
	content, facets, _ := todayRichText(
		"![a cat](https://img.example/cat.png) and ![](https://img.example/dog.png)", "", 10000, 100000)
	assert.Equal(t, "a cat and image", content)
	links := findFacets(t, facets, "link")
	require.Len(t, links, 2)
	assert.Equal(t, "a cat", facetText(t, content, links[0]))
	assert.Equal(t, "https://img.example/cat.png", facetFeatures(t, links[0])[0]["uri"])
	assert.Equal(t, "image", facetText(t, content, links[1]))
}

// TestRichTextQuoteDepthClamps: per the lexicon, "Writers must clamp source
// nesting deeper than 6 to level 6".
func TestRichTextQuoteDepthClamps(t *testing.T) {
	md := "> 1\n> > 2\n> > > 3\n> > > > 4\n> > > > > 5\n> > > > > > 6\n> > > > > > > 7\n> > > > > > > > 8"
	content, facets, _ := todayRichText(md, "", 10000, 100000)
	assert.Equal(t, "1\n\n2\n\n3\n\n4\n\n5\n\n6\n\n7\n\n8", content)

	quotes := findFacets(t, facets, "blockquote")
	require.Len(t, quotes, 8)
	for i, q := range quotes {
		want := min(i+1, 6)
		assert.Equal(t, want, facetFeatures(t, q)[0]["level"], "quote %d", i+1)
	}
}

// TestRichTextQuoteResumesAfterNested: a quote whose level-1 text continues
// after a nested quote yields TWO disjoint level-1 facets around the level-2
// range (adjacent same-level facets render as separate blocks by convention;
// resumed text must not be swallowed into either neighbor).
func TestRichTextQuoteResumesAfterNested(t *testing.T) {
	md := "> before\n>\n> > inner\n>\n> after"
	content, facets, _ := todayRichText(md, "", 10000, 100000)
	assert.Equal(t, "before\n\ninner\n\nafter", content)

	quotes := findFacets(t, facets, "blockquote")
	require.Len(t, quotes, 3)
	assert.Equal(t, "before", facetText(t, content, quotes[0]))
	assert.Equal(t, 1, facetFeatures(t, quotes[0])[0]["level"])
	assert.Equal(t, "inner", facetText(t, content, quotes[1]))
	assert.Equal(t, 2, facetFeatures(t, quotes[1])[0]["level"])
	assert.Equal(t, "after", facetText(t, content, quotes[2]))
	assert.Equal(t, 1, facetFeatures(t, quotes[2])[0]["level"])
}

// TestRichTextQuoteCoversConsecutiveBlocks: consecutive same-depth quoted
// paragraphs (and a heading among them) sit under ONE blockquote facet, with
// the heading annotated by containment — cross-type nesting is allowed.
func TestRichTextQuoteCoversConsecutiveBlocks(t *testing.T) {
	md := "> ## Title\n>\n> first para\n>\n> second para"
	content, facets, _ := todayRichText(md, "", 10000, 100000)
	assert.Equal(t, "Title\n\nfirst para\n\nsecond para", content)

	quote := requireOneFacet(t, facets, "blockquote")
	assert.Equal(t, content, facetText(t, content, quote),
		"one facet must cover the whole same-depth run")
	heading := requireOneFacet(t, facets, "heading")
	assert.Equal(t, "Title", facetText(t, content, heading))
}

// TestRichTextQuoteThroughListStaysDisjoint: a quote nested through a list
// inside a quote is invisible to renderQuote's direct-child scan — the outer
// run's range would contain the inner quote's, which the lexicon forbids.
// The post-walk split must leave every blockquote pair disjoint and every
// range on whole lines.
func TestRichTextQuoteThroughListStaysDisjoint(t *testing.T) {
	md := "> before\n> - item\n>   > deep\n> after"
	content, facets, _ := todayRichText(md, "", 10000, 100000)
	assert.Equal(t, "before\n\n• item\n\ndeep\nafter", content)

	quotes := findFacets(t, facets, "blockquote")
	require.Len(t, quotes, 2)
	assert.Equal(t, "before\n\n• item", facetText(t, content, quotes[0]))
	assert.Equal(t, 1, facetFeatures(t, quotes[0])[0]["level"])
	// "after" lazily continues the inner quote's paragraph (CommonMark), so
	// it belongs to the level-2 range.
	assert.Equal(t, "deep\nafter", facetText(t, content, quotes[1]))
	assert.Equal(t, 2, facetFeatures(t, quotes[1])[0]["level"])
	for i, a := range quotes {
		requireWholeLines(t, content, a)
		for j, b := range quotes {
			if i == j {
				continue
			}
			as, ae := facetIndex(t, a)
			bs, be := facetIndex(t, b)
			assert.False(t, as <= bs && be <= ae,
				"blockquote %d must not contain blockquote %d", i, j)
		}
	}
}

// TestRichTextBlockFacetsInListItems: "- # heading" writes the "• " marker
// and the heading on the same line, so the block facet must swallow the
// marker to stay whole-line — readers render "• title" as a heading line,
// which is the intended degradation.
func TestRichTextBlockFacetsInListItems(t *testing.T) {
	content, facets, _ := todayRichText("- # title", "", 10000, 100000)
	assert.Equal(t, "• title", content)
	heading := requireOneFacet(t, facets, "heading")
	assert.Equal(t, "• title", facetText(t, content, heading))
	requireWholeLines(t, content, heading)

	content, facets, _ = todayRichText("- ```\n  code\n  ```", "", 10000, 100000)
	assert.Equal(t, "• code", content)
	code := requireOneFacet(t, facets, "codeBlock")
	assert.Equal(t, "• code", facetText(t, content, code))
	requireWholeLines(t, content, code)
}

func TestRichTextLists(t *testing.T) {
	md := "- one\n- two\n  - sub\n\n3. third\n4. fourth"
	content, facets, _ := todayRichText(md, "", 10000, 100000)
	assert.Equal(t, "• one\n• two\n  • sub\n\n3. third\n4. fourth", content,
		"list markers are normalized into the text (ordinals keep the source start)")
	assert.Empty(t, facets, "lists carry no facet by design")
}

func TestRichTextTableDegradesToCodeBlock(t *testing.T) {
	md := "| Name | Age |\n|------|-----|\n| **Bob** | 42 |"
	content, facets, _ := todayRichText(md, "", 10000, 100000)
	assert.Equal(t, "Name | Age\n--- | ---\nBob | 42", content)

	require.Len(t, facets, 1, "a table is exactly one codeBlock facet, no inline facets inside")
	code := requireOneFacet(t, facets, "codeBlock")
	assert.Equal(t, content, facetText(t, content, code))
	requireWholeLines(t, content, code)
}

func TestRichTextHeadingIsSingleLine(t *testing.T) {
	// Setext headings may span source lines; the facet must cover one line.
	content, facets, _ := todayRichText("Two\nLines\n===", "", 10000, 100000)
	assert.Equal(t, "Two Lines", content)
	heading := requireOneFacet(t, facets, "heading")
	assert.Equal(t, "Two Lines", facetText(t, content, heading))
	assert.Equal(t, 1, facetFeatures(t, heading)[0]["level"])
}

func TestRichTextCodeLanguageOverCapDropped(t *testing.T) {
	lang := strings.Repeat("x", maxCodeLanguageBytes+1)
	content, facets, _ := todayRichText("```"+lang+"\ncode\n```", "", 10000, 100000)
	assert.Equal(t, "code", content)
	code := requireOneFacet(t, facets, "codeBlock")
	_, hasLang := facetFeatures(t, code)[0]["language"]
	assert.False(t, hasLang,
		"an over-cap language hint is dropped from the facet (Coves would drop the whole facet)")
}

func TestRichTextHardBreaksAndRules(t *testing.T) {
	content, _, _ := todayRichText("one  \ntwo<br>three\n\n---\n\nfour", "", 10000, 100000)
	assert.Equal(t, "one\ntwo\nthree\n\n———\n\nfour", content)
}

// TestRichTextPlainTextPassesThrough: a body with no markup at all converts
// to itself with no facets — the overwhelmingly common case.
func TestRichTextPlainTextPassesThrough(t *testing.T) {
	content, facets, _ := todayRichText("just words, 5 > 3, nothing else", "", 10000, 100000)
	assert.Equal(t, "just words, 5 > 3, nothing else", content)
	assert.Nil(t, facets)
}

// TestRichTextHTMLOnlyBodyFallsBack: markup that renders to no visible text
// falls back to the TAG-STRIPPED markdown — live tags must never be stored
// in a field clients treat as plaintext — so the fallback can come out
// empty, and callers treat "" as no content.
func TestRichTextHTMLOnlyBodyFallsBack(t *testing.T) {
	content, facets, _ := todayRichText("<details></details>", "", 10000, 100000)
	assert.Equal(t, "", content)
	assert.Nil(t, facets)

	content, facets, _ = todayRichText("<details>visible</details>", "", 10000, 100000)
	assert.Equal(t, "visible", content)
	assert.Nil(t, facets)

	content, _, _ = todayRichText("<img onerror=alert(1) src=x>", "", 10000, 100000)
	assert.Equal(t, "", content, "a lone active tag must not survive the fallback")
}

// TestRichTextRawHTMLAnchorsAndBreaks: inline <a href> arrives as
// RawHTML/Text/RawHTML siblings — the text survives on its own, but the URL
// must become a link facet (the old markdown passthrough preserved it, so
// dropping it silently would be a regression). <br> variants beyond the bare
// tag must still break the line, and unsafe anchor schemes get no facet.
func TestRichTextRawHTMLAnchorsAndBreaks(t *testing.T) {
	content, facets, _ := todayRichText(
		`before <a href="https://keep.example/x">linked words</a> after`, "", 10000, 100000)
	assert.Equal(t, "before linked words after", content)
	link := requireOneFacet(t, facets, "link")
	assert.Equal(t, "linked words", facetText(t, content, link))
	assert.Equal(t, "https://keep.example/x", facetFeatures(t, link)[0]["uri"])

	content, _, _ = todayRichText(`two<br clear="all">three`, "", 10000, 100000)
	assert.Equal(t, "two\nthree", content)

	content, facets, _ = todayRichText(`<a href="javascript:alert(1)">x</a>`, "", 10000, 100000)
	assert.Equal(t, "x", content)
	assert.Empty(t, findFacets(t, facets, "link"),
		"an unsafe anchor scheme keeps the text but gets no facet")
}

// TestRichTextCRLFCodeBlock: \r\n line endings must never leak into records.
func TestRichTextCRLFCodeBlock(t *testing.T) {
	content, facets, _ := todayRichText("```\nline1\r\nline2\r\n```", "", 10000, 100000)
	assert.Equal(t, "line1\nline2", content)
	assert.NotContains(t, content, "\r")
	code := requireOneFacet(t, facets, "codeBlock")
	requireWholeLines(t, content, code)
}

func TestRichTextHTMLBlockKeepsVisibleText(t *testing.T) {
	content, _, _ := todayRichText("<div>kept text</div>\n\nafter", "", 10000, 100000)
	assert.Contains(t, content, "kept text")
	assert.Contains(t, content, "after")
	assert.NotContains(t, content, "<div>")
}

// TestRichTextTruncationClampsFacets: facets past the truncation cut are
// dropped, straddlers are clamped to the surviving prefix — a range slicing
// outside the content would be dropped whole by Coves' ingest.
func TestRichTextTruncationClampsFacets(t *testing.T) {
	md := "aaaa **bbbb** cccc **dddd**"
	// A grapheme cap of 12 keeps 11 clusters plus the ellipsis.
	content, facets, _ := todayRichText(md, "", 12, 100000)
	assert.Equal(t, "aaaa bbbb c…", content)

	bolds := findFacets(t, facets, "bold")
	require.Len(t, bolds, 1, "the facet past the cut must be dropped")
	assert.Equal(t, "bbbb", facetText(t, content, bolds[0]))

	// A facet straddling the cut clamps to the kept prefix.
	content, facets, _ = todayRichText("aaaa **bbbb**", "", 8, 100000)
	assert.Equal(t, "aaaa bb…", content)
	bolds = findFacets(t, facets, "bold")
	require.Len(t, bolds, 1)
	assert.Equal(t, "bb", facetText(t, content, bolds[0]))
}

// TestRichTextTruncationMidRuneClamp: the appended ellipsis (E2 80 A6)
// shares lead bytes with U+2000–U+2FFF punctuation (’ — • ™), so the byte
// compare against the original can overcount 1–2 bytes into the ellipsis —
// a straddling facet would clamp to a byteEnd that splits a UTF-8 sequence,
// and Coves' ingest drops such facets whole.
func TestRichTextTruncationMidRuneClamp(t *testing.T) {
	for _, punct := range []string{"’", "™"} {
		// The grapheme cap cuts right where the next original char is punct.
		content, facets, _ := todayRichText("aaaa **bb"+punct+"x** more", "", 8, 100000)
		assert.Equal(t, "aaaa bb…", content)
		require.True(t, utf8.ValidString(content))
		for _, f := range facets {
			start, end := facetIndex(t, f)
			assert.True(t, utf8.ValidString(content[start:end]),
				"clamped facet must not split a UTF-8 sequence")
		}
		bolds := findFacets(t, facets, "bold")
		require.Len(t, bolds, 1)
		assert.Equal(t, "bb", facetText(t, content, bolds[0]))
	}
}

// TestRichTextByteCapTruncation exercises the BYTE phase of truncateText:
// it cuts without trimming, so the surviving prefix can end in '\n' — the
// bridge must trim it, or a clamped block facet would include a trailing
// newline the convention forbids.
func TestRichTextByteCapTruncation(t *testing.T) {
	md := "line one\n\n> quoted line\n\nmore text here"
	content, facets, _ := todayRichText(md, "", 100000, 23)
	assert.Equal(t, "line one\n\nquoted line", content)
	assert.False(t, strings.HasSuffix(content, "\n"))
	for _, f := range facets {
		facetText(t, content, f) // asserts bounds against the final string
	}
	quote := requireOneFacet(t, facets, "blockquote")
	assert.Equal(t, "quoted line", facetText(t, content, quote))
	requireWholeLines(t, content, quote)
}

// TestRichTextDeepQuoteNestingBounded keeps the lexicon level clamp independent of the parser limit.
func TestRichTextDeepQuoteNestingBounded(t *testing.T) {
	content, facets, _ := todayRichText(strings.Repeat("> ", 64)+"deep", "", 10000, 100000)
	assert.Equal(t, "deep", content)
	quote := requireOneFacet(t, facets, "blockquote")
	assert.Equal(t, maxQuoteLevel, facetFeatures(t, quote)[0]["level"])
}

// TestRichTextOverCapInputTruncated: input beyond maxBytes+parseSlack is cut
// before parsing (bounding adversarial parse work at the storage cap), on a
// rune boundary.
func TestRichTextOverCapInputTruncated(t *testing.T) {
	md := strings.Repeat("wörd ", 3000) // 18000 bytes, far past 1000+parseSlack
	content, _, _ := todayRichText(md, "", 100000, 1000)
	assert.LessOrEqual(t, len(content), 1000)
	assert.True(t, utf8.ValidString(content))
	assert.True(t, strings.HasPrefix(content, "wörd wörd"))
}

func TestRichTextFacetCap(t *testing.T) {
	var sb strings.Builder
	for range 250 {
		sb.WriteString("**b** ")
	}
	content, facets, dropped := todayRichText(sb.String(), "", 10000, 100000)
	require.Len(t, facets, maxFacets, "facet list must cap at the lexicon's 200")
	assert.Equal(t, 50, dropped, "250 bold facets less the 200 kept")
	// The kept facets are the EARLIEST ones: the first facet sits at the
	// first span's offset and starts strictly increase from there.
	firstStart, _ := facetIndex(t, facets[0])
	assert.Equal(t, 0, firstStart)
	prev := -1
	for _, f := range facets {
		start, _ := facetIndex(t, f)
		assert.Greater(t, start, prev, "facet starts must strictly increase")
		prev = start
		assert.Equal(t, "b", facetText(t, content, f))
	}
}

// TestRichTextDuplicateFeatureDeduped: ****x**** parses as nested bolds on
// one range; a repeated $type on a merged facet adds nothing.
func TestRichTextDuplicateFeatureDeduped(t *testing.T) {
	content, facets, dropped := todayRichText("****x****", "", 10000, 100000)
	assert.Equal(t, "x", content)
	require.Len(t, facets, 1)
	assert.Equal(t, 0, dropped, "a merged duplicate is not a cap drop")
	features := facetFeatures(t, facets[0])
	require.Len(t, features, 1, "identical features on one range must dedupe")
	assert.Equal(t, facetTypePrefix+"bold", features[0]["$type"])
}

func TestRichTextEmptyAndBlank(t *testing.T) {
	content, facets, _ := todayRichText("", "", 10000, 100000)
	assert.Equal(t, "", content)
	assert.Nil(t, facets)
}

// TestMaterializePostStoresRichText pins the record-level wiring end to end:
// a page whose source markdown carries markup lands in the repo as stripped
// plaintext with a facets array that survives the storage round trip.
func TestMaterializePostStoresRichText(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	page := loadFixtureObject(t, "page_lemmy_world.json")
	page.Source = &ap.Source{
		Content:   "## Season 4\n\n> quoted\n\n**bold** [link](https://x.example/)",
		MediaType: "text/markdown",
	}

	_, err := h.m.MaterializePost(context.Background(), page, groupID)
	require.NoError(t, err)

	record := h.recordFor(t, pageID)
	assert.Equal(t, "Season 4\n\nquoted\n\nbold link", record["content"])
	facets, ok := record["facets"].([]any)
	require.True(t, ok, "record must carry facets")
	var types []string
	for _, f := range facets {
		for _, feat := range f.(map[string]any)["features"].([]any) {
			types = append(types, feat.(map[string]any)["$type"].(string))
		}
	}
	assert.ElementsMatch(t, []string{
		facetTypePrefix + "heading",
		facetTypePrefix + "blockquote",
		facetTypePrefix + "bold",
		facetTypePrefix + "link",
	}, types)
}

// TestRichTextKitchenSinkInBounds is the property backstop: every facet on a
// messy real-world-ish document slices inside the content, and block facets
// sit on whole lines.
func TestRichTextKitchenSinkInBounds(t *testing.T) {
	md := "cross-posted from: https://lemmy.zip/post/68248986\n\n" +
		"> cross-posted from: https://lemmy.zip/post/68248912\n>\n" +
		"> > ## The Button is back for Season 4! 🎉\n> >\n" +
		"> > Sign up at [thebutton.social](https://thebutton.social/) for **bonuses**.\n> >\n" +
		"> > 1. press\n> > 2. wait\n\n" +
		"| a | b |\n|---|---|\n| é | 🚀 |\n\n" +
		"```rust\nfn main() {}\n```\n\n- • weird\n- \\*escaped\\*\n\n---\n\ndone `x` ~~y~~"
	content, facets, _ := todayRichText(md, "", 10000, 100000)
	require.NotEmpty(t, facets)
	for _, f := range facets {
		facetText(t, content, f) // asserts bounds
		for _, feat := range facetFeatures(t, f) {
			switch feat["$type"] {
			case facetTypePrefix + "blockquote", facetTypePrefix + "heading", facetTypePrefix + "codeBlock":
				requireWholeLines(t, content, f)
			}
		}
	}
}

// TestMaterializeCommentStoresRichText mirrors the post wiring test through
// the comment path: markdown in a Note's source lands in the comment record
// as stripped plaintext plus facets.
func TestMaterializeCommentStoresRichText(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	h.serveObject("/u/alice", person("https://lemmy.world/u/alice", "alice", nil))
	commentID := "https://lemmy.world/comment/9001"
	c1 := note(commentID, "https://lemmy.world/u/alice",
		pageID, "> quoted\n\n**bold** reply", "2026-07-07T04:00:00.000000Z")
	h.serveObject("/comment/9001", c1)

	_, err := h.m.MaterializeComment(context.Background(), objectFromMap(t, c1), groupID)
	require.NoError(t, err)

	record := h.recordFor(t, commentID)
	assert.Equal(t, "quoted\n\nbold reply", record["content"])
	facets, ok := record["facets"].([]any)
	require.True(t, ok, "comment record must carry facets")
	var types []string
	for _, f := range facets {
		for _, feat := range f.(map[string]any)["features"].([]any) {
			types = append(types, feat.(map[string]any)["$type"].(string))
		}
	}
	assert.ElementsMatch(t, []string{
		facetTypePrefix + "blockquote",
		facetTypePrefix + "bold",
	}, types)
}

// TestMaterializeCommentTelegramSpoilerOnlyFromPyLova: the comment path
// renders `||text||` as a spoiler only for a Note whose origin host's
// nodeinfo platform is PyLova; a Lemmy Note keeps its pipes verbatim.
func TestMaterializeCommentTelegramSpoilerOnlyFromPyLova(t *testing.T) {
	const markdown = "use a || b || c in shell"
	for _, tc := range []struct {
		name         string
		host         string
		nodeInfo     http.Handler
		wantContent  string
		wantSpoilers [][2]int64
	}{
		{"pylova origin", "pylova.test",
			nodeInfoFixture("piefed", "1.0.0", "https://codeberg.org/rimu/PyLova"),
			"use a b c in shell", [][2]int64{{6, 7}}},
		{"lemmy origin", "lemmy.zip",
			nodeInfoFixture("lemmy", "0.19.0", ""),
			markdown, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.serveLemmyWorldFixtures()
			h.serveNodeInfoHandler(tc.host, tc.nodeInfo)
			authorID := "https://" + tc.host + "/u/dave"
			commentID := "https://" + tc.host + "/comment/4004"
			h.serveObjectIRI(authorID, person(authorID, "dave", nil))
			c1 := note(commentID, authorID, pageID, markdown, "2026-07-07T04:00:00.000000Z")
			h.serveObjectIRI(commentID, c1)

			_, err := h.m.MaterializeComment(context.Background(), objectFromMap(t, c1), groupID)
			require.NoError(t, err)

			record := h.recordFor(t, commentID)
			content, ok := record["content"].(string)
			require.True(t, ok, "comment record must carry content")
			assert.Equal(t, tc.wantContent, content)
			facets, _ := record["facets"].([]any)
			spoilers := findFacets(t, facets, "spoiler")
			require.Len(t, spoilers, len(tc.wantSpoilers))
			for i, want := range tc.wantSpoilers {
				// Read back from the repo the indices decode as int64, which
				// facetIndex does not accept.
				index, ok := spoilers[i].(map[string]any)["index"].(map[string]any)
				require.True(t, ok, "facet must carry an index")
				assert.Equal(t, want, [2]int64{index["byteStart"].(int64), index["byteEnd"].(int64)})
			}
		})
	}
}

// --- Lemmy spoiler containers (spoiler.go) ---

// TestRichTextSpoilerContainer: Lemmy's non-CommonMark `::: spoiler` block
// becomes a spoiler facet whose reason is the title. The fence lines must not
// survive into the canonical plaintext — before spoiler.go they leaked as
// literal ":::" lines and the hidden content rendered revealed.
func TestRichTextSpoilerContainer(t *testing.T) {
	md := "before\n\n::: spoiler Bonus Panel\nthe **hidden** thing\n:::\n\nafter"
	content, facets, _ := todayRichText(md, "", 10000, 100000)

	assert.Equal(t, "before\n\nthe hidden thing\n\nafter", content)
	assert.NotContains(t, content, ":::")
	assert.NotContains(t, content, "Bonus Panel", "the title belongs in reason, not the text")

	spoiler := requireOneFacet(t, facets, "spoiler")
	assert.Equal(t, "the hidden thing", facetText(t, content, spoiler))
	assert.Equal(t, "Bonus Panel", facetFeatures(t, spoiler)[0]["reason"])
	requireWholeLines(t, content, spoiler)

	// Inline markup inside the container still parses.
	assert.Equal(t, "hidden", facetText(t, content, requireOneFacet(t, facets, "bold")))
}

func TestRichTextSpoilerWithoutTitle(t *testing.T) {
	content, facets, _ := todayRichText("::: spoiler\nhidden\n:::", "", 10000, 100000)
	assert.Equal(t, "hidden", content)
	feature := facetFeatures(t, requireOneFacet(t, facets, "spoiler"))[0]
	_, hasReason := feature["reason"]
	assert.False(t, hasReason, "a titleless container must omit reason, not send an empty one")
}

// TestRichTextSpoilerReasonTruncated: unlike a codeBlock language (dropped
// when over cap), a clipped reason still names what is hidden — so it is
// truncated to the lexicon's 32 graphemes rather than discarded.
func TestRichTextSpoilerReasonTruncated(t *testing.T) {
	title := strings.Repeat("ő", 60)
	content, facets, _ := todayRichText("::: spoiler "+title+"\nhidden\n:::", "", 10000, 100000)
	assert.Equal(t, "hidden", content)

	reason, ok := facetFeatures(t, requireOneFacet(t, facets, "spoiler"))[0]["reason"].(string)
	require.True(t, ok, "an over-cap reason must be truncated, not dropped")
	assert.LessOrEqual(t, graphemeCount(reason), maxSpoilerReasonGraphemes)
	assert.LessOrEqual(t, len(reason), maxSpoilerReasonBytes)
}

// TestRichTextSpoilerUnclosed: markdown-it closes an open container at end of
// input; so must we, or a missing fence would swallow the facet entirely.
func TestRichTextSpoilerUnclosed(t *testing.T) {
	content, facets, _ := todayRichText("::: spoiler Ending\nhidden", "", 10000, 100000)
	assert.Equal(t, "hidden", content)
	assert.Equal(t, "hidden", facetText(t, content, requireOneFacet(t, facets, "spoiler")))
}

// TestRichTextSpoilerSiblingsStayDisjoint mirrors the real Mr Lovenstein post:
// three sibling containers, each its own range.
func TestRichTextSpoilerSiblingsStayDisjoint(t *testing.T) {
	md := "::: spoiler One\nfirst\n:::\n\n::: spoiler Two\nsecond\n:::"
	content, facets, _ := todayRichText(md, "", 10000, 100000)
	assert.Equal(t, "first\n\nsecond", content)

	spoilers := findFacets(t, facets, "spoiler")
	require.Len(t, spoilers, 2)
	assert.Equal(t, "first", facetText(t, content, spoilers[0]))
	assert.Equal(t, "One", facetFeatures(t, spoilers[0])[0]["reason"])
	assert.Equal(t, "second", facetText(t, content, spoilers[1]))
	assert.Equal(t, "Two", facetFeatures(t, spoilers[1])[0]["reason"])

	_, firstEnd := facetIndex(t, spoilers[0])
	secondStart, _ := facetIndex(t, spoilers[1])
	assert.LessOrEqual(t, firstEnd, secondStart, "sibling spoilers must be disjoint")
}

// TestRichTextNonSpoilerContainerStaysText: only `spoiler` is a Lemmy
// container. Anything else — and a name that merely starts with "spoiler" —
// keeps today's degradation to plain text rather than inventing a facet.
func TestRichTextNonSpoilerContainerStaysText(t *testing.T) {
	for _, md := range []string{
		"::: warning Careful\nbody\n:::",
		":::spoilered Nope\nbody\n:::",
	} {
		content, facets, _ := todayRichText(md, "", 10000, 100000)
		assert.Contains(t, content, "body")
		assert.Empty(t, findFacets(t, facets, "spoiler"), "input %q must not open a spoiler", md)
	}
}

// --- Reddit spoilers ---

// PyLova (app/utils.py:778-792) and other peers speaking the Reddit dialect
// write an inline spoiler as `>!text!<`: same line only, non-greedy, one
// optional whitespace character trimmed inside each delimiter. PyLova's
// pre-markdown pass skips only HTML `<code>`, so it also rewrites inside
// markdown code; Tidepool keeps inline and block code literal on purpose. It
// becomes a reasonless spoiler facet over the text with both delimiters
// removed.

// requireNoSpoilerReason asserts an inline spoiler carries no reason key: the
// Reddit dialect has no title to put there.
func requireNoSpoilerReason(t *testing.T, spoiler any) {
	t.Helper()
	_, hasReason := facetFeatures(t, spoiler)[0]["reason"]
	assert.False(t, hasReason, "an inline spoiler must omit reason")
}

func TestRichTextRedditSpoilerInline(t *testing.T) {
	content, facets, _ := todayRichText("a >!secret!< b", "", 10000, 100000)

	assert.Equal(t, "a secret b", content)
	spoiler := requireOneFacet(t, facets, "spoiler")
	assert.Equal(t, "secret", facetText(t, content, spoiler))
	requireNoSpoilerReason(t, spoiler)
}

// TestRichTextRedditSpoilerTrimAndMultiple: `>!\s?(.+?)\s?!<` trims one
// whitespace character inside each delimiter and matches non-greedily, so two
// spoilers on one line stay two facets.
func TestRichTextRedditSpoilerTrimAndMultiple(t *testing.T) {
	for _, tc := range []struct {
		name        string
		md          string
		wantContent string
		wantCovered []string
	}{
		{"padded", ">! spoiler here !<", "spoiler here", []string{"spoiler here"}},
		{"two on one line", "x >! one !< and >!two!< y", "x one and two y", []string{"one", "two"}},
		{"second opener inside the first", "a >!b >!c!< d", "a b >!c d", []string{"b >!c"}},
		{"empty pair stays literal", ">! !< and >!x!<", ">! !< and x", []string{"x"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content, facets, _ := todayRichText(tc.md, "", 10000, 100000)

			assert.Equal(t, tc.wantContent, content)
			spoilers := findFacets(t, facets, "spoiler")
			require.Len(t, spoilers, len(tc.wantCovered), "want one spoiler facet per >!…!< pair")
			for i, want := range tc.wantCovered {
				assert.Equal(t, want, facetText(t, content, spoilers[i]))
				requireNoSpoilerReason(t, spoilers[i])
			}
		})
	}
}

// TestRichTextRedditSpoilerAtLineStart: PyLova substitutes before markdown
// runs, so a closed `>!x!<` at a line start is a spoiler, not a blockquote. A
// real `> ` quote still quotes, with the spoiler inside it.
func TestRichTextRedditSpoilerAtLineStart(t *testing.T) {
	for _, tc := range []struct {
		name           string
		md             string
		wantContent    string
		wantCovered    string
		wantBlockquote bool
	}{
		{"alone", ">!secret!<", "secret", "secret", false},
		{"after a soft break", "intro\n>!secret!<", "intro\nsecret", "secret", false},
		{"inside a real quote", "> quoted >!x!<", "quoted x", "x", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content, facets, _ := todayRichText(tc.md, "", 10000, 100000)

			assert.Equal(t, tc.wantContent, content)
			spoiler := requireOneFacet(t, facets, "spoiler")
			assert.Equal(t, tc.wantCovered, facetText(t, content, spoiler))
			if tc.wantBlockquote {
				quote := requireOneFacet(t, facets, "blockquote")
				assert.Equal(t, "quoted x", facetText(t, content, quote))
			} else {
				assert.Empty(t, findFacets(t, facets, "blockquote"), "a closed >!…!< must not open a blockquote")
			}
		})
	}
}

// TestRichTextRedditSpoilerInlineMarkup: PyLova's <tg-spoiler> wraps the raw
// text before markdown, so markup inside the spoiler still renders.
func TestRichTextRedditSpoilerInlineMarkup(t *testing.T) {
	content, facets, _ := todayRichText(">!the **hidden** thing!<", "", 10000, 100000)

	assert.Equal(t, "the hidden thing", content)
	assert.Equal(t, "the hidden thing", facetText(t, content, requireOneFacet(t, facets, "spoiler")))
	assert.Equal(t, "hidden", facetText(t, content, requireOneFacet(t, facets, "bold")))
}

// TestRichTextRedditSpoilerStaysLiteral: an unclosed opener, a pair split
// across lines, and a pair inside code are not spoilers. A line-start opener
// with no close stays the blockquote PyLova renders it as.
func TestRichTextRedditSpoilerStaysLiteral(t *testing.T) {
	for _, tc := range []struct {
		name        string
		md          string
		wantContent string // "" leaves the content unasserted
		wantCode    string // facet suffix expected over wantContent, "" for none
		wantQuote   bool   // exactly one blockquote facet over wantContent
	}{
		{"unclosed mid-line", "a >!secret b", "a >!secret b", "", false},
		{"split across lines", "x >!a\nb!< y", "x >!a\nb!< y", "", false},
		{"inside a code span", "`a >!x!< b`", "a >!x!< b", "code", false},
		{"inside a fenced code block", "```\n>!x!<\n```", ">!x!<", "codeBlock", false},
		{"unclosed at line start", ">!secret", "!secret", "", true},
		{"split by emphasis", "*a >!b* c!<", "a >!b c!<", "", false},
		{"empty between delimiters", "a >!!< b", "a >!!< b", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content, facets, _ := todayRichText(tc.md, "", 10000, 100000)

			if tc.wantContent != "" {
				assert.Equal(t, tc.wantContent, content)
			}
			if tc.wantCode != "" {
				assert.Equal(t, tc.wantContent, facetText(t, content, requireOneFacet(t, facets, tc.wantCode)))
			}
			if tc.wantQuote {
				assert.Equal(t, tc.wantContent, facetText(t, content, requireOneFacet(t, facets, "blockquote")))
			}
			assert.Empty(t, findFacets(t, facets, "spoiler"), "input %q must not open a spoiler", tc.md)
		})
	}
}

// TestRichTextRedditSpoilerQuoteContinuation: a quote line that PyLova reads
// as a closed spoiler ends the quote's own markers, and the spoiler continues
// the quoted paragraph lazily — PyLova's pre-markdown rewrite leaves
// `<tg-spoiler>x</tg-spoiler>` there. Ordinary quotes whose later lines are
// shorter than an earlier line's indent must still parse.
func TestRichTextRedditSpoilerQuoteContinuation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		md          string
		wantContent string
		wantSpoiler string // "" for no spoiler facet
	}{
		{"spoiler line after a quote", "> quote\n>!x!<", "quote\nx", "x"},
		{"spoiler line after a padded quote", ">  a\n>!x!<", "a\nx", "x"},
		{"indented code then empty marker", ">         x\n>\n", "    x", ""},
		{"padded paragraph then bare marker", ">    a\n>", "a", ""},
		{"indented continuation then bare marker", "> a\n>     b\n>", "a\nb", ""},
		{"lazy indented line then bare marker", "> a\n    b\n>", "a\nb", ""},
		{"lazy indented line then blank", "> a\n    x\n ", "a\nx", ""},
		{"colons then lazy indented line", ">:::\n    x\n ", ":::\nx", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var content string
			var facets []any
			require.NotPanics(t, func() { content, facets, _ = todayRichText(tc.md, "", 10000, 100000) })

			assert.Equal(t, tc.wantContent, content)
			assert.Equal(t, tc.wantContent, facetText(t, content, requireOneFacet(t, facets, "blockquote")))
			if tc.wantSpoiler == "" {
				assert.Empty(t, findFacets(t, facets, "spoiler"), "input %q must not open a spoiler", tc.md)
				return
			}
			spoiler := requireOneFacet(t, facets, "spoiler")
			assert.Equal(t, tc.wantSpoiler, facetText(t, content, spoiler))
			requireNoSpoilerReason(t, spoiler)
		})
	}
}

// TestRichTextTelegramSpoiler: PyLova renders `||text||` with markdown2's
// tg-spoiler extra (`\|\|\s?(.+?)\s?\|\|` over span text, code protected):
// first close wins, one space inside each delimiter is trimmed, and the pair
// must close on its line. Each row lists literal spoiler byte ranges.
func TestRichTextTelegramSpoiler(t *testing.T) {
	for _, tc := range []struct {
		name        string
		md          string
		wantContent string
		wantRanges  [][2]int
	}{
		{"unpadded", "||spoiler here||", "spoiler here", [][2]int{{0, 12}}},
		{"two on one line", "|| a || and || b ||", "a and b", [][2]int{{0, 1}, {6, 7}}},
		{"split across lines", "||open\nclose||", "||open\nclose||", nil},
		{"inside a code span", "`||x||`", "||x||", nil},
		{"unpaired", "a || b", "a || b", nil},
		{"empty pair stays literal", "|| || and ||secret||", "|| || and secret", [][2]int{{10, 16}}},
		{"does not close a >! opener", "x >!a|| y", "x >!a|| y", nil},
		{"!< does not close it", "x ||a!< y", "x ||a!< y", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content, facets, _ := todayRichText(tc.md, pylovaPlatform, 10000, 100000)

			assert.Equal(t, tc.wantContent, content)
			spoilers := findFacets(t, facets, "spoiler")
			require.Len(t, spoilers, len(tc.wantRanges), "want one spoiler facet per ||…|| pair")
			for i, want := range tc.wantRanges {
				start, end := facetIndex(t, spoilers[i])
				assert.Equal(t, want, [2]int{start, end})
				requireNoSpoilerReason(t, spoilers[i])
			}
		})
	}
}

// TestRichTextTelegramSpoilerOnlyForPyLova: only PyLova renders `||text||`
// as a spoiler. Elsewhere `||` is ordinary prose (shell and boolean
// operators, norms), so a non-PyLova body keeps its pipes and gets no facet.
func TestRichTextTelegramSpoilerOnlyForPyLova(t *testing.T) {
	for _, platform := range []string{"", "lemmy", "piefed", "mbin"} {
		t.Run("platform "+platform, func(t *testing.T) {
			content, facets, _ := todayRichText("use a || b || c in shell", platform, 10000, 100000)

			assert.Equal(t, "use a || b || c in shell", content)
			assert.Empty(t, facets)
		})
	}
}

// TestRedditSpoilerOpenerOnLine pins the O(1) same-line check: a trigger can
// pair with the pending opener only under the same parent and strictly before
// the opener's recorded line end.
func TestRedditSpoilerOpenerOnLine(t *testing.T) {
	parent := ast.NewParagraph()
	otherParent := ast.NewParagraph()
	const lineEnd = 19
	assert.True(t, redditSpoilerOpenerOnLine(parent, parent, lineEnd, lineEnd-1), "before line end")
	assert.False(t, redditSpoilerOpenerOnLine(parent, parent, lineEnd, lineEnd), "at line end")
	assert.False(t, redditSpoilerOpenerOnLine(parent, parent, lineEnd, lineEnd+1), "after line end")
	assert.False(t, redditSpoilerOpenerOnLine(parent, otherParent, lineEnd, lineEnd-1), "different parent")
	assert.False(t, redditSpoilerOpenerOnLine(nil, parent, lineEnd, lineEnd-1), "detached opener")
}

// TestRedditSpoilerOpenerRecordsLineEnd: the opener stores where its source
// line stops (PeekLine's seg.Stop, which includes the newline), so the
// same-line check never rescans. The opener sits on a middle line, so a zero
// or end-of-document value fails.
func TestRedditSpoilerOpenerRecordsLineEnd(t *testing.T) {
	source := "first line\na >!b c\nnext line"
	wantLineEnd := strings.Index(source, "\nnext") + len("\n")

	document := richTextMarkdown.Parser().Parse(text.NewReader([]byte(source)))
	var openers []*redditSpoilerMarker
	_ = ast.Walk(document, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if marker, ok := n.(*redditSpoilerMarker); ok && entering && marker.open == nil {
			openers = append(openers, marker)
		}
		return ast.WalkContinue, nil
	})
	require.Len(t, openers, 1)
	assert.Equal(t, wantLineEnd, openers[0].lineEnd)
}

// BenchmarkRichTextRedditSpoilerPendingOpener: while an opener waits for its
// closer, every later `>` or `!` on the line asks whether the pair can still
// close. These are the adversarial single-line inputs at the post size
// convertRichText parses (the content byte cap plus parseSlack, as
// postContent calls it); TestRedditSpoilerOpenerOnLine pins the O(1)
// check that keeps them linear.
func BenchmarkRichTextRedditSpoilerPendingOpener(b *testing.B) {
	size := apobject.MaximumPostContentBytes + parseSlack
	for _, tc := range []struct {
		name string
		md   string
	}{
		{"opener then closing angle brackets", "x >!" + strings.Repeat(">", size-4)},
		{"opener then exclamation marks", "x >!" + strings.Repeat("!", size-4)},
		{"repeated openers", strings.Repeat(">!", size/2)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for b.Loop() {
				todayRichText(tc.md, "", apobject.MaximumPostContentGraphemes, apobject.MaximumPostContentBytes)
			}
		})
	}
}

// --- bare-URL linkification (bareURLSpans) ---

// TestRichTextEscapedURLStillLinks is the PieFed case: it escapes punctuation
// on the way out, writing `https\://…`. Linkify runs over the SOURCE bytes and
// cannot see through the backslash, while unescapeMarkdown resolves it at
// render time — so without the plaintext post-pass the stored text reads as a
// URL and carries no facet at all.
func TestRichTextEscapedURLStillLinks(t *testing.T) {
	content, facets, _ := todayRichText(`see https\://piefed.social/post/1258520 now`, "", 10000, 100000)
	assert.Equal(t, "see https://piefed.social/post/1258520 now", content)

	link := requireOneFacet(t, facets, "link")
	assert.Equal(t, "https://piefed.social/post/1258520", facetText(t, content, link))
	assert.Equal(t, "https://piefed.social/post/1258520", facetFeatures(t, link)[0]["uri"])
}

// TestRichTextAutoLinkNotDoubled: a URL Linkify already caught must not also
// pick up a post-pass facet — two identical ranges would merge into one facet
// carrying the same feature twice.
func TestRichTextAutoLinkNotDoubled(t *testing.T) {
	content, facets, _ := todayRichText("go to https://example.com/p now", "", 10000, 100000)
	require.Len(t, findFacets(t, facets, "link"), 1)
	assert.Equal(t, "https://example.com/p", facetText(t, content, facets[0]))
}

// TestRichTextURLInCodeNotLinkified: literal text must never become
// clickable, in either code form.
func TestRichTextURLInCodeNotLinkified(t *testing.T) {
	for _, md := range []string{
		"`https://example.com/p`",
		"```\nhttps://example.com/p\n```",
		"    https://example.com/p",
	} {
		content, facets, _ := todayRichText(md, "", 10000, 100000)
		assert.Contains(t, content, "https://example.com/p")
		assert.Empty(t, findFacets(t, facets, "link"), "code must not linkify: %q", md)
	}
}

// TestRichTextURLTextKeepsAuthorDestination: when the link TEXT is itself
// URL-ish, the author's chosen destination wins — the post-pass must not
// re-point it at the text.
func TestRichTextURLTextKeepsAuthorDestination(t *testing.T) {
	content, facets, _ := todayRichText("[https://decoy.example](https://real.example/p)", "", 10000, 100000)
	assert.Equal(t, "https://decoy.example", content)

	links := findFacets(t, facets, "link")
	require.Len(t, links, 1)
	assert.Equal(t, "https://real.example/p", facetFeatures(t, links[0])[0]["uri"])
}

// TestRichTextBareURLTailTrimmed applies GFM's extended-autolink tail rules:
// sentence punctuation is not part of the link, and a closing bracket counts
// only when the URL opened one.
func TestRichTextBareURLTailTrimmed(t *testing.T) {
	for _, tc := range []struct{ md, want string }{
		{`see https\://example.com/p.`, "https://example.com/p"},
		{`see https\://example.com/p, then`, "https://example.com/p"},
		{`(see https\://example.com/p)`, "https://example.com/p"},
		{`see https\://en.wikipedia.org/wiki/Foo_(bar)`, "https://en.wikipedia.org/wiki/Foo_(bar)"},
	} {
		content, facets, _ := todayRichText(tc.md, "", 10000, 100000)
		link := requireOneFacet(t, facets, "link")
		assert.Equal(t, tc.want, facetText(t, content, link), "input %q", tc.md)
		assert.Equal(t, tc.want, facetFeatures(t, link)[0]["uri"], "input %q", tc.md)
	}
}

// TestRichTextBlockNestingLimit checks that all block containers share one budget.
func TestRichTextBlockNestingLimit(t *testing.T) {
	const fence = "::: spoiler\n"
	content, facets, _ := todayRichText(strings.Repeat(fence, 64)+"secret", "", 10000, 100000)
	require.Equal(t, "secret", content)
	requireOneFacet(t, facets, "spoiler")

	for _, md := range []string{
		strings.Repeat("- ", 32) + "item",
		strings.Repeat(">", 63) + "a\n::: spoiler\nsecret\n:::", // closing siblings don't count
		strings.Repeat(">", 64) + "123 ordinary text",
	} {
		got := convertRichText(md, "", 10000, 100000)
		require.NotEmpty(t, got.text)
	}

	for _, md := range []string{
		strings.Repeat(fence, 65),
		strings.Repeat(">", 65),
		strings.Repeat(fence, 32) + strings.Repeat(">", 33),
		strings.Repeat(">", 64) + fence,
		strings.Repeat("- ", 33),
		strings.Repeat(">", 63) + "1. ",
		strings.Repeat("- ", 32) + "> ",
		strings.Repeat(fence, 64) + strings.Repeat("\n", 5000),
	} {
		for _, platform := range []string{"", pylovaPlatform} {
			got := convertRichText("prefix\n\n"+md+"secret", platform, 10000, 100000)
			require.True(t, got.limitExceeded)
			require.Empty(t, got.text, "neither partial text nor raw spoilers should escape")
		}
	}
}

// TestRichTextManyURLsAroundCode pins the linear overlap walk: interleaved
// code spans and bare URLs must not go quadratic, and each URL outside code
// still gets exactly one facet.
func TestRichTextManyURLsAroundCode(t *testing.T) {
	md := strings.Repeat("`https://code.example/x` https\\://bare.example/y\n\n", 500)
	content, facets, _ := todayRichText(md, "", 10000, 100000)
	for _, f := range facets {
		facetText(t, content, f) // asserts bounds
	}
	for _, link := range findFacets(t, facets, "link") {
		assert.Equal(t, "https://bare.example/y", facetText(t, content, link),
			"only the bare URL may linkify")
	}
}

// TestMaterializePostStoresSpoilerFacet proves the new feature survives the
// real wiring, including lexicon validation against the vendored catalog —
// a #spoiler carrying a `reason` has to be a shape Coves' validator accepts,
// not just one the converter is willing to emit.
func TestMaterializePostStoresSpoilerFacet(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	page := loadFixtureObject(t, "page_lemmy_world.json")
	page.Source = &ap.Source{
		Content:   "Mr Lovenstein\n\n::: spoiler Transcript\nCaveman 1: Same\n:::",
		MediaType: "text/markdown",
	}

	_, err := h.m.MaterializePost(context.Background(), page, groupID)
	require.NoError(t, err)

	record := h.recordFor(t, pageID)
	assert.Equal(t, "Mr Lovenstein\n\nCaveman 1: Same", record["content"])
	facets, ok := record["facets"].([]any)
	require.True(t, ok, "record must carry facets")

	// Read back through the repo the indices are CBOR int64, not the int the
	// facetIndex helper expects — so assert on the feature, whose byte range
	// the converter-level tests already pin.
	spoiler := requireOneFacet(t, facets, "spoiler")
	assert.Equal(t, "Transcript", facetFeatures(t, spoiler)[0]["reason"])

	page.Source.Content = "Edited introduction\n\n" + strings.Repeat(">", 65) + "deep"
	_, err = h.m.MaterializePost(context.Background(), page, groupID)
	require.True(t, IsSkip(err), "over-limit edit must be skipped: %v", err)
	require.ErrorIs(t, err, ErrMarkdownLimit)
	assert.Equal(t, record, h.recordFor(t, pageID), "preserve the whole previous record")
}

// TestRichTextNoImageBodiesHaveNoPlacements: a body with no inline image
// converts to today's text and returns no image placement.
func TestRichTextNoImageBodiesHaveNoPlacements(t *testing.T) {
	for _, tc := range []struct {
		name     string
		md       string
		wantText string
	}{
		{"plain", "just words", "just words"},
		{"bold and italic", "**b** and *i*", "b and i"},
		{"link", "see [text](https://x.example/p)", "see text"},
		{"spoiler", "::: spoiler T\nhidden\n:::", "hidden"},
		{"code block", "```\ncode\n```", "code"},
		{"table", "| a | b |\n|---|---|\n| c | d |", "a | b\n--- | ---\nc | d"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := convertRichText(tc.md, "", 10000, 100000)
			assert.Equal(t, tc.wantText, r.text)
			assert.Empty(t, r.placements)
		})
	}
}
