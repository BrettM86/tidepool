package materialize

import (
	"bytes"
	"html"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/extension"
	east "github.com/yuin/goldmark/extension/ast"
	"github.com/yuin/goldmark/parser"
	"github.com/yuin/goldmark/util"
)

// Markdown→richtext strategy: Coves' lexicons store canonical PLAINTEXT with
// advisory social.coves.richtext.facet annotations — not markdown (the
// "content supports rich text via facets" model every Coves client renders).
// So the bridge parses the Lemmy markdown (CommonMark + GFM strikethrough,
// tables, and linkify — Lemmy's own dialect) and emits stripped text plus
// facets:
//
//   - heading/blockquote/codeBlock/spoiler ranges span whole lines, excluding
//     the trailing newline; nested quotes become DISJOINT ranges with
//     increasing level (quote-in-quote containment is forbidden; cross-type
//     containment is fine), clamped at level 6
//   - Lemmy's non-CommonMark `::: spoiler Title` containers parse via
//     spoiler.go and become a spoiler facet whose reason is the title
//   - PyLova inline `>!secret!<` (Reddit) and `||secret||` (Telegram)
//     spoilers (spoiler.go) become a reason-less spoiler facet; a closed
//     `>!…!<` at line start is not a quote. `||secret||` is parsed only for
//     content whose origin platform is PyLova
//   - inline bold/italic/strikethrough/code/link map directly
//   - lists have no facet by design: markers are normalized into the text
//     ("• ", "1. ") and degrade as plain lines
//   - tables degrade to delimited plaintext lines under a codeBlock facet
//
// The text must stay readable with every facet ignored (the lexicon's
// open-union rule) — that is why markers are stripped rather than kept.
//
// The caps mirror Coves' validator (internal/core/richtext): its Jetstream
// ingest DROPS any facet that violates them, so the bridge self-enforces
// rather than silently losing annotations downstream.
const (
	facetTypePrefix      = "social.coves.richtext.facet#"
	maxFacets            = 200
	maxFeaturesPerFacet  = 20
	maxCodeLanguageBytes = 40
	maxQuoteLevel        = 6
	maxHeadingLevel      = 6

	// The lexicon's caps on a spoiler facet's optional `reason`.
	maxSpoilerReasonGraphemes = 32
	maxSpoilerReasonBytes     = 128

	// parseSlack is how much markdown beyond the byte cap still gets parsed:
	// markup renders shorter than its source (markers, link URLs), so a small
	// slack keeps legitimate near-cap bodies intact while bounding
	// attacker-controlled parse work at the storage cap rather than the 5 MiB
	// transport cap (goldmark's cost is superlinear on adversarial nesting).
	parseSlack = 4096
	// maxRenderDepth caps AST render recursion: content nested this deep is
	// adversarial by construction, so a body with deeper nodes is refused
	// rather than risk stack exhaustion on unauthenticated federation input.
	maxRenderDepth = 200
	// destinationTextSlack is how far the destinations rendered as link text
	// may exceed the source's length. Written inline they are part of the
	// source, so only references repeating one definition can pass this.
	destinationTextSlack = 64 << 10

	// maxEntityLen bounds the window scanned for an entity's closing ';'
	// (the longest HTML5 named reference is 33 bytes).
	maxEntityLen = 48
)

// pylovaPlatform is the nodeinfo platform label of PyLova (see
// nodeinfo.Discovery.Platform).
const pylovaPlatform = "pylova"

// richTextMarkdown parses every peer's markdown; pylovaRichTextMarkdown adds
// the `||text||` spoiler, which only PyLova renders. Elsewhere `||` is
// ordinary prose (shell and boolean operators, norms) and must stay literal.
var (
	richTextMarkdown       = newRichTextMarkdown()
	pylovaRichTextMarkdown = newRichTextMarkdown(util.Prioritized(telegramSpoilerParser, redditSpoilerParserPriority))
)

// newRichTextMarkdown registers goldmark's strikethrough, linkify and table
// parsers directly, at their extensions' priorities, so each can be metered
// (markdown_work.go). The table extension's AST transformer is left out: it
// compares every escaped pipe with every code span, and renderCodeSpan
// unescapes those pipes instead.
func newRichTextMarkdown(extraInlineParsers ...util.PrioritizedValue) goldmark.Markdown {
	inlineParsers := append(parser.DefaultInlineParsers(),
		util.Prioritized(redditSpoilerParser, redditSpoilerParserPriority),
		util.Prioritized(tildeRunParser{extension.NewStrikethroughParser()}, 500),
		util.Prioritized(extension.NewLinkifyParser(), 999))
	inlineParsers = append(inlineParsers, extraInlineParsers...)
	for i, p := range inlineParsers {
		inlineParsers[i].Value = meteredInlineParser{p.Value.(parser.InlineParser)}
	}
	return goldmark.New(
		goldmark.WithParser(parser.NewParser(
			parser.WithBlockParsers(richTextBlockParsers()...),
			parser.WithInlineParsers(inlineParsers...),
			parser.WithParagraphTransformers(
				util.Prioritized(meteredReferenceTransformer{parser.LinkReferenceParagraphTransformer}, 100),
				util.Prioritized(meteredTableTransformer{extension.NewTableParagraphTransformer()}, 200),
			),
			parser.WithASTTransformers(util.Prioritized(redditSpoilerTransformer{}, 100)),
		)),
	)
}

// bareURLRe finds an http(s) URL in already-rendered plaintext. The leading
// word boundary keeps "xhttps://…" from matching; the tail is trimmed by
// trimURLTail, which the character class deliberately leaves to do its job.
var bareURLRe = regexp.MustCompile(`(?i)\bhttps?://[^\s<>]+`)

// brTagRe matches every <br> variant (<br>, <br/>, <br clear=all>):
// federated HTML uses them all, and a missed one concatenates words.
var brTagRe = regexp.MustCompile(`(?i)^<br\b[^>]*>$`)

// anchorOpenRe/anchorCloseRe implement minimal raw-HTML <a href> support: a
// single-level, quoted-href anchor whose open and close tags arrive in the
// same inline run. The inner text arrives as sibling Text nodes and survives
// regardless; without this the URL an HTML-writing federated app put on its
// link would be silently destroyed. Anything fancier (nested anchors,
// unquoted hrefs) deliberately degrades to plain text.
var (
	anchorOpenRe  = regexp.MustCompile(`(?is)^<a\s[^>]*?href\s*=\s*(?:"([^"]*)"|'([^']*)')[^>]*>$`)
	anchorCloseRe = regexp.MustCompile(`(?i)^</a\s*>$`)
)

// facetSpan is one feature over a byte range of the plaintext under
// construction. Spans with identical ranges merge into one wire facet at
// finalization (***text*** yields bold+italic on the same range).
type facetSpan struct {
	start, end int
	feature    map[string]any
}

// richTextConverter walks the goldmark AST accumulating plaintext and facet
// spans. Separators between blocks are written LAZILY (requestSep/writeText)
// so that a block which renders to nothing never leaves a dangling blank
// line, and nextPos always names the byte where real content will start —
// which is what keeps block facet ranges anchored to line starts.
type richTextConverter struct {
	source []byte
	b      strings.Builder
	sep    string // pending separator, flushed before the next content write
	facets []facetSpan
	// placements are the inline images that may become #image facets, in
	// body order (renderImage).
	placements []imagePlacement

	// lineStart is the byte offset where the buffer's current line began —
	// what re-anchors a block facet that starts mid-line (after a list-item
	// marker) back to its line start.
	lineStart int
	// depth counts render recursion (enterDepth) and destinationText the
	// bytes of link destinations rendered as text (renderLink). limitExceeded
	// records that either passed its limit.
	depth           int
	destinationText int
	limitExceeded   bool

	// destinations caches decodeDestination: references share one.
	destinations map[string]string

	// htmlLinkStart/htmlLinkURI carry the pending raw-HTML <a> state between
	// its open and close tags (renderRawHTML).
	htmlLinkStart int
	htmlLinkURI   string

	facetsOff  bool // inside a table: cell text renders without facets
	singleLine bool // inside a heading: line breaks render as spaces
}

// --- feature constructors ---
//
// Each constructor owns its feature's lexicon constraints, so no call site
// can emit a value Coves' ingest sanitizer would reject.

func featureOf(name string) map[string]any {
	return map[string]any{"$type": facetTypePrefix + name}
}

func headingFeature(level int) map[string]any {
	f := featureOf("heading")
	f["level"] = min(max(level, 1), maxHeadingLevel)
	return f
}

// quoteFeature clamps source nesting deeper than the lexicon's 6 to level 6
// (deeper quotes flatten into adjacent level-6 blocks, which readers render
// as separate quotes).
func quoteFeature(level int) map[string]any {
	f := featureOf("blockquote")
	f["level"] = min(level, maxQuoteLevel)
	return f
}

// codeBlockFeature drops (not truncates) a language hint over the lexicon's
// 40-byte cap: a clipped hint is garbage, and Coves' sanitizer would drop
// the whole facet.
func codeBlockFeature(language string) map[string]any {
	f := featureOf("codeBlock")
	if language != "" && len(language) <= maxCodeLanguageBytes {
		f["language"] = language
	}
	return f
}

// spoilerFeature carries the container's title as the lexicon's optional
// `reason`. Unlike codeBlockFeature's language, an over-cap reason is
// TRUNCATED rather than dropped: a clipped label still names what is hidden,
// where a clipped language tag is meaningless.
func spoilerFeature(reason string) map[string]any {
	f := featureOf("spoiler")
	if r := truncateText(strings.TrimSpace(reason), maxSpoilerReasonGraphemes, maxSpoilerReasonBytes); r != "" {
		f["reason"] = r
	}
	return f
}

// linkFeature gates every bridge-authored clickable uri behind the http(s)
// scheme check — the lexicon's format:"uri" would happily carry javascript:
// into clients. ok=false means keep the text, emit no facet.
func linkFeature(uri string) (map[string]any, bool) {
	if !isSafeLinkScheme(uri) {
		return nil, false
	}
	f := featureOf("link")
	f["uri"] = uri
	return f, true
}

// imagePlacement is an inline markdown image the converter kept as a
// candidate for an #image facet. start/end are byte offsets into the
// converted text of the covered text (the alt text, or "image" when the alt is
// empty). url is the image destination after unescapeMarkdown, already
// through the http(s) gate. alt is the alt plaintext the converter wrote (""
// when the author gave none).
type imagePlacement struct {
	url        string
	alt        string
	start, end int
}

// cutMarkdown cuts md to at most limit bytes (fewer than it has), on a rune
// boundary. The paragraph it cuts is dropped when it has a spoiler opener: the
// part cut off may have the closing delimiter, or markup that decides how the
// lines before it pair, and the text would show.
func cutMarkdown(md, platform string, limit int) string {
	for limit > 0 && !utf8.RuneStart(md[limit]) {
		limit--
	}
	start := limit
	for start > 0 {
		lineStart := strings.LastIndexByte(md[:start-1], '\n') + 1
		if start < limit && strings.TrimSpace(md[lineStart:start]) == "" {
			break
		}
		start = lineStart
	}
	paragraph := md[start:limit]
	if strings.Contains(paragraph, ">!") || platform == pylovaPlatform && strings.Contains(paragraph, "||") {
		return md[:start]
	}
	return md[:limit]
}

// richTextConversion is the converter's result. text is the content after the
// caps and the spoiler-overflow cut; uncut is the text before that cut (equal
// to text when nothing was cut), so a caller that must refuse rather than cut
// compares the two. facets are the finalized wire facets with every placement
// still carrying its image link, so resolving with no gallery changes
// nothing. placements are in body order and only those whose link facet
// survived intact. dropped counts the facets lost to the spoiler cut and the
// facet cap. limitExceeded means the body passed a parser limit,
// maxRenderDepth or the destination text limit, or that the caps left nothing
// of its text; every other field is then empty.
type richTextConversion struct {
	limitExceeded bool
	text          string
	uncut         string
	facets        []any
	placements    []imagePlacement
	dropped       int
}

// convertRichText converts a markdown body into the content, facets and image
// placements a record is built from, applying the lexicon's grapheme/byte
// caps to the text and clamping facets against the truncated result — a byte
// range that slices outside the content would be dropped by Coves' ingest
// sanitizer. When conversion yields no visible text at all (a body that was
// only raw HTML), the markdown is stored tag-stripped (modulo the same caps)
// with no facets: degraded rendering beats dropped content, but live tags
// never land in a field clients treat as plaintext — so the text can be
// empty, and callers must treat "" as no content. platform is the origin
// host's nodeinfo platform label ("" when unknown); it selects the markdown
// dialect.
//
// An image stops being a placement (keeping only its link fallback, or
// nothing) when it lies inside a code or spoiler range, when truncation
// shortens or removes its text, or when the facet caps discard its link.
func convertRichText(md, platform string, maxGraphemes, maxBytes int) richTextConversion {
	// Bound attacker-controlled parse work at the storage cap: the plaintext
	// is truncated to maxBytes anyway, so parsing beyond the cap (plus slack)
	// is pure waste. truncateText re-caps precisely.
	overParseCap := maxBytes > 0 && len(md) > maxBytes+parseSlack
	if overParseCap {
		md = cutMarkdown(md, platform, maxBytes+parseSlack)
	}

	markdown := richTextMarkdown
	if platform == pylovaPlatform {
		markdown = pylovaRichTextMarkdown
	}
	source := []byte(md)
	// Never expose a rejected spoiler through the raw-text fallback.
	root, ok := parseMarkdown(markdown, source)
	if !ok {
		return richTextConversion{limitExceeded: true}
	}
	plain, spans, placements, ok := renderRichText(root, source)
	if !ok {
		return richTextConversion{limitExceeded: true}
	}
	if strings.TrimSpace(plain) == "" {
		stripped := truncateText(strings.TrimSpace(stripTags(md)), maxGraphemes, maxBytes)
		if stripped == "" && overParseCap {
			return richTextConversion{limitExceeded: true}
		}
		return richTextConversion{text: stripped, uncut: stripped}
	}
	placements = placementsOutsideHiddenRanges(placements, spans)
	truncated := truncateText(plain, maxGraphemes, maxBytes)
	if truncated != plain {
		// The byte-cap path cuts without trimming, so the prefix can end in
		// '\n' — and a block facet clamped there would include a trailing
		// newline the convention forbids. TrimRight is safe for the grapheme
		// path too: its "…" is not in the cut set.
		truncated = strings.TrimRight(truncated, " \n\t")
		// The truncated text is a byte prefix of the original (with an
		// ellipsis appended on the grapheme-cap path only — the byte-cap path
		// appends nothing); clamp every span to the surviving prefix. A block
		// facet clamped mid-line is legal — readers extend it to line
		// boundaries.
		kept := commonPrefixLen(plain, truncated)
		// The byte compare can overcount into the appended ellipsis (E2 80
		// A6) when the next original rune shares its lead bytes (U+2000–
		// U+2FFF: ’ — • ™ …), leaving kept mid-rune — and a facet clamped
		// there would carry a byteEnd splitting a UTF-8 sequence, which
		// Coves' ingest drops whole. Walk back to the rune boundary.
		for kept > 0 && kept < len(truncated) && !utf8.RuneStart(truncated[kept]) {
			kept--
		}
		spans = clampSpans(spans, kept)
		placements = placementsBefore(placements, kept)
	}
	// More distinct spoiler ranges than the facet cap: no selection can keep
	// them all, and a spoiler's text stored without its facet is shown to
	// every reader. Cut the text where the first spoiler that cannot fit
	// begins, so everything left is covered by a kept spoiler facet.
	uncut := truncated
	dropped := 0
	if cut, over := spoilerOverflowCut(spans); over {
		before := countFacetRanges(spans)
		truncated = strings.TrimRight(truncated[:cut], " \n\t")
		spans = clampSpans(spans, len(truncated))
		placements = placementsBefore(placements, len(truncated))
		dropped = before - countFacetRanges(spans)
	}
	if truncated == "" {
		// An edit must not replace a stored body with an empty one.
		return richTextConversion{limitExceeded: true}
	}
	facets, capped := finalizeFacets(spans)
	return richTextConversion{
		text:       truncated,
		uncut:      uncut,
		facets:     facets,
		placements: placementsWithLinkFacet(placements, facets),
		dropped:    dropped + capped,
	}
}

// placementsOutsideHiddenRanges drops the placements inside a #code or
// #codeBlock range, and those touching a spoiler range. Coves rejects an
// #image inside a #code range, and a code span as the whole alt
// (![`x`](url)) renders a #code facet over exactly the image's range, its
// link intact. An image inside a spoiler would show unhidden, and a
// spoiler inside an image's alt would move its text into the gallery image's
// alt with nothing left to hide. Such an image keeps its link.
func placementsOutsideHiddenRanges(placements []imagePlacement, spans []facetSpan) []imagePlacement {
	if len(placements) == 0 {
		return nil
	}
	var code, spoiler [][2]int
	for _, s := range spans {
		switch s.feature["$type"] {
		case facetTypePrefix + "code", facetTypePrefix + "codeBlock":
			code = append(code, [2]int{s.start, s.end})
		case facetTypePrefix + "spoiler":
			spoiler = append(spoiler, [2]int{s.start, s.end})
		}
	}
	if len(code) == 0 && len(spoiler) == 0 {
		return placements
	}
	code, spoiler = mergeRanges(code), mergeRanges(spoiler)
	kept := placements[:0]
	for _, p := range placements {
		// Code: the placement lies wholly inside one merged interval. These
		// ranges come from a tree walk, so they nest or are disjoint: a
		// placement inside a merged interval is inside one of its ranges.
		i := sort.Search(len(code), func(i int) bool { return code[i][1] > p.start })
		if i < len(code) && code[i][0] <= p.start && p.end <= code[i][1] {
			continue
		}
		// Spoiler: the first merged interval ending after the placement's
		// start intersects it if it starts before the placement's end;
		// merging keeps intersection with any one range.
		j := sort.Search(len(spoiler), func(j int) bool { return spoiler[j][1] > p.start })
		if j < len(spoiler) && spoiler[j][0] < p.end {
			continue
		}
		kept = append(kept, p)
	}
	return kept
}

// mergeRanges sorts the ranges by start and merges the overlapping ones into
// disjoint intervals.
func mergeRanges(ranges [][2]int) [][2]int {
	sort.Slice(ranges, func(i, j int) bool { return ranges[i][0] < ranges[j][0] })
	var merged [][2]int
	for _, r := range ranges {
		if n := len(merged); n > 0 && r[0] < merged[n-1][1] {
			merged[n-1][1] = max(merged[n-1][1], r[1])
		} else {
			merged = append(merged, r)
		}
	}
	return merged
}

// placementsBefore keeps the placements wholly inside the first kept bytes:
// one that truncation shortened falls back to its clamped link facet, and
// one it removed is gone with its link.
func placementsBefore(placements []imagePlacement, kept int) []imagePlacement {
	out := placements[:0]
	for _, p := range placements {
		if p.end <= kept {
			out = append(out, p)
		}
	}
	return out
}

// placementsWithLinkFacet keeps the placements whose link still stands in
// the finalized facets: a placement whose facet the 200-facet cap discarded,
// or whose link the 20-feature cap discarded, has nothing to resolve.
func placementsWithLinkFacet(placements []imagePlacement, facets []any) []imagePlacement {
	if len(placements) == 0 {
		return nil
	}
	links := make(map[[2]int]any, len(facets))
	for _, entry := range facets {
		facet := entry.(map[string]any)
		for _, feature := range facet["features"].([]any) {
			if f := feature.(map[string]any); f["$type"] == facetTypePrefix+"link" {
				links[wireFacetRange(facet)] = f["uri"]
			}
		}
	}
	var kept []imagePlacement
	for _, p := range placements {
		r := [2]int{p.start, p.end}
		if uri, ok := links[r]; ok && uri == p.url {
			kept = append(kept, p)
			// One placement per range: a second would place two images
			// over the same text.
			delete(links, r)
		}
	}
	return kept
}

// clampSpans drops the spans starting at or past kept and shortens the rest
// to end there.
func clampSpans(spans []facetSpan, kept int) []facetSpan {
	clamped := make([]facetSpan, 0, len(spans))
	for _, s := range spans {
		if s.start >= kept {
			continue
		}
		if s.end > kept {
			s.end = kept
		}
		clamped = append(clamped, s)
	}
	return clamped
}

// isSpoilerFeature reports whether a facet feature is a spoiler.
func isSpoilerFeature(feature map[string]any) bool {
	return feature["$type"] == facetTypePrefix+"spoiler"
}

// spoilerOverflowCut returns the start of the first distinct spoiler range,
// in facet order, that does not fit under maxFacets; over is false when every
// spoiler range fits.
func spoilerOverflowCut(spans []facetSpan) (cut int, over bool) {
	seen := map[[2]int]bool{}
	var ranges [][2]int
	for _, s := range spans {
		r := [2]int{s.start, s.end}
		if s.start < s.end && isSpoilerFeature(s.feature) && !seen[r] {
			seen[r] = true
			ranges = append(ranges, r)
		}
	}
	if len(ranges) <= maxFacets {
		return 0, false
	}
	sort.Slice(ranges, func(i, j int) bool {
		if ranges[i][0] != ranges[j][0] {
			return ranges[i][0] < ranges[j][0]
		}
		return ranges[i][1] > ranges[j][1]
	})
	return ranges[maxFacets][0], true
}

// countFacetRanges returns how many facets the valid spans would group into.
func countFacetRanges(spans []facetSpan) int {
	seen := map[[2]int]bool{}
	for _, s := range spans {
		if s.start < s.end {
			seen[[2]int{s.start, s.end}] = true
		}
	}
	return len(seen)
}

// renderRichText renders the parsed document to plaintext plus raw
// facet spans (unmerged, unsorted — finalizeFacets produces the wire form)
// and the inline images' placements in body order. ok is false when the
// body passed a render limit.
func renderRichText(root ast.Node, source []byte) (plain string, spans []facetSpan, placements []imagePlacement, ok bool) {
	c := &richTextConverter{source: source, destinations: map[string]string{}}
	c.renderBlocks(root, 0)
	if c.limitExceeded {
		return "", nil, nil, false
	}
	rendered := c.b.String()
	spans = splitContainingQuotes(rendered, c.facets)
	return rendered, append(spans, bareURLSpans(rendered, spans)...), c.placements, true
}

// bareURLSpans linkifies http(s) URLs that goldmark's linkify parser never
// saw. Linkify runs over the SOURCE bytes during inline parsing, but backslash
// escapes are only resolved at RENDER time (unescapeMarkdown) — so a federated
// app that escapes punctuation on the way out (PieFed writes
// `https\://example.com`) yields plaintext that reads as a URL and carries no
// facet at all. Scanning the finished plaintext catches those, and any other
// linkify miss, at the point where offsets are already final.
//
// Ranges already spoken for are skipped: an existing link (Linkify worked, or
// the author wrote `[url-ish text](other-url)` — whose text must keep pointing
// at the destination the author chose), and code/codeBlock, where literal text
// must never become clickable.
func bareURLSpans(rendered string, existing []facetSpan) []facetSpan {
	blocked := blockedLinkRanges(existing)
	var out []facetSpan
	// Regexp matches arrive in ascending order and blocked is disjoint and
	// sorted, so one forward cursor decides every overlap — a body that is
	// thousands of code spans around thousands of URLs stays linear.
	next := 0
	for _, m := range bareURLRe.FindAllStringIndex(rendered, -1) {
		start := m[0]
		for next < len(blocked) && blocked[next][1] <= start {
			next++
		}
		if next < len(blocked) && blocked[next][0] <= start {
			continue
		}
		end := start + len(trimURLTail(rendered[start:m[1]]))
		if start >= end {
			continue
		}
		if next < len(blocked) && blocked[next][0] < end {
			continue
		}
		if feature, ok := linkFeature(rendered[start:end]); ok {
			out = append(out, facetSpan{start: start, end: end, feature: feature})
		}
	}
	return out
}

// blockedLinkRanges collects the ranges bareURLSpans must not touch, merged
// into disjoint sorted intervals. Link and code ranges genuinely nest
// (`[`x`](url)`), so merging — not just sorting — is what makes a single
// forward cursor correct.
func blockedLinkRanges(spans []facetSpan) [][2]int {
	var ranges [][2]int
	for _, s := range spans {
		switch s.feature["$type"] {
		case facetTypePrefix + "link", facetTypePrefix + "code", facetTypePrefix + "codeBlock":
			ranges = append(ranges, [2]int{s.start, s.end})
		}
	}
	if len(ranges) == 0 {
		return nil
	}
	sort.Slice(ranges, func(i, j int) bool { return ranges[i][0] < ranges[j][0] })
	merged := ranges[:1]
	for _, r := range ranges[1:] {
		last := &merged[len(merged)-1]
		if r[0] <= last[1] {
			last[1] = max(last[1], r[1])
		} else {
			merged = append(merged, r)
		}
	}
	return merged
}

// trimURLTail applies GFM's extended-autolink tail rules to a candidate match:
// trailing punctuation belongs to the sentence, not the link, and a closing
// bracket counts only when the URL itself opened one (Wikipedia-style paths).
func trimURLTail(u string) string {
	extraParens := strings.Count(u, ")") - strings.Count(u, "(")
	extraBrackets := strings.Count(u, "]") - strings.Count(u, "[")
	for u != "" {
		switch u[len(u)-1] {
		case '?', '!', '.', ',', ':', ';', '*', '_', '~', '\'', '"':
		case ')':
			if extraParens <= 0 {
				return u
			}
			extraParens--
		case ']':
			if extraBrackets <= 0 {
				return u
			}
			extraBrackets--
		default:
			return u
		}
		u = u[:len(u)-1]
	}
	return u
}

// requestSep asks for a separator before the next written content. Competing
// requests keep the longer separator ("\n\n" over "\n"); nothing is ever
// written at the very start of the buffer.
func (c *richTextConverter) requestSep(s string) {
	if c.b.Len() == 0 {
		return
	}
	if len(s) > len(c.sep) {
		c.sep = s
	}
}

// writeText appends content, flushing any pending separator first, and
// tracks the current line start so block facets can re-anchor to it.
func (c *richTextConverter) writeText(s string) {
	if s == "" {
		return
	}
	if c.sep != "" {
		c.b.WriteString(c.sep)
		c.sep = ""
		// Separators are all-newline strings, so a flush opens a new line.
		c.lineStart = c.b.Len()
	}
	if i := strings.LastIndexByte(s, '\n'); i >= 0 {
		c.lineStart = c.b.Len() + i + 1
	}
	c.b.WriteString(s)
}

// nextPos returns the byte offset where the next written content will start,
// accounting for the pending separator without forcing it out. Facet starts
// are always taken from here; if the annotated node then renders nothing,
// the range's end (b.Len()) stays at or before the recorded start and
// addFacet's start >= end guard suppresses the span.
func (c *richTextConverter) nextPos() int {
	return c.b.Len() + len(c.sep)
}

// blockFacetStart returns the line-aligned start for a block facet. With a
// separator pending the next content opens a fresh line; mid-line (a list
// item's "• " marker already written) the facet anchors at the tracked line
// start so it swallows the marker — whole-line-correct, and readers render
// "• heading" as a heading line, which is the intended degradation.
func (c *richTextConverter) blockFacetStart() int {
	if c.sep != "" || c.b.Len() == 0 {
		return c.nextPos()
	}
	return c.lineStart
}

func (c *richTextConverter) addFacet(start, end int, feature map[string]any) {
	if start >= end || c.facetsOff {
		return
	}
	c.facets = append(c.facets, facetSpan{start: start, end: end, feature: feature})
}

// enterDepth guards render recursion (blocks, quotes, lists, inlines):
// markdown nested beyond maxRenderDepth is adversarial by construction, so
// the whole body is refused (limitExceeded) — the goldmark AST itself is
// already built, but the converter's recursion must not chase it into the
// stack limit.
func (c *richTextConverter) enterDepth() bool {
	if c.depth >= maxRenderDepth {
		c.limitExceeded = true
	}
	if c.limitExceeded {
		return false
	}
	c.depth++
	return true
}

func (c *richTextConverter) leaveDepth() { c.depth-- }

func (c *richTextConverter) renderBlocks(parent ast.Node, quoteLevel int) {
	for n := parent.FirstChild(); n != nil; n = n.NextSibling() {
		c.requestSep("\n\n")
		c.renderBlock(n, quoteLevel)
	}
}

func (c *richTextConverter) renderBlock(n ast.Node, quoteLevel int) {
	if !c.enterDepth() {
		return
	}
	defer c.leaveDepth()
	switch t := n.(type) {
	case *ast.Paragraph, *ast.TextBlock:
		c.renderInlines(n)
	case *ast.Heading:
		c.renderHeading(t)
	case *ast.Blockquote:
		c.renderQuote(t, quoteLevel+1)
	case *ast.FencedCodeBlock:
		c.renderCodeBlock(n, string(t.Language(c.source)))
	case *ast.CodeBlock:
		c.renderCodeBlock(n, "")
	case *ast.List:
		c.renderList(t, quoteLevel, 0)
	case *ast.ThematicBreak:
		c.writeText("———")
	case *ast.HTMLBlock:
		c.renderHTMLBlock(t)
	case *spoilerNode:
		c.renderSpoiler(t, quoteLevel)
	default:
		if n.Kind() == east.KindTable {
			c.renderTable(n)
			return
		}
		// Unknown block container: degrade to its children's text.
		c.renderBlocks(n, quoteLevel)
	}
}

// renderHeading emits the heading text as a single line (the lexicon says a
// heading facet spans one whole line, so setext headings' soft breaks become
// spaces) annotated with a heading facet carrying the level.
func (c *richTextConverter) renderHeading(h *ast.Heading) {
	start := c.blockFacetStart()
	prev := c.singleLine
	c.singleLine = true
	c.renderInlines(h)
	c.singleLine = prev
	c.addFacet(start, c.b.Len(), headingFeature(h.Level))
}

// renderQuote renders a blockquote's children, covering each run of
// consecutive non-quote blocks with a single blockquote facet at this level.
// A nested quote interrupts the run and recurses with level+1, producing the
// lexicon's shape: DISJOINT ranges with increasing level, never containment.
// (A quote nested through a non-quote container — a list — is invisible
// here; splitContainingQuotes repairs those after the walk.)
func (c *richTextConverter) renderQuote(q ast.Node, level int) {
	if !c.enterDepth() {
		return
	}
	defer c.leaveDepth()
	runStart := -1
	flush := func() {
		if runStart >= 0 {
			c.addFacet(runStart, c.b.Len(), quoteFeature(level))
			runStart = -1
		}
	}
	for n := q.FirstChild(); n != nil; n = n.NextSibling() {
		c.requestSep("\n\n")
		if n.Kind() == ast.KindBlockquote {
			flush()
			c.renderQuote(n, level+1)
			continue
		}
		blockStart := c.blockFacetStart()
		before := c.nextPos()
		c.renderBlock(n, level)
		if runStart < 0 && c.b.Len() > before {
			runStart = blockStart
		}
	}
	flush()
}

// renderCodeBlock emits the literal code (fence markers stripped, interior
// whitespace preserved, trailing newlines trimmed — ranges exclude the
// trailing newline) under a codeBlock facet. CRLF line endings are
// normalized so '\r' never lands in records.
func (c *richTextConverter) renderCodeBlock(n ast.Node, language string) {
	var buf bytes.Buffer
	lines := n.Lines()
	for i := 0; i < lines.Len(); i++ {
		line := lines.At(i)
		buf.Write(line.Value(c.source))
	}
	code := strings.ReplaceAll(buf.String(), "\r\n", "\n")
	code = strings.TrimRight(code, "\r\n")
	if code == "" {
		return
	}
	start := c.blockFacetStart()
	c.writeText(code)
	c.addFacet(start, c.b.Len(), codeBlockFeature(language))
}

// renderSpoiler emits the container's contents (fence lines already consumed
// by the parser) under a spoiler facet carrying the title as `reason`. The
// title itself stays out of the plaintext: duplicating it there would read as
// a stray line for any client that ignores the facet, and `reason` is where
// the lexicon puts it.
func (c *richTextConverter) renderSpoiler(s *spoilerNode, quoteLevel int) {
	start := c.blockFacetStart()
	c.renderBlocks(s, quoteLevel)
	c.addFacet(start, c.b.Len(), spoilerFeature(s.Reason))
}

// renderList normalizes list markers into the canonical text — "• " bullets
// and "N. " ordinals, two spaces of indent per nesting level, one item per
// line. No facet by design: the lexicon deliberately has no list feature
// because the marked-up plaintext already reads correctly.
func (c *richTextConverter) renderList(l *ast.List, quoteLevel, indent int) {
	if !c.enterDepth() {
		return
	}
	defer c.leaveDepth()
	ordinal := l.Start
	if ordinal == 0 {
		ordinal = 1
	}
	for item := l.FirstChild(); item != nil; item = item.NextSibling() {
		c.requestSep("\n")
		marker := strings.Repeat("  ", indent)
		if l.IsOrdered() {
			marker += strconv.Itoa(ordinal) + ". "
			ordinal++
		} else {
			marker += "• "
		}
		c.writeText(marker)
		first := true
		for b := item.FirstChild(); b != nil; b = b.NextSibling() {
			if !first {
				c.requestSep("\n")
			}
			first = false
			if nested, ok := b.(*ast.List); ok {
				c.renderList(nested, quoteLevel, indent+1)
			} else {
				c.renderBlock(b, quoteLevel)
			}
		}
	}
}

// renderTable degrades a GFM table to " | "-delimited plaintext lines (with
// a dashed rule under the header) covered by a single codeBlock facet, the
// deliberate monospace fallback until the lexicon grows a table feature.
// Inline facets are suppressed inside: annotations under the monospace block
// would fight the fallback rendering.
func (c *richTextConverter) renderTable(tbl ast.Node) {
	start := c.blockFacetStart()
	prev := c.facetsOff
	c.facetsOff = true
	for row := tbl.FirstChild(); row != nil; row = row.NextSibling() {
		c.requestSep("\n")
		columns := 0
		first := true
		for cell := row.FirstChild(); cell != nil; cell = cell.NextSibling() {
			if !first {
				c.writeText(" | ")
			}
			first = false
			columns++
			c.renderInlines(cell)
		}
		if row.Kind() == east.KindTableHeader && columns > 0 {
			c.requestSep("\n")
			rule := make([]string, columns)
			for i := range rule {
				rule[i] = "---"
			}
			c.writeText(strings.Join(rule, " | "))
		}
	}
	c.facetsOff = prev
	c.addFacet(start, c.b.Len(), codeBlockFeature(""))
}

// renderHTMLBlock degrades a raw HTML block to its visible text (tags
// stripped, whitespace collapsed). Active elements are neutralized in
// layers: stripActiveHTML covers the source-markdown path, the HTML→
// markdown library drops script/style during conversion, and stripTags here
// neutralizes whatever else survives.
func (c *richTextConverter) renderHTMLBlock(n *ast.HTMLBlock) {
	var buf bytes.Buffer
	lines := n.Lines()
	for i := 0; i < lines.Len(); i++ {
		line := lines.At(i)
		buf.Write(line.Value(c.source))
	}
	if n.HasClosure() {
		buf.Write(n.ClosureLine.Value(c.source))
	}
	c.writeText(stripTags(buf.String()))
}

func (c *richTextConverter) renderInlines(parent ast.Node) {
	for n := parent.FirstChild(); n != nil; n = n.NextSibling() {
		c.renderInline(n)
	}
}

func (c *richTextConverter) renderInline(n ast.Node) {
	if !c.enterDepth() {
		return
	}
	defer c.leaveDepth()
	switch t := n.(type) {
	case *ast.Text:
		if seg := string(t.Segment.Value(c.source)); t.IsRaw() {
			c.writeText(seg)
		} else {
			c.writeText(unescapeMarkdown(seg))
		}
		if t.SoftLineBreak() || t.HardLineBreak() {
			c.writeText(c.lineBreak())
		}
	case *ast.String:
		// IsCode/IsRaw strings keep their bytes verbatim, mirroring
		// goldmark's own renderer split.
		if t.IsCode() || t.IsRaw() {
			c.writeText(string(t.Value))
		} else {
			c.writeText(unescapeMarkdown(string(t.Value)))
		}
	case *ast.Emphasis:
		name := "italic"
		if t.Level >= 2 {
			name = "bold"
		}
		c.inlineSpan(n, featureOf(name))
	case *east.Strikethrough:
		c.inlineSpan(n, featureOf("strikethrough"))
	case *ast.CodeSpan:
		c.renderCodeSpan(t)
	case *ast.Link:
		c.renderLink(t)
	case *ast.AutoLink:
		c.renderAutoLink(t)
	case *ast.Image:
		c.renderImage(t)
	case *ast.RawHTML:
		c.renderRawHTML(t)
	case *redditSpoilerNode:
		c.inlineSpan(n, spoilerFeature(""))
	case *redditSpoilerMarker:
		// Unpaired: the delimiter stays literal text.
		c.writeText(string(t.Segment.Value(c.source)))
	default:
		// Unknown inline: degrade to its children's text.
		c.renderInlines(n)
	}
}

// lineBreak is what a soft/hard markdown line break renders as: a newline,
// except inside headings where the facet must stay on a single line.
func (c *richTextConverter) lineBreak() string {
	if c.singleLine {
		return " "
	}
	return "\n"
}

// inlineSpan renders n's children and annotates the produced range.
func (c *richTextConverter) inlineSpan(n ast.Node, feature map[string]any) {
	start := c.nextPos()
	c.renderInlines(n)
	c.addFacet(start, c.b.Len(), feature)
}

// renderCodeSpan emits the literal code (backticks stripped) under an inline
// code facet. CommonMark renders line endings inside code spans as spaces.
func (c *richTextConverter) renderCodeSpan(cs *ast.CodeSpan) {
	var buf bytes.Buffer
	for child := cs.FirstChild(); child != nil; child = child.NextSibling() {
		if txt, ok := child.(*ast.Text); ok {
			buf.Write(txt.Segment.Value(c.source))
		}
	}
	code := strings.ReplaceAll(buf.String(), "\n", " ")
	if c.facetsOff {
		// Inside a table cell a pipe is always escaped.
		code = strings.ReplaceAll(code, `\|`, "|")
	}
	start := c.nextPos()
	c.writeText(code)
	c.addFacet(start, c.b.Len(), featureOf("code"))
}

// decodeDestination resolves a link or image destination's backslash escapes
// and entities, once per distinct destination.
func (c *richTextConverter) decodeDestination(destination []byte) string {
	uri, ok := c.destinations[string(destination)]
	if !ok {
		uri = unescapeMarkdown(string(destination))
		c.destinations[string(destination)] = uri
	}
	return uri
}

// renderLink emits the link text (or the URL itself for []() links with no
// text) with a link facet. Non-http(s) destinations keep their text but get
// no facet (linkFeature's fail-closed scheme rule). A link whose text is
// exactly one image placement gets no facet either: the image keeps its own
// link, and a placed image carries no link at all.
func (c *richTextConverter) renderLink(l *ast.Link) {
	// Destinations carry source-level backslash escapes and entities just
	// like text segments; resolve them before the scheme check and storage
	// so the stored uri is the one the author meant.
	uri := c.decodeDestination(l.Destination)
	start := c.nextPos()
	c.renderInlines(l)
	if c.nextPos() == start {
		c.destinationText += len(uri)
		if c.destinationText > len(c.source)+destinationTextSlack {
			c.limitExceeded = true
			return
		}
		c.writeText(uri)
	}
	if n := len(c.placements); n > 0 && c.placements[n-1].start == start && c.placements[n-1].end == c.b.Len() {
		return
	}
	if feature, ok := linkFeature(uri); ok {
		c.addFacet(start, c.b.Len(), feature)
	}
}

// renderAutoLink writes the autolinked text. Email autolinks deliberately
// get no facet: the scheme gate is http/https only, so an address (mailto:
// or bare) stays plain text.
func (c *richTextConverter) renderAutoLink(al *ast.AutoLink) {
	start := c.nextPos()
	c.writeText(string(al.Label(c.source)))
	if feature, ok := linkFeature(string(al.URL(c.source))); ok {
		c.addFacet(start, c.b.Len(), feature)
	}
}

// renderImage degrades an inline image to its alt text ("image" when the
// author gave none) linked to the image URL, and records it as a placement
// that resolveImagePlacements can turn into an #image facet. An image outside
// facets (in a table) or failing the http(s) gate is no placement, and an
// image inside another image's alt text is not one either: the outer image
// replaces it.
func (c *richTextConverter) renderImage(img *ast.Image) {
	uri := c.decodeDestination(img.Destination)
	start := c.nextPos()
	c.renderInlines(img)
	alt := ""
	if c.nextPos() == start {
		c.writeText("image")
	} else {
		alt = c.b.String()[start:]
	}
	feature, ok := linkFeature(uri)
	if !ok || c.facetsOff {
		return
	}
	c.addFacet(start, c.b.Len(), feature)
	for n := len(c.placements); n > 0 && c.placements[n-1].start >= start; n-- {
		c.placements = c.placements[:n-1]
	}
	c.placements = append(c.placements, imagePlacement{url: uri, alt: alt, start: start, end: c.b.Len()})
}

// renderRawHTML drops inline tags (their inner text arrives as sibling Text
// nodes), keeping <br>'s line-break effect and minimal <a href> support: an
// opening anchor records where its text will start, the matching close emits
// a link facet over the written span. Single-level only — a new <a> resets
// any unclosed predecessor, and an anchor never closed emits no facet.
func (c *richTextConverter) renderRawHTML(n *ast.RawHTML) {
	var buf bytes.Buffer
	for i := 0; i < n.Segments.Len(); i++ {
		seg := n.Segments.At(i)
		buf.Write(seg.Value(c.source))
	}
	tag := strings.TrimSpace(buf.String())
	switch {
	case brTagRe.MatchString(tag):
		c.writeText(c.lineBreak())
	case anchorCloseRe.MatchString(tag):
		if c.htmlLinkURI != "" {
			if feature, ok := linkFeature(c.htmlLinkURI); ok {
				c.addFacet(c.htmlLinkStart, c.b.Len(), feature)
			}
			c.htmlLinkURI = ""
		}
	default:
		if m := anchorOpenRe.FindStringSubmatch(tag); m != nil {
			uri := m[1]
			if uri == "" {
				uri = m[2]
			}
			c.htmlLinkStart = c.nextPos()
			// Attribute values are HTML: entity-unescape before the scheme
			// gate so an &amp;-joined query string stores the real uri.
			c.htmlLinkURI = html.UnescapeString(uri)
		}
	}
}

// splitContainingQuotes enforces the lexicon's DISJOINT-quotes shape for
// nestings the tree walk cannot see: a quote reached through a non-quote
// container (a list inside a quote) leaves the outer run's range containing
// the inner quote's — forbidden containment. Every containing blockquote
// span is split into the pieces around its contained spans; pieces keep the
// outer's feature (and level) and re-align to whole lines, because a cut at
// a contained span's edge would otherwise sit on the separator newlines.
func splitContainingQuotes(rendered string, spans []facetSpan) []facetSpan {
	isQuote := func(s facetSpan) bool {
		return s.feature["$type"] == facetTypePrefix+"blockquote"
	}
	var quotes []int // indexes into spans, containing ranges first
	for i, s := range spans {
		if isQuote(s) {
			quotes = append(quotes, i)
		}
	}
	sort.Slice(quotes, func(a, b int) bool {
		x, y := spans[quotes[a]], spans[quotes[b]]
		if x.start != y.start {
			return x.start < y.start
		}
		return x.end > y.end
	})
	// holes[i] merges the ranges of every other quote strictly inside spans[i]
	// (identical ranges are not containment — they merge at finalize).
	holes := make([][][2]int, len(spans))
	for at, i := range quotes {
		s := spans[i]
		var merged [][2]int
		for _, j := range quotes[at+1:] {
			inner := spans[j]
			if inner.start > s.end {
				break
			}
			if inner.end > s.end || (inner.start == s.start && inner.end == s.end) {
				continue
			}
			if n := len(merged); n > 0 && inner.start <= merged[n-1][1] {
				merged[n-1][1] = max(merged[n-1][1], inner.end)
			} else {
				merged = append(merged, [2]int{inner.start, inner.end})
			}
		}
		holes[i] = merged
	}
	out := make([]facetSpan, 0, len(spans))
	for i, s := range spans {
		merged := holes[i]
		if len(merged) == 0 {
			out = append(out, s)
			continue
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

// finalizeFacets produces the wire-form facet list: invalid spans dropped,
// sorted by start (containing ranges before contained on ties), identical
// ranges merged into one facet with stacked features, and both lexicon caps
// applied. Over the facet cap, facets carrying a spoiler are kept first —
// dropping one would show its hidden text — and the remaining slots go to the
// earliest other facets; the output stays in start order. Returns the facets
// (nil when nothing survives — callers omit the record field entirely,
// nil-means-absent) and how many facets the facet cap dropped.
func finalizeFacets(spans []facetSpan) ([]any, int) {
	valid := make([]facetSpan, 0, len(spans))
	for _, s := range spans {
		if s.start < s.end {
			valid = append(valid, s)
		}
	}
	if len(valid) == 0 {
		return nil, 0
	}
	sort.SliceStable(valid, func(i, j int) bool {
		if valid[i].start != valid[j].start {
			return valid[i].start < valid[j].start
		}
		return valid[i].end > valid[j].end
	})

	out, spoiler := groupFacets(valid)
	return capFacets(out, spoiler)
}

// groupFacets merges sorted valid spans with identical ranges into wire
// facets with stacked features (at most maxFeaturesPerFacet), reporting for
// each facet whether it carries a spoiler.
func groupFacets(valid []facetSpan) (out []any, spoiler []bool) {
	for i := 0; i < len(valid); {
		j := i
		var features []any
		hasSpoiler := false
		for ; j < len(valid) && valid[j].start == valid[i].start && valid[j].end == valid[i].end; j++ {
			if len(features) >= maxFeaturesPerFacet {
				continue
			}
			// A repeated $type on one range adds nothing (****x**** parses
			// as nested bolds sharing a range) — keep the first of each.
			duplicate := false
			for _, existing := range features {
				if existing.(map[string]any)["$type"] == valid[j].feature["$type"] {
					duplicate = true
					break
				}
			}
			if !duplicate {
				features = append(features, valid[j].feature)
				hasSpoiler = hasSpoiler || isSpoilerFeature(valid[j].feature)
			}
		}
		out = append(out, wireFacet(valid[i].start, valid[i].end, features))
		spoiler = append(spoiler, hasSpoiler)
		i = j
	}
	return out, spoiler
}

// capFacets applies the facet cap to facets in start order: spoiler facets
// are kept first, then the earliest others, and the output keeps start order.
// Returns the kept facets and how many the cap dropped.
func capFacets(out []any, spoiler []bool) ([]any, int) {
	if len(out) <= maxFacets {
		return out, 0
	}
	keep := make([]bool, len(out))
	slots := maxFacets
	for _, wantSpoiler := range []bool{true, false} {
		for k := range out {
			if slots > 0 && spoiler[k] == wantSpoiler {
				keep[k] = true
				slots--
			}
		}
	}
	kept := make([]any, 0, maxFacets)
	for k, facet := range out {
		if keep[k] {
			kept = append(kept, facet)
		}
	}
	return kept, len(out) - len(kept)
}

// resolveImagePlacements turns the placements that received a gallery image
// into #image facets. galleryIndex maps a position in placements to its
// image's index in the record's gallery; a placement missing from it keeps
// today's link facet. A placed image's facet carries
// {"$type":"social.coves.richtext.facet#image","index":i} as its only
// feature, replacing the image's link. Bold, italic and strikethrough are
// removed from every byte of a placed image (a covering span is split around
// it); any other feature on exactly the image's range (a heading or quote)
// is kept on its own facet over that range. The output is sorted as
// finalizeFacets sorts, the #image facet first among equal ranges, and capped
// at maxFacets: spoiler and #image facets are kept first, then the earliest
// others, so a split drops the latest other facet. The split only adds bold,
// italic, strikethrough, heading or quote facets, each #image replaces a link
// facet already within the conversion's cap, and no spoiler sits on a placed
// image, so spoilers and #image facets always fit and a placed image is never
// dropped. Returns the facets and how many the cap dropped. With no gallery
// the facets are returned unchanged.
func resolveImagePlacements(facets []any, placements []imagePlacement, galleryIndex map[int]int) ([]any, int) {
	if len(galleryIndex) == 0 {
		return facets, 0
	}
	type entry struct {
		facet          any
		start, end     int
		spoiler, image bool
	}
	placed := make(map[[2]int]string)
	var holes [][2]int // placed ranges in body order, disjoint
	var entries []entry
	for i, p := range placements {
		index, ok := galleryIndex[i]
		if !ok {
			continue
		}
		feature := featureOf("image")
		feature["index"] = index
		placed[[2]int{p.start, p.end}] = p.url
		holes = append(holes, [2]int{p.start, p.end})
		entries = append(entries, entry{facet: wireFacet(p.start, p.end, []any{feature}), start: p.start, end: p.end, image: true})
	}
	if len(entries) == 0 {
		return facets, 0
	}

	var spans []facetSpan
	for _, raw := range facets {
		facet := raw.(map[string]any)
		r := wireFacetRange(facet)
		imageURL, isPlaced := placed[r]
		for _, f := range facet["features"].([]any) {
			feature := f.(map[string]any)
			switch {
			case isPlaced && feature["$type"] == facetTypePrefix+"link" && feature["uri"] == imageURL:
				// The image's own link: its #image facet replaces it.
			case isFormattingFeature(feature):
				for _, piece := range rangeOutside(r, holes) {
					spans = append(spans, facetSpan{start: piece[0], end: piece[1], feature: feature})
				}
			default:
				spans = append(spans, facetSpan{start: r[0], end: r[1], feature: feature})
			}
		}
	}
	sort.SliceStable(spans, func(i, j int) bool {
		if spans[i].start != spans[j].start {
			return spans[i].start < spans[j].start
		}
		return spans[i].end > spans[j].end
	})
	grouped, spoiler := groupFacets(spans)
	for k, facet := range grouped {
		r := wireFacetRange(facet.(map[string]any))
		entries = append(entries, entry{facet: facet, start: r[0], end: r[1], spoiler: spoiler[k]})
	}
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].start != entries[j].start {
			return entries[i].start < entries[j].start
		}
		if entries[i].end != entries[j].end {
			return entries[i].end > entries[j].end
		}
		return entries[i].image && !entries[j].image
	})
	out := make([]any, len(entries))
	keepFirst := make([]bool, len(entries))
	for k, e := range entries {
		out[k], keepFirst[k] = e.facet, e.spoiler || e.image
	}
	return capFacets(out, keepFirst)
}

// isFormattingFeature reports whether a feature is bold, italic or
// strikethrough — the formatting a placed image never carries.
func isFormattingFeature(feature map[string]any) bool {
	switch feature["$type"] {
	case facetTypePrefix + "bold", facetTypePrefix + "italic", facetTypePrefix + "strikethrough":
		return true
	}
	return false
}

// rangeOutside returns the pieces of r that no hole covers; holes are
// disjoint and in ascending order.
func rangeOutside(r [2]int, holes [][2]int) [][2]int {
	var pieces [][2]int
	start := r[0]
	for _, h := range holes {
		if h[1] <= start || h[0] >= r[1] {
			continue
		}
		if h[0] > start {
			pieces = append(pieces, [2]int{start, h[0]})
		}
		start = h[1]
	}
	if start < r[1] {
		pieces = append(pieces, [2]int{start, r[1]})
	}
	return pieces
}

// wireFacet builds a wire-form facet over [start, end).
func wireFacet(start, end int, features []any) map[string]any {
	return map[string]any{
		"index": map[string]any{
			"byteStart": start,
			"byteEnd":   end,
		},
		"features": features,
	}
}

// wireFacetRange returns a wire facet's [byteStart, byteEnd).
func wireFacetRange(facet map[string]any) [2]int {
	index := facet["index"].(map[string]any)
	return [2]int{index["byteStart"].(int), index["byteEnd"].(int)}
}

// commonPrefixLen returns the length in bytes of the longest common prefix
// of a and b — how much of the original text survived truncation.
func commonPrefixLen(a, b string) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// unescapeMarkdown resolves what goldmark defers to RENDER time: ast.Text
// segments still carry backslash escapes (`\*`) and HTML entity/numeric
// references (`&amp;`) verbatim — goldmark's own HTML renderer resolves
// both in its writer. The bridge renders to plaintext, and the HTML→markdown
// path routinely escapes prose ("2 * 3" → "2 \* 3"), so skipping this would
// store literal backslashes and entities. Backslash handling mirrors
// CommonMark (only ASCII punctuation is escapable); entities resolve one at
// a time through stdlib html.UnescapeString, in the same left-to-right pass
// so an escaped ampersand never re-triggers entity parsing. Code spans and
// code blocks never come here — raw is correct there.
func unescapeMarkdown(s string) string {
	if !strings.ContainsAny(s, `\&`) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\\' && i+1 < len(s) && util.IsPunct(s[i+1]) {
			i++
			b.WriteByte(s[i])
			continue
		}
		if ch == '&' {
			if semi := strings.IndexByte(s[i:min(i+maxEntityLen, len(s))], ';'); semi > 0 {
				candidate := s[i : i+semi+1]
				if resolved := html.UnescapeString(candidate); resolved != candidate {
					b.WriteString(resolved)
					i += semi
					continue
				}
			}
		}
		b.WriteByte(ch)
	}
	return b.String()
}
