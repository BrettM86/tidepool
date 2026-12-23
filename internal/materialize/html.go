package materialize

import (
	"fmt"
	"strings"

	htmltomarkdown "github.com/JohannesKaufmann/html-to-markdown/v2"
	"github.com/rivo/uniseg"

	"tidepool/internal/ap"
)

// HTML→markdown strategy: Lemmy sends both rendered HTML (`content`) and the
// author's original markdown (`source.content`, mediaType text/markdown) on
// nearly every object. The original markdown is always preferred — it is
// exactly what the author wrote and needs no conversion. Only when `source`
// is absent (some PieFed/Mbin objects, older Lemmy) do we convert the HTML,
// using the established JohannesKaufmann/html-to-markdown library (v2)
// rather than a hand-rolled converter: it handles entity decoding, nested
// lists, blockquotes, and — security-relevant here — drops <script>/<style>
// elements entirely during conversion. html_limits.go bounds the HTML it is
// given; a body over those limits is refused. For post and comment bodies the
// markdown is an intermediate form: those builders pass it through
// convertRichText (richtext.go), which strips the markers and emits canonical
// plaintext + social.coves.richtext.facet annotations — the model Coves
// clients actually render. Profile bios and community descriptions
// (actors.go) currently store the markdown directly, with no facet pass.

// markdownFromObject returns the object's body as markdown: the AP source
// markdown when present, else the HTML content converted. Empty when the
// object has neither (e.g. title-only link posts). Its error is always
// ErrMarkdownLimit: the HTML is over the limits.
func markdownFromObject(obj *ap.Object, platform string) (string, error) {
	if obj.Source != nil && strings.TrimSpace(obj.Source.Content) != "" {
		mt := obj.Source.MediaType
		if mt == "" || strings.HasPrefix(mt, "text/markdown") || strings.HasPrefix(mt, "text/plain") {
			return stripActiveHTML(strings.TrimSpace(obj.Source.Content)), nil
		}
	}
	return htmlToMarkdown(obj.Content, platform)
}

// stripActiveHTML removes raw-HTML element blocks that carry executable or
// active content (CommonMark permits raw HTML inside markdown). The HTML→
// markdown conversion path drops these during conversion; the preferred
// source-markdown path is stored closer to verbatim, so it needs the same
// scrub to give equivalent safety at this trust boundary.
func stripActiveHTML(s string) string {
	for _, tag := range []string{"script", "style", "iframe", "object", "embed"} {
		s = stripElementBlocks(s, tag)
	}
	return strings.TrimSpace(s)
}

// stripElementBlocks deletes every `<tag ...>...</tag>` span (and an
// unterminated trailing `<tag ...`), case-insensitively, requiring a tag-name
// boundary so `<scripting>` is not mistaken for `<script>`.
func stripElementBlocks(s, tag string) string {
	open := "<" + tag
	closeTag := "</" + tag + ">"
	var out strings.Builder
	keepFrom := 0
	// Search only the unvisited suffix. Compare fixed-size tag names in
	// place: lowercasing the whole input can change UTF-8 byte offsets.
	for pos := 0; pos < len(s); {
		i := indexTagFold(s, open, pos)
		if i < 0 {
			break
		}
		after := i + len(open)
		// Require a tag-name boundary; otherwise it's a false match
		// (`<scripting>`) — resume the search past it.
		if after < len(s) {
			if c := s[after]; c != ' ' && c != '>' && c != '/' && c != '\t' && c != '\n' {
				pos = after
				continue
			}
		}
		j := indexTagFold(s, closeTag, after)
		if j < 0 {
			s = s[:i] // unterminated block: drop to end
			break
		}
		next := j + len(closeTag)
		if keepFrom == 0 {
			out.Grow(len(s) - (next - i))
		}
		out.WriteString(s[keepFrom:i])
		keepFrom = next
		pos = keepFrom
	}
	if keepFrom == 0 {
		return s
	}
	out.WriteString(s[keepFrom:])
	return out.String()
}

// indexTagFold searches for a literal starting with '<' from byte pos.
func indexTagFold(s, literal string, pos int) int {
	for pos <= len(s)-len(literal) {
		offset := strings.IndexByte(s[pos:], '<')
		if offset < 0 {
			break
		}
		pos += offset
		if pos+len(literal) <= len(s) && strings.EqualFold(s[pos:pos+len(literal)], literal) {
			return pos
		}
		pos++
	}
	return -1
}

// htmlToMarkdown converts rendered HTML to markdown. HTML over the limits is
// ErrMarkdownLimit with no text: its raw text could show what markup hides.
// platform is the origin's, as for convertRichText: the markdown dialect the
// result will be read as.
func htmlToMarkdown(html, platform string) (string, error) {
	if strings.TrimSpace(html) == "" {
		return "", nil
	}
	document, ok := parseLimitedHTML(html, platform)
	if !ok {
		return "", ErrMarkdownLimit
	}
	markdown, err := htmltomarkdown.ConvertNode(document)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrMarkdownLimit, err)
	}
	return strings.TrimSpace(string(markdown)), nil
}

// stripTags drops everything between angle brackets, for raw HTML inside
// markdown (richtext.go).
func stripTags(html string) string {
	var b strings.Builder
	inTag := false
	for _, r := range html {
		switch {
		case r == '<':
			inTag = true
		case r == '>':
			inTag = false
			b.WriteByte(' ')
		case !inTag:
			b.WriteRune(r)
		}
	}
	return strings.Join(strings.Fields(b.String()), " ")
}

// graphemeCount counts grapheme clusters (the lexicon maxGraphemes unit).
func graphemeCount(s string) int { return uniseg.GraphemeClusterCount(s) }

// truncateGraphemes caps a string at max grapheme clusters (the unit
// atproto lexicon maxGraphemes counts), appending an ellipsis when it had
// to cut. Coves counts graphemes with the same library (rivo/uniseg).
// uniseg.Graphemes is avoided because it also finds sentence boundaries,
// which is quadratic on a run of closing brackets after a period.
func truncateGraphemes(s string, max int) string {
	if max <= 0 {
		return ""
	}
	rest, state, keep := s, -1, 0
	for count := 0; count < max && rest != ""; count++ {
		keep = len(s) - len(rest)
		_, rest, _, state = uniseg.FirstGraphemeClusterInString(rest, state)
	}
	if rest == "" {
		return s
	}
	return strings.TrimRight(s[:keep], " \n\t") + "…"
}

// truncateText caps a string against BOTH the lexicon grapheme budget and
// the byte budget (maxLength). The two are not proportional — a ZWJ-emoji
// grapheme is ~25 bytes — so a value inside maxGraphemes can still blow
// maxLength and fail validation. Grapheme-trim first, then drop whole
// clusters until the bytes fit, so multi-byte runes are never split.
func truncateText(s string, maxGraphemes, maxBytes int) string {
	s = truncateGraphemes(s, maxGraphemes)
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	rest, state, keep := s, -1, 0
	for rest != "" {
		var cluster string
		cluster, rest, _, state = uniseg.FirstGraphemeClusterInString(rest, state)
		if keep+len(cluster) > maxBytes {
			break
		}
		keep += len(cluster)
	}
	// Clone so a short result does not retain the whole source text.
	return strings.Clone(s[:keep])
}
