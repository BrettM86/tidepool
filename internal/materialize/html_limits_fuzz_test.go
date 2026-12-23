package materialize

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	htmltomarkdown "github.com/JohannesKaufmann/html-to-markdown/v2"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/html"
)

var fuzzHTMLTags = strings.Fields(`a b i code font nobr em u span x-unknown p div h2 ul li blockquote pre table caption tr td
	select option optgroup template object applet marquee button form svg math title desc foreignObject annotation-xml mi
	style script textarea iframe noscript noembed xmp plaintext br hr wbr img image input body html head frameset details dd ruby rt
	samp tidepool-b tidepool-hr tidepool-script`)

// fuzzHTMLWord stands for a word no other piece of the document has.
const fuzzHTMLWord = "word"

var fuzzHTMLPieces = append([]string{
	fuzzHTMLWord, fuzzHTMLWord, fuzzHTMLWord, "x", " ", "\n", "\n", "", "\a", "[", "]", "*", "- ", "`", "&lt;", "&gt;!", "!&lt;",
	"<", "<", "</", "b a c d>", ">", "<!--c-->", "<!--", "-->", "<![CDATA[<b>\n]]>", "<![CDATA[b a c d]]>", "<![CDATA[", "]]>", "\x00",
	"<!DOCTYPE html PUBLIC 'x' 'y'>",
	"||", "||", "<p>::: spoiler T</p>", "<p>:::</p>", "<br>:::<br>", "<p>||", "||</p>",
	"<ol start=-9223372036854775808>", "<ol start=-9223372036854775808>", "</ol>", "<p>x", "<p>x", "<td>x", "</p>", "</br>",
	"<a href=1>", "<a href=2>", "<b a>", "<b c d e f g h>", "<font a>", "<font b c>", "<code class=language-x>",
	"<pre class='language-\n[x'>", "<img src=a alt='[' title='\"'>", "<a href='%(\n' title=''>",
	"<b title='" + strings.Repeat("[", 500) + "'>", "<a href=1 title='" + strings.Repeat("][", 500) + "'>",
	"<svg/>", "<title/>", "<style/>", "<a href=3 />", "<b/>", "<tidepool-hr/>", "<body a b c>", "<html a>",
}, func() (tags []string) {
	for _, tag := range fuzzHTMLTags {
		tags = append(tags, "<"+tag+">", "</"+tag+">")
	}
	return tags
}()...)

// fuzzHTML turns each pair of bytes into a piece and how often it repeats.
func fuzzHTML(data []byte) string {
	var content strings.Builder
	words := 0
	for i := 0; i+1 < len(data); i += 2 {
		count := 1
		if data[i+1] > 200 {
			count = int(data[i+1]) - 200
		}
		piece := fuzzHTMLPieces[int(data[i])%len(fuzzHTMLPieces)]
		if piece == fuzzHTMLWord {
			words++
			piece = fmt.Sprintf("w%dw ", words)
		}
		if content.Len()+count*len(piece) > maxHTMLBytes {
			break
		}
		content.WriteString(strings.Repeat(piece, count))
	}
	return content.String()
}

func htmlDepth(node *html.Node) int {
	depth := 0
	for child := node.FirstChild; child != nil; child = child.NextSibling {
		depth = max(depth, 1+htmlDepth(child))
	}
	return depth
}

func countHTMLNodes(node *html.Node) int {
	count := 1 + len(node.Attr)
	for child := node.FirstChild; child != nil; child = child.NextSibling {
		count += countHTMLNodes(child)
	}
	return count
}

// requireHTMLCostCharged: the parser and the converter never do more than what
// was charged for them.
func requireHTMLCostCharged(t *testing.T, content string, neutralFormatting bool) {
	t.Helper()
	source, charged, _ := rewriteHTML(content, neutralFormatting)
	if charged > maxParsedHTMLNodes {
		return
	}
	document, err := html.Parse(source)
	if err != nil {
		return
	}
	if nodes := countHTMLNodes(document) - 1; nodes > charged {
		t.Fatalf("neutral=%v: %d nodes, %d charged: %q", neutralFormatting, nodes, charged, content)
	}
	limiter := &htmlTreeLimiter{}
	if !limiter.limitChildren(document, htmlPosition{depth: -2}) || limiter.work() > maxHTMLWork {
		return
	}
	work := limiter.work() - limiter.nodes*htmlNodeWork - limiter.bracketSteps/4
	markdown, err := htmltomarkdown.ConvertNode(document)
	require.NoError(t, err)
	// The charge covers at least two copies of the result, twice.
	if 4*len(markdown) > work {
		t.Fatalf("neutral=%v: 4 x %d bytes written, %d charged: %q", neutralFormatting, len(markdown), work, content)
	}
}

// ignoredHTMLText returns the comments and the text of the elements the
// converter ignores, such as script source.
func ignoredHTMLText(node *html.Node, ignored bool) string {
	ignored = ignored || node.Type == html.CommentNode || node.Type == html.ElementNode && isIgnoredTag(node.Data)
	var text strings.Builder
	if ignored && node.Type != html.ElementNode {
		text.WriteString(node.Data)
	}
	for child := node.FirstChild; child != nil; child = child.NextSibling {
		text.WriteString(ignoredHTMLText(child, ignored))
	}
	return text.String()
}

// requireHTMLHidesWhatLibraryHides: no word is shown that the library alone
// puts in a spoiler or ignores.
func requireHTMLHidesWhatLibraryHides(t *testing.T, content, platform string, neutralFormatting bool) {
	t.Helper()
	document, ok := limitHTML(content, platform, neutralFormatting)
	if !ok {
		return
	}
	parsed, err := html.Parse(strings.NewReader(content))
	if err != nil || htmlDepth(parsed) > 40 {
		return // the unlimited conversion could take gigabytes
	}
	markdown, err := htmltomarkdown.ConvertNode(document)
	require.NoError(t, err)
	unlimited, err := htmltomarkdown.ConvertString(content)
	if err != nil {
		return
	}
	ignored := ignoredHTMLText(parsed, false)
	whole, got := convertUncapped(unlimited, platform), convertUncapped(string(markdown), platform)
	for _, word := range revealedWords(t, whole, got) {
		if strings.Contains(whole.text, word) || strings.Contains(ignored, word) {
			t.Fatalf("platform=%q neutral=%v: %s shown: %q\nlibrary: %q\ngot: %q", platform, neutralFormatting, word, content, unlimited, markdown)
		}
	}
}

func FuzzHTMLLimits(f *testing.F) {
	random := rand.New(rand.NewSource(1))
	for i := range 2000 {
		seed := make([]byte, 2+random.Intn(300))
		random.Read(seed)
		if i%2 == 0 {
			// Few repeats, so the unlimited conversion is affordable.
			for j := 1; j < len(seed); j += 2 {
				seed[j] = byte(random.Intn(203))
			}
		}
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		content := fuzzHTML(data)
		for _, neutralFormatting := range []bool{false, true} {
			requireHTMLCostCharged(t, content, neutralFormatting)
			if len(content) < 2000 {
				for _, platform := range []string{"", pylovaPlatform} {
					requireHTMLHidesWhatLibraryHides(t, content, platform, neutralFormatting)
				}
			}
		}
	})
}

func TestHTMLCostIsCharged(t *testing.T) {
	link := "<a"
	for i := range 300 {
		link += fmt.Sprintf(" a%d", i)
	}
	link += ">"
	for _, content := range []string{
		"<code>" + strings.Repeat("`", 85), // written three times
		"<p>" + link + strings.Repeat("<p>x", 300),
		"<p>" + link + link + "<table><td>" + link + "<object>" + link + strings.Repeat("<p>x", 300),
	} {
		requireHTMLCostCharged(t, content, false)
	}
}
