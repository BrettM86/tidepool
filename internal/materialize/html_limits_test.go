package materialize

import (
	"context"
	"fmt"
	"math/rand"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	htmltomarkdown "github.com/JohannesKaufmann/html-to-markdown/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// overLimitHTML parses to more than the 30,000 nodes the converter accepts,
// with little visible text, so no text limit can refuse it first.
func overLimitHTML(visible string) string {
	return "<p>" + visible + "</p>" + strings.Repeat("<p>", 31000)
}

// nested wraps inner in depth copies of the elements opened by open.
func nested(depth int, open, inner, end string) string {
	return strings.Repeat(open, depth) + inner + strings.Repeat(end, depth)
}

// changelogHTML is a list of formatted lines, the last with a "||" in code.
func changelogHTML(lines int) string {
	var body strings.Builder
	body.WriteString("<ul>")
	for i := range lines {
		fmt.Fprintf(&body, `<li><strong>Fixed</strong>: crash in <code>parse%d</code> by <a href="https://git.example/u%d" rel="nofollow">@u%d</a> `+
			`in <a href="https://git.example/pull/%d" rel="nofollow">#%d</a></li>`, i, i, i, i, i)
	}
	return body.String() + "<li>Accepts <code>a || b</code></li></ul>"
}

type htmlConversion struct {
	markdown string
	err      error
}

func TestHTMLToMarkdownBoundsAdversarialInput(t *testing.T) {
	repeat := strings.Repeat
	var formatting, bodies strings.Builder
	for i := range 400 {
		fmt.Fprintf(&formatting, "<b a=%d>", i)
	}
	for i := range 16000 {
		fmt.Fprintf(&bodies, "<body a%d>", i)
	}
	lines := repeat("x<br>", 5000)
	// unclosed opens count formatting elements no two of which are identical.
	unclosed := func(tag string, count int) string {
		var tags strings.Builder
		for i := range count {
			fmt.Fprintf(&tags, "<%s a%d>", tag, i)
		}
		return tags.String()
	}
	attributes := func(count int) string {
		var names strings.Builder
		for i := range count {
			fmt.Fprintf(&names, " a%x", i)
		}
		return names.String()
	}
	const longStart = "<ol start=-9223372036854775808>"
	for _, tc := range []struct {
		name, html string
		refused    bool // false: either outcome is allowed
	}{
		{name: "nested blockquotes around lines", html: nested(250, "<blockquote>", lines, "</blockquote>")},
		{name: "nested bullet lists around lines", html: nested(125, "<ul><li>", lines, "</li></ul>")},
		{name: "nested numbered lists around lines", html: nested(125, "<ol start=999999999><li>", lines, "</li></ol>")},
		{name: "nested blockquotes around preformatted newlines",
			html: nested(250, "<blockquote>", "<pre>"+repeat("x\n", 15000)+"</pre>", "</blockquote>")},
		{name: "reopened formatting elements", html: "<p>" + formatting.String() + repeat("<p>x", 3000)},
		{name: "reopened formatting elements under an svg title",
			html: "<svg><title><p>" + formatting.String() + repeat("<p>x", 3000)},
		{name: "reopened long link", html: `<p><a href="https://h.example/` + repeat("a", 8000) + `">x` + repeat("<p>x", 3000)},
		{name: "run of open brackets", html: "<p>" + repeat("[", 150000) + "</p>"},
		{name: "repeated body attributes", html: bodies.String()},
		{name: "comments splitting a long text", html: "<p>" + repeat("word ", 60000) + repeat("<!--c-->x", 1000) + "</p>"},
		// The parser ignores or stops these end tags at a scope boundary, so
		// the formatting element stays open.
		{name: "end tag stopped by an object",
			html: "<p><b" + attributes(2000) + "><span><object></span></b></object>" + repeat("<p>x", 2500)},
		{name: "end tag stopped by a select",
			html: "<p><b" + attributes(2000) + "><span><select></span></b></select>" + repeat("<p>x", 2500)},
		{name: "end tag stopped by a table cell",
			html: "<p><b" + attributes(2000) + "><div><table><td></div></b></table>" + repeat("<p>x", 2500)},
		{name: "end tag stopped by a template",
			html: "<p><b" + attributes(2000) + "><div><template></div></b></template>" + repeat("<p>x", 2500)},
		{name: "closed copies above unclosed formatting elements",
			html: "<p>" + unclosed("b", 100) + repeat("<b z></b>", 100) + repeat("<p>x", 9000)},
		{name: "more than three identical elements above unclosed ones",
			html: "<p>" + unclosed("font", 100) + repeat("<font a b>", 103) + repeat("</font>", 100) + repeat("<p>x", 8200)},
		{name: "light element closed above a heavy one", html: "<p><b" + attributes(1500) + "><b></b>" + repeat("<p>x", 9000)},
		{name: "reopened formatting elements in a math title",
			html: "<math><annotation-xml><title><p>" + unclosed("b", 400) + repeat("<p>x", 3000)},
		{name: "one tag with 300,000 attributes", html: "<p" + repeat(" a", 300000) + ">x"},
		{name: "newlines of code around a pre", html: repeat(longStart, 22) + "<code>" + repeat("\n", 30000) + "<pre>x</pre></code>"},
		{name: "converter newline markers", html: repeat(longStart, 23) + repeat("x\uf002", 40000)},
		{name: "converter newline markers in an image title",
			html: repeat(longStart, 23) + `<img src=a title="` + repeat("\uf002", 80000) + `">`},
		{name: "newlines in a pre class", html: repeat(longStart, 22) + `<pre class="language-` + repeat("\nx", 60000) + `">x</pre>`},
		{name: "preformatted newlines in numbered lists",
			html: nested(11, "<ol start=999999999><li>", "<pre>"+repeat("x\n", 60000)+"</pre>", "</li></ol>")},
		{name: "lines moved into a nested list",
			html: repeat(longStart, 20) + "<li><b>x</b><span></span></li>" + repeat("</ol>", 20) + "<b>" + repeat("x<br>", 10000) + "</b>"},
		{name: "open brackets between images", html: "<p>" + repeat(repeat("[", 100)+"<img>", 3000)},
		{name: "open brackets between word breaks", html: "<p>" + repeat(repeat("[", 100)+"<wbr>", 3000)},
		{name: "open brackets between titles", html: "<p>" + repeat(repeat("[", 100)+`<span title="]"></span>`, 7000)},
		{name: "text joining CDATA into a tag", html: "<p><svg><<![CDATA[b" + attributes(2000) + "]]>>" + repeat("<p>x", 2500)},
		{name: "text joining the text of an svg into a tag", html: "<p><<svg>b" + attributes(2000) + "></svg>" + repeat("<p>x", 2500)},
		{name: "text around a dropped tag joining into a tag", html: "<p><<tidepool-x>b" + attributes(2000) + ">" + repeat("<p>x", 2500)},
		{name: "void elements named like a neutral tag", html: "<b>" + repeat(repeat("[", 100)+"<tidepool-hr>]</tidepool-hr>", 1700) + "</b>"},
		{name: "reopened long title of newline markers", html: "<p><b title='" + repeat("\uf002", 60000) + "'>x" + repeat("<p>x", 9000)},
		{name: "reopened link with a 300,000-character title", html: "<p><a title='" + repeat("\uf002", 300000) + "'>x" + repeat("<p>x", 9000)},
		{name: "links reopened in table cells", html: "<p>" + unclosed("a", 100) + "<table><td>" + unclosed("a", 100) + repeat("<p>x", 9000)},
		{name: "open brackets in a class", html: `<pre class="language-` + repeat("\a[", 400000) + `">x</pre>`},
		{name: "over 512 open elements", html: nested(600, "<div>", "word", "</div>"), refused: true},
		{name: "over 1 MiB of paragraphs", html: repeat("<p>word</p>", 100000), refused: true},
		{name: "over 1 MiB in one comment", html: "<p>word</p><!--" + repeat("x", 1<<20) + "-->", refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			start := time.Now()
			// The wide outer deadline lets a slow conversion end instead of
			// spending memory under the next case.
			got := within(t, 60*time.Second, func() htmlConversion {
				markdown, err := htmlToMarkdown(tc.html, "")
				return htmlConversion{markdown, err}
			})
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)
			assert.Less(t, elapsed, 2*time.Second)
			assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(64<<20), "bytes allocated")
			if tc.refused || got.err != nil {
				assert.ErrorIs(t, got.err, ErrMarkdownLimit)
				assert.True(t, got.markdown == "", "a refusal returns no text")
			}
		})
	}
}

// Guard: ordinary HTML converts exactly as the library alone converts it.
func TestHTMLToMarkdownOrdinaryBodiesMatchLibrary(t *testing.T) {
	repeat := strings.Repeat
	// Enough formatting that the clone bound neutralizes the tags.
	var formatted strings.Builder
	for i := range 1500 {
		fmt.Fprintf(&formatted, `<p><strong>word %d</strong> <em>soft <code>x</code></em> <s>old</s> <a href="https://e.example/%d"><b>link</b></a></p>`, i, i)
	}
	linkedHeadings := func(count int) string {
		var links strings.Builder
		for i := range count {
			fmt.Fprintf(&links, `<a href="https://h.example/%d" rel="nofollow"><h2>Heading %d</h2></a>`, i, i)
		}
		return links.String()
	}
	// Links around blocks survive only where the formatting tags are kept.
	var sections strings.Builder
	for i := range 215 {
		fmt.Fprintf(&sections, `<a href="https://h.example/%d"><h2>Heading %d</h2></a><p><strong>Bold</strong> <em>soft</em> <code>x</code></p>`, i, i)
	}
	mention := `<p><span class="h-card" translate="no"><a href="https://m.example/@alice" class="u-url mention">@<span>alice</span></a></span> ` +
		`see <a href="https://m.example/tags/go" class="mention hashtag" rel="tag">#<span>go</span></a> and ` +
		`<a href="https://e.example/a_b/c" rel="nofollow noopener" target="_blank"><span class="invisible">https://</span>` +
		`<span class="ellipsis">e.example/a_b</span><span class="invisible">/c</span></a><br />second line</p>`
	for _, tc := range []struct{ name, html string }{
		{"Lemmy comment", "<p>Hello <strong>bold</strong> &amp; <em>soft</em></p>\n<ul>\n<li>one</li>\n<li>two</li>\n</ul>\n" +
			"<pre><code class=\"language-go\">a := b[0]\n</code></pre>\n<h2>Title</h2>\n<hr />\n<p><img src=\"https://h.example/a.png\" alt=\"pic\" /></p>\n"},
		{"Mastodon mention and links", mention},
		{"10 nested quotes", nested(10, "<blockquote>\n", "<p>first</p>\n<p>second<br>third</p>\n", "</blockquote>\n")},
		{"10 nested lists", nested(10, "<ul>\n<li>item\n", "<p>deep</p>", "</li>\n</ul>\n")},
		{"1,000 by 8 table", "<table><tbody>" + repeat("<tr>"+repeat("<td>cell</td>", 8)+"</tr>", 1000) + "</tbody></table>"},
		{"50,000 characters", "<p>" + repeat("word [a] *b* _c_ ", 2940) + "</p>"},
		{"8,000 links", "<p>" + repeat(`<a href="https://e.example/p">link</a> `, 8000) + "</p>"},
		{"1,500 formatted paragraphs", formatted.String()},
		{"400 links not closed", "<ul>" + repeat(`<li><a href="https://e.example/p">link</li>`, 400) + "</ul>"},
		{"6,000 links not closed", "<p>" + repeat(`<a href="https://e.example/p">link</a><a href="https://e.example/q">link`, 3000)},
		{"svg with 600 paths", "<p>a</p><svg>" + repeat(`<path d="x"/>`, 600) + "</svg><p>b</p>"},
		{"200 links around headings", linkedHeadings(200)},
		{"1,000 links around headings", linkedHeadings(1000)},
		{"215 links around headings among formatting", sections.String()},
		{"400-line changelog with pipes in code", changelogHTML(400)},
		{"math", "<p>Area <math><mi>x</mi><mo>=</mo><mn>2</mn></math> done</p>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := htmltomarkdown.ConvertString(tc.html)
			require.NoError(t, err)
			require.NotEmpty(t, want)
			got, err := htmlToMarkdown(tc.html, "")
			require.NoError(t, err)
			assert.True(t, got == strings.TrimSpace(want), "differs from the library's conversion")
		})
	}
}

// Only the readable text of svg and math is kept, and what follows is
// converted as if they were not there.
func TestHTMLToMarkdownKeepsOnlyTextOfSVGAndMath(t *testing.T) {
	const after = `<p>after <a href="https://h.example/">link</a></p>`
	for _, tc := range []struct{ name, html, want string }{
		{"self-closed raw text elements", "<p>a</p><svg><style/><title/><script/><textarea/><iframe/></svg>", "a"},
		{"style, title and text", "<p>a</p><svg><title>T</title><style>.b{}</style><text>c</text></svg>", "a\n\nc"},
		{"CDATA", "<p>a</p><svg><text><![CDATA[shown <b> &amp; ]]></text></svg>", `a

shown &lt;b&gt; &`},
		{"self-closed link", "<p>a <svg><a href='https://h.example/'/></svg> tail</p>", "a tail"},
		{"style and script in HTML", "<p>a</p><svg><foreignObject><div><style>.b{}</style>c<script>hidden()</script></div></foreignObject></svg>", "a\n\nc"},
		{"nested", "<p>a</p><svg><g><svg/><svg><text>c</text></svg></g><text>d</text></svg>", "a\n\ncd"},
		{"link after HTML", "<p>a <svg><foreignObject><div>c</div></foreignObject><a href='https://h.example/'></svg> tail</p>", "a c tail"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := htmlToMarkdown(tc.html+after, "")
			require.NoError(t, err)
			assert.Equal(t, tc.want+"\n\nafter [link](https://h.example/)", got)
		})
	}
}

func TestHTMLToMarkdownRefusesUnclearSVG(t *testing.T) {
	for _, body := range []string{
		"<svg><style>.a{}<p>after</p>",
		"<svg><style>.a{}</svg><p>after</p>",
		"<p>a <svg><p>after</p>",
		"<svg><b><style/>hidden</svg>",
		"<svg><input>hidden</svg>",
		"<math></p><style/>hidden</math>",
		`<svg><foreignObject><div><script>let s = "</div>hidden";</script></div></foreignObject></svg>`,
		`<svg><foreignObject><p><style>a{content:"</p>hidden"}</style></p></foreignObject></svg>`,
		"<math><xmp><!--</xmp></math>hidden",
		"<math></svg><p>after</p>",
		"<svg><foreignObject><script/>hidden</foreignObject></svg>",
		"<svg><p><![CDATA[hidden]]></p></svg>",
	} {
		markdown, err := htmlToMarkdown(body, "")
		assert.ErrorIs(t, err, ErrMarkdownLimit, body)
		assert.Empty(t, markdown)
	}
}

func TestHTMLToMarkdownDropsReservedTags(t *testing.T) {
	got, err := htmlToMarkdown("<p>before<TIDEPOOL-script>visible</TIDEPOOL-script>after</p>", "")
	require.NoError(t, err)
	assert.Equal(t, "beforevisibleafter", got)

	document, ok := limitHTML("<p><b>x</tidepool-b>y</b></p>", "", true)
	require.True(t, ok)
	markdown, err := htmltomarkdown.ConvertNode(document)
	require.NoError(t, err)
	assert.Equal(t, "**xy**", string(markdown))
}

var containerPrefix = regexp.MustCompile(`^(?:[>\-*+]|\d+\.|\s)*`)

func TestHTMLToMarkdownFlattensDeepNesting(t *testing.T) {
	const inner = "<p>alpha <i>beta</i> gamma</p><script>scripted()</script><style>.styled{}</style>" +
		"<iframe><b onclick=x>framed</b></iframe><noscript><i>plain</i></noscript>" +
		"<textarea>typed</textarea>start<div>delta</div>end<blockquote>epsilon</blockquote><p>zeta<br>eta</p>"
	for _, tc := range []struct {
		name, open, end string
		depth           int
	}{
		{"blockquotes", "<blockquote>", "</blockquote>", 40},
		{"bullet lists", "<ul><li>", "</li></ul>", 40},
		{"divs", "<div>", "</div>", 40},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := htmlToMarkdown(nested(tc.depth, tc.open, inner, tc.end)+"<p>after</p>", "")
			require.NoError(t, err)
			var lines []string
			for _, line := range strings.Split(got, "\n") {
				prefix := containerPrefix.FindString(line)
				assert.LessOrEqual(t, strings.Count(prefix, ">")+strings.Count(prefix, "-"), 24, "markers on %q", line)
				if text := strings.TrimSpace(line[len(prefix):]); text != "" {
					lines = append(lines, text)
				}
			}
			assert.Equal(t, []string{"alpha beta gamma", "start", "delta", "end", "epsilon", "zeta", "eta", "after"}, lines)
		})
	}
}

// A body with a spoiler is refused when its conversion could differ from the
// library's in what the delimiters pair with.
func TestHTMLToMarkdownNeverRevealsSpoiler(t *testing.T) {
	const fence = "<p>::: spoiler Title</p><p>secret</p><p>:::</p>"
	repeat := strings.Repeat
	for _, tc := range []struct {
		name, html string
		refused    bool
	}{
		{"fence", fence, false},
		{"fence in 20 quotes", nested(20, "<blockquote>", fence, "</blockquote>"), false},
		{"pipes", "<p>||first <code>||</code> secret||</p>", false},
		{"fence with 300 formatted words", fence + repeat("<p><b>w</b> <i>v</i> <s>u</s></p>", 100), false},
		{"fence in 100 quotes", nested(100, "<blockquote>", fence, "</blockquote>"), true},
		{"deep fence with a deeper delimiter",
			nested(30, "<div>", "<p>::: spoiler T</p><blockquote>:::</blockquote><p>secret</p><p>:::</p>", "</div>"), true},
		{"deep pipes around code", nested(30, "<div>", "<p>||first <code>||</code> secret||</p>", "</div>"), true},
		{"formatting left open in a long body", "<b><p>intro</b></p>" + fence + repeat("<p><b>w</b> <i>v</i> <s>u</s></p>", 1500), true},
		{"delimiters in svg", "<p>::: spoiler T<svg><p>:::</p></svg><br>secret<br>:::</p>", true},
		{"pipes around a dropped tag", "||<samp><tidepool-hr/><pre>secret||\n\n</pre></samp>", true},
		{"pipes after a dropped end tag", "<p>||a</tidepool-b>||</p>", true},
		{"pipes in an svg title", "<p><svg><title>||</title></svg>secret||</p>", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			markdown, err := htmlToMarkdown("<p>visible</p>"+tc.html, pylovaPlatform)
			if tc.refused {
				assert.ErrorIs(t, err, ErrMarkdownLimit)
				assert.Empty(t, markdown)
				return
			}
			require.NoError(t, err)
			got := convertUncapped(markdown, pylovaPlatform)
			require.Contains(t, got.text, "visible")
			require.Contains(t, got.text, "secret")
			assert.Empty(t, exposedText(t, got.text, got.facets, "secret"))
		})
	}
}

// "||" hides text only on PyLova. Elsewhere a long body that has it is kept
// whole.
func TestLongBodyWithPipesIsRefusedOnlyFromPyLova(t *testing.T) {
	doc := limitsPage(t, "")
	delete(doc, "source")
	doc["content"] = changelogHTML(400)
	post := mustObject(t, doc)
	doc["type"], doc["id"], doc["inReplyTo"] = "Note", "https://lemmy.example/comment/1", doc["id"]
	comment := mustObject(t, doc)
	var want strings.Builder
	for i := range 400 {
		fmt.Fprintf(&want, "Fixed: crash in parse%d by @u%d in #%d\n", i, i, i)
	}
	want.WriteString("Accepts a || b")

	for _, platform := range []string{"", "lemmy", "mbin", pylovaPlatform} {
		mirrored, mirroredErr := convertPostBody(post, platform, 50000, 500000)
		direct, directErr := convertDirectBody(post, platform, 50000, 500000)
		_, commentErr := (&Materializer{}).draftComment(comment, platform)
		if platform == pylovaPlatform {
			for _, err := range []error{mirroredErr, directErr, commentErr} {
				assert.ErrorIs(t, err, ErrMarkdownLimit)
			}
			continue
		}
		require.NoError(t, mirroredErr, platform)
		require.NoError(t, directErr, platform)
		require.NoError(t, commentErr, platform)
		assert.Equal(t, want.String(), strings.ReplaceAll(mirrored.text, "• ", ""), platform)
		assert.Equal(t, mirrored.text, direct.text, platform)
	}
}

func TestHTMLToMarkdownKeepsDeepCode(t *testing.T) {
	got, err := htmlToMarkdown(nested(30, "<div>", "<p>run <code>a <i>b</i></code> <kbd>c</kbd></p>", "</div>"), "")
	require.NoError(t, err)
	assert.Equal(t, "run `a b` `c`", got)
}

// Flattened, its summary and content would run together.
func TestHTMLToMarkdownRefusesDeepDetails(t *testing.T) {
	markdown, err := htmlToMarkdown(nested(40, "<div>", "<details><summary>Title</summary>secret</details>", "</div>"), "")
	assert.ErrorIs(t, err, ErrMarkdownLimit)
	assert.Empty(t, markdown)
}

func TestProfilesOmitOverLimitBio(t *testing.T) {
	for _, marker := range []string{"", "#nobridge", "#nobot"} {
		t.Run("marker "+marker, func(t *testing.T) {
			extra := map[string]any{"summary": overLimitHTML("visible bio " + marker)}
			actor := mustObject(t, person("https://lemmy.example/u/alice", "alice", extra))
			community := mustObject(t, group("https://lemmy.example/c/cats", "cats", extra))
			m := &Materializer{}
			assert.Equal(t, "🌉 bridged from @alice@lemmy.example by Tidepool",
				m.buildActorProfile(actor, time.Time{}, nil, nil)["description"])
			assert.Equal(t, "🌉 bridged from !cats@lemmy.example by Tidepool",
				m.buildCommunityProfile(community, time.Time{}, nil, nil)["description"])
			assert.Equal(t, marker != "", HasNobridgeMarker(actor), "actor marker")
			assert.Equal(t, marker != "", HasNobridgeMarker(community), "community marker")
		})
	}
}

func TestOverLimitHTMLBodyIsSkipped(t *testing.T) {
	m, ctx := limitsMaterializer(t), context.Background()
	doc := limitsPage(t, "")
	delete(doc, "source")
	doc["content"] = overLimitHTML("visible")
	post := mustObject(t, doc)
	doc["type"], doc["id"], doc["inReplyTo"] = "Note", "https://lemmy.example/comment/1", doc["id"]
	comment := mustObject(t, doc)
	for _, tc := range []struct {
		name  string
		build func() error
	}{
		{"comment", func() error { _, err := m.draftComment(comment, ""); return err }},
		{"postv2", func() error {
			_, _, err := m.postV2Record(ctx, post, "did:plc:community", &store.BridgedActor{APActorID: "https://lemmy.example/u/alice"}, nil)
			return err
		}},
		{"legacy post", func() error {
			_, err := m.buildPostRecord(ctx, post, "did:plc:community", "did:plc:alice")
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.build()
			assert.True(t, IsSkip(err), "want a skip, got %v", err)
			assert.ErrorIs(t, err, ErrMarkdownLimit)
		})
	}
}

// The parse stops 4,096 bytes past the byte cap, here inside the last line.
func TestRichTextCutInsideSpoilerKeepsItHidden(t *testing.T) {
	secrets := strings.Repeat("secret ", 6000)
	for _, tc := range []struct{ name, line, platform string }{
		{"mid-line spoiler", "lead >!" + secrets + "!<", ""},
		{"spoiler at line start", ">!" + secrets + "!<", ""},
		{"spoiler after a closed one", ">!secret!< then >!" + secrets + "!<", ""},
		{"pylova pipes", "lead ||" + secrets + "||", pylovaPlatform},
		{"unclosed pipes inside a closed pair", ">!secret ||secret!< " + strings.Repeat("word ", 8000), pylovaPlatform},
		{"closing delimiter in code", ">!secret `!<` " + secrets + "!<", ""},
		{"closing delimiter overlapping an opener", "lead >!secret >!< " + strings.Repeat("word ", 7000) + "!<", ""},
		{"escaped opener", `lead \|| text ||secret ` + strings.Repeat("word ", 7000) + "||", pylovaPlatform},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := convertRichText("first line\n\n"+tc.line, tc.platform, 3000, 30000)
			require.False(t, got.limitExceeded)
			assert.Equal(t, "first line", got.text)
			assert.True(t, convertRichText(tc.line, tc.platform, 3000, 30000).limitExceeded, "nothing is left without that paragraph")
		})
	}
}

// The paragraph dropped at the cut is past what is stored of an ordinary body.
func TestRichTextCutKeepsOrdinaryBodyWhole(t *testing.T) {
	var body strings.Builder
	for i := range 90 {
		fmt.Fprintf(&body, "Paragraph %d has ||one|| and >!another spoiler!< in it, %s.\n\n", i, strings.Repeat("and words ", 45))
	}
	for _, platform := range []string{"", pylovaPlatform} {
		got, want := convertRichText(body.String(), platform, 100000, 30000), convertUncapped(body.String(), platform)
		assert.Greater(t, len(got.text), 25000)
		assert.True(t, strings.HasPrefix(want.text, got.uncut), "text differs from the whole body's")
		got = convertRichText(body.String(), platform, 3000, 30000)
		assert.Greater(t, graphemeCount(got.uncut), 2990)
	}
}

func TestCutMarkdownDropsParagraphWithSpoiler(t *testing.T) {
	for _, tc := range []struct{ name, kept, dropped, rest string }{
		{"same line", "a >!b!<\n\n", "c >!d", "!<"},
		{"earlier line", "a >!b!<\r\n \r\n", "*c >!d!<\r\ne", "*"},
		{"no opener", "a >!b!<\n\nc\nd", "", " e"},
		{"first paragraph", "", "a\n>!b", "!<"},
	} {
		cut := cutMarkdown(tc.kept+tc.dropped+tc.rest, "", len(tc.kept+tc.dropped))
		assert.Equal(t, tc.kept, cut, tc.name)
	}
}

// Whatever the cut paragraph holds, a word hidden in the whole body is not shown
// in the cut one.
func TestRichTextCutNeverRevealsSpoiler(t *testing.T) {
	random := rand.New(rand.NewSource(1))
	pieces := []string{">!", "!<", "||", "|", ">", "!", "<", "\\", "`", "``", "*", "**", "_", "~~", "[", "](https://h.example/)", "](x||y)",
		"https://h.example/a||b ", "<b>", "</b>", "<!--", "-->", " ", "\n", "\n\n", "\n> ", "\n- "}
	compared := 0
	for range 20000 {
		var body strings.Builder
		for i := range 4 + random.Intn(30) {
			if random.Intn(3) == 0 {
				fmt.Fprintf(&body, "w%dw ", i)
			} else {
				body.WriteString(pieces[random.Intn(len(pieces))])
			}
		}
		markdown := body.String()
		for _, platform := range []string{"", pylovaPlatform} {
			whole := convertUncapped(markdown, platform)
			cut := convertUncapped(cutMarkdown(markdown, platform, random.Intn(len(markdown))), platform)
			for _, word := range revealedWords(t, whole, cut) {
				// Not in the whole text, it was in markup that the cut broke.
				require.NotContains(t, whole.text, word, "%q cut to %q", markdown, cut.text)
			}
			if len(whole.facets) > 0 && cut.text != "" {
				compared++
			}
		}
	}
	assert.Greater(t, compared, 5000)
}

var numberedWord = regexp.MustCompile(`w\d+w`)

// revealedWords lists the words that a spoiler facet covers in whole, or that
// whole does not have, and that cut shows.
func revealedWords(t *testing.T, whole, cut richTextConversion) (revealed []string) {
	t.Helper()
	if whole.limitExceeded {
		return nil
	}
	shown := map[string]bool{}
	for _, at := range numberedWord.FindAllStringIndex(whole.text, -1) {
		if !spoilerCovers(t, whole.facets, at[0], at[1]) {
			shown[whole.text[at[0]:at[1]]] = true
		}
	}
	for _, at := range numberedWord.FindAllStringIndex(cut.text, -1) {
		if word := cut.text[at[0]:at[1]]; !shown[word] && !spoilerCovers(t, cut.facets, at[0], at[1]) {
			revealed = append(revealed, word)
		}
	}
	return revealed
}

// The link's URL is not text, so everything up to the cut is stored.
func TestRichTextCutKeepsCharactersWhole(t *testing.T) {
	for _, start := range []string{"x", "xx"} {
		link := "[" + start + "](https://h.example/" + strings.Repeat("a", 5000) + ")"
		got := convertRichText(link+strings.Repeat("\u00e9", 20000), "", 1<<30, 30000)
		assert.Greater(t, len(got.text), 25000)
		assert.True(t, utf8.ValidString(got.text))
	}
}

// An edit must not replace a stored body with an empty one because of a cut.
func TestBodyCutToNothingIsSkipped(t *testing.T) {
	m, ctx := limitsMaterializer(t), context.Background()
	doc := limitsPage(t, ">!"+strings.Repeat("secret ", 73000)+"!<")
	post := mustObject(t, doc)
	doc["type"], doc["id"], doc["inReplyTo"] = "Note", "https://lemmy.example/comment/1", doc["id"]
	_, err := m.draftComment(mustObject(t, doc), "")
	assert.ErrorIs(t, err, ErrMarkdownLimit, "comment")
	_, _, err = m.postV2Record(ctx, post, "did:plc:community", &store.BridgedActor{APActorID: "https://lemmy.example/u/alice"}, nil)
	assert.ErrorIs(t, err, ErrMarkdownLimit, "post")
	assert.True(t, IsSkip(err))
	assert.True(t, convertRichText("a"+strings.Repeat("\u0301", 20000), "", 3000, 30000).limitExceeded,
		"one character over the byte cap")
}
