package materialize

import (
	"bytes"
	"strings"

	"github.com/JohannesKaufmann/dom"
	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
)

// Limits on the remote HTML htmlToMarkdown converts. Small HTML can cost
// gigabytes: html.Parse reopens (clones) unclosed formatting elements in
// every paragraph, and the converter copies each nested container's text and
// prefixes every line of it once per level.
//
// Neither cost is found by following what the parser or the converter does.
// Both are charged at the worst any document with the same tags could cost.
const (
	maxHTMLBytes = 1 << 20
	// maxParsedHTMLNodes bounds the nodes and attributes html.Parse creates.
	maxParsedHTMLNodes = 150_000
	// maxHTMLNodes bounds the parsed tree the converter gets.
	maxHTMLNodes = 30_000
	// maxHTMLDepth is how many elements may nest below <body>; deeper ones
	// are replaced by their content (isKeptWhenDeep lists the exceptions).
	maxHTMLDepth = 24
	// maxHTMLWork bounds the estimated work of one conversion. A unit is
	// about one byte written.
	maxHTMLWork  = 64 << 20
	htmlNodeWork = 256
)

// neutralTagPrefix makes a tag unknown to html.Parse, which then nests it like
// a <span>. limitChildren takes the prefix off again.
const neutralTagPrefix = "tidepool-"

// parseLimitedHTML parses content into a tree the converter can render within
// the limits. It reports false when the content must be refused.
func parseLimitedHTML(content, platform string) (*html.Node, bool) {
	if len(content) > maxHTMLBytes {
		return nil, false
	}
	// With its formatting tags neutral, a body has nothing the parser can
	// clone. The result differs only for misnested formatting and formatting
	// around a block, so the tags are kept when their worst case is affordable.
	document, ok := limitHTML(content, platform, false)
	if !ok {
		document, ok = limitHTML(content, platform, true)
	}
	return document, ok
}

func limitHTML(content, platform string, neutralFormatting bool) (*html.Node, bool) {
	source, nodes, dropped := rewriteHTML(content, neutralFormatting)
	if nodes > maxParsedHTMLNodes {
		return nil, false
	}
	// Over 512 open elements is an error.
	document, err := html.Parse(source)
	if err != nil {
		return nil, false
	}
	limiter := &htmlTreeLimiter{}
	// The document's children are <html>, then <body>, then its content.
	if !limiter.limitChildren(document, htmlPosition{depth: -2}) || limiter.work() > maxHTMLWork {
		return nil, false
	}
	// In a tree the library alone would not have got, a spoiler delimiter can
	// pair with another one and show what is hidden. "||" is one on PyLova only.
	if neutralFormatting || dropped || limiter.flattened {
		text := html.UnescapeString(content)
		return document, !strings.Contains(text, ":::") && (platform != pylovaPlatform || !strings.Contains(text, "||"))
	}
	return document, true
}

// The parser keeps at most three identical formatting elements to reopen, and
// a formatting end tag runs up to 8 rounds that clone up to 4 elements each.
const (
	maxReopenedFormats  = 3
	maxEndTagCloneSteps = 8 * 4
)

// rewriteHTML returns the HTML to parse, an upper bound of the nodes and
// attributes html.Parse creates from it and whether it leaves tags out. It
// stops once the bound is over maxParsedHTMLNodes. Of svg and math, where the
// parser reads tags by other rules, only the text is left. The bound is put
// over when it is unclear what is text: in one that is never closed, has a '<'
// in a raw text element, has an element whose content the converter ignores,
// or has HTML and markup that reads differently in HTML. neutralFormatting
// neutralizes the formatting tags.
func rewriteHTML(content string, neutralFormatting bool) (out *bytes.Buffer, nodes int, dropped bool) {
	var (
		formats   = map[string]int{}
		reopened  int    // most nodes and attributes one token can make the parser reopen
		heaviest  int    // most nodes and attributes of one formatting element
		link      int    // the same of one <a>
		root      string // the outermost svg or math, "svg" or "math"
		foreign   int    // open elements of that name
		mixed     bool   // one has had HTML in it
		inRawText bool   // the last tag opened a raw text element
	)
	out, nodes = &bytes.Buffer{}, 3 // <html>, <head> and <body>
	out.Grow(len(content))
	tokenizer := html.NewTokenizer(strings.NewReader(content))
	for nodes <= maxParsedHTMLNodes {
		// As in the parser, CDATA is text only inside svg and math.
		tokenizer.AllowCDATA(foreign > 0)
		kind := tokenizer.Next()
		if kind == html.ErrorToken {
			if foreign > 0 {
				nodes = maxParsedHTMLNodes + 1
			}
			break
		}
		raw := string(tokenizer.Raw())
		switch kind {
		case html.TextToken:
			nodes += 2 + reopened
			if !inRawText {
				// Escaped, so that it cannot form a tag with the text after it.
				raw = html.EscapeString(string(tokenizer.Text()))
				if mixed && foreign > 0 && bytes.HasPrefix(tokenizer.Raw(), []byte("<![CDATA[")) {
					nodes = maxParsedHTMLNodes + 1
				}
			} else if foreign > 0 {
				if strings.Contains(raw, "<") {
					nodes = maxParsedHTMLNodes + 1
				}
				continue
			}
		case html.StartTagToken, html.SelfClosingTagToken:
			tagName, more := tokenizer.TagName()
			name, attributes := string(tagName), 0
			for more {
				_, _, more = tokenizer.TagAttr()
				attributes++
			}
			// A <td> can imply a <tbody> and a <tr>.
			nodes += 3 + attributes + reopened
			inRawText = isRawTextTag(name)
			if foreign == 0 && (name == "svg" || name == "math") {
				root = name
			}
			if name == root || foreign > 0 {
				selfClosing := kind == html.SelfClosingTagToken
				dropped, mixed = true, mixed || isHTMLInForeign(name)
				if inRawText && selfClosing && mixed || !inRawText && !selfClosing && isIgnoredTag(name) {
					nodes = maxParsedHTMLNodes + 1
				}
				if selfClosing {
					tokenizer.NextIsNotRawText()
					inRawText = false
				} else if name == root {
					foreign++
				}
				continue
			}
			switch {
			case strings.HasPrefix(name, neutralTagPrefix):
				dropped = true
				continue
			case name == "html" || name == "body":
				// Each one is compared with the attributes of all before it,
				// and the converter reads none of them.
				raw = "<" + name + ">"
			case isFormattingTag(name) && neutralFormatting:
				raw = "<" + neutralTagPrefix + raw[1:]
				if name == "a" {
					// A link closes the one before it.
					raw = "</" + neutralTagPrefix + "a>" + raw
				}
			case isFormattingTag(name):
				if name == "a" || name == "nobr" {
					// These first close an open one.
					nodes += reopened + min(8*reopened, maxEndTagCloneSteps*heaviest)
				}
				heaviest = max(heaviest, 1+attributes)
				formats[raw]++
				if name == "a" {
					// So only one can be reopened.
					reopened += max(link, 1+attributes) - link
					link = max(link, 1+attributes)
				} else if formats[raw] <= maxReopenedFormats {
					reopened += 1 + attributes
				}
			}
		case html.EndTagToken:
			nodes += 1 + reopened // </p> and </br> create an element
			inRawText = false
			tagName, _ := tokenizer.TagName()
			name := string(tagName)
			if foreign > 0 {
				mixed = mixed || isHTMLInForeign(name) // </p> creates an element
				if name == root {
					foreign--
				}
				continue
			}
			switch {
			case strings.HasPrefix(name, neutralTagPrefix):
				dropped = true
				continue
			case isFormattingTag(name) && neutralFormatting:
				raw = "</" + neutralTagPrefix + raw[2:]
			case isFormattingTag(name):
				nodes += min(8*reopened, maxEndTagCloneSteps*heaviest)
			}
		default:
			nodes += 3 // a doctype can have two attributes
		}
		out.WriteString(raw)
	}
	return out, nodes, dropped
}

// htmlPosition is where in the tree a node sits, as far as it decides what
// rendering the node costs.
type htmlPosition struct {
	depth  int // elements between <body> and the node
	copies int // ancestors that copy their rendered content
	indent int // bytes the ancestors put before each line
}

// htmlTreeLimiter flattens a parsed tree and adds up what converting it can
// cost. The converter moves content between containers before it renders, so
// every byte and line is charged at the deepest position in the document.
type htmlTreeLimiter struct {
	nodes, size, lines int
	deepest            htmlPosition
	// openBrackets counts the '[' since the last ']' in a text: the converter
	// searches from each one for its ']'. bracketSteps adds up the searches.
	openBrackets, bracketSteps int
	flattened                  bool // an element was too deep
}

func (l *htmlTreeLimiter) work() int {
	written := (l.size + l.lines*(3+l.deepest.indent)) * (2 + l.deepest.copies) * 2
	return l.nodes*htmlNodeWork + written + l.bracketSteps/4
}

// limitChildren applies the limits below parent and reports whether the tree
// is within them. It also removes what the converter ignores and joins
// adjacent texts, which the converter would do in quadratic time.
func (l *htmlTreeLimiter) limitChildren(parent *html.Node, position htmlPosition) bool {
	l.deepest.copies = max(l.deepest.copies, position.copies)
	l.deepest.indent = max(l.deepest.indent, position.indent)
	for child := parent.FirstChild; child != nil; {
		next := child.NextSibling
		l.nodes++
		if l.nodes > maxHTMLNodes || l.work() > maxHTMLWork {
			return false
		}
		neutral := false
		if child.Type == html.ElementNode {
			child.Data, neutral = strings.CutPrefix(child.Data, neutralTagPrefix)
		}
		switch {
		case child.Type == html.TextNode:
			l.addText(child.Data)
		case child.Type == html.CommentNode, child.Type == html.ElementNode && isIgnoredTag(child.Data):
			parent.RemoveChild(child)
		case child.Type != html.ElementNode:
		case neutral && isFormattingTag(child.Data) && dom.ContainsNode(child, isBlock):
			// Its end tag may have been ignored inside a block. Kept, it could
			// format the rest of the body, spoiler fences included.
			next = unwrapElement(parent, child)
		case position.depth >= maxHTMLDepth && !isKeptWhenDeep(child.Data):
			// Refused, not flattened: that would run its <summary> and the
			// content it folds together. (Less deep, the converter shows both.)
			if child.Data == "details" {
				return false
			}
			l.flattened = true
			next = unwrapElement(parent, child)
		default:
			l.addElement(child)
			if !l.limitChildren(child, position.inside(child.Data)) {
				return false
			}
		}
		child = next
	}
	joinAdjacentTexts(parent)
	return true
}

func (p htmlPosition) inside(name string) htmlPosition {
	p.depth++
	switch name {
	case "blockquote", "ul":
		p.indent += 2
		p.copies++
	case "ol":
		p.indent += 22 // the longest start number, ". "
		p.copies++
	case "a", "b", "strong", "i", "em", "pre", "h1", "h2", "h3", "h4", "h5", "h6":
		p.copies++
	}
	return p
}

func (l *htmlTreeLimiter) addText(text string) {
	l.lines += countLineBreaks(text)
	// Escaping doubles a byte, or makes 4 of a '<' or '>'. Around code, a run
	// of '`' is written three times.
	l.size += 2*len(text) + 2*strings.Count(text, "<") + 2*strings.Count(text, ">") + 2*strings.Count(text, "`")
	for text != "" {
		i := strings.IndexAny(text, "[]")
		if i < 0 {
			l.bracketSteps += l.openBrackets * len(text)
			return
		}
		l.bracketSteps += l.openBrackets * (i + 1)
		if text[i] == '[' {
			l.openBrackets++
		} else {
			l.openBrackets = 0
		}
		text = text[i+1:]
	}
}

func (l *htmlTreeLimiter) addElement(element *html.Node) {
	size := 16
	for _, attribute := range element.Attr {
		switch attribute.Key {
		case "alt", "title", "href", "src", "class":
			size += 4 * len(attribute.Val)
			l.lines += countLineBreaks(attribute.Val)
			l.openBrackets += strings.Count(attribute.Val, "[")
		}
	}
	if element.Data == "br" || !dom.NameIsInlineNode(element.Data) {
		l.lines += 4
	}
	l.size += size
	l.bracketSteps += l.openBrackets * size
}

// countLineBreaks also counts U+F002, which the converter turns into a
// newline.
func countLineBreaks(text string) int {
	return strings.Count(text, "\n") + strings.Count(text, "\uf002")
}

// unwrapElement replaces element with its children, a block element's set off
// by line breaks, and returns the first node now in its place (or after it).
func unwrapElement(parent, element *html.Node) *html.Node {
	previous := element.PrevSibling
	block := dom.NameIsBlockNode(element.Data)
	if block && !isLineBreak(element.PrevSibling) {
		parent.InsertBefore(newLineBreak(), element)
	}
	for child := element.FirstChild; child != nil; child = element.FirstChild {
		element.RemoveChild(child)
		parent.InsertBefore(child, element)
	}
	if block && !isLineBreak(element.PrevSibling) && !isLineBreak(element.NextSibling) {
		parent.InsertBefore(newLineBreak(), element)
	}
	parent.RemoveChild(element)
	if previous == nil {
		return parent.FirstChild
	}
	return previous.NextSibling
}

func isBlock(node *html.Node) bool {
	return node.Type == html.ElementNode && dom.NameIsBlockNode(node.Data)
}

func newLineBreak() *html.Node {
	return &html.Node{Type: html.ElementNode, Data: "br", DataAtom: atom.Br}
}

func isLineBreak(node *html.Node) bool {
	return node != nil && node.DataAtom == atom.Br
}

func joinAdjacentTexts(parent *html.Node) {
	for child := parent.FirstChild; child != nil; child = child.NextSibling {
		if child.Type != html.TextNode || child.NextSibling == nil || child.NextSibling.Type != html.TextNode {
			continue
		}
		var joined strings.Builder
		joined.WriteString(child.Data)
		for next := child.NextSibling; next != nil && next.Type == html.TextNode; next = child.NextSibling {
			joined.WriteString(next.Data)
			parent.RemoveChild(next)
		}
		child.Data = joined.String()
	}
}

// isFormattingTag: the elements html.Parse reopens when left unclosed.
func isFormattingTag(name string) bool {
	switch name {
	case "a", "b", "big", "code", "em", "font", "i", "nobr", "s", "small", "strike", "strong", "tt", "u":
		return true
	}
	return false
}

// isHTMLInForeign: the HTML elements that end an open svg or math, and the
// elements of svg and math that may hold HTML.
func isHTMLInForeign(name string) bool {
	switch name {
	case "b", "big", "blockquote", "body", "br", "center", "code", "dd", "div", "dl", "dt", "em", "embed", "font",
		"h1", "h2", "h3", "h4", "h5", "h6", "head", "hr", "i", "img", "li", "listing", "menu", "meta", "nobr",
		"ol", "p", "pre", "ruby", "s", "small", "span", "strong", "strike", "sub", "sup", "table", "tt", "u", "ul", "var",
		"desc", "foreignobject", "annotation-xml", "mi", "mn", "mo", "ms", "mtext":
		return true
	}
	return false
}

// isRawTextTag: the elements whose content the tokenizer reads as text.
func isRawTextTag(name string) bool {
	switch name {
	case "iframe", "noembed", "noframes", "noscript", "plaintext", "script", "style", "textarea", "title", "xmp":
		return true
	}
	return false
}

// isKeptWhenDeep: void elements have no content to replace them with, and the
// converter writes the others as inline code.
func isKeptWhenDeep(name string) bool {
	switch name {
	case "area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr",
		"code", "kbd", "samp", "tt", "var":
		return true
	}
	return false
}

// isIgnoredTag: the elements the converter drops with their content. They are
// removed first, or unwrapping one would show it.
func isIgnoredTag(name string) bool {
	switch name {
	case "head", "script", "style", "link", "meta", "iframe", "noscript", "input", "textarea":
		return true
	}
	return false
}
