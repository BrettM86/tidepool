package materialize

import (
	"bytes"
	"regexp"

	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/parser"
	"github.com/yuin/goldmark/text"
	"github.com/yuin/goldmark/util"
)

// Lemmy (and PieFed) spell spoilers with the markdown-it-container syntax,
// which is not CommonMark and which goldmark therefore leaves as paragraph
// text:
//
//	::: spoiler Bonus Panel
//	![](https://lemmy.world/pictrs/image/….jpeg)
//	:::
//
// Lemmy renders that to <details><summary>Bonus Panel</summary>…</details>,
// and social.coves.richtext.facet has a matching #spoiler feature whose
// optional `reason` is exactly the container title. Without a parser the
// marker lines leak into the canonical plaintext AND the hidden content
// renders revealed — so this file teaches goldmark the container as a real
// block, and richtext.go maps it onto the facet.
//
// The fence is three or more colons; a container closes on the first
// all-colon line at least as long as its opener, or at end of input. Nesting
// falls out of goldmark's innermost-first close order rather than
// markdown-it's longer-fence rule — Lemmy authors do not nest spoilers, and
// the degradation (inner closes first) keeps every range well-formed.
const spoilerParserPriority = 750 // between FencedCodeBlock (700) and Blockquote (800)

// Each nested list costs two levels (list and item). Goldmark also keeps
// a lineStat for every open block on every line, including blank lines.
// Bound those visits separately: 256K container entries occupy 6 MiB on
// 64-bit hosts, before slice growth and the leaf blocks' own entries.
const (
	maxBlockDepth  = 64
	maxBlockVisits = 256 << 10
)

var (
	blockVisitsKey     = parser.NewContextKey()
	blockLimitExceeded = parser.NewContextKey()
)

// spoilerOpenRe matches an opening fence, capturing the colon run and the
// optional title. `\b` after the container name keeps ":::spoilered" from
// opening a spoiler; a bare "::: spoiler" (no title) is valid and titleless.
var spoilerOpenRe = regexp.MustCompile(`^(:{3,})[ \t]*spoiler\b[ \t]*(.*?)[ \t]*$`)

var kindSpoiler = ast.NewNodeKind("LemmySpoiler")

// spoilerNode is a parsed `::: spoiler` container. fence records the opening
// colon run so the matching close can require at least as many.
type spoilerNode struct {
	ast.BaseBlock
	Reason string
	fence  int
}

func (n *spoilerNode) Kind() ast.NodeKind { return kindSpoiler }

func (n *spoilerNode) Dump(source []byte, level int) {
	ast.DumpHelper(n, source, level, map[string]string{"Reason": n.Reason}, nil)
}

// spoilerBlockParser parses the container as a child-bearing block, so its
// contents keep their normal markdown structure (images, emphasis, lists).
type spoilerBlockParser struct{}

func (spoilerBlockParser) Trigger() []byte { return []byte{':'} }

func (spoilerBlockParser) Open(parent ast.Node, reader text.Reader, pc parser.Context) (ast.Node, parser.State) {
	line, _ := reader.PeekLine()
	pos := pc.BlockOffset()
	if pos < 0 {
		return nil, parser.NoChildren
	}
	m := spoilerOpenRe.FindSubmatch(util.TrimRightSpace(line[pos:]))
	if m == nil {
		return nil, parser.NoChildren
	}
	// The fence line is metadata, not content: consume it whole so the title
	// never reaches the plaintext (it becomes the facet's `reason`).
	reader.AdvanceToEOL()
	return &spoilerNode{Reason: string(m[2]), fence: len(m[1])}, parser.HasChildren
}

func (spoilerBlockParser) Continue(node ast.Node, reader text.Reader, pc parser.Context) parser.State {
	spoiler, ok := node.(*spoilerNode)
	if !ok {
		return parser.Close
	}
	line, _ := reader.PeekLine()
	// Mirror the fenced-code rule: a 4-space indent makes the line content,
	// not a fence.
	if w, pos := util.IndentWidth(line, reader.LineOffset()); w < 4 {
		i := pos
		for ; i < len(line) && line[i] == ':'; i++ {
		}
		if i-pos >= spoiler.fence && util.IsBlank(line[i:]) {
			reader.AdvanceToEOL()
			return parser.Close
		}
	}
	return parser.Continue | parser.HasChildren
}

func (spoilerBlockParser) Close(node ast.Node, reader text.Reader, pc parser.Context) {}

func (spoilerBlockParser) CanInterruptParagraph() bool { return true }

func (spoilerBlockParser) CanAcceptIndentedLine() bool { return false }

// PyLova spells an inline spoiler two ways: Reddit's `>!secret!<` and
// Telegram's `||secret||`. PyLova rewrites them with `>!\s?(.+?)\s?!<` and
// markdown2's tg-spoiler `\|\|\s?(.+?)\s?\|\|`. The `>!` pass skips only HTML
// `<code>`, so it also rewrites inside markdown code, which Tidepool keeps
// literal on purpose (as tg-spoiler does). For both forms the pair must close
// on the same line, the first close wins, one space or tab inside each
// delimiter is trimmed, and markup inside still renders. Goldmark sees the
// delimiters as two inline markers; `||` is both opener and closer, closing a
// pending same-line `||` opener and otherwise opening. Each form keeps its own
// pending opener, so a `>!` never closes with `||`.
// redditSpoilerTransformer then wraps the nodes between a same-parent pair
// into a redditSpoilerNode, which renders as a reason-less spoiler facet. A
// marker left unpaired (unclosed, split across lines, or separated by
// emphasis) renders as its literal source.
const redditSpoilerParserPriority = 150 // before Link (200), which also triggers on '!'; nothing else triggers on '|'

// redditSpoilerLineRe is a line PyLova turns into a spoiler rather than
// leaving `>` to open a blockquote.
var redditSpoilerLineRe = regexp.MustCompile(`^>![ \t]?.+?!<`)

var (
	kindRedditSpoiler       = ast.NewNodeKind("RedditSpoiler")
	kindRedditSpoilerMarker = ast.NewNodeKind("RedditSpoilerMarker")
	redditSpoilerOpenKey    = parser.NewContextKey()
	telegramSpoilerOpenKey  = parser.NewContextKey()
)

var (
	redditSpoilerParser   = inlineSpoilerParser{open: []byte(">!"), close: []byte("!<"), key: redditSpoilerOpenKey}
	telegramSpoilerParser = inlineSpoilerParser{open: []byte("||"), close: []byte("||"), key: telegramSpoilerOpenKey}
)

// redditSpoilerNode holds a paired spoiler's inline children.
type redditSpoilerNode struct{ ast.BaseInline }

func (n *redditSpoilerNode) Kind() ast.NodeKind { return kindRedditSpoiler }

func (n *redditSpoilerNode) Dump(source []byte, level int) {
	ast.DumpHelper(n, source, level, nil, nil)
}

// redditSpoilerMarker is one delimiter. Segment covers the consumed source
// (an opener includes its trimmed whitespace); an opener's lineEnd is where
// its source line stops; a closer's open names the opener it matched at
// parse time.
type redditSpoilerMarker struct {
	ast.BaseInline
	Segment text.Segment
	lineEnd int
	open    *redditSpoilerMarker
}

func (n *redditSpoilerMarker) Kind() ast.NodeKind { return kindRedditSpoilerMarker }

func (n *redditSpoilerMarker) Dump(source []byte, level int) {
	ast.DumpHelper(n, source, level, nil, nil)
}

// inlineSpoilerParser parses one inline spoiler form's delimiters. key holds
// that form's pending opener, so the forms never pair with each other.
type inlineSpoilerParser struct {
	open, close []byte
	key         parser.ContextKey
}

func (p inlineSpoilerParser) Trigger() []byte {
	if p.open[0] == p.close[0] {
		return []byte{p.open[0]}
	}
	return []byte{p.open[0], p.close[0]}
}

func (p inlineSpoilerParser) Parse(parent ast.Node, block text.Reader, pc parser.Context) ast.Node {
	line, seg := block.PeekLine()
	pending, _ := pc.Get(p.key).(*redditSpoilerMarker)
	sameLine := pending != nil && redditSpoilerOpenerOnLine(pending.Parent(), parent, pending.lineEnd, seg.Start)
	// The closer is checked first so a delimiter that is both closes a
	// pending same-line opener before it could open a new one.
	switch {
	case bytes.HasPrefix(line, p.close) && sameLine && seg.Start > pending.Segment.Stop:
		block.Advance(len(p.close))
		pc.Set(p.key, nil)
		return &redditSpoilerMarker{Segment: text.NewSegment(seg.Start, seg.Start+len(p.close)), open: pending}
	case bytes.HasPrefix(line, p.close) && sameLine && seg.Start == pending.Segment.Stop:
		// An empty pair is literal text. Clearing the opener keeps it from
		// capturing a later delimiter on the line.
		block.Advance(len(p.close))
		pc.Set(p.key, nil)
		return ast.NewTextSegment(text.NewSegment(seg.Start, seg.Start+len(p.close)))
	case bytes.HasPrefix(line, p.open):
		n := len(p.open)
		if n < len(line) && (line[n] == ' ' || line[n] == '\t') {
			n++
		}
		block.Advance(n)
		open := &redditSpoilerMarker{Segment: text.NewSegment(seg.Start, seg.Start+n), lineEnd: seg.Stop}
		if !sameLine { // the earlier same-line opener keeps first claim
			pc.Set(p.key, open)
		}
		return open
	}
	return nil
}

// redditSpoilerOpenerOnLine reports whether a pending opener can still pair
// with a trigger at triggerStart: both share a parent and the trigger sits
// before the end of the opener's source line. It compares the opener's
// recorded line end instead of rescanning source, so each trigger costs O(1).
func redditSpoilerOpenerOnLine(openerParent, parent ast.Node, openerLineEnd, triggerStart int) bool {
	return openerParent != nil && openerParent == parent && triggerStart < openerLineEnd
}

// redditSpoilerTransformer wraps each paired opener/closer that still share
// a parent after emphasis processing.
type redditSpoilerTransformer struct{}

func (redditSpoilerTransformer) Transform(doc *ast.Document, reader text.Reader, pc parser.Context) {
	var closers []*redditSpoilerMarker
	_ = ast.Walk(doc, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if m, ok := n.(*redditSpoilerMarker); ok && entering && m.open != nil {
			closers = append(closers, m)
		}
		return ast.WalkContinue, nil
	})
	for _, closer := range closers {
		parent := closer.Parent()
		if closer.open.Parent() != parent {
			continue
		}
		spoiler := &redditSpoilerNode{}
		for n := closer.open.NextSibling(); n != closer; {
			next := n.NextSibling()
			spoiler.AppendChild(spoiler, n)
			n = next
		}
		if t, ok := spoiler.LastChild().(*ast.Text); ok && t.Segment.Len() > 0 {
			if b := reader.Source()[t.Segment.Stop-1]; b == ' ' || b == '\t' {
				t.Segment = t.Segment.WithStop(t.Segment.Stop - 1)
			}
		}
		parent.ReplaceChild(parent, closer.open, spoiler)
		parent.RemoveChild(parent, closer)
	}
}

// redditSpoilerBlockquoteParser is goldmark's blockquote parser, except that
// a line PyLova reads as a closed spoiler neither opens nor continues a quote.
type redditSpoilerBlockquoteParser struct{ parser.BlockParser }

func (p redditSpoilerBlockquoteParser) Open(parent ast.Node, reader text.Reader, pc parser.Context) (ast.Node, parser.State) {
	// goldmark sets BlockOffset for the current line just before Open.
	line, _ := reader.PeekLine()
	if pos := pc.BlockOffset(); pos >= 0 && redditSpoilerLineRe.Match(line[pos:]) {
		return nil, parser.NoChildren
	}
	return p.BlockParser.Open(parent, reader, pc)
}

func (p redditSpoilerBlockquoteParser) Continue(node ast.Node, reader text.Reader, pc parser.Context) parser.State {
	// BlockOffset is stale here (goldmark sets it only when opening blocks),
	// so measure the indent of the current line, as blockquoteParser does.
	line, _ := reader.PeekLine()
	if w, pos := util.IndentWidth(line, reader.LineOffset()); w < 4 && pos < len(line) && redditSpoilerLineRe.Match(line[pos:]) {
		return parser.Close
	}
	return p.BlockParser.Continue(node, reader, pc)
}

type boundedContainer struct{ parser.BlockParser }

func (p boundedContainer) Open(parent ast.Node, reader text.Reader, pc parser.Context) (ast.Node, parser.State) {
	// A trigger such as a digit need not actually open a list.
	node, state := p.BlockParser.Open(parent, reader, pc)
	if node == nil {
		return nil, state
	}
	// OpenedBlocks can still include siblings that are being closed.
	for depth := 1; parent.Parent() != nil; parent = parent.Parent() {
		if depth == maxBlockDepth {
			abortBlockParse(reader, pc)
			return nil, parser.NoChildren
		}
		depth++
	}
	return node, state
}

func (p boundedContainer) Continue(node ast.Node, reader text.Reader, pc parser.Context) parser.State {
	visits, _ := pc.Get(blockVisitsKey).(*int)
	if visits == nil {
		visits = new(int)
		pc.Set(blockVisitsKey, visits)
	}
	*visits++
	if *visits > maxBlockVisits {
		abortBlockParse(reader, pc)
		return parser.Close
	}
	return p.BlockParser.Continue(node, reader, pc)
}

// Let Goldmark close pending blocks normally, then discard the partial tree.
func abortBlockParse(reader text.Reader, pc parser.Context) {
	pc.Set(blockLimitExceeded, true)
	line, _ := reader.Position()
	end := len(reader.Source())
	reader.SetPosition(line, text.NewSegment(end, end))
}

func richTextBlockParsers() []util.PrioritizedValue {
	parsers := parser.DefaultBlockParsers()
	for i, p := range parsers {
		switch p.Value {
		case parser.NewBlockquoteParser():
			parsers[i].Value = boundedContainer{redditSpoilerBlockquoteParser{parser.NewBlockquoteParser()}}
		case parser.NewListParser():
			parsers[i].Value = boundedContainer{parser.NewListParser()}
		case parser.NewListItemParser():
			parsers[i].Value = boundedContainer{parser.NewListItemParser()}
		}
	}
	return append(parsers, util.Prioritized(boundedContainer{spoilerBlockParser{}}, spoilerParserPriority))
}
