package materialize

import (
	"bytes"
	"regexp"
	"sort"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/parser"
	"github.com/yuin/goldmark/text"
	"github.com/yuin/goldmark/util"
)

// maxMarkdownWork bounds the work goldmark repeats over the same input during
// one parse. A unit is about one byte or node visited.
const maxMarkdownWork = 64 << 20

var markdownWorkKey = parser.NewContextKey()

// markdownWork is one parse's spending. delimiters and brackets describe the
// block whose inlines are being parsed.
type markdownWork struct {
	spent      int
	delimiters int
	brackets   []openBracket
}

// openBracket is an unclosed '[' or '![': its source offset and how many
// delimiters preceded it.
type openBracket struct{ start, delimiters int }

// markdownWorkExceeded is the panic value that ends an over-budget parse.
type markdownWorkExceeded struct{}

func markdownWorkOf(pc parser.Context) *markdownWork {
	return pc.ComputeIfAbsent(markdownWorkKey, func() any { return &markdownWork{} }).(*markdownWork)
}

func (w *markdownWork) charge(n int) {
	w.spent += max(n, 0)
	if w.spent > maxMarkdownWork {
		panic(markdownWorkExceeded{})
	}
}

// parseMarkdown returns the parsed document, or ok false when the source
// exceeds a parser limit.
func parseMarkdown(markdown goldmark.Markdown, source []byte) (root ast.Node, ok bool) {
	defer func() {
		if r := recover(); r != nil {
			if _, exceeded := r.(markdownWorkExceeded); !exceeded {
				panic(r)
			}
			root, ok = nil, false
		}
	}()
	pc := parser.NewContext()
	root = markdown.Parser().Parse(text.NewReader(source), parser.WithContext(pc))
	return root, pc.Get(blockLimitExceeded) == nil
}

// meteredInlineParser charges an inline parser for the work it can repeat at
// every trigger in a block.
type meteredInlineParser struct{ parser.InlineParser }

func (p meteredInlineParser) Parse(parent ast.Node, block text.Reader, pc parser.Context) ast.Node {
	work := markdownWorkOf(pc)
	line, segment := block.PeekLine()
	closing := line[0] == ']'
	if n := len(work.brackets); closing && n > 0 {
		open := work.brackets[n-1]
		work.brackets = work.brackets[:n-1]
		// The link parser searches everything inside the brackets for a
		// link; each node there covers at least one source byte.
		work.charge(segment.Start - open.start)
		if work.delimiters > open.delimiters {
			// ProcessDelimiters can walk back over every earlier sibling.
			work.charge(parent.ChildCount())
		}
	}
	node := p.InlineParser.Parse(parent, &meteredReader{block, work, parent, closing}, pc)
	switch n := node.(type) {
	case nil:
		return nil
	case *parser.Delimiter:
		work.delimiters++
		if n.CanClose {
			// The search for its opener can visit every earlier delimiter.
			work.charge(work.delimiters)
		}
	case *ast.Link:
		// References share one destination, which the converter copies.
		work.charge(len(n.Destination))
	case *ast.Image:
		work.charge(len(n.Destination))
	}
	if line[0] == '[' || bytes.HasPrefix(line, []byte("![")) {
		work.brackets = append(work.brackets, openBracket{segment.Start, work.delimiters})
	}
	return node
}

// CloseBlock runs after a block's delimiters are processed.
func (p meteredInlineParser) CloseBlock(parent ast.Node, block text.Reader, pc parser.Context) {
	if closer, ok := p.InlineParser.(parser.CloseBlocker); ok {
		closer.CloseBlock(parent, block, pc)
	}
	work := markdownWorkOf(pc)
	work.delimiters, work.brackets = 0, work.brackets[:0]
}

// meteredReader charges the reads an inline parser can repeat when it fails
// and goldmark resumes just after the trigger.
type meteredReader struct {
	text.Reader
	work    *markdownWork
	parent  ast.Node
	closing bool // the trigger is ']'
}

func (r *meteredReader) Advance(n int) {
	r.work.charge(n)
	r.Reader.Advance(n)
}

// AdvanceLine includes the node a code span keeps for each line it scans.
func (r *meteredReader) AdvanceLine() {
	_, segment := r.Position()
	r.work.charge(segment.Len() + 64)
	r.Reader.AdvanceLine()
}

// PeekLine charges the scan of a <destination>, which moves the reader only
// when it finds the closing '>'.
func (r *meteredReader) PeekLine() ([]byte, text.Segment) {
	line, segment := r.Reader.PeekLine()
	if r.closing && len(line) > 0 && line[0] == '<' {
		i := 1
		for i < len(line) && (line[i] != '>' || line[i-1] == '\\') {
			i++
		}
		r.work.charge(i)
	}
	return line, segment
}

// Value charges for goldmark's search for the segment's line, which starts
// from the block's last line. Four line visits cost about one unit.
func (r *meteredReader) Value(segment text.Segment) []byte {
	lines := r.parent.Lines()
	after := sort.Search(lines.Len(), func(i int) bool { return lines.At(i).Start > segment.Start })
	r.work.charge(segment.Len() + (lines.Len()-after)/4)
	return r.Reader.Value(segment)
}

// ReadRune feeds Match; a regexp step costs far more than a byte scan.
func (r *meteredReader) ReadRune() (rune, int, error) {
	r.work.charge(16)
	return r.Reader.ReadRune()
}

// Match is goldmark's matchReader reading through ReadRune above.
func (r *meteredReader) Match(reg *regexp.Regexp) bool {
	line, segment := r.Position()
	match := reg.FindReaderSubmatchIndex(r)
	r.SetPosition(line, segment)
	if match == nil {
		return false
	}
	r.Reader.Advance(match[1] - match[0])
	return true
}

// tildeRunParser skips the tildes inside a run: goldmark's parser rescans the
// rest of the run at each one before rejecting it.
type tildeRunParser struct{ parser.InlineParser }

func (p tildeRunParser) Parse(parent ast.Node, block text.Reader, pc parser.Context) ast.Node {
	if block.PrecendingCharacter() == '~' {
		return nil
	}
	return p.InlineParser.Parse(parent, block, pc)
}

// meteredTableTransformer charges for the cells goldmark allocates (about 190
// bytes each) when it pads every row to the delimiter row's width.
type meteredTableTransformer struct{ parser.ParagraphTransformer }

func (t meteredTableTransformer) Transform(node *ast.Paragraph, reader text.Reader, pc parser.Context) {
	lines := node.Lines()
	cells := 0
	for i := 1; i < lines.Len(); i++ {
		segment := lines.At(i)
		line := segment.Value(reader.Source())
		if bytes.ContainsFunc(line, func(c rune) bool { return c != '|' && c != '-' && c != ':' && !util.IsSpaceRune(c) }) {
			continue
		}
		cells = max(cells, (bytes.Count(line, []byte("|"))+1)*(lines.Len()-i))
	}
	markdownWorkOf(pc).charge(256 * cells)
	t.ParagraphTransformer.Transform(node, reader, pc)
}

// meteredReferenceTransformer charges for the line searches behind a label or
// title that spans lines (see meteredReader.Value), about half the lines
// squared, and for each definition's pass over the paragraph's lines.
type meteredReferenceTransformer struct{ parser.ParagraphTransformer }

func (t meteredReferenceTransformer) Transform(node *ast.Paragraph, reader text.Reader, pc parser.Context) {
	lines := node.Lines()
	first := lines.At(0)
	if bytes.HasPrefix(util.TrimLeftSpace(first.Value(reader.Source())), []byte("[")) {
		markdownWorkOf(pc).charge(lines.Len() * lines.Len() / 8)
	}
	t.ParagraphTransformer.Transform(node, reader, meteredReferenceContext{pc, lines.Len()})
}

type meteredReferenceContext struct {
	parser.Context
	lines int
}

func (c meteredReferenceContext) AddReference(reference parser.Reference) {
	markdownWorkOf(c.Context).charge(c.lines)
	c.Context.AddReference(reference)
}
