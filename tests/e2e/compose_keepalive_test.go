package e2e_test

// Untagged like compose_labels_test.go: a static check of the e2e stack's
// handle-tls Caddyfile and the Lemmy configs that needs neither Docker nor the
// network.

import (
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestComposeKeepalive_ProxiesToActixPeersDoNotReuseIdleConnections checks
// two hops to the actix-web servers in the stack (Lemmy 0.19, Lemmy 1.0,
// pict-rs 0.5), whose keep-alive is 5 seconds: every reverse_proxy in
// handle-tls's Caddyfile turns upstream keep-alive off, and each Lemmy reaches
// its pict-rs through a plain-HTTP handle-tls site (so through such a proxy)
// instead of with its own 90-second pool. Direct connections, such as
// Tidepool to Lemmy or Lemmy to Lemmy federation, are out of its scope.
func TestComposeKeepalive_ProxiesToActixPeersDoNotReuseIdleConnections(t *testing.T) {
	caddyfilePath := filepath.Join("..", "..", "e2e", "handle-tls", "Caddyfile")
	raw, err := os.ReadFile(caddyfilePath)
	if err != nil {
		t.Fatalf("read %s: %v", caddyfilePath, err)
	}
	sites := caddyExpandImports(t, caddyParse(t, string(raw)))

	t.Run("every reverse_proxy turns upstream keep-alive off", func(t *testing.T) {
		var proxies []caddyNode
		for _, site := range sites {
			proxies = append(proxies, caddyFind(site.children, "reverse_proxy")...)
		}
		if len(proxies) == 0 {
			t.Fatalf("found no reverse_proxy in %s", caddyfilePath)
		}
		for _, proxy := range proxies {
			if !caddyProxyKeepaliveOff(proxy) {
				t.Errorf("%s line %d: %s has no `transport http { keepalive off }`", caddyfilePath, proxy.line, strings.Join(proxy.words, " "))
			}
		}
	})

	pictrsBlock := regexp.MustCompile(`\bpictrs:\s*\{([^}]*)\}`)
	urlLine := regexp.MustCompile(`^url:\s*"([^"]*)"`)
	tests := []struct {
		configPath string
		upstream   string
	}{
		{configPath: filepath.Join("..", "..", "e2e", "lemmy", "lemmy.hjson"), upstream: "pictrs:8080"},
		{configPath: filepath.Join("..", "..", "e2e", "lemmy", "lemmy2.hjson"), upstream: "pictrs2:8080"},
		{configPath: filepath.Join("..", "..", "e2e", "lemmy10", "lemmy10.hjson"), upstream: "pictrs10:8080"},
	}
	for _, tc := range tests {
		t.Run(filepath.Base(tc.configPath)+" reaches pict-rs through handle-tls", func(t *testing.T) {
			config, err := os.ReadFile(tc.configPath)
			if err != nil {
				t.Fatalf("read %s: %v", tc.configPath, err)
			}
			block := pictrsBlock.FindSubmatch(config)
			if block == nil {
				t.Fatalf("%s has no pictrs { ... } block", tc.configPath)
			}
			// Only live lines count: hjson `#` and `//` line comments are skipped.
			var urls []string
			for _, line := range strings.Split(string(block[1]), "\n") {
				line = strings.TrimSpace(line)
				if strings.HasPrefix(line, "#") || strings.HasPrefix(line, "//") {
					continue
				}
				if match := urlLine.FindStringSubmatch(line); match != nil {
					urls = append(urls, match[1])
				}
			}
			if len(urls) != 1 {
				t.Fatalf("%s pictrs block has %d live url: lines %q; want exactly 1", tc.configPath, len(urls), urls)
			}
			pictrsURL := urls[0]
			parsed, err := url.Parse(pictrsURL)
			if err != nil {
				t.Fatalf("%s pictrs url %q: %v", tc.configPath, pictrsURL, err)
			}
			if parsed.Scheme != "http" || parsed.Hostname() != "handle-tls" || parsed.Port() == "" {
				t.Fatalf("%s pictrs url = %q; want http://handle-tls:<port>/ (a plain-HTTP handle-tls site proxying to %s)", tc.configPath, pictrsURL, tc.upstream)
			}
			port := parsed.Port()
			var proxied bool
			for _, site := range sites {
				if !caddySiteServesHTTPPort(site, port) {
					continue
				}
				for _, proxy := range caddyFind(site.children, "reverse_proxy") {
					if slices.Equal(proxy.words, []string{"reverse_proxy", tc.upstream}) || slices.Equal(proxy.words, []string{"reverse_proxy", "http://" + tc.upstream}) {
						proxied = true
					}
				}
			}
			if !proxied {
				t.Errorf("%s has no plain-HTTP site on port %s with exactly `reverse_proxy %s` (pictrs url %q)", caddyfilePath, port, tc.upstream, pictrsURL)
			}
		})
	}
}

// caddyNode is one Caddyfile directive (or site, snippet or global options
// block): its words on the opening line and the directives of its { } block.
type caddyNode struct {
	words    []string
	children []caddyNode
	line     int
}

// caddyParse reads Caddyfile text into a directive tree. As in Caddy, `{` and
// `}` are block delimiters only as whole words, and `#` starts a comment at
// the start of a word.
func caddyParse(t *testing.T, text string) []caddyNode {
	t.Helper()
	type token struct {
		word string
		line int
	}
	var tokens []token
	for i, line := range strings.Split(text, "\n") {
		for _, word := range strings.Fields(line) {
			if strings.HasPrefix(word, "#") {
				break
			}
			tokens = append(tokens, token{word: word, line: i + 1})
		}
		tokens = append(tokens, token{word: "\n", line: i + 1})
	}
	position := 0
	var parseBlock func(depth int) []caddyNode
	parseBlock = func(depth int) []caddyNode {
		var nodes []caddyNode
		var current *caddyNode
		flush := func() {
			if current != nil {
				nodes = append(nodes, *current)
				current = nil
			}
		}
		for position < len(tokens) {
			tok := tokens[position]
			position++
			switch tok.word {
			case "\n":
				flush()
			case "{":
				if current == nil {
					current = &caddyNode{line: tok.line}
				}
				current.children = parseBlock(depth + 1)
				flush()
			case "}":
				if depth == 0 {
					t.Fatalf("Caddyfile line %d: unmatched }", tok.line)
				}
				flush()
				return nodes
			default:
				if current == nil {
					current = &caddyNode{line: tok.line}
				}
				current.words = append(current.words, tok.word)
			}
		}
		if depth != 0 {
			t.Fatalf("Caddyfile: unclosed {")
		}
		flush()
		return nodes
	}
	return parseBlock(0)
}

// caddyExpandImports returns the top-level sites (snippets dropped) with every
// `import <snippet> [args...]` replaced by the snippet's directives, its
// {args[N]} placeholders filled in.
func caddyExpandImports(t *testing.T, top []caddyNode) []caddyNode {
	t.Helper()
	snippets := map[string][]caddyNode{}
	var sites []caddyNode
	for _, node := range top {
		if len(node.words) == 1 && strings.HasPrefix(node.words[0], "(") && strings.HasSuffix(node.words[0], ")") {
			snippets[strings.Trim(node.words[0], "()")] = node.children
			continue
		}
		sites = append(sites, node)
	}
	var expand func(nodes []caddyNode, depth int) []caddyNode
	expand = func(nodes []caddyNode, depth int) []caddyNode {
		if depth > 10 {
			t.Fatalf("Caddyfile: import nesting deeper than 10")
		}
		var out []caddyNode
		for _, node := range nodes {
			if len(node.words) >= 2 && node.words[0] == "import" {
				body, ok := snippets[node.words[1]]
				if !ok {
					t.Fatalf("Caddyfile line %d: import of unknown snippet %q", node.line, node.words[1])
				}
				out = append(out, expand(caddySubstituteArgs(body, node.words[2:]), depth+1)...)
				continue
			}
			node.children = expand(node.children, depth)
			out = append(out, node)
		}
		return out
	}
	return expand(sites, 0)
}

func caddySubstituteArgs(nodes []caddyNode, args []string) []caddyNode {
	out := make([]caddyNode, 0, len(nodes))
	for _, node := range nodes {
		words := make([]string, len(node.words))
		for i, word := range node.words {
			for n, arg := range args {
				word = strings.ReplaceAll(word, "{args["+strconv.Itoa(n)+"]}", arg)
			}
			words[i] = word
		}
		out = append(out, caddyNode{words: words, children: caddySubstituteArgs(node.children, args), line: node.line})
	}
	return out
}

// caddyFind returns every directive named name in nodes, at any depth.
func caddyFind(nodes []caddyNode, name string) []caddyNode {
	var found []caddyNode
	for _, node := range nodes {
		if len(node.words) > 0 && node.words[0] == name {
			found = append(found, node)
		}
		found = append(found, caddyFind(node.children, name)...)
	}
	return found
}

// caddyProxyKeepaliveOff reports whether a reverse_proxy's own block has
// `transport http { keepalive off }`.
func caddyProxyKeepaliveOff(proxy caddyNode) bool {
	for _, transport := range proxy.children {
		if !slices.Equal(transport.words, []string{"transport", "http"}) {
			continue
		}
		for _, option := range transport.children {
			if slices.Equal(option.words, []string{"keepalive", "off"}) {
				return true
			}
		}
	}
	return false
}

// caddySiteServesHTTPPort reports whether a site's addresses include a
// plain-HTTP listener on port that answers the host handle-tls. Only an
// explicit http:// scheme counts (`http://:<port>` or
// `http://handle-tls:<port>`): Caddy may serve a bare `handle-tls:<port>` or
// `:<port>` over TLS.
func caddySiteServesHTTPPort(site caddyNode, port string) bool {
	for _, word := range site.words {
		address := strings.TrimSuffix(word, ",")
		if address == "http://:"+port || address == "http://handle-tls:"+port {
			return true
		}
	}
	return false
}
