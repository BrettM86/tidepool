package materialize

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/rivo/uniseg"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/nodeinfo"
	"tidepool/internal/store"
)

// The body limits a bridged record is truncated to follow its lexicon:
// community.postv2 allows 50000 graphemes / 500000 bytes, the deprecated
// community.post keeps 10000 / 100000. A comment body is truncated well under
// the comment lexicon's 10000 graphemes.

const limitsFamilyEmoji = "\U0001F468\u200d\U0001F469\u200d\U0001F467\u200d\U0001F466" // one grapheme, 25 bytes

func limitsPage(t *testing.T, body string) map[string]any {
	t.Helper()
	return map[string]any{
		"type":         "Page",
		"id":           "https://lemmy.example/post/1",
		"attributedTo": "https://lemmy.example/u/alice",
		"name":         "A title",
		"published":    "2026-10-01T12:00:00Z",
		"source":       map[string]any{"content": body, "mediaType": "text/markdown"},
	}
}

// notFoundTransport answers every request 404: the origin publishes no
// nodeinfo.
type notFoundTransport struct{}

func (notFoundTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: r}, nil
}

// emptyInstances is a store.InstanceDiscovery with no rows that stores
// nothing.
type emptyInstances struct{}

func (emptyInstances) Get(context.Context, string) (*store.Instance, error) {
	return nil, errors.NewNotFoundError("instance", "")
}

func (emptyInstances) RecordSoftware(context.Context, string, string, string, string, time.Time) error {
	return nil
}

func (emptyInstances) RecordFetchFailure(context.Context, string, time.Time) error { return nil }

// limitsMaterializer is a Materializer with only the nodeinfo cache the
// record builders read; the origin's nodeinfo is unreadable.
func limitsMaterializer(t *testing.T) *Materializer {
	t.Helper()
	fetcher, err := nodeinfo.NewFetcher(&http.Client{Transport: notFoundTransport{}}, "tidepool-test")
	require.NoError(t, err)
	cache, err := nodeinfo.NewCache(nodeinfo.CacheOptions{Fetcher: fetcher, Store: emptyInstances{}})
	require.NoError(t, err)
	return &Materializer{software: cache}
}

func postV2Content(t *testing.T, body string) string {
	t.Helper()
	page := mustObject(t, limitsPage(t, body))
	author := &store.BridgedActor{APActorID: "https://lemmy.example/u/alice"}
	record, _, err := limitsMaterializer(t).postV2Record(context.Background(), page, "did:plc:community", author, nil)
	require.NoError(t, err)
	content, _ := record["content"].(string)
	return content
}

func TestBuildPostV2Record_BodyWithinThePostLimitIsKeptWhole(t *testing.T) {
	for name, body := range map[string]string{
		"20000 graphemes":             strings.Repeat("a", 20000),
		"50000 graphemes":             strings.Repeat("a", 50000),
		"300000 bytes in 12000 emoji": strings.Repeat(limitsFamilyEmoji, 12000),
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, body, postV2Content(t, body))
		})
	}
}

func TestBuildPostV2Record_BodyOverThePostLimitIsTruncated(t *testing.T) {
	for name, body := range map[string]string{
		"50001 graphemes":             strings.Repeat("a", 50001),
		"500025 bytes in 20001 emoji": strings.Repeat(limitsFamilyEmoji, 20001),
	} {
		t.Run(name, func(t *testing.T) {
			content := postV2Content(t, body)
			require.NotEmpty(t, content)
			assert.NotEqual(t, body, content)
			assert.LessOrEqual(t, uniseg.GraphemeClusterCount(content), 50000)
			assert.LessOrEqual(t, len(content), 500000)
		})
	}
}

func TestBuildPostRecord_LegacyBodyKeepsTheDeprecatedPostLimit(t *testing.T) {
	page := mustObject(t, limitsPage(t, strings.Repeat("a", 20000)))
	record, err := limitsMaterializer(t).buildPostRecord(context.Background(), page, "did:plc:community", "did:plc:alice")
	require.NoError(t, err)
	content, _ := record["content"].(string)
	require.NotEmpty(t, content)
	assert.LessOrEqual(t, uniseg.GraphemeClusterCount(content), 10000)
	assert.LessOrEqual(t, len(content), 100000)
}

func TestMarkdownLimitSkipsLegacyPostAndComment(t *testing.T) {
	m := limitsMaterializer(t)
	doc := limitsPage(t, strings.Repeat(">", 65)+"deep")
	record, err := m.buildPostRecord(context.Background(), mustObject(t, doc), "did:plc:community", "did:plc:alice")
	require.Nil(t, record)
	require.True(t, IsSkip(err))
	require.ErrorIs(t, err, ErrMarkdownLimit)

	doc["type"], doc["id"], doc["inReplyTo"] = "Note", "https://lemmy.example/comment/1", doc["id"]
	draft, err := m.draftComment(mustObject(t, doc), "")
	require.Nil(t, draft)
	require.True(t, IsSkip(err))
	require.ErrorIs(t, err, ErrMarkdownLimit)
}

func TestDraftComment_BodyOverTheCommentLimitIsTruncated(t *testing.T) {
	note := mustObject(t, map[string]any{
		"type":         "Note",
		"id":           "https://lemmy.example/comment/1",
		"attributedTo": "https://lemmy.example/u/alice",
		"inReplyTo":    "https://lemmy.example/post/1",
		"published":    "2026-10-01T12:00:00Z",
		"source":       map[string]any{"content": strings.Repeat("a", 10001), "mediaType": "text/markdown"},
	})
	draft, err := (&Materializer{}).draftComment(note, "")
	require.NoError(t, err)
	require.NotEmpty(t, draft.body)
	assert.LessOrEqual(t, uniseg.GraphemeClusterCount(draft.body), 3000)
	assert.LessOrEqual(t, len(draft.body), 30000)
}

// TestFacetCapNeverExposesSpoilerText: a body with more than 200 facets must
// not store a spoiler's hidden text without a covering spoiler facet, must
// stay within the lexicon's facet caps, and must log the drop once with the
// object's AP id, the dropped and kept counts, and no body text. A body under
// the cap logs nothing.
func TestFacetCapNeverExposesSpoilerText(t *testing.T) {
	bolds := func(n int) string { return strings.Repeat("**b** ", n) + "\n\n" }
	var many strings.Builder
	var manyHidden []string
	for i := range 250 {
		hidden := fmt.Sprintf("HIDDEN%03d", i)
		manyHidden = append(manyHidden, hidden)
		fmt.Fprintf(&many, "::: spoiler TITLEWORD\n%s\n:::\n\n", hidden)
	}
	// PyLova's ||…|| spoilers come from the platform-selected renderer and
	// must win the cap the same way.
	var manyTelegram strings.Builder
	for _, hidden := range manyHidden {
		fmt.Fprintf(&manyTelegram, "||%s||\n\n", hidden)
	}
	// A fully bold spoiler body merges into one facet whose features are
	// [bold, spoiler]: the spoiler is not the facet's first feature.
	cases := []struct {
		name, id, body        string
		platform              string
		comment               bool
		hidden                []string
		wantDropped, wantKept int
	}{
		{"post bolds then spoiler", "https://lemmy.example/post/71", bolds(250) + "::: spoiler TITLEWORD\nSECRETPAYLOAD\n:::", "", false, []string{"SECRETPAYLOAD"}, 51, 200},
		{"post spoilers alone over the cap", "https://lemmy.example/post/72", many.String(), "", false, manyHidden, 50, 200},
		{"comment bolds then spoiler", "https://lemmy.example/comment/73", bolds(220) + "::: spoiler TITLEWORD\nSECRETPAYLOAD\n:::", "", true, []string{"SECRETPAYLOAD"}, 21, 200},
		{"post bolds then fully bold spoiler", "https://lemmy.example/post/74", bolds(250) + "::: spoiler TITLEWORD\n**SECRETPAYLOAD**\n:::", "", false, []string{"SECRETPAYLOAD"}, 51, 200},
		{"comment bolds then fully bold spoiler", "https://lemmy.example/comment/75", bolds(220) + "::: spoiler TITLEWORD\n**SECRETPAYLOAD**\n:::", "", true, []string{"SECRETPAYLOAD"}, 21, 200},
		{"post under the cap", "https://lemmy.example/post/76", bolds(3) + "::: spoiler TITLEWORD\nSECRETPAYLOAD\n:::", "", false, []string{"SECRETPAYLOAD"}, 0, 4},
		{"pylova post bolds then telegram spoiler", "https://lemmy.example/post/77", bolds(250) + "||SECRETPAYLOAD||", pylovaPlatform, false, []string{"SECRETPAYLOAD"}, 51, 200},
		{"pylova comment bolds then telegram spoiler", "https://lemmy.example/comment/78", bolds(220) + "||SECRETPAYLOAD||", pylovaPlatform, true, []string{"SECRETPAYLOAD"}, 21, 200},
		{"pylova post telegram spoilers alone over the cap", "https://lemmy.example/post/79", manyTelegram.String(), pylovaPlatform, false, manyHidden, 50, 200},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			m := &Materializer{logger: slog.New(slog.NewTextHandler(&logs, nil))}
			var content string
			var facets []any
			if tc.comment {
				draft, err := m.draftComment(mustObject(t, map[string]any{
					"type": "Note", "id": tc.id, "attributedTo": "https://lemmy.example/u/alice",
					"inReplyTo": "https://lemmy.example/post/1", "published": "2026-10-01T12:00:00Z",
					"source": map[string]any{"content": tc.body, "mediaType": "text/markdown"},
				}), tc.platform)
				require.NoError(t, err)
				// The cap drop is logged once the comment's images are placed.
				facets, _, err = m.placeCommentImages(context.Background(), tc.id, mediaTarget{},
					draft.facets, draft.placements, draft.dropped)
				require.NoError(t, err)
				content = draft.body
			} else {
				doc := limitsPage(t, tc.body)
				doc["id"] = tc.id
				record := map[string]any{}
				text, err := m.postContent(mustObject(t, doc), tc.platform, record, 10000, 100000)
				require.NoError(t, err)
				m.placeInlineImages(record, text, nil)
				content, _ = record["content"].(string)
				facets, _ = record["facets"].([]any)
			}
			require.NotEmpty(t, content)

			assert.LessOrEqual(t, len(facets), 200)
			for _, f := range facets {
				assert.LessOrEqual(t, len(facetFeatures(t, f)), 20)
			}
			exposed := exposedText(t, content, facets, tc.hidden...)

			assert.Empty(t, exposed, "hidden text stored without a covering spoiler facet")

			assert.Len(t, facets, tc.wantKept)
			if tc.wantDropped == 0 {
				assert.Empty(t, logs.String(), "nothing dropped, so nothing logged")
				return
			}
			lines := strings.FieldsFunc(logs.String(), func(r rune) bool { return r == '\n' })
			require.Len(t, lines, 1, "want exactly one drop log line, got %q", logs.String())
			assert.Contains(t, lines[0], tc.id)
			assert.Contains(t, lines[0], fmt.Sprintf("dropped=%d kept=%d", tc.wantDropped, tc.wantKept))
			for _, bodyText := range []string{"HIDDEN", "SECRETPAYLOAD", "TITLEWORD", "b b"} {
				assert.NotContains(t, lines[0], bodyText, "the drop log must carry no body text")
			}
		})
	}
}

// exposedText lists the occurrences of hidden strings that no spoiler facet
// covers, as text@byteOffset.
func exposedText(t *testing.T, content string, facets []any, hidden ...string) []string {
	t.Helper()
	var exposed []string
	for _, text := range hidden {
		for offset := 0; ; {
			i := strings.Index(content[offset:], text)
			if i < 0 {
				break
			}
			start := offset + i
			if !spoilerCovers(t, facets, start, start+len(text)) {
				exposed = append(exposed, fmt.Sprintf("%s@%d", text, start))
			}
			offset = start + len(text)
		}
	}
	return exposed
}

// spoilerCovers reports whether a facet with a spoiler feature spans the
// byte range [start, end) of the content.
func spoilerCovers(t *testing.T, facets []any, start, end int) bool {
	t.Helper()
	for _, f := range facets {
		facetStart, facetEnd := facetIndex(t, f)
		if facetStart > start || facetEnd < end {
			continue
		}
		for _, feature := range facetFeatures(t, f) {
			if feature["$type"] == "social.coves.richtext.facet#spoiler" {
				return true
			}
		}
	}
	return false
}
