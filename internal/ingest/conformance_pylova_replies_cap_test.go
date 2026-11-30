package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/materialize"
)

const (
	pylovaCapPost    = "https://pylova.test/c/gardening/p/44/first-outbox-post"
	pylovaCapReplies = "https://pylova.test/post/44/replies"
	repliesCapMsg    = "backfill replies cap reached"
)

// pylovaCommentsRepliesCap: gap pylova-backfill-replies-cap (G14). PyLova
// serves up to 2000 replies inline in one OrderedCollection (pylova
// app/activitypub/util.py:217-219); Tidepool walks at most 200 replies per
// post. Over the cap, exactly 200 comments land and the truncation is logged
// once as a Warn naming the post and the cap; at or under it, every reply
// lands and nothing is logged.
func pylovaCommentsRepliesCap(t *testing.T) {
	tests := []struct {
		name         string
		replies      int
		wantMapped   int
		wantCapWarns int
	}{
		{"over_cap_250", 250, 200, 1},
		{"under_cap_50", 50, 50, 0},
		{"at_cap_200", 200, 200, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			subscribePeer(t, h, pylovaPeer)
			h.serveJSONIRI(pylovaOutbox, pylovaCapOutbox(t))
			h.serveObject("/u/alice", pylovaPeer.fixture(t, "actor_person.json"))
			ids, collection := pylovaCapReplyCollection(t, tt.replies)
			h.serveJSONIRI(pylovaCapReplies, collection)

			community, err := h.communities.GetByAPGroupID(ctx, pylovaGroupID)
			require.NoError(t, err)
			options := h.backfillOptions(h.mat, 50)
			options.Logger = slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			backfill, err := NewBackfill(options)
			require.NoError(t, err)
			require.NoError(t, backfill.Run(ctx, community, true), "backfill log:\n%s", h.logs.String())

			mapped := 0
			for _, id := range ids {
				mapping, err := h.objects.GetByAPID(ctx, id)
				if errors.IsNotFound(err) {
					continue
				}
				require.NoError(t, err)
				if mapping.Collection == materialize.CollectionComment {
					mapped++
				}
			}
			assert.Equal(t, tt.wantMapped, mapped, "comment mappings among the %d served replies", tt.replies)

			logs := h.logs.String()
			if tt.wantCapWarns > 0 {
				assert.Equal(t, tt.wantCapWarns, countLogRecords(logs, "WARN", repliesCapMsg,
					map[string]string{"post": pylovaCapPost, "cap": "200"}),
					"cap Warn naming the post and cap; logs:\n%s", logs)
			}
			assert.Equal(t, tt.wantCapWarns, countLogRecords(logs, "", repliesCapMsg, nil),
				"records with msg %q at any level", repliesCapMsg)

			community, err = h.communities.GetByAPGroupID(ctx, pylovaGroupID)
			require.NoError(t, err)
			assert.NotNil(t, community.LastBackfillAt, "a clean walk stamps last_backfill_at")
		})
	}
}

// pylovaCapOutbox is PyLova's outbox.json cut to its one item for post 44,
// whose replies is the collection IRI pylovaCapReplies.
func pylovaCapOutbox(t *testing.T) []byte {
	t.Helper()
	outbox := pylovaPeer.fixture(t, "outbox.json")
	var kept []any
	for _, item := range outbox["orderedItems"].([]any) {
		page := item.(map[string]any)["object"].(map[string]any)["object"].(map[string]any)
		if page["id"] == pylovaCapPost {
			require.Equal(t, pylovaCapReplies, page["replies"])
			kept = append(kept, item)
		}
	}
	require.Len(t, kept, 1)
	outbox["orderedItems"] = kept
	outbox["totalItems"] = 1
	body, err := json.Marshal(outbox)
	require.NoError(t, err)
	return body
}

// pylovaCapReplyCollection is one inline OrderedCollection of n Notes in the
// shape of collection_post_replies.json, ids https://pylova.test/comment/<n>,
// each by alice in reply to post 44, published a second apart so record keys
// stay distinct. It returns the Note ids and the collection body.
func pylovaCapReplyCollection(t *testing.T, n int) ([]string, []byte) {
	t.Helper()
	collection := pylovaPeer.fixture(t, "collection_post_replies.json")
	template := collection["orderedItems"].([]any)[0].(map[string]any)
	require.Equal(t, pylovaCapPost, template["inReplyTo"])
	base := time.Date(2026, 11, 1, 17, 30, 0, 0, time.UTC)
	ids := make([]string, 0, n)
	items := make([]any, 0, n)
	for i := 1; i <= n; i++ {
		note := deepCopyJSON(t, template)
		id := fmt.Sprintf("https://pylova.test/comment/%d", i)
		text := fmt.Sprintf("Reply number %d.", i)
		note["id"] = id
		note["content"] = "<p>" + text + "</p>\n"
		note["source"] = map[string]any{"content": text, "mediaType": "text/markdown"}
		note["published"] = base.Add(time.Duration(i) * time.Second).Format(time.RFC3339)
		ids = append(ids, id)
		items = append(items, note)
	}
	collection["orderedItems"] = items
	collection["totalItems"] = n
	body, err := json.Marshal(collection)
	require.NoError(t, err)
	return ids, body
}

// countLogRecords counts the slog text records with message msg that carry
// every given field; an empty level matches any level.
func countLogRecords(logs, level, msg string, fields map[string]string) int {
	count := 0
	for _, line := range strings.Split(logs, "\n") {
		if level != "" && !strings.Contains(line, " level="+level+" ") {
			continue
		}
		if !strings.Contains(line+" ", " msg="+strconv.Quote(msg)+" ") {
			continue
		}
		matched := true
		for key, value := range fields {
			if !strings.Contains(line+" ", " "+key+"="+value+" ") {
				matched = false
				break
			}
		}
		if matched {
			count++
		}
	}
	return count
}
