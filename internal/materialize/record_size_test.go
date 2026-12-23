package materialize

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
)

func TestPostOriginalAuthorDisplayNameIsBounded(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	for username, names := range map[string]struct{ sent, stored string }{
		"accented": {strings.Repeat("é", 150000), strings.Repeat("é", 63) + "…"},
		// 64 of these are 1600 bytes, so the 640-byte cap decides.
		"families": {strings.Repeat(limitsFamilyEmoji, 12000), strings.Repeat(limitsFamilyEmoji, 25)},
	} {
		t.Run(username, func(t *testing.T) {
			author, postID := "https://lemmy.world/u/"+username, "https://lemmy.world/post/"+username
			h.serveObject("/u/"+username, person(author, username, map[string]any{"name": names.sent}))
			_, err := h.m.MaterializePost(context.Background(),
				mustObject(t, page(postID, author, groupID, "a title", "2026-12-01T10:00:00.000000Z")), groupID)
			require.NoError(t, err)

			originalAuthor := h.recordFor(t, postID)["originalAuthor"].(map[string]any)
			assert.Equal(t, names.stored, originalAuthor["displayName"])
		})
	}
}

// A post stored before the display name was capped is capped by its next edit.
func TestPostUpdateBoundsTheStoredDisplayName(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	ctx := context.Background()
	for id, names := range map[string]struct {
		before string
		after  any
	}{
		"accented": {strings.Repeat("é", 150000), strings.Repeat("é", 63) + "…"},
		// One grapheme over 640 bytes: nothing fits, so the field is left out.
		"stacked": {"e" + strings.Repeat("\u0301", 1000), nil},
	} {
		t.Run(id, func(t *testing.T) {
			postID := "https://lemmy.world/post/stored" + id
			post := page(postID, personID, groupID, "a title", "2026-12-01T10:00:00.000000Z")
			_, err := h.m.MaterializePost(ctx, mustObject(t, post), groupID)
			require.NoError(t, err)
			mapping, err := h.objects.GetByAPID(ctx, postID)
			require.NoError(t, err)
			record := h.recordFor(t, postID)
			record["originalAuthor"].(map[string]any)["displayName"] = names.before
			_, err = h.manager.PutRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey, record)
			require.NoError(t, err)

			post["source"] = map[string]any{"content": "edited text", "mediaType": "text/markdown"}
			_, err = h.m.HandleUpdate(ctx, mustObject(t, post), groupID)
			require.NoError(t, err)

			updated := h.recordFor(t, postID)
			assert.Equal(t, "edited text", updated["content"])
			originalAuthor := updated["originalAuthor"].(map[string]any)
			assert.Equal(t, personID, originalAuthor["apId"])
			displayName, present := originalAuthor["displayName"]
			assert.Equal(t, names.after, displayName)
			assert.Equal(t, names.after != nil, present)
		})
	}
}

// The validator re-parses each record from JSON, where a character can take
// six bytes, under a 2 MiB limit of its own.
func TestValidateRecordSize(t *testing.T) {
	h := newHarness(t)
	h.m.strict = false // production mode: only a size refusal is an error
	for name, test := range map[string]struct {
		content  string
		tooLarge bool
	}{
		"HTML characters are not inflated":        {strings.Repeat("&<>", 150000), false},
		"over the record limit":                   {strings.Repeat("a", 1<<20), true},
		"over the JSON limit, control characters": {strings.Repeat("\x01", 400000), true},
	} {
		t.Run(name, func(t *testing.T) {
			err := h.m.validateRecord(map[string]any{"$type": CollectionPostV2, "content": test.content})
			if !test.tooLarge {
				require.NoError(t, err)
				return
			}
			assert.True(t, errors.IsTooLarge(err), "want a too-large error, got %v", err)
		})
	}
}

// uriOfLength is an http(s) URI of exactly length bytes.
func uriOfLength(length int) string {
	const base = "https://example.com/"
	return base + strings.Repeat("a", length-len(base))
}

func TestPostLinkURIOverTheLexiconLimitIsDropped(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	embedURI := func(t *testing.T, record map[string]any) string {
		if record["embed"] == nil {
			return ""
		}
		uri, _ := externalOf(t, record)["uri"].(string)
		return uri
	}
	places := []struct {
		name    string
		put     func(post map[string]any, uri string)
		content string
		stored  func(t *testing.T, record map[string]any) string
	}{
		{"facet", func(post map[string]any, uri string) {
			post["source"] = map[string]any{"content": "see [text](" + uri + ")", "mediaType": "text/markdown"}
		}, "see text", func(t *testing.T, record map[string]any) string {
			facets, _ := record["facets"].([]any)
			links := findFacets(t, facets, "link")
			if len(links) == 0 {
				return ""
			}
			uri, _ := facetFeatures(t, links[0])[0]["uri"].(string)
			return uri
		}},
		{"attachment", func(post map[string]any, uri string) {
			post["attachment"] = []any{map[string]any{"type": "Link", "href": uri}}
		}, "body text", embedURI},
		{"url", func(post map[string]any, uri string) { post["url"] = uri }, "body text", embedURI},
	}
	for _, place := range places {
		for length, want := range map[int]string{8192: uriOfLength(8192), 8193: ""} {
			t.Run(place.name+" "+strconv.Itoa(length), func(t *testing.T) {
				postID := "https://lemmy.world/post/" + place.name + strconv.Itoa(length)
				post := page(postID, personID, groupID, "a title", "2026-12-01T10:00:00.000000Z")
				place.put(post, uriOfLength(length))
				_, err := h.m.MaterializePost(context.Background(), mustObject(t, post), groupID)
				require.NoError(t, err)

				record := h.recordFor(t, postID)
				assert.Equal(t, "a title", record["title"])
				assert.Equal(t, place.content, record["content"])
				stored := place.stored(t, record)
				assert.True(t, stored == want, "stored a uri of %d bytes, want %d", len(stored), len(want))
			})
		}
	}
}

func TestPostWithOversizedLinkKeepsItsImages(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	serveGalleryMedia(t, h, map[string]int{"/media/a.png": 40})
	record := materializeGalleryPage(t, h, galleryPage("body text",
		map[string]any{"type": "Link", "href": uriOfLength(8193)}, imageAttachment("/media/a.png", "alt")))
	embed, _ := record["embed"].(map[string]any)
	assert.Equal(t, "social.coves.embed.images", embed["$type"])
	assert.Len(t, embed["images"], 1)
}
