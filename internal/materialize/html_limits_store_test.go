package materialize

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
)

func TestEnsureActorWithOverLimitBio(t *testing.T) {
	h, ctx := newHarness(t), context.Background()
	const consenting, optedOut = "https://lemmy.example/u/alice", "https://lemmy.example/u/bob"
	h.serveObject("/u/alice", person(consenting, "alice", map[string]any{"summary": overLimitHTML("visible bio")}))
	h.serveObject("/u/bob", person(optedOut, "bob", map[string]any{"summary": overLimitHTML("visible bio #nobridge")}))

	actor, err := h.m.EnsureActor(ctx, &ap.Object{ID: consenting})
	require.NoError(t, err)
	assert.Equal(t, "🌉 bridged from @alice@lemmy.example by Tidepool",
		storedProfile(t, h, actor.DID, CollectionActorProfile)["description"])

	_, err = h.m.EnsureActor(ctx, &ap.Object{ID: optedOut})
	assert.True(t, IsSkip(err), "want an opt-out skip, got %v", err)
	assert.ErrorContains(t, err, "nobridge")
	assert.Equal(t, 1, h.minter.mintCount(), "only the consenting actor is minted")
}

func TestDirectWritesRefuseOversizedBodies(t *testing.T) {
	ctx := context.Background()
	ref := strongRef("at://"+hostedCommunityDID+"/"+CollectionPostV2+"/3lzzzzzzzzz22", "bafyreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy")
	reply := map[string]any{"root": ref, "parent": ref}
	// 4 characters of text per link: only the markdown is over the budget.
	longLinks := strings.Repeat("[link](https://h.example/"+strings.Repeat("a", 5000)+") ", 101)
	for _, tc := range []struct {
		name, html, markdown string
		want                 error
	}{
		{name: "over-limit HTML", html: overLimitHTML("visible"), want: ErrMarkdownLimit},
		{name: "markdown over the budget with short text", markdown: longLinks, want: ErrContentTooLong},
		// Cut at the parse budget, this spoiler would lose its closing delimiter.
		{name: "616 KB spoiler with short text", markdown: ">!secret " + strings.Repeat("[link](https://h.example/"+strings.Repeat("a", 5000)+") ", 122) + "!<", want: ErrContentTooLong},
		// List markers render longer than their source, and the last grapheme
		// is most of the text: a cut at the budget would leave a valid length.
		{name: "text rendered longer than its markdown", markdown: strings.Repeat("- x\n", 1650) + "\na" + strings.Repeat("\u0301", 248700), want: ErrContentTooLong},
	} {
		post, comment := directGalleryPage(t, tc.markdown, 0), directImageComment(tc.markdown)
		if tc.html != "" {
			for _, doc := range []map[string]any{post, comment} {
				delete(doc, "source")
				doc["content"] = tc.html
			}
		}
		writes := map[string]func(h *harness) error{
			"post": func(h *harness) error {
				_, err := h.m.WriteDirectPost(ctx, mustObject(t, post), hostedCommunityDID, noSideEffect)
				return err
			},
			"comment": func(h *harness) error {
				_, err := h.m.WriteDirectComment(ctx, mustObject(t, comment), reply, hostedCommunityDID, noSideEffect)
				return err
			},
		}
		for kind, write := range writes {
			t.Run(kind+" "+tc.name, func(t *testing.T) {
				h := newHarness(t)
				h.serveDirectMediaAuthor()
				assert.ErrorIs(t, within(t, 5*time.Second, func() error { return write(h) }), tc.want)
				assertActorAbsent(t, h, directMediaAuthorID)
				assert.Zero(t, h.minter.mintCount(), "identities minted")
			})
		}
	}
}

func TestDirectWritesStoreCheckedConversion(t *testing.T) {
	h := newHarness(t)
	reply := directCommentThread(t, h)

	t.Run("comment with long link URLs", func(t *testing.T) {
		var markdown strings.Builder
		var facets []string
		for i := range 100 {
			uri := fmt.Sprintf("https://h.example/%03d/", i) + strings.Repeat("a", 1978)
			fmt.Fprintf(&markdown, "[link](%s) ", uri)
			facets = append(facets, facetJSONAt(5*i, 5*i+4, linkFeatureJSON(uri)))
		}
		require.Greater(t, markdown.Len(), 200000)
		record := writeDirectComment(t, h, directImageComment(markdown.String()), reply)
		assert.Equal(t, strings.Repeat("link ", 99)+"link", record["content"])
		assert.JSONEq(t, "["+strings.Join(facets, ",")+"]", recordFacetsJSON(t, record))
	})

	t.Run("post from HTML", func(t *testing.T) {
		post := directGalleryPage(t, "", 0)
		delete(post, "source")
		post["content"] = `<p>a <strong>bold</strong> <a href="https://h.example/p">link</a></p><p>` + strings.Repeat("a", 45000) + "</p>"
		record := writeDirectGalleryPage(t, h, post)
		assert.Equal(t, "a bold link\n\n"+strings.Repeat("a", 45000), record["content"])
		assert.JSONEq(t, "["+facetJSONAt(2, 6, boldFeatureJSON)+","+facetJSONAt(7, 11, linkFeatureJSON("https://h.example/p"))+"]",
			recordFacetsJSON(t, record))
	})
}
