package materialize

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// Admission caps in the materializer: what a document with a field or a
// response over its size cap does to identities and records. Limits are
// written as literals: username 1024 bytes, key PEM 8192, actor text 262144,
// content 524288, actor response 1048576.

const (
	capsActorID = "https://lemmy.world/u/keeper"
	capsPostID  = "https://lemmy.world/post/60001"
	capsNoteID  = "https://lemmy.world/comment/60002"
	// keeperProvenance is the whole description of an actor without a bio.
	keeperProvenance = "🌉 bridged from @keeper@lemmy.world by Tidepool"
)

// overContentCap is text padded with trailing spaces to 524289 bytes. The
// padding is trimmed on conversion, so only the size cap refuses it.
func overContentCap(text string) string {
	return text + strings.Repeat(" ", 524289-len(text))
}

// setBody makes body the only text of doc: field is "content" (HTML) or
// "source" (Markdown).
func setBody(doc map[string]any, field, body string) map[string]any {
	delete(doc, "content")
	delete(doc, "source")
	doc[field] = body
	if field == "source" {
		doc[field] = map[string]any{"content": body, "mediaType": "text/markdown"}
	}
	return doc
}

// TestNewActorOverAdmissionCapIsNotMinted: an unseen actor whose username,
// key or whole document is over its cap is skipped before anything is minted
// or stored.
func TestNewActorOverAdmissionCapIsNotMinted(t *testing.T) {
	tests := []struct {
		name      string
		username  string
		extra     map[string]any
		wantCause error // nil: only the skip is asserted
	}{
		{name: "username", username: strings.Repeat("a", 1025), wantCause: ap.ErrFieldTooLarge},
		{name: "public key", username: "keeper", wantCause: ap.ErrFieldTooLarge, extra: map[string]any{
			"publicKey": map[string]any{
				"id": capsActorID + "#main-key", "owner": capsActorID, "publicKeyPem": strings.Repeat("k", 8193),
			},
		}},
		{name: "response body", username: "keeper", extra: map[string]any{"padding": strings.Repeat("p", 1048576)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			h.serveObjectIRI(capsActorID, person(capsActorID, tt.username, tt.extra))

			_, err := h.m.EnsureActor(context.Background(), &ap.Object{ID: capsActorID})

			assert.True(t, IsSkip(err), "want a skip, got %v", err)
			if tt.wantCause != nil {
				assert.ErrorIs(t, err, tt.wantCause)
			}
			assert.Equal(t, 0, h.minter.mintCount(), "no DID is minted")
			_, err = h.actors.GetByAPActorID(context.Background(), capsActorID)
			assert.True(t, errors.IsNotFound(err), "no bridged_actors row (err=%v)", err)
		})
	}
}

// TestNewActorOverSummaryCapBridgesWithoutBio: an over-limit bio is dropped
// and the actor still bridges, described by the provenance line alone.
func TestNewActorOverSummaryCapBridgesWithoutBio(t *testing.T) {
	h := newHarness(t)
	h.serveObjectIRI(capsActorID, person(capsActorID, "keeper", map[string]any{
		"summary": strings.Repeat("b", 262145),
	}))

	_, err := h.m.EnsureActor(context.Background(), &ap.Object{ID: capsActorID})

	require.NoError(t, err)
	assert.Equal(t, keeperProvenance, h.recordFor(t, capsActorID)["description"])
}

// TestNewActorOverSummaryCapKeepsOptOut: #nobridge inside an over-limit
// summary or source still withholds consent.
func TestNewActorOverSummaryCapKeepsOptOut(t *testing.T) {
	bio := strings.Repeat("b", 262145) + " #nobridge"
	for field, value := range map[string]any{
		"summary": bio,
		"source":  map[string]any{"content": bio, "mediaType": "text/markdown"},
	} {
		t.Run(field, func(t *testing.T) {
			h := newHarness(t)
			h.serveObjectIRI(capsActorID, person(capsActorID, "keeper", map[string]any{field: value}))

			_, err := h.m.EnsureActor(context.Background(), &ap.Object{ID: capsActorID})

			require.ErrorIs(t, err, ErrActorOptedOut)
			assert.Equal(t, 0, h.minter.mintCount(), "no DID is minted")
		})
	}
}

// TestNewActorOverSummaryAndSourceCapsKeepsOptOut: with both texts over the
// limit, a #nobridge ending the summary is still read, as a hashtag of its own
// and not joined to the source text after it.
func TestNewActorOverSummaryAndSourceCapsKeepsOptOut(t *testing.T) {
	h := newHarness(t)
	const marker = " #nobridge"
	h.serveObjectIRI(capsActorID, person(capsActorID, "keeper", map[string]any{
		"summary": strings.Repeat("a", 262145-len(marker)) + marker,
		"source":  map[string]any{"content": strings.Repeat("b", 262145), "mediaType": "text/markdown"},
	}))

	_, err := h.m.EnsureActor(context.Background(), &ap.Object{ID: capsActorID})

	require.ErrorIs(t, err, ErrActorOptedOut)
	assert.Equal(t, 0, h.minter.mintCount(), "no DID is minted")
}

// TestStaleActorRefreshOverCapsKeepsStoredName: a bridged actor whose
// refreshed document has an over-limit username and summary keeps its stored
// name, in the row and in the profile, and its new post lands.
func TestStaleActorRefreshOverCapsKeepsStoredName(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.serveFixture("/c/technology", "group_lemmy_world.json")
	serve := serveSwitchableGroup(h, "/u/keeper", person(capsActorID, "keeper", nil))
	_, err := h.m.EnsureActor(ctx, &ap.Object{ID: capsActorID})
	require.NoError(t, err)

	serve(person(capsActorID, strings.Repeat("a", 1025), map[string]any{"summary": strings.Repeat("b", 262145)}))
	require.NoError(t, h.actors.MarkProfileSynced(ctx, capsActorID, time.Time{}, ""), "make the profile stale")
	_, err = h.m.MaterializePost(ctx, mustObject(t,
		page(capsPostID, capsActorID, groupID, "a post", "2026-12-01T10:00:00.000000Z")), groupID)
	require.NoError(t, err)

	assert.Equal(t, "body text", h.recordFor(t, capsPostID)["content"], "the new post lands")
	actor, err := h.actors.GetByAPActorID(ctx, capsActorID)
	require.NoError(t, err)
	require.False(t, actor.ProfileSyncedAt.IsZero(), "setup: the post refreshed the profile")
	assert.Equal(t, "keeper", actor.PreferredUsername)
	profile := h.recordFor(t, capsActorID)
	assert.Equal(t, "keeper", profile["displayName"])
	assert.Equal(t, "keeper", profile["originUsername"])
	assert.Equal(t, keeperProvenance, profile["description"])
}

// TestEmbeddedUpdateOverCapsStillOptsOut: a trusted Update{Person} with an
// over-limit username and #nobridge inside an over-limit summary opts the
// actor out, although the origin still serves the older document without the
// marker. The stored username is kept.
func TestEmbeddedUpdateOverCapsStillOptsOut(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.serveObjectIRI(capsActorID, person(capsActorID, "keeper", nil))
	_, err := h.m.EnsureActor(ctx, &ap.Object{ID: capsActorID})
	require.NoError(t, err)

	_, err = h.m.RefreshActor(ctx, mustObject(t, person(capsActorID, strings.Repeat("a", 1025), map[string]any{
		"summary": strings.Repeat("b", 262145) + " #nobridge",
	})))

	assert.ErrorIs(t, err, ErrActorOptedOut)
	actor, err := h.actors.GetByAPActorID(ctx, capsActorID)
	require.NoError(t, err)
	assert.Equal(t, store.ConsentStateNoBridge, actor.ConsentState)
	assert.Equal(t, "keeper", actor.PreferredUsername)
}

// TestEmbeddedUpdateWithoutUsernameIsFetched: a trusted Update{Person} with no
// username is a partial document even when another field is over its cap. The
// origin is fetched instead, and its #nobridge keeps the actor opted out.
func TestEmbeddedUpdateWithoutUsernameIsFetched(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	serve := serveSwitchableGroup(h, "/u/keeper", person(capsActorID, "keeper", nil))
	_, err := h.m.EnsureActor(ctx, &ap.Object{ID: capsActorID})
	require.NoError(t, err)
	serve(person(capsActorID, "keeper", map[string]any{"summary": "#nobridge"}))
	_, err = h.m.RefreshActor(ctx, &ap.Object{ID: capsActorID})
	require.ErrorIs(t, err, ErrActorOptedOut)
	require.NoError(t, h.actors.MarkProfileSynced(ctx, capsActorID, time.Time{}, ""), "make the profile stale")
	fetches := h.requestCount("lemmy.world", "/u/keeper")

	update := person(capsActorID, "", map[string]any{"inbox": "https://lemmy.world/" + strings.Repeat("i", 8193-len("https://lemmy.world/"))})
	delete(update, "preferredUsername")
	_, err = h.m.RefreshActor(ctx, mustObject(t, update))

	assert.ErrorIs(t, err, ErrActorOptedOut)
	assert.Equal(t, fetches+1, h.requestCount("lemmy.world", "/u/keeper"), "the origin document is fetched")
	actor, err := h.actors.GetByAPActorID(ctx, capsActorID)
	require.NoError(t, err)
	assert.Equal(t, store.ConsentStateNoBridge, actor.ConsentState)
}

// actorWarnings returns the WARN records whose ap_actor_id is actorID.
func actorWarnings(logs *recordingLogHandler, actorID string) []slog.Record {
	logs.mu.Lock()
	defer logs.mu.Unlock()
	var warnings []slog.Record
	for _, record := range logs.records {
		record.Attrs(func(attr slog.Attr) bool {
			if record.Level == slog.LevelWarn && attr.Key == "ap_actor_id" && attr.Value.String() == actorID {
				warnings = append(warnings, record)
				return false
			}
			return true
		})
	}
	return warnings
}

// TestOverCapActorDocumentWarnsOnlyForKnownActor: an origin document over the
// response cap leaves a bridged actor's consent as it was and logs one WARN
// with the cause. An unseen actor, or a refresh refused for another reason,
// logs none.
func TestOverCapActorDocumentWarnsOnlyForKnownActor(t *testing.T) {
	overCap := person(capsActorID, "keeper", map[string]any{"padding": strings.Repeat("p", 1048576)})
	tests := []struct {
		name         string
		known        bool
		document     map[string]any
		wantSkip     bool
		wantWarnings int
	}{
		{"known actor over the cap", true, overCap, true, 1},
		{"unknown actor over the cap", false, overCap, true, 0},
		{"known actor, not an actor document", true, page(capsActorID, personID, groupID, "a post", "2026-12-01T10:00:00.000000Z"), false, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &recordingLogHandler{}
			h := newHarness(t, func(o *Options) { o.Logger = slog.New(logs) })
			ctx := context.Background()
			serve := serveSwitchableGroup(h, "/u/keeper", person(capsActorID, "keeper", nil))
			if tt.known {
				_, err := h.m.EnsureActor(ctx, &ap.Object{ID: capsActorID})
				require.NoError(t, err)
				require.NoError(t, h.actors.MarkProfileSynced(ctx, capsActorID, time.Time{}, ""), "make the profile stale")
			}
			serve(tt.document)

			_, err := h.m.EnsureActor(ctx, &ap.Object{ID: capsActorID})

			require.Error(t, err)
			assert.Equal(t, tt.wantSkip, IsSkip(err), "skip: %v", err)
			warnings := actorWarnings(logs, capsActorID)
			require.Len(t, warnings, tt.wantWarnings)
			for _, warning := range warnings {
				var logged error
				warning.Attrs(func(attr slog.Attr) bool {
					if attr.Key == "error" {
						logged, _ = attr.Value.Any().(error)
					}
					return true
				})
				require.ErrorIs(t, logged, ap.ErrResponseTooLarge)
				assert.NotContains(t, logged.Error(), "pppp", "no document text is logged")
			}
			if tt.known {
				actor, err := h.actors.GetByAPActorID(ctx, capsActorID)
				require.NoError(t, err)
				assert.Equal(t, store.ConsentStateOK, actor.ConsentState)
			}
		})
	}
}

// TestCommunityRefreshOverUsernameCapKeepsStoredName: a self-signed
// Update{Group} with an over-limit username keeps the community's name, in
// the row and in the profile.
func TestCommunityRefreshOverUsernameCapKeepsStoredName(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	const groupIRI = "https://lemmy.world/c/Gardening"
	serve := serveSwitchableGroup(h, "/c/Gardening", group(groupIRI, "Gardening", nil))
	_, err := h.m.EnsureCommunity(ctx, mustObject(t, group(groupIRI, "Gardening", nil)))
	require.NoError(t, err)

	updated := group(groupIRI, strings.Repeat("g", 1025), map[string]any{"name": "Renamed"})
	serve(updated)
	_, err = h.m.RefreshCommunity(ctx, mustObject(t, updated))
	require.NoError(t, err)

	stored, err := h.communities.GetByAPGroupID(ctx, groupIRI)
	require.NoError(t, err)
	assert.Equal(t, "Gardening", stored.PreferredUsername)
	profile := h.recordFor(t, groupIRI)
	assert.Equal(t, "Gardening", profile["name"])
	assert.Equal(t, "Renamed", profile["displayName"], "the rest of the update applies")
}

// TestWritersRefuseContentOverCap: each of the four content writers refuses a
// body over the content cap. A new object writes nothing and mints nobody; an
// edit leaves the stored record as it was.
func TestWritersRefuseContentOverCap(t *testing.T) {
	const published = "2026-12-01T10:00:00.000000Z"
	newPost := func() map[string]any { return page(capsPostID, capsActorID, groupID, "a post", published) }
	newComment := func() map[string]any { return note(capsNoteID, capsActorID, pageID, "", published) }
	writers := []struct {
		name  string
		doc   func() map[string]any
		write func(ctx context.Context, h *harness, obj *ap.Object, reply map[string]any) error
		// wantErrors all match the refusal.
		wantErrors []error
	}{
		{"MaterializePost", newPost, func(ctx context.Context, h *harness, obj *ap.Object, _ map[string]any) error {
			_, err := h.m.MaterializePost(ctx, obj, groupID)
			return err
		}, []error{ErrSkipped, ap.ErrFieldTooLarge}},
		{"MaterializeComment", newComment, func(ctx context.Context, h *harness, obj *ap.Object, _ map[string]any) error {
			_, err := h.m.MaterializeComment(ctx, obj, groupID)
			return err
		}, []error{ErrSkipped, ap.ErrFieldTooLarge}},
		{"WriteDirectPost", newPost, func(ctx context.Context, h *harness, obj *ap.Object, _ map[string]any) error {
			_, err := h.m.WriteDirectPost(ctx, obj, hostedCommunityDID, noSideEffect)
			return err
		}, []error{ErrContentTooLong}},
		{"WriteDirectComment", newComment, func(ctx context.Context, h *harness, obj *ap.Object, reply map[string]any) error {
			_, err := h.m.WriteDirectComment(ctx, obj, reply, hostedCommunityDID, noSideEffect)
			return err
		}, []error{ErrContentTooLong}},
	}
	for _, writer := range writers {
		for _, field := range []string{"content", "source"} {
			t.Run(writer.name+"/"+field, func(t *testing.T) {
				h := newHarness(t)
				ctx := context.Background()
				commentImagesThread(t, h)
				h.serveObjectIRI(capsActorID, person(capsActorID, "keeper", nil))
				parent, err := h.objects.GetByAPID(ctx, pageID)
				require.NoError(t, err)
				reply := map[string]any{
					"root":   strongRef(parent.ATURI, parent.CID),
					"parent": strongRef(parent.ATURI, parent.CID),
				}
				id := writer.doc()["id"].(string)
				write := func(body string) error {
					return writer.write(ctx, h, mustObject(t, setBody(writer.doc(), field, body)), reply)
				}
				mints, events := h.minter.mintCount(), len(h.firehoseEvents())

				err = write(overContentCap("new"))
				for _, want := range writer.wantErrors {
					assert.ErrorIs(t, err, want)
				}
				assert.Equal(t, 0, countMappings(t, h, id), "nothing is mapped")
				assert.Equal(t, mints, h.minter.mintCount(), "the author is not minted")
				assert.Len(t, h.firehoseEvents(), events, "nothing is committed")

				require.NoError(t, write("stored"))
				stored := h.recordFor(t, id)
				require.Equal(t, "stored", stored["content"])

				err = write(overContentCap("edited"))
				for _, want := range writer.wantErrors {
					assert.ErrorIs(t, err, want)
				}
				assert.Equal(t, stored, h.recordFor(t, id), "the stored record is unchanged")
			})
		}
	}
}

// TestCommentWithRefusedAncestorIsSkipped: a comment whose unmapped ancestor
// is over the content cap at its origin is skipped, with neither the ancestor
// nor any author written.
func TestCommentWithRefusedAncestorIsSkipped(t *testing.T) {
	const published = "2026-12-01T10:00:00.000000Z"
	ancestors := map[string]map[string]any{
		"root page":      page("https://lemmy.world/post/60003", capsActorID, groupID, "a root", published),
		"parent comment": note("https://lemmy.world/comment/60003", capsActorID, pageID, "", published),
	}
	for name, ancestor := range ancestors {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			commentImagesThread(t, h)
			h.serveObjectIRI(capsActorID, person(capsActorID, "keeper", nil))
			ancestorID := ancestor["id"].(string)
			h.serveObjectIRI(ancestorID, setBody(ancestor, "source", overContentCap("ancestor")))
			mints := h.minter.mintCount()

			_, err := h.m.MaterializeComment(context.Background(),
				mustObject(t, note(capsNoteID, personID, ancestorID, "a reply", published)), groupID)

			assert.True(t, IsSkip(err), "want a skip, got %v", err)
			assert.Equal(t, 1, h.requestCount("lemmy.world", strings.TrimPrefix(ancestorID, "https://lemmy.world")),
				"the ancestor is fetched once")
			assert.Equal(t, 0, countMappings(t, h, ancestorID))
			assert.Equal(t, 0, countMappings(t, h, capsNoteID))
			assert.Equal(t, mints, h.minter.mintCount(), "the ancestor's author is not minted")
		})
	}
}
