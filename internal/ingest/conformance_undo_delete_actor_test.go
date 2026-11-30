package ingest

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// PieFed and PyLova announce a Delete and an Undo{Delete} to the community's
// followers verbatim even after refusing it (piefed app/activitypub/
// routes.py:1284, :1705-1722: the permission check lives in
// delete_post_or_comment / restore_post_or_comment, the announce runs
// regardless). So on a PieFed-family community (instances software name
// "piefed") the announced activity's own actor is the only authenticated
// claim, and the inner Delete of an Undo is whatever its sender wrote.
// Tidepool decides authority itself: an announced Undo{Delete} lifts a
// moderator removal only when its actor is in the community's moderators
// collection, read fresh from the Group at that moment, and is not the
// content's author; an announced Delete by someone neither a moderator nor
// the author changes nothing. A moderators read that fails leaves the event
// pending for retry.

// modAuthorityPeer is one PieFed-family peer with the ids the rows use: a
// comment under its link post and a reply under that comment.
type modAuthorityPeer struct {
	p          peerFixtures
	activities string
	comment    string
	reply      string
}

var modAuthorityPeers = []modAuthorityPeer{
	{
		p: piefedPeer, activities: piefedActivities,
		comment: "https://piefed.test/comment/60", reply: "https://piefed.test/comment/61",
	},
	{
		p: pylovaPeer, activities: "https://pylova.test/activities/",
		comment: "https://pylova.test/comment/60", reply: "https://pylova.test/comment/61",
	},
}

func (pc modAuthorityPeer) bob() string     { return pc.p.peerActorID("bob") }
func (pc modAuthorityPeer) carol() string   { return pc.p.peerActorID("carol") }
func (pc modAuthorityPeer) mallory() string { return pc.p.peerActorID("mallory") }
func (pc modAuthorityPeer) alice() string   { return pc.p.aliceID }

// modReason is the summary every summary-bearing Delete in these rows carries.
const modReason = "Off topic for this community"

// modKind names the four kinds of content a PieFed-family community moderates.
type modKind string

const (
	modBridgedPost    modKind = "bridged_post"
	modBridgedComment modKind = "bridged_comment"
	modNativePost     modKind = "native_post"
	modNativeComment  modKind = "native_comment"
)

func (k modKind) native() bool { return k == modNativePost || k == modNativeComment }
func (k modKind) post() bool   { return k == modBridgedPost || k == modNativePost }

// modWorld is one PieFed-family peer community holding the content of one
// kind, with its moderators collection served.
type modWorld struct {
	h            *harness
	pc           modAuthorityPeer
	group        *remoteActor
	communityDID string
	// target is the content the row moderates.
	targetAPID, targetATURI string
}

// newModWorld builds a modWorld for kind with the moderators collection
// listing moderators.
//
// Bridged: alice's link post, her comment C under it and carol's reply R
// under C, materialized from the peer's announces. The post and both comments stay
// served at their ids, so a restore's re-fetch reads them validly.
//
// Native: a native Coves post (peerNativePost's mtPostATURI by mtAuthorDID)
// and a native comment by mtCommenterDID replying to it, admitted and
// federated through the real consumer. newNativeSide mounts the user origin
// on the harness mux, so the post and the comment share one native side.
func newModWorld(t *testing.T, pc modAuthorityPeer, kind modKind, moderators ...string) modWorld {
	t.Helper()
	ctx := context.Background()
	h := newHarness(t)
	servePeerModerators(t, h, pc.p, moderators...)
	w := modWorld{h: h, pc: pc}
	if !kind.native() {
		w.group, _ = deliverPeerLinkPost(t, h, pc.p, "actor_person.json")
		recordPeerPiefedFamily(t, h, pc.p)
		carol := pc.p.fixture(t, "actor_person.json")
		carol["id"], carol["preferredUsername"], carol["name"] = pc.carol(), "carol", "Carol"
		carol["inbox"], carol["outbox"] = pc.carol()+"/inbox", pc.carol()+"/outbox"
		h.newRemoteActor(pc.carol(), carol)
		seedPeerCommentsBy(t, h, pc.p, w.group, pc.activities, "mod-authority-", []peerThreadComment{
			{pc.comment, pc.p.linkPost, "a comment"},
			{pc.reply, pc.comment, "a reply"},
		}, map[string]string{pc.reply: pc.carol()})
		servePeerLinkPage(t, h, pc.p)
		w.targetAPID = pc.p.linkPost
		if kind == modBridgedComment {
			w.targetAPID = pc.comment
		}
		w.targetATURI = atURIOf(t, h, w.targetAPID)
	} else {
		w.group = subscribePeer(t, h, pc.p)
		recordPeerPiefedFamily(t, h, pc.p)
		community, err := h.communities.GetByAPGroupID(ctx, pc.p.groupID)
		require.NoError(t, err)
		// These rows are about moderating admitted content, not posting
		// policy: the native author is not a moderator.
		require.NoError(t, h.communities.SetPostingPolicy(ctx, pc.p.groupID, false, nil))
		native := newNativeSide(t, h)
		require.NoError(t, native.dispatcher.HandleEvent(ctx,
			mtPostEventBy(t, mtAuthorDID, mtPostRKey, community.DID, "create", mtPostRev, mtPostCID, mtTimeUS)))
		comment := nativeComment{
			did: mtCommenterDID, rkey: "3lzudacomment01",
			root:      nativeRef{mtPostATURI, mtPostCID},
			parent:    nativeRef{mtPostATURI, mtPostCID},
			createRev: "3lzudarev00001", createCID: "bafyreih5xbmigkq5ikyhqiqhqzbwuqjxeitgtzwyxvjhfsfvswsxmnud01",
			editRev: "3lzudarev00002", editCID: "bafyreih5xbmigkq5ikyhqiqhqzbwuqjxeitgtzwyxvjhfsfvswsxmnud02",
			timeUS: 1_775_000_000_200_000,
		}
		require.NoError(t, native.dispatcher.HandleEvent(ctx, comment.create(t)),
			"precondition: the native comment is admitted")
		require.Equal(t, 1, outboundRowsFor(t, h.db, comment.atURI()), "precondition: the native comment is federated")
		w.targetAPID, w.targetATURI = mtPostAPID, mtPostATURI
		if kind == modNativeComment {
			w.targetAPID, w.targetATURI = comment.apID(), comment.atURI()
		}
	}
	community, err := h.communities.GetByAPGroupID(ctx, pc.p.groupID)
	require.NoError(t, err)
	w.communityDID = community.DID
	if kind.post() {
		require.True(t, w.recordStands(t, materialize.CollectionAcceptance, w.targetATURI),
			"precondition: %s is accepted into %s", w.targetAPID, pc.p.groupName)
	}
	return w
}

// deleteActivity is an inner Delete of target by actor, with modReason as its
// summary when summary is set. It is not delivered.
func (w modWorld) deleteActivity(t *testing.T, tag, actor, target string, summary bool) map[string]any {
	t.Helper()
	inner := w.pc.p.fixture(t, "in_announce_delete_page_with_summary.json")["object"].(map[string]any)
	inner["id"] = w.pc.activities + "delete/" + tag
	inner["actor"] = actor
	inner["object"] = target
	if summary {
		inner["summary"] = modReason
	} else {
		delete(inner, "summary")
	}
	return inner
}

// announceDelete delivers the community's Announce{Delete} of target by actor
// and returns the Announce's id and the inner Delete as delivered.
func (w modWorld) announceDelete(t *testing.T, tag, actor, target string, summary bool) (string, map[string]any) {
	t.Helper()
	return w.announceDeleteActivity(t, tag, w.deleteActivity(t, tag, actor, target, summary))
}

// announceDeleteActivity delivers the community's Announce{inner}, inner
// being a Delete built by deleteActivity, and returns the Announce's id and
// inner.
func (w modWorld) announceDeleteActivity(t *testing.T, tag string, inner map[string]any) (string, map[string]any) {
	t.Helper()
	announce := w.pc.p.fixture(t, "in_announce_delete_page_with_summary.json")
	announce["id"] = w.pc.activities + "announce/delete/" + tag
	announce["object"] = inner
	require.Equal(t, http.StatusAccepted, w.h.deliver(w.group, announce))
	w.h.drain()
	return announce["id"].(string), inner
}

// announceUndo delivers the community's Announce{Undo{inner}} with the Undo's
// actor undoActor and returns the Announce's id.
func (w modWorld) announceUndo(t *testing.T, tag, undoActor string, inner map[string]any) string {
	t.Helper()
	announce := w.pc.p.fixture(t, "in_announce_undo_delete_page_no_summary_moderator.json")
	announce["id"] = w.pc.activities + "announce/undo/" + tag
	undo := announce["object"].(map[string]any)
	undo["id"] = w.pc.activities + "undo/" + tag
	undo["actor"] = undoActor
	undo["object"] = inner
	require.Equal(t, http.StatusAccepted, w.h.deliver(w.group, announce))
	w.h.drain()
	return announce["id"].(string)
}

// removeAsBob delivers moderator bob's removal of the world's target: with a
// summary for a native comment (a summary-less Delete of one records no
// removal, moderateNativeComment), without one otherwise. It requires the
// removal to stand and returns bob's inner Delete.
func (w modWorld) removeAsBob(t *testing.T, kind modKind) map[string]any {
	t.Helper()
	return w.removeAs(t, kind, w.targetAPID, w.targetATURI, "bob-remove")
}

func (w modWorld) removeAs(t *testing.T, kind modKind, apID, atURI, tag string) map[string]any {
	t.Helper()
	id, inner := w.announceDelete(t, tag, w.pc.bob(), apID, kind == modNativeComment)
	w.h.requireProcessed(t, id)
	require.True(t, w.recordStands(t, materialize.CollectionRemoval, atURI),
		"precondition: bob's removal of %s stands", apID)
	if kind.post() {
		require.False(t, w.recordStands(t, materialize.CollectionAcceptance, atURI),
			"precondition: bob's removal withdrew the acceptance of %s", apID)
	}
	return inner
}

// recordStands reports whether the community repo holds a record in
// collection for the subject atURI.
func (w modWorld) recordStands(t *testing.T, collection, atURI string) bool {
	t.Helper()
	_, _, err := w.h.manager.GetRecord(context.Background(), w.communityDID, collection, testDigestRKey(atURI))
	if errors.IsNotFound(err) {
		return false
	}
	require.NoError(t, err)
	return true
}

// assertAuthorDeleted asserts that live, the mapping of the content at atURI
// as it stood before, was taken as an author delete: the mapping is
// soft-deleted, its record is gone, and no removal record stands. For a post
// the acceptance is gone too.
func (w modWorld) assertAuthorDeleted(t *testing.T, live *store.APObjectMapping, atURI, message string) {
	t.Helper()
	ctx := context.Background()
	after, err := w.h.objects.GetByAPID(ctx, live.APID)
	require.NoError(t, err)
	assert.True(t, after.IsDeleted(), "%s: the mapping of %s is deleted", message, live.APID)
	_, _, err = w.h.manager.GetRecord(ctx, live.DID, live.Collection, live.RKey)
	assert.True(t, errors.IsNotFound(err), "%s: the record of %s is gone, got %v", message, live.APID, err)
	assert.False(t, w.recordStands(t, materialize.CollectionRemoval, atURI),
		"%s: no removal record of %s stands", message, live.APID)
	if live.Collection == materialize.CollectionPostV2 {
		assert.False(t, w.recordStands(t, materialize.CollectionAcceptance, atURI),
			"%s: the acceptance of %s is gone", message, live.APID)
	}
}

// assertRemoved asserts whether the world's target is removed: a removal
// record stands and, for a post, its acceptance is withdrawn.
func (w modWorld) assertRemoved(t *testing.T, kind modKind, want bool, message string) {
	t.Helper()
	assert.Equal(t, want, w.recordStands(t, materialize.CollectionRemoval, w.targetATURI),
		"%s: the removal record of %s stands", message, w.targetAPID)
	if kind.post() {
		assert.Equal(t, !want, w.recordStands(t, materialize.CollectionAcceptance, w.targetATURI),
			"%s: %s is accepted", message, w.targetAPID)
	}
}

// TestPiefedFamilyUndoDeleteLiftsOnlyAModeratorsUndo (R1): on a
// PieFed-family community an Undo{Delete} lifts a moderator removal only when
// the Undo's own actor is listed in the moderators collection and is not the
// content's author. The inner Delete's actor and summary decide nothing.
func TestPiefedFamilyUndoDeleteLiftsOnlyAModeratorsUndo(t *testing.T) {
	for _, pc := range modAuthorityPeers {
		t.Run(pc.p.dir, func(t *testing.T) {
			// Mallory is not a moderator. Her Undo carries an inner Delete she
			// forged under her own actor, so it is "the deleter's own Undo";
			// it still lifts nothing, with or without a summary.
			for _, kind := range []modKind{modBridgedPost, modBridgedComment, modNativePost, modNativeComment} {
				for _, summary := range []bool{false, true} {
					name := string(kind) + "_non_moderator_forged_undo_keeps_removal"
					if summary {
						name += "_with_summary"
					}
					t.Run(name, func(t *testing.T) {
						w := newModWorld(t, pc, kind, pc.bob())
						w.removeAsBob(t, kind)
						forged := w.deleteActivity(t, "mallory-forged", pc.mallory(), w.targetAPID, summary)

						undoID := w.announceUndo(t, "mallory", pc.mallory(), forged)

						w.assertRemoved(t, kind, true, "mallory's Undo")
						w.h.requireProcessed(t, undoID)
					})
				}
			}

			// Bob is a moderator. His Undo lifts the removal whoever the
			// inner Delete names: another moderator, or the content's author.
			for _, kind := range []modKind{modBridgedPost, modBridgedComment, modNativePost, modNativeComment} {
				for _, inner := range []struct {
					name  string
					actor func(pc modAuthorityPeer) string
				}{
					{"inner_delete_by_other_moderator", modAuthorityPeer.carol},
					{"inner_delete_by_author", modAuthorityPeer.alice},
				} {
					t.Run(string(kind)+"_moderator_undo_lifts_"+inner.name, func(t *testing.T) {
						w := newModWorld(t, pc, kind, pc.bob(), pc.carol())
						w.removeAsBob(t, kind)
						named := w.deleteActivity(t, "bob-names-other", inner.actor(pc), w.targetAPID, false)

						undoID := w.announceUndo(t, "bob", pc.bob(), named)

						w.assertRemoved(t, kind, false, "bob's Undo")
						if kind == modNativeComment {
							state, found := removalStateFor(t, w.h.db, w.targetATURI)
							assert.False(t, found && state.removed,
								"bob's Undo clears the bridge-side removal of the native comment, got %+v", state)
						}
						w.h.requireProcessed(t, undoID)
					})
				}
			}

			// Alice is the post's author and also a listed moderator. Her own
			// Undo never lifts a removal of her post, whoever the inner Delete
			// names and whether or not it carries a summary.
			for _, summary := range []bool{false, true} {
				name := "author_moderator_undo_keeps_removal"
				if summary {
					name += "_with_summary"
				}
				t.Run(name, func(t *testing.T) {
					w := newModWorld(t, pc, modBridgedPost, pc.bob(), pc.alice())
					w.removeAsBob(t, modBridgedPost)
					forged := w.deleteActivity(t, "alice-forged", pc.bob(), w.targetAPID, summary)

					undoID := w.announceUndo(t, "alice", pc.alice(), forged)

					w.assertRemoved(t, modBridgedPost, true, "alice's Undo of a removal of her own post")
					w.h.requireProcessed(t, undoID)
				})
			}

			// An authorized, summary-bearing withReplies Undo lifts the
			// comment and never cascades on a PieFed-family community: the
			// announced Undo does not vouch for the subtree.
			t.Run("moderator_undo_with_replies_does_not_cascade", func(t *testing.T) {
				w := newModWorld(t, pc, modBridgedComment, pc.bob())
				w.removeAsBob(t, modBridgedComment)
				replyATURI := atURIOf(t, w.h, pc.reply)
				w.removeAs(t, modBridgedComment, pc.reply, replyATURI, "bob-remove-reply")
				inner := w.deleteActivity(t, "bob-with-replies", pc.bob(), w.targetAPID, true)
				inner["withReplies"] = true

				undoID := w.announceUndo(t, "bob-with-replies", pc.bob(), inner)

				w.assertRemoved(t, modBridgedComment, false, "bob's withReplies Undo")
				assert.True(t, w.recordStands(t, materialize.CollectionRemoval, replyATURI),
					"the reply's moderator-discretion removal stays")
				w.h.requireProcessed(t, undoID)
			})

			// The collection is read at each decision: bob, dropped from it
			// after his removal, can no longer lift it.
			t.Run("moderator_dropped_since_removal_keeps_removal", func(t *testing.T) {
				w := newModWorld(t, pc, modBridgedPost, pc.bob())
				inner := w.removeAsBob(t, modBridgedPost)
				servePeerModerators(t, w.h, pc.p, pc.carol())

				undoID := w.announceUndo(t, "bob-dropped", pc.bob(), inner)

				w.assertRemoved(t, modBridgedPost, true, "the Undo of a moderator no longer listed")
				w.h.requireProcessed(t, undoID)
			})
		})
	}
}

// TestPiefedFamilyAnnouncedDeleteNeedsAModerator (R2): on a PieFed-family
// community an announced Delete by someone neither a moderator nor the
// content's author is consumed with nothing written: no removal record, no
// moderation state, no tombstone, no delete. A listed moderator's Delete is
// a community removal.
func TestPiefedFamilyAnnouncedDeleteNeedsAModerator(t *testing.T) {
	for _, pc := range modAuthorityPeers {
		t.Run(pc.p.dir, func(t *testing.T) {
			for _, kind := range []modKind{modBridgedPost, modBridgedComment, modNativePost, modNativeComment} {
				for _, summary := range []bool{false, true} {
					if kind == modNativeComment && !summary {
						continue // a summary-less Delete of a native comment records nothing anyway
					}
					name := string(kind) + "_non_moderator_delete_changes_nothing"
					if summary {
						name += "_with_summary"
					}
					t.Run(name, func(t *testing.T) {
						ctx := context.Background()
						w := newModWorld(t, pc, kind, pc.bob())

						id, _ := w.announceDelete(t, "mallory", pc.mallory(), w.targetAPID, summary)

						w.assertRemoved(t, kind, false, "mallory's Delete")
						mapping, err := w.h.objects.GetByAPID(ctx, w.targetAPID)
						require.NoError(t, err)
						assert.False(t, mapping.IsDeleted(), "the mapping of %s stays live", w.targetAPID)
						if !kind.native() {
							w.h.postRecord(t, w.targetAPID)
						}
						if kind == modNativeComment {
							state, found := removalStateFor(t, w.h.db, w.targetATURI)
							assert.False(t, found && state.removed, "no bridge-side removal is recorded, got %+v", state)
						}
						for _, scope := range []string{"", pc.p.groupID} {
							tombstoned, err := w.h.tombstones.ExistsFor(ctx, w.targetAPID, scope)
							require.NoError(t, err)
							assert.False(t, tombstoned, "no tombstone marker (scope %q)", scope)
						}
						w.h.requireProcessed(t, id)
					})
				}
			}

			// A legacy (pre-flip) bridged post in the community's own repo,
			// which an announced Delete otherwise deletes outright.
			for _, summary := range []bool{false, true} {
				name := "legacy_post_non_moderator_delete_changes_nothing"
				if summary {
					name += "_with_summary"
				}
				t.Run(name, func(t *testing.T) {
					ctx := context.Background()
					w := newModWorld(t, pc, modBridgedPost, pc.bob())
					alicePost, err := w.h.objects.GetByAPID(ctx, pc.p.linkPost)
					require.NoError(t, err)
					legacyAPID := "https://" + pc.p.host + "/post/9001"
					const legacyRKey = "3kjzl5kcb2s2v"
					putLegacyPost(t, w.h, w.communityDID, alicePost.AuthorDID, legacyAPID, legacyRKey,
						time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC))

					id, _ := w.announceDelete(t, "mallory-legacy", pc.mallory(), legacyAPID, summary)

					_, _, err = w.h.manager.GetRecord(ctx, w.communityDID, materialize.CollectionPost, legacyRKey)
					assert.NoError(t, err, "the legacy post's record stays")
					mapping, err := w.h.objects.GetByAPID(ctx, legacyAPID)
					require.NoError(t, err)
					assert.False(t, mapping.IsDeleted(), "the legacy post's mapping stays live")
					for _, scope := range []string{"", pc.p.groupID} {
						tombstoned, err := w.h.tombstones.ExistsFor(ctx, legacyAPID, scope)
						require.NoError(t, err)
						assert.False(t, tombstoned, "no tombstone marker (scope %q)", scope)
					}
					w.h.requireProcessed(t, id)
				})
			}

			// An unmapped target (the delete-before-create race), where an
			// accepted Delete lays a tombstone marker in the community's scope.
			for _, summary := range []bool{false, true} {
				name := "unmapped_target_non_moderator_delete_lays_no_marker"
				if summary {
					name += "_with_summary"
				}
				t.Run(name, func(t *testing.T) {
					ctx := context.Background()
					w := newModWorld(t, pc, modBridgedPost, pc.bob())
					unmappedAPID := "https://" + pc.p.host + "/post/9002"

					id, _ := w.announceDelete(t, "mallory-unmapped", pc.mallory(), unmappedAPID, summary)

					for _, scope := range []string{"", pc.p.groupID} {
						tombstoned, err := w.h.tombstones.ExistsFor(ctx, unmappedAPID, scope)
						require.NoError(t, err)
						assert.False(t, tombstoned, "no tombstone marker (scope %q)", scope)
					}
					w.h.requireProcessed(t, id)
				})
			}

			// A listed moderator's summary-less Delete is a removal.
			for _, kind := range []modKind{modBridgedPost, modBridgedComment} {
				t.Run(string(kind)+"_moderator_delete_removes", func(t *testing.T) {
					w := newModWorld(t, pc, kind, pc.bob())

					id, _ := w.announceDelete(t, "bob", pc.bob(), w.targetAPID, false)

					w.assertRemoved(t, kind, true, "bob's Delete")
					w.h.postRecord(t, w.targetAPID)
					w.h.requireProcessed(t, id)
				})
			}
		})
	}
}

// TestPiefedFamilyModeratorsReadFailureRetries (R3): a moderators collection
// that cannot be read (a 500, or a document that is not a collection) decides
// nothing. The Undo or Delete is neither processed nor failed, so it stays
// pending for retry, and no removal is lifted or written.
func TestPiefedFamilyModeratorsReadFailureRetries(t *testing.T) {
	for _, pc := range modAuthorityPeers {
		t.Run(pc.p.dir, func(t *testing.T) {
			for _, failure := range []struct {
				name  string
				apply func(t *testing.T, w modWorld)
			}{
				{"collection_500", func(t *testing.T, w modWorld) {
					w.h.serveStatus(w.h.iriKey(pc.p.peerModeratorsID()), http.StatusInternalServerError)
				}},
				{"collection_is_a_note", func(t *testing.T, w modWorld) {
					w.h.serveObjectIRI(pc.p.peerModeratorsID(), map[string]any{
						"@context":     "https://www.w3.org/ns/activitystreams",
						"type":         "Note",
						"id":           pc.p.peerModeratorsID(),
						"attributedTo": pc.bob(),
						"content":      "<p>not a collection</p>",
					})
				}},
			} {
				t.Run("moderator_undo_"+failure.name, func(t *testing.T) {
					w := newModWorld(t, pc, modBridgedPost, pc.bob())
					inner := w.removeAsBob(t, modBridgedPost)
					failure.apply(t, w)

					undoID := w.announceUndo(t, "bob-unreadable", pc.bob(), inner)

					assertRetryable(t, w.h, undoID, "an Undo whose moderator authority cannot be read")
					w.assertRemoved(t, modBridgedPost, true, "the unread Undo")
				})
			}

			// A moderators read that fails because the community's host is
			// gone (a CDN edge 521 for the collection) keeps its host-gone
			// classification, so the queue treats it as it treats any other
			// host-gone failure; nothing is lifted or removed meanwhile.
			t.Run("moderator_undo_host_gone", func(t *testing.T) {
				w := newModWorld(t, pc, modBridgedPost, pc.bob())
				inner := w.removeAsBob(t, modBridgedPost)
				w.h.serveStatus(w.h.iriKey(pc.p.peerModeratorsID()), 521)

				undoID := w.announceUndo(t, "bob-host-gone", pc.bob(), inner)

				err := w.h.handler.Process(context.Background(), w.h.storedEvent(undoID))
				assert.True(t, errors.IsHostGone(err),
					"a moderators read on a gone host is host-gone, got %v", err)
				w.assertRemoved(t, modBridgedPost, true, "the Undo on a gone host")
			})

			t.Run("moderator_delete_host_gone", func(t *testing.T) {
				w := newModWorld(t, pc, modBridgedPost, pc.bob())
				w.h.serveStatus(w.h.iriKey(pc.p.peerModeratorsID()), 521)

				id, _ := w.announceDelete(t, "bob-host-gone", pc.bob(), w.targetAPID, false)

				err := w.h.handler.Process(context.Background(), w.h.storedEvent(id))
				assert.True(t, errors.IsHostGone(err),
					"a moderators read on a gone host is host-gone, got %v", err)
				w.assertRemoved(t, modBridgedPost, false, "the Delete on a gone host")
				w.h.postRecord(t, w.targetAPID)
			})

			t.Run("moderator_delete_collection_500", func(t *testing.T) {
				w := newModWorld(t, pc, modBridgedPost, pc.bob())
				w.h.serveStatus(w.h.iriKey(pc.p.peerModeratorsID()), http.StatusInternalServerError)

				id, _ := w.announceDelete(t, "bob-unreadable", pc.bob(), w.targetAPID, false)

				assertRetryable(t, w.h, id, "a Delete whose moderator authority cannot be read")
				w.assertRemoved(t, modBridgedPost, false, "the unread Delete")
				w.h.postRecord(t, w.targetAPID)
			})
		})
	}
}

// TestPiefedFamilyForgedUndoThenModeratorRestore is the acceptance case: in
// a PieFed community moderator bob removes alice's bridged post, mallory's
// Undo{Delete} carrying a Delete she forged with a summary leaves it removed,
// and bob's own Undo then restores it.
func TestPiefedFamilyForgedUndoThenModeratorRestore(t *testing.T) {
	pc := modAuthorityPeers[0]
	w := newModWorld(t, pc, modBridgedPost, pc.bob())
	bobDelete := w.removeAsBob(t, modBridgedPost)

	forged := w.deleteActivity(t, "acceptance-mallory-forged", pc.mallory(), pc.p.linkPost, true)
	malloryUndo := w.announceUndo(t, "acceptance-mallory", pc.mallory(), forged)
	w.h.requireProcessed(t, malloryUndo)
	w.assertRemoved(t, modBridgedPost, true, "after mallory's forged Undo")

	bobUndo := w.announceUndo(t, "acceptance-bob", pc.bob(), bobDelete)
	w.h.requireProcessed(t, bobUndo)
	w.assertRemoved(t, modBridgedPost, false, "after bob's Undo")
	restored, record := w.h.postRecord(t, pc.p.linkPost)
	assert.Equal(t, pc.p.linkTitle, record["title"])
	acceptance, _, err := w.h.manager.GetRecord(context.Background(), w.communityDID,
		materialize.CollectionAcceptance, testDigestRKey(w.targetATURI))
	require.NoError(t, err)
	_, currentCID, err := w.h.manager.GetRecord(context.Background(), restored.DID, restored.Collection, restored.RKey)
	require.NoError(t, err)
	assert.Equal(t, currentCID, strongRefCID(acceptance["subject"].(map[string]any)["cid"]),
		"the re-acceptance pins the current record")
}

// TestPiefedFamilyUndoDeleteOfUnmappedTargetNeedsAModerator (R1 on an
// unmapped target): moderator bob's Delete of an id the bridge never
// materialized lays a tombstone marker in the community's scope. Mallory, not
// a moderator, cannot retract it with an Undo{Delete} of her own; bob's Undo
// retracts it.
func TestPiefedFamilyUndoDeleteOfUnmappedTargetNeedsAModerator(t *testing.T) {
	for _, pc := range modAuthorityPeers {
		t.Run(pc.p.dir, func(t *testing.T) {
			ctx := context.Background()
			w := newModWorld(t, pc, modBridgedPost, pc.bob())
			unmappedAPID := "https://" + pc.p.host + "/post/9003"
			markerStands := func() bool {
				t.Helper()
				tombstoned, err := w.h.tombstones.ExistsFor(ctx, unmappedAPID, pc.p.groupID)
				require.NoError(t, err)
				return tombstoned
			}
			deleteID, bobDelete := w.announceDelete(t, "bob-unmapped", pc.bob(), unmappedAPID, false)
			w.h.requireProcessed(t, deleteID)
			require.True(t, markerStands(), "precondition: bob's Delete lays the marker in %s's scope", pc.p.groupID)

			forged := w.deleteActivity(t, "mallory-unmapped-forged", pc.mallory(), unmappedAPID, false)
			malloryUndo := w.announceUndo(t, "mallory-unmapped", pc.mallory(), forged)
			w.h.requireProcessed(t, malloryUndo)
			assert.True(t, markerStands(), "mallory's Undo leaves bob's marker standing")

			bobUndo := w.announceUndo(t, "bob-unmapped", pc.bob(), bobDelete)
			w.h.requireProcessed(t, bobUndo)
			assert.False(t, markerStands(), "bob's Undo retracts the marker")
		})
	}
}

// TestPiefedFamilyUndoDeleteOfUnmarkedUnmappedTargetReadsNoModerators (S1):
// an Undo{Delete} of an id the bridge never mapped and holds no delete marker
// for has nothing to retract, so it is skipped without reading the
// moderators collection: a collection that answers 500 leaves it processed,
// not retryable.
func TestPiefedFamilyUndoDeleteOfUnmarkedUnmappedTargetReadsNoModerators(t *testing.T) {
	for _, pc := range modAuthorityPeers {
		t.Run(pc.p.dir, func(t *testing.T) {
			ctx := context.Background()
			w := newModWorld(t, pc, modBridgedPost, pc.bob())
			unmappedAPID := "https://" + pc.p.host + "/post/9004"
			w.h.serveStatus(w.h.iriKey(pc.p.peerModeratorsID()), http.StatusInternalServerError)
			inner := w.deleteActivity(t, "bob-unmarked", pc.bob(), unmappedAPID, false)

			undoID := w.announceUndo(t, "bob-unmarked", pc.bob(), inner)

			w.h.requireProcessed(t, undoID)
			for _, scope := range []string{"", pc.p.groupID} {
				tombstoned, err := w.h.tombstones.ExistsFor(ctx, unmappedAPID, scope)
				require.NoError(t, err)
				assert.False(t, tombstoned, "no tombstone marker (scope %q)", scope)
			}
		})
	}
}

// TestPiefedFamilyAuthorsOwnDeleteIsAnAuthorDelete (I3): on a PieFed-family
// community the content author's own announced Delete is an author delete,
// whatever it carries: the mapping is deleted, the record is gone, and no
// removal record is written, for the content or for anyone's reply under it.
// A summary-bearing withReplies Delete of her comment does not cascade a
// removal onto carol's reply. The author is not a moderator.
func TestPiefedFamilyAuthorsOwnDeleteIsAnAuthorDelete(t *testing.T) {
	for _, pc := range modAuthorityPeers {
		t.Run(pc.p.dir, func(t *testing.T) {
			// The author's identity, not the moderators collection, decides:
			// a collection that answers 500 is never read.
			t.Run("post_without_summary_reads_no_moderators", func(t *testing.T) {
				w := newModWorld(t, pc, modBridgedPost, pc.bob())
				live, _ := w.h.postRecord(t, w.targetAPID)
				w.h.serveStatus(w.h.iriKey(pc.p.peerModeratorsID()), http.StatusInternalServerError)

				id, _ := w.announceDelete(t, "alice-own", pc.alice(), w.targetAPID, false)

				w.assertAuthorDeleted(t, live, w.targetATURI, "alice's summary-less Delete of her post")
				w.h.requireProcessed(t, id)
			})

			t.Run("post_with_summary", func(t *testing.T) {
				w := newModWorld(t, pc, modBridgedPost, pc.bob())
				live, _ := w.h.postRecord(t, w.targetAPID)

				id, _ := w.announceDelete(t, "alice-own-summary", pc.alice(), w.targetAPID, true)

				w.assertAuthorDeleted(t, live, w.targetATURI, "alice's summary-bearing Delete of her post")
				w.h.requireProcessed(t, id)
			})

			t.Run("comment_with_summary_and_replies_does_not_cascade", func(t *testing.T) {
				w := newModWorld(t, pc, modBridgedComment, pc.bob())
				live, _ := w.h.postRecord(t, w.targetAPID)
				replyATURI := atURIOf(t, w.h, pc.reply)
				inner := w.deleteActivity(t, "alice-own-with-replies", pc.alice(), w.targetAPID, true)
				inner["withReplies"] = true

				id, _ := w.announceDeleteActivity(t, "alice-own-with-replies", inner)

				w.assertAuthorDeleted(t, live, w.targetATURI, "alice's withReplies Delete of her comment")
				assert.False(t, w.recordStands(t, materialize.CollectionRemoval, replyATURI),
					"no removal record of carol's reply stands")
				w.h.postRecord(t, pc.reply)
				w.h.requireProcessed(t, id)
			})
		})
	}
}

// TestPiefedFamilyUndoDeleteOfDeletedContentNeedsTheAuthorOrAModerator (I4):
// on a PieFed-family community, content deleted with no removal record
// standing (alice's own delete of her post, a moderator's delete of a legacy
// post) comes back only on an Undo{Delete} by its author or a listed
// moderator. Mallory, neither, changes nothing, whoever her inner Delete
// names. The origin serves the content live with 200 throughout, as PieFed
// serves a deleted post, so the fetch does not decide the outcome.
func TestPiefedFamilyUndoDeleteOfDeletedContentNeedsTheAuthorOrAModerator(t *testing.T) {
	for _, pc := range modAuthorityPeers {
		t.Run(pc.p.dir, func(t *testing.T) {
			authorDeleted := func(t *testing.T) (modWorld, *store.APObjectMapping, map[string]any) {
				t.Helper()
				w := newModWorld(t, pc, modBridgedPost, pc.bob())
				live, _ := w.h.postRecord(t, w.targetAPID)
				id, inner := w.announceDelete(t, "alice-self", pc.alice(), w.targetAPID, false)
				w.h.requireProcessed(t, id)
				w.assertAuthorDeleted(t, live, w.targetATURI, "precondition: alice's own Delete")
				return w, live, inner
			}

			t.Run("non_moderator_undo_of_author_delete_keeps_it_deleted", func(t *testing.T) {
				w, live, aliceDelete := authorDeleted(t)

				undoID := w.announceUndo(t, "mallory-author-deleted", pc.mallory(), aliceDelete)

				w.h.requireProcessed(t, undoID)
				w.assertAuthorDeleted(t, live, w.targetATURI, "after mallory's Undo")
			})

			t.Run("author_undo_of_author_delete_restores", func(t *testing.T) {
				w, _, aliceDelete := authorDeleted(t)

				undoID := w.announceUndo(t, "alice-author-deleted", pc.alice(), aliceDelete)

				w.h.requireProcessed(t, undoID)
				_, record := w.h.postRecord(t, w.targetAPID)
				assert.Equal(t, pc.p.linkTitle, record["title"])
			})

			t.Run("non_moderator_undo_of_moderator_deleted_legacy_post_keeps_it_deleted", func(t *testing.T) {
				ctx := context.Background()
				w := newModWorld(t, pc, modBridgedPost, pc.bob())
				alicePost, err := w.h.objects.GetByAPID(ctx, pc.p.linkPost)
				require.NoError(t, err)
				legacyAPID := "https://" + pc.p.host + "/post/9005"
				const legacyRKey = "3kjzl5kcb2s2w"
				putLegacyPost(t, w.h, w.communityDID, alicePost.AuthorDID, legacyAPID, legacyRKey,
					time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC))
				legacyPage := pc.p.fixture(t, pc.p.announcedPostFixture())["object"].(map[string]any)["object"].(map[string]any)
				legacyPage["id"] = legacyAPID
				w.h.serveObjectIRI(legacyAPID, legacyPage)
				legacyGone := func(message string) {
					t.Helper()
					mapping, err := w.h.objects.GetByAPID(ctx, legacyAPID)
					require.NoError(t, err)
					assert.True(t, mapping.IsDeleted(), "%s: the legacy post's mapping is deleted", message)
					_, _, err = w.h.manager.GetRecord(ctx, w.communityDID, materialize.CollectionPost, legacyRKey)
					assert.True(t, errors.IsNotFound(err), "%s: the legacy post's record is gone, got %v", message, err)
				}
				deleteID, bobDelete := w.announceDelete(t, "bob-legacy", pc.bob(), legacyAPID, false)
				w.h.requireProcessed(t, deleteID)
				legacyGone("precondition: bob's Delete")

				undoID := w.announceUndo(t, "mallory-legacy", pc.mallory(), bobDelete)

				w.h.requireProcessed(t, undoID)
				legacyGone("after mallory's Undo")
			})
		})
	}
}
