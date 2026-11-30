package ingest

import (
	"context"
	stderrors "errors"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// peerThreadComment is one comment of a seeded peer thread: its id, the id
// it replies to, and its text.
type peerThreadComment struct{ id, parent, text string }

// seedPeerComments delivers each comment, in order, as the community's
// Announce{Create{Note}}: p's in_announce_create_note.json with the Note's
// id (and its url and context where the peer sends them), inReplyTo and text
// rewritten, a published time i minutes after 2026-11-01T12:00:00Z (the
// record key derives from published and id, repo.DeterministicTID, and a long
// chain sharing one published collides), and fresh activity ids
// <activities>announce/create/<tag><i> and <activities>create/<tag><i>. Every
// Note is served at its id, as the peer serves a live comment, and must
// materialize under its parent.
func seedPeerComments(t *testing.T, h *harness, p peerFixtures, group *remoteActor, activities, tag string, comments []peerThreadComment) {
	t.Helper()
	seedPeerCommentsBy(t, h, p, group, activities, tag, comments, nil)
}

// seedPeerCommentsBy is seedPeerComments with the comments whose id authors
// names written by that actor IRI (the Create's actor and the Note's
// attributedTo); the actor's document must already be served. The others keep
// the fixture's author.
func seedPeerCommentsBy(t *testing.T, h *harness, p peerFixtures, group *remoteActor, activities, tag string, comments []peerThreadComment, authors map[string]string) {
	t.Helper()
	for i, c := range comments {
		announce := p.fixture(t, "in_announce_create_note.json")
		announce["id"] = activities + "announce/create/" + tag + strconv.Itoa(i)
		create := announce["object"].(map[string]any)
		create["id"] = activities + "create/" + tag + strconv.Itoa(i)
		note := create["object"].(map[string]any)
		if author, ok := authors[c.id]; ok {
			create["actor"] = author
			note["attributedTo"] = author
		}
		note["id"] = c.id
		note["inReplyTo"] = c.parent
		note["published"] = time.Date(2026, 11, 1, 12, i, 0, 0, time.UTC).Format("2006-01-02T15:04:05.000000Z")
		if _, ok := note["url"]; ok {
			note["url"] = c.id
		}
		if _, ok := note["context"]; ok {
			note["context"] = c.id + "/context"
		}
		note["content"] = "<p>" + c.text + "</p>\n"
		if _, ok := note["contentMap"]; ok {
			note["contentMap"] = map[string]any{"en": note["content"]}
		}
		note["source"] = map[string]any{"content": c.text, "mediaType": "text/markdown"}
		h.serveObjectIRI(c.id, note)
		require.Equal(t, http.StatusAccepted, h.deliver(group, announce))
		h.drain()

		_, record := h.postRecord(t, c.id)
		require.Equal(t, atURIOf(t, h, c.parent),
			record["reply"].(map[string]any)["parent"].(map[string]any)["uri"],
			"precondition: %s is materialized under %s", c.id, c.parent)
	}
}

// peerCommentLockWorld is a peer thread materialized through the peer's
// announces, with the native side (newNativeSide) standing beside it so
// native replies into the thread go through the real consumer.
type peerCommentLockWorld struct {
	h            *harness
	p            peerFixtures
	group        *remoteActor
	communityDID string
	dispatcher   *consume.Dispatcher
}

// commentLockRow is one row of a comment-subtree lock table. setup runs
// before the Lock and returns the native reply the Lock must refuse. outside,
// when set, returns a native reply outside the locked subtree, admitted while
// the Lock stands (checked before the refusal, so it runs either way). undo: after the refusal the community announces
// Undo{Lock} and the identical reply is admitted. held: the reply is neither
// admitted nor refused but held as retryable (assertNativeReplyHeld), because
// the chain above it cannot be read; heldReason, when set, is a phrase the
// held error must carry. lock picks what is locked: the target comment (the
// default), a post in another thread of the community, or nothing; for the
// last two the reply must be admitted. then, when set, runs after the
// refusal with the refused reply.
type commentLockRow struct {
	name       string
	setup      func(t *testing.T, w peerCommentLockWorld) nativeComment
	outside    func(t *testing.T, w peerCommentLockWorld) nativeComment
	then       func(t *testing.T, c commentLockCase, w peerCommentLockWorld, refused nativeComment)
	undo       bool
	held       bool
	heldReason string
	lock       commentLockPlacement
}

// commentLockPlacement is what a commentLockRow locks before the reply.
type commentLockPlacement int

const (
	// lockTargetComment delivers the peer's Announce{Lock} of the target.
	lockTargetComment commentLockPlacement = iota
	// lockPostInOtherThread records the community's lock on a post in
	// another of its threads: a standing lock that is not in this thread.
	lockPostInOtherThread
	// lockNothing leaves the community holding no lock at all.
	lockNothing
)

// commentLockCase is a peer's comment-subtree lock: seed materializes the
// thread, target is the comment the Lock names, and lockFixture/undoFixture
// are the peer's Announce{Lock} and Announce{Undo{Lock}} of a post, rewritten
// to target the comment (both peers lock a comment with the same shape as a
// post; the Lock's object is the comment's id).
type commentLockCase struct {
	p           peerFixtures
	seed        func(t *testing.T, h *harness) *remoteActor
	target      string
	lockFixture string
	undoFixture string
}

// run runs each row in a fresh harness.
func (c commentLockCase) run(t *testing.T, rows []commentLockRow) {
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := c.newWorld(t)
			reply := row.setup(t, w)
			switch row.lock {
			case lockTargetComment:
				c.lock(t, w)
			case lockPostInOtherThread:
				lockPostInAnotherThread(t, w)
				assertNativeReplyAdmitted(t, w, reply)
				return
			case lockNothing:
				assertNativeReplyAdmitted(t, w, reply)
				return
			}

			if row.outside != nil {
				assertNativeReplyAdmitted(t, w, row.outside(t, w))
			}
			if row.held {
				err := assertNativeReplyHeld(t, w, reply)
				if row.heldReason != "" {
					assert.Contains(t, err.Error(), row.heldReason)
				}
				return
			}
			assertNativeReplyRefused(t, w, reply)
			if row.undo {
				c.unlock(t, w)
				assertNativeReplyAdmitted(t, w, reply)
			}
			if row.then != nil {
				row.then(t, c, w, reply)
			}
		})
	}
}

func (c commentLockCase) newWorld(t *testing.T) peerCommentLockWorld {
	t.Helper()
	h := newHarness(t)
	group := c.seed(t, h)
	community, err := h.communities.GetByAPGroupID(context.Background(), c.p.groupID)
	require.NoError(t, err)
	native := newNativeSide(t, h)
	return peerCommentLockWorld{h: h, p: c.p, group: group, communityDID: community.DID, dispatcher: native.dispatcher}
}

// lock delivers the peer's Announce{Lock} of the target comment.
func (c commentLockCase) lock(t *testing.T, w peerCommentLockWorld) {
	t.Helper()
	c.lockComment(t, w, c.target, "")
}

// unlock delivers the peer's Announce{Undo{Lock}} of the target comment.
func (c commentLockCase) unlock(t *testing.T, w peerCommentLockWorld) {
	t.Helper()
	c.unlockComment(t, w, c.target, "")
}

// lockComment delivers the peer's Announce{Lock} with its object rewritten to
// target and requires the lock recorded on it, bound to the community. A
// non-empty tag suffixes every activity id, so a second Lock is a new
// activity rather than a redelivery.
func (c commentLockCase) lockComment(t *testing.T, w peerCommentLockWorld, target, tag string) {
	t.Helper()
	lock := c.p.fixture(t, c.lockFixture)
	inner := lock["object"].(map[string]any)
	require.Equal(t, "Lock", inner["type"])
	require.Equal(t, c.p.linkPost, inner["object"], "%s locks the peer's post; the row aims it at a comment", c.lockFixture)
	inner["object"] = target
	tagActivityIDs(lock, tag)
	require.Equal(t, http.StatusAccepted, w.h.deliver(w.group, lock))
	w.h.drain()
	w.h.requireProcessed(t, lock["id"].(string))
	lockedBy, locked, found := lockStateFor(t, w.h.db, atURIOf(t, w.h, target))
	require.True(t, found && locked, "precondition: the announced Lock locks %s", target)
	require.Equal(t, w.communityDID, lockedBy)
}

// unlockComment delivers the peer's Announce{Undo{Lock}} with the inner
// Lock's object rewritten to target and requires target's row to read
// unlocked; tag is as for lockComment.
func (c commentLockCase) unlockComment(t *testing.T, w peerCommentLockWorld, target, tag string) {
	t.Helper()
	undo := c.p.fixture(t, c.undoFixture)
	inner := undo["object"].(map[string]any)["object"].(map[string]any)
	require.Equal(t, "Lock", inner["type"])
	require.Equal(t, c.p.linkPost, inner["object"])
	inner["object"] = target
	tagActivityIDs(undo, tag)
	require.Equal(t, http.StatusAccepted, w.h.deliver(w.group, undo))
	w.h.drain()
	w.h.requireProcessed(t, undo["id"].(string))
	_, locked, _ := lockStateFor(t, w.h.db, atURIOf(t, w.h, target))
	require.False(t, locked, "precondition: Announce{Undo{Lock}} leaves %s unlocked", target)
}

// tagActivityIDs appends "-"+tag to the id of activity and of every activity
// nested in its object chain; an empty tag leaves them as they are.
func tagActivityIDs(activity map[string]any, tag string) {
	if tag == "" {
		return
	}
	for current := activity; current != nil; {
		if id, ok := current["id"].(string); ok {
			current["id"] = id + "-" + tag
		}
		next, _ := current["object"].(map[string]any)
		current = next
	}
}

// subtreeUnlockRow: both peers write a comment lock onto the comment and its
// whole subtree, and an unlock the same way (PieFed routes.py:1355-1361 and
// :1772-1775; Lemmy 1.0 community/lock.rs:80 and :140 through
// update_locked_for_comment_and_children). So after Lock A, Undo{Lock B} for
// B a child of A opens B's subtree only: the refused reply to B is admitted,
// a reply to nested (under B; skipped when "") is admitted, and a reply to
// sibling (A's other child) is still refused. A later Lock A overwrites B's
// subtree again, so a new reply to B is refused. seedSibling materializes
// sibling; replies are numbered from n.
func subtreeUnlockRow(child, nested, sibling string, seedSibling func(t *testing.T, w peerCommentLockWorld), n int) commentLockRow {
	return commentLockRow{
		name: "unlock_child_under_locked_ancestor",
		setup: func(t *testing.T, w peerCommentLockWorld) nativeComment {
			seedSibling(t, w)
			return w.reply(t, n, w.bridged(t, child))
		},
		then: func(t *testing.T, c commentLockCase, w peerCommentLockWorld, refused nativeComment) {
			c.unlockComment(t, w, child, "child")
			_, locked, _ := lockStateFor(t, w.h.db, atURIOf(t, w.h, c.target))
			require.True(t, locked, "precondition: the Undo on the child leaves the lock on %s", c.target)
			assertNativeReplyAdmitted(t, w, refused)
			if nested != "" {
				assertNativeReplyAdmitted(t, w, w.reply(t, n+1, w.bridged(t, nested)))
			}
			assertNativeReplyRefused(t, w, w.reply(t, n+2, w.bridged(t, sibling)))

			c.lockComment(t, w, c.target, "again")
			assertNativeReplyRefused(t, w, w.reply(t, n+3, w.bridged(t, child)))
		},
	}
}

// bridged is the reply ref of a materialized peer object.
func (w peerCommentLockWorld) bridged(t *testing.T, apID string) nativeRef {
	t.Helper()
	mapping, err := w.h.objects.GetByAPID(context.Background(), apID)
	require.NoError(t, err, "precondition: %s is mapped", apID)
	return nativeRef{mapping.ATURI, mapping.CID}
}

// reply is native reply n by mtCommenterDID in the peer post's thread, to
// parent.
func (w peerCommentLockWorld) reply(t *testing.T, n int, parent nativeRef) nativeComment {
	t.Helper()
	return nativeComment{
		did: mtCommenterDID, rkey: fmt.Sprintf("3lzclcomment%02d", n),
		root:      w.bridged(t, w.p.linkPost),
		parent:    parent,
		createRev: fmt.Sprintf("3lzclrev0000%02d", n),
		createCID: fmt.Sprintf("bafyreih5xbmigkq5ikyhqiqhqzbwuqjxeitgtzwyxvjhfsfvswsxmncl%02d", n),
		editRev:   fmt.Sprintf("3lzclrev0001%02d", n),
		editCID:   fmt.Sprintf("bafyreih5xbmigkq5ikyhqiqhqzbwuqjxeitgtzwyxvjhfsfvswsxmncm%02d", n),
		timeUS:    1_775_000_000_100_000 + int64(n)*100,
	}
}

// admitNative creates reply through the consumer and requires it admitted
// and federated.
func (w peerCommentLockWorld) admitNative(t *testing.T, reply nativeComment) {
	t.Helper()
	require.NoError(t, w.dispatcher.HandleEvent(context.Background(), reply.create(t)),
		"precondition: the native reply %s is admitted", reply.atURI())
	require.Equal(t, 1, outboundRowsFor(t, w.h.db, reply.atURI()))
}

// assertNativeReplyRefused: the consumer refuses reply permanently as
// parent-locked, and nothing is written for it or sent.
func assertNativeReplyRefused(t *testing.T, w peerCommentLockWorld, reply nativeComment) {
	t.Helper()
	deliveriesBefore := rowCount(t, w.h.db, "outbound_deliveries")
	err := w.dispatcher.HandleEvent(context.Background(), reply.create(t))
	require.Error(t, err, "a native reply inside the locked comment's subtree is refused")
	assert.True(t, stderrors.Is(err, consume.ErrPermanentEvent), "refused permanently (err=%v)", err)
	assert.Contains(t, err.Error(), "parent-locked")
	assert.Zero(t, outboundRowsFor(t, w.h.db, reply.atURI()), "nothing is written for the refused reply")
	assert.Equal(t, deliveriesBefore, rowCount(t, w.h.db, "outbound_deliveries"), "and nothing is sent")
}

// assertNativeReplyHeld: the consumer cannot tell whether reply is under the
// lock, so it neither admits it nor refuses it permanently: the error is
// retryable, and nothing is written for it or sent.
func assertNativeReplyHeld(t *testing.T, w peerCommentLockWorld, reply nativeComment) error {
	t.Helper()
	deliveriesBefore := rowCount(t, w.h.db, "outbound_deliveries")
	err := w.dispatcher.HandleEvent(context.Background(), reply.create(t))
	require.Error(t, err, "a native reply whose chain cannot be read is not admitted")
	assert.False(t, stderrors.Is(err, consume.ErrPermanentEvent), "held as retryable, not refused permanently (err=%v)", err)
	assert.Contains(t, err.Error(), "cannot tell")
	assert.Zero(t, outboundRowsFor(t, w.h.db, reply.atURI()), "nothing is written for the held reply")
	assert.Equal(t, deliveriesBefore, rowCount(t, w.h.db, "outbound_deliveries"), "and nothing is sent")
	return err
}

// lockPostInAnotherThread records the community's lock on a post mapped in
// another of its threads — the shape of an old locked announcement post.
func lockPostInAnotherThread(t *testing.T, w peerCommentLockWorld) {
	t.Helper()
	ctx := context.Background()
	post, err := w.h.objects.PutMapping(ctx, store.APObjectMapping{
		APID:           "https://piefed.test/post/4242",
		APType:         "Page",
		OriginInstance: "piefed.test",
		DID:            w.communityDID,
		CommunityDID:   w.communityDID,
		Collection:     materialize.CollectionPost,
		RKey:           "3lzclotherpost",
		CID:            "bafyreih5xbmigkq5ikyhqiqhqzbwuqjxeitgtzwyxvjhfsfvswsxmnclzz",
	})
	require.NoError(t, err)
	require.NoError(t, store.NewObjectModeration(w.h.db).SetLock(ctx,
		store.ModeratedObject{ATURI: post.ATURI, APID: post.APID, CommunityDID: w.communityDID}, true))
}

// unreadableChild clears B's parent edge and removes B's record from its
// repo, so a walk reaching B cannot get past it.
func unreadableChild(t *testing.T, w peerCommentLockWorld) {
	t.Helper()
	child := atURIOf(t, w.h, piefedLockChild)
	_, err := w.h.db.ExecContext(context.Background(),
		`UPDATE ap_objects SET parent_at_uri = NULL WHERE at_uri = $1`, child)
	require.NoError(t, err)
	mapping, err := w.h.objects.GetByAPID(context.Background(), piefedLockChild)
	require.NoError(t, err)
	_, err = w.h.manager.DeleteRecord(context.Background(), mapping.DID, mapping.Collection, mapping.RKey)
	require.NoError(t, err, "precondition: B's record is removed from its repo")
}

// cycleUnderChild seeds D under B and points B's parent edge at D, so a walk
// from D loops D -> B -> D. It returns the native reply to D.
func cycleUnderChild(t *testing.T, w peerCommentLockWorld) nativeComment {
	t.Helper()
	seedPeerComments(t, w.h, piefedPeer, w.group, piefedActivities, "comment-lock-cycle-", []peerThreadComment{
		{piefedLockGrandchild, piefedLockChild, "a reply to the reply"},
	})
	_, err := w.h.db.ExecContext(context.Background(),
		`UPDATE ap_objects SET parent_at_uri = $1 WHERE at_uri = $2`,
		atURIOf(t, w.h, piefedLockGrandchild), atURIOf(t, w.h, piefedLockChild))
	require.NoError(t, err)
	return w.reply(t, 5, w.bridged(t, piefedLockGrandchild))
}

// assertNativeReplyAdmitted: the consumer admits reply and it federates.
func assertNativeReplyAdmitted(t *testing.T, w peerCommentLockWorld, reply nativeComment) {
	t.Helper()
	deliveriesBefore := rowCount(t, w.h.db, "outbound_deliveries")
	require.NoError(t, w.dispatcher.HandleEvent(context.Background(), reply.create(t)),
		"the native reply %s is admitted", reply.atURI())
	assert.Equal(t, 1, outboundRowsFor(t, w.h.db, reply.atURI()))
	assert.Greater(t, rowCount(t, w.h.db, "outbound_deliveries"), deliveriesBefore, "and it federates")
}

// The PieFed thread piefedModCommentLockSubtree locks: post 42 -> /comment/20
// (C) -> /comment/21 (B). Every comment is alice's.
const (
	piefedLockComment = "https://piefed.test/comment/20"
	piefedLockChild   = "https://piefed.test/comment/21"
	// piefedLockGrandchild (D) and piefedLockGreatGrandchild (E) hang under B
	// in the rows that seed them.
	piefedLockGrandchild      = "https://piefed.test/comment/22"
	piefedLockGreatGrandchild = "https://piefed.test/comment/23"
	// piefedLockSibling is C's other child, seeded by the rows that need it.
	piefedLockSibling = "https://piefed.test/comment/24"
	piefedActivities  = "https://piefed.test/activities/"
)

// piefedModCommentLockSubtree (G7): a PieFed moderator locking a comment sends
// the same Announce{Lock} as for a post, its object the comment's public_url
// (app/shared/tasks/locks.py:56-63, :85-142). PieFed turns replies off on the
// comment and its whole subtree (app/activitypub/routes.py:1355-1361, path @>
// ARRAY[id]) and refuses a reply whose parent has replies off
// (app/activitypub/util.py:2356). So a native reply anywhere under the locked
// comment is refused like a reply in a locked thread, and Announce{Undo{Lock}}
// (routes.py:1746-1780) admits the identical reply again.
func piefedModCommentLockSubtree(t *testing.T) {
	childReply := func(t *testing.T, w peerCommentLockWorld) nativeComment {
		return w.reply(t, 1, w.bridged(t, piefedLockChild))
	}
	commentLockCase{
		p: piefedPeer,
		seed: func(t *testing.T, h *harness) *remoteActor {
			group, _ := deliverPeerLinkPost(t, h, piefedPeer, "actor_person.json")
			seedPeerComments(t, h, piefedPeer, group, piefedActivities, "comment-lock-", []peerThreadComment{
				{piefedLockComment, piefedLinkPost, "a comment"},
				{piefedLockChild, piefedLockComment, "a reply"},
			})
			return group
		},
		target:      piefedLockComment,
		lockFixture: "in_announce_lock_page.json",
		undoFixture: "in_announce_undo_lock_page.json",
	}.run(t, []commentLockRow{
		{name: "bridged_child", setup: childReply},
		{
			// A native comment N under C, admitted before the lock; the
			// reply is to N.
			name: "native_intermediate",
			setup: func(t *testing.T, w peerCommentLockWorld) nativeComment {
				intermediate := w.reply(t, 2, w.bridged(t, piefedLockComment))
				w.admitNative(t, intermediate)
				return w.reply(t, 3, nativeRef{intermediate.atURI(), intermediate.createCID})
			},
		},
		{
			// 52 bridged levels under C, deeper than the native depth cap
			// (maxCommentDepth = 50, internal/consume/comments.go:27).
			name: "deep_chain",
			setup: func(t *testing.T, w peerCommentLockWorld) nativeComment {
				chain := make([]peerThreadComment, 52)
				parent := piefedLockComment
				for i := range chain {
					id := "https://piefed.test/comment/" + strconv.Itoa(100+i)
					chain[i] = peerThreadComment{id, parent, "level " + strconv.Itoa(i+2)}
					parent = id
				}
				seedPeerComments(t, w.h, piefedPeer, w.group, piefedActivities, "comment-lock-deep-", chain)
				require.Equal(t, "https://piefed.test/comment/151", parent)
				return w.reply(t, 4, w.bridged(t, parent))
			},
		},
		{
			// Mappings written before migration 076 carry no parent edge.
			name: "legacy_edges",
			setup: func(t *testing.T, w peerCommentLockWorld) nativeComment {
				_, err := w.h.db.ExecContext(context.Background(),
					`UPDATE ap_objects SET parent_at_uri = NULL WHERE at_uri = ANY($1)`,
					pq.Array([]string{atURIOf(t, w.h, piefedLockComment), atURIOf(t, w.h, piefedLockChild)}))
				require.NoError(t, err)
				return childReply(t, w)
			},
		},
		{
			// B carries no parent edge and its record cannot be read, so the
			// walk stops at B while the community holds a lock on a comment
			// in this thread (C).
			name: "unreadable_chain_held",
			setup: func(t *testing.T, w peerCommentLockWorld) nativeComment {
				unreadableChild(t, w)
				return childReply(t, w)
			},
			held:       true,
			heldReason: "its parent cannot be read",
		},
		{
			// The walk stops at B, and the community's only lock is on a
			// post in another thread: nothing in this thread can be missed.
			name: "unreadable_chain_post_lock_elsewhere_admitted",
			setup: func(t *testing.T, w peerCommentLockWorld) nativeComment {
				unreadableChild(t, w)
				return childReply(t, w)
			},
			lock: lockPostInOtherThread,
		},
		{
			name: "unreadable_chain_no_lock_admitted",
			setup: func(t *testing.T, w peerCommentLockWorld) nativeComment {
				unreadableChild(t, w)
				return childReply(t, w)
			},
			lock: lockNothing,
		},
		{
			// B's edge points at its own child D: the walk from D ends on
			// the cycle, with C locked in this thread.
			name:       "parent_cycle_held",
			setup:      cycleUnderChild,
			held:       true,
			heldReason: "a cycle in the parent chain",
		},
		{
			name:  "parent_cycle_post_lock_elsewhere_admitted",
			setup: cycleUnderChild,
			lock:  lockPostInOtherThread,
		},
		{
			// D under B was mapped before migration 076 (no edge) and its
			// author deleted it, record and all. The delete keeps D's parent
			// edge, so the walk from E passes through D to the lock on C.
			name: "author_deleted_legacy_ancestor",
			setup: func(t *testing.T, w peerCommentLockWorld) nativeComment {
				seedPeerComments(t, w.h, piefedPeer, w.group, piefedActivities, "comment-lock-deleted-", []peerThreadComment{
					{piefedLockGrandchild, piefedLockChild, "a reply to the reply"},
					{piefedLockGreatGrandchild, piefedLockGrandchild, "a reply below it"},
				})
				_, err := w.h.db.ExecContext(context.Background(),
					`UPDATE ap_objects SET parent_at_uri = NULL WHERE at_uri = $1`, atURIOf(t, w.h, piefedLockGrandchild))
				require.NoError(t, err)
				del := w.p.fixture(t, "in_announce_delete_note_no_summary.json")
				del["id"] = piefedActivities + "announce/delete/comment-lock-deleted"
				inner := del["object"].(map[string]any)
				inner["id"] = piefedActivities + "delete/comment-lock-deleted"
				inner["object"] = piefedLockGrandchild
				require.Equal(t, http.StatusAccepted, w.h.deliver(w.group, del))
				w.h.drain()
				w.h.requireProcessed(t, del["id"].(string))
				deleted, err := w.h.objects.GetByAPID(context.Background(), piefedLockGrandchild)
				require.NoError(t, err)
				require.True(t, deleted.IsDeleted(), "precondition: D is deleted by its author")
				return w.reply(t, 6, w.bridged(t, piefedLockGreatGrandchild))
			},
		},
		{name: "undo_lock", setup: childReply, undo: true},
		subtreeUnlockRow(piefedLockChild, "", piefedLockSibling, func(t *testing.T, w peerCommentLockWorld) {
			seedPeerComments(t, w.h, piefedPeer, w.group, piefedActivities, "comment-lock-sibling-", []peerThreadComment{
				{piefedLockSibling, piefedLockComment, "another reply"},
			})
		}, 7),
	})
}
