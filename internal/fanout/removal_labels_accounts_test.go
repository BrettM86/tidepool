package fanout

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/labels"
	"tidepool/internal/labels/labelstest"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Chunk 16 batch 2: account sources (label and PDS account status), label
// lapse, the community `!takedown` of a Group already status_removed, and
// the hosted path as the only one announcing a hosted subject's takedown.
const (
	// fanLabelCommentRKey is the native author's own comment on fanPostURI.
	fanLabelCommentRKey = "3mfanlblc001"
	fanLabelCommentURI  = "at://did:plc:fanoutauthor000000000001/social.coves.community.comment/3mfanlblc001"

	// fanLabelExpLayout is the RFC 3339 UTC form a label exp is written in.
	fanLabelExpLayout = "2006-01-02T15:04:05.000Z"
)

// dbExp is the database clock plus ahead, formatted as a label exp.
func (w *fanoutWorld) dbExp(t *testing.T, ahead time.Duration) string {
	t.Helper()
	var now time.Time
	require.NoError(t, w.db.QueryRowContext(context.Background(), `SELECT now()`).Scan(&now))
	return now.Add(ahead).UTC().Format(fanLabelExpLayout)
}

// awaitDBClockPast waits (deadline 10 s) until the database clock is past exp.
func (w *fanoutWorld) awaitDBClockPast(t *testing.T, exp string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var past bool
		require.NoError(t, w.db.QueryRowContext(context.Background(),
			`SELECT now() > $1::timestamptz`, exp).Scan(&past))
		return past
	}, 10*time.Second, 50*time.Millisecond, "the database clock did not pass exp %s within 10s", exp)
}

// moderationRowsSince is moderationRows after the first n, sorted: the rows
// one transaction enqueues share a created_at.
func moderationRowsSince(t *testing.T, w *fanoutWorld, n int) []string {
	t.Helper()
	rows := moderationRows(t, w)
	if n >= len(rows) {
		return []string{}
	}
	out := append([]string(nil), rows[n:]...)
	sort.Strings(out)
	return out
}

// pdsStatus is the PDS confirmation read the consume dispatcher makes for an
// #account frame: it answers status.
type pdsStatus struct{ status consume.RepoStatus }

func (p *pdsStatus) RepoStatus(context.Context, string) (consume.RepoStatus, error) {
	return p.status, nil
}

// accountDispatcher is the real consume dispatcher wired as cmd/tidepool
// wires it for #account frames: the PDS confirmation read, the bridged
// account takedowns and the fan-out service as the hosted-Group hook.
type accountDispatcher struct {
	dispatcher *consume.Dispatcher
	pds        *pdsStatus
	seq        int64
}

func (w *fanoutWorld) newAccountDispatcher(t *testing.T, svc *Service) *accountDispatcher {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	takedowns, err := outbound.NewTakedowns(outbound.TakedownsOptions{DB: w.db, Enqueuer: w.enqueuer, Logger: logger})
	require.NoError(t, err)
	pds := &pdsStatus{status: consume.RepoStatus{Active: true}}
	dispatcher, err := consume.NewDispatcher(consume.Options{
		DB:       w.db,
		Actors:   w.personas,
		Enqueuer: w.enqueuer,
		Resolver: handleResolver{handles: map[string]string{
			fanAuthorDID: fanAuthorHandle,
		}},
		UserOrigin:          fanUserOrigin,
		Logger:              logger,
		AccountStatus:       pds,
		AccountTakedowns:    takedowns,
		HostedAccountStatus: svc,
	})
	require.NoError(t, err)
	return &accountDispatcher{dispatcher: dispatcher, pds: pds}
}

// confirmed delivers the relay #account frame for did with status (active
// when status is "") while the PDS answers the same status, and requires it
// handled.
func (d *accountDispatcher) confirmed(t *testing.T, did, status string) {
	t.Helper()
	d.seq++
	active := status == ""
	d.pds.status = consume.RepoStatus{Active: active, Status: status}
	statusField := ""
	if status != "" {
		statusField = fmt.Sprintf(`,"status":%q`, status)
	}
	frame := fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"account",`+
		`"account":{"did":%q,"seq":%d,"time":"2026-12-01T12:00:00.000Z","active":%t%s}}`,
		did, 1_796_212_800_000_000+d.seq, did, d.seq, active, statusField)
	var event consume.JetstreamEvent
	require.NoError(t, json.Unmarshal([]byte(frame), &event), "the test frame is valid wire JSON")
	require.NoError(t, d.dispatcher.HandleEvent(context.Background(), &event),
		"the confirmed #account %q of %s is handled", status, did)
}

// B3 (DoD 2 and the PDS deliverable): an account source on an author covers
// every subject of theirs in the Group. The native author has an announced
// post and an announced comment; the remote author Bob two announced
// comments. A takedown gives each subject one Delete by the service Person,
// its lift one Undo{Delete} by the service Person. The PDS account status is
// driven through the consume dispatcher's confirmed #account path; Bob is no
// consumer-tracked repo, so only the native author's subjects move there.
// With the native federation switch off, the labels enqueue no Group row.
func TestFanoutLabels_AccountSourcesCoverEveryAuthorSubject(t *testing.T) {
	const (
		servicePerson = "https://coves.social/ap/actor/did:tidepool:moderation"
		nativePost    = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
		nativeComment = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.comment/3mfanlblc001"
		bobFirst      = "https://lemmy.test/comment/1"
		bobSecond     = "https://lemmy.test/comment/2"
	)
	lines := func(kind string, objects ...string) []string {
		out := []string{}
		for _, object := range objects {
			out = append(out, kind+" "+servicePerson+" "+object)
		}
		sort.Strings(out)
		return out
	}

	// world announces the native author's post and comment and Bob's two
	// comments.
	world := func(t *testing.T) (*fanoutWorld, *Service) {
		t.Helper()
		w := newFanoutWorld(t)
		w.mintServicePerson(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		comment(t, svc, fanAuthorDID, "create", fanLabelCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "the author's own comment"))
		seedRemoteComment(t, w)
		seedRemoteBobComment(t, w, "3mfanbob00002", bobSecond)
		require.Equal(t, []string{"Create", "Create"}, innerTypes(t, groupAnnounces(t, w.db)),
			"setup: the native post and comment are announced (Bob's comments are seeded announced)")
		return w, svc
	}

	for _, tc := range []struct {
		name        string
		takedown    func(t *testing.T, w *fanoutWorld, svc *Service) (lift func())
		wantDeletes []string
		wantUndos   []string
	}{
		{
			name: "account !takedown labels on both authors",
			takedown: func(t *testing.T, w *fanoutWorld, svc *Service) func() {
				labeler := w.newLabeler(t, svc)
				labeler.takedown(t, fanAuthorDID, "", false)
				labeler.takedown(t, fanRemoteBobDID, "", false)
				return func() {
					labeler.takedown(t, fanAuthorDID, "", true)
					labeler.takedown(t, fanRemoteBobDID, "", true)
				}
			},
			wantDeletes: lines("Delete", nativePost, nativeComment, bobFirst, bobSecond),
			wantUndos:   lines("Undo", nativePost, nativeComment, bobFirst, bobSecond),
		},
		{
			name: "PDS account status of the native author through the consume dispatcher",
			takedown: func(t *testing.T, w *fanoutWorld, svc *Service) func() {
				accounts := w.newAccountDispatcher(t, svc)
				accounts.confirmed(t, fanAuthorDID, "takendown")
				return func() { accounts.confirmed(t, fanAuthorDID, "") }
			},
			wantDeletes: lines("Delete", nativePost, nativeComment),
			wantUndos:   lines("Undo", nativePost, nativeComment),
		},
		{
			name: "PDS account status takendown, then deactivated, clears the source",
			takedown: func(t *testing.T, w *fanoutWorld, svc *Service) func() {
				accounts := w.newAccountDispatcher(t, svc)
				accounts.confirmed(t, fanAuthorDID, "takendown")
				return func() { accounts.confirmed(t, fanAuthorDID, "deactivated") }
			},
			wantDeletes: lines("Delete", nativePost, nativeComment),
			wantUndos:   lines("Undo", nativePost, nativeComment),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, svc := world(t)

			lift := tc.takedown(t, w, svc)
			assert.Equal(t, tc.wantDeletes, moderationRowsSince(t, w, 0),
				"one Delete by the service Person per subject of the taken-down author")

			before := len(moderationRows(t, w))
			lift()
			assert.Equal(t, tc.wantUndos, moderationRowsSince(t, w, before),
				"one Undo{Delete} by the service Person per subject once the takedown lifts")
		})
	}

	t.Run("held and moderator-removed posts of the labeled author", func(t *testing.T) {
		w := newFanoutWorld(t)
		w.mintServicePerson(t)
		svc := w.newService(t, atClock(fanNow))
		labeler := w.newLabeler(t, svc)
		announcePost(t, svc, fanPostRKey, fanPostURI)
		// Held: removed, its removal record deleted, the restore owed until
		// the acceptance is back.
		announcePost(t, svc, fanSecondPostRKey, fanSecondPostURI)
		accept(t, svc, "delete", fanSecondPostURI, "")
		removal(t, svc, "create", fanSecondPostURI, "")
		removal(t, svc, "delete", fanSecondPostURI, "")
		require.Equal(t, "held", announceState(t, w.db, fanSecondPostURI).State, "setup: the second post is held")
		// Removed by a removal record that stays.
		announcePost(t, svc, fanLabelPostThreeRKey, fanLabelPostThreeURI)
		accept(t, svc, "delete", fanLabelPostThreeURI, "")
		removal(t, svc, "create", fanLabelPostThreeURI, "")
		require.Equal(t, "removed", announceState(t, w.db, fanLabelPostThreeURI).State,
			"setup: the third post is removed")

		before := len(moderationRows(t, w))
		labeler.takedown(t, fanAuthorDID, "", false)
		assert.Equal(t, lines("Delete", nativePost), moderationRowsSince(t, w, before),
			"only the announced post gets a Delete: no second Delete for the held or the removed post")

		before = len(moderationRows(t, w))
		labeler.takedown(t, fanAuthorDID, "", true)
		assert.Equal(t, lines("Undo", nativePost), moderationRowsSince(t, w, before),
			"only the announced post gets an Undo{Delete}: none for the held post or the one whose removal stands")
		assert.Equal(t, "held", announceState(t, w.db, fanSecondPostURI).State, "the held post stays held")
		assert.Equal(t, "removed", announceState(t, w.db, fanLabelPostThreeURI).State,
			"the post whose removal record stands stays removed")
	})

	t.Run("native federation switch off", func(t *testing.T) {
		w, svc := world(t)
		off := w.newService(t, atClock(fanNow), func(o *Options) { o.NativeCommunityFederation = false })
		require.NotSame(t, svc, off)
		labeler := w.newLabeler(t, off)
		before := len(groupAnnounces(t, w.db))

		labeler.takedown(t, fanAuthorDID, "", false)
		labeler.takedown(t, fanRemoteBobDID, "", false)

		assert.Equal(t, before, len(groupAnnounces(t, w.db)), "no Group-signed row is enqueued")
	})
}

// B4 (DoD 5): an account `!takedown` with an exp lapses as a negation does:
// once the database clock passes the exp and ApplyLapsed runs, the post's
// Delete is undone once.
func TestFanoutLabels_AccountTakedownLapseUndoesTheDelete(t *testing.T) {
	const (
		deleted = "Delete https://coves.social/ap/actor/did:tidepool:moderation https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
		undone  = "Undo https://coves.social/ap/actor/did:tidepool:moderation https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
	)
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	labeler := w.newLabeler(t, svc)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	require.Equal(t, []string{"Create"}, innerTypes(t, groupAnnounces(t, w.db)), "setup: the post is announced")

	exp := w.dbExp(t, 2*time.Second)
	labeler.takedown(t, fanAuthorDID, exp, false)
	assert.Equal(t, []string{deleted}, moderationRows(t, w), "the expiring account !takedown enqueues one Delete")

	w.awaitDBClockPast(t, exp)
	_, err := labeler.store.ApplyLapsed(context.Background())
	require.NoError(t, err)

	assert.Equal(t, []string{deleted, undone}, moderationRows(t, w), "the lapse enqueues exactly one Undo{Delete}")
}

// B5 (DoD 4): a community `!takedown` consumed after the Group is already
// removed still adds its source to every announced subject: one Delete per
// post, delivered while the Group is removed. With status_removed set by the
// reconcile, the negation delivers nothing while status_removed holds, and
// the reconcile clearing it delivers one Undo{Delete} per post. With only a
// stale label_removed (no community-label sources) the Deletes go out too.
func TestFanoutLabels_CommunityTakedownOfAnAlreadyRemovedGroup(t *testing.T) {
	const (
		servicePerson = "https://coves.social/ap/actor/did:tidepool:moderation"
		firstPage     = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
		secondPage    = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0002"
	)
	received := func(kind string) []string {
		out := []string{}
		for _, inbox := range []string{"a.test/inbox", "b.test/inbox"} {
			for _, page := range []string{firstPage, secondPage} {
				out = append(out, inbox+" "+kind+" "+servicePerson+" "+page)
			}
		}
		sort.Strings(out)
		return out
	}
	enqueued := func(kind string) []string {
		return []string{kind + " " + servicePerson + " " + firstPage, kind + " " + servicePerson + " " + secondPage}
	}

	for _, tc := range []struct {
		name string
		// statusRemoved sets status_removed through the reconcile's hooked
		// setter; otherwise label_removed is set by SQL with no sources.
		statusRemoved bool
	}{
		{"status_removed set by the reconcile", true},
		{"label_removed already set with no community-label sources", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			svc := w.newService(t)
			inbox, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)
			labeler := w.newLabeler(t, svc)
			reconcile := store.NewHostedCommunitiesWithResume(w.db, svc.ReplayOwedTx)

			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first post")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			authorPost(t, svc, "create", fanSecondPostRKey, fanCIDB, "second post")
			accept(t, svc, "create", fanSecondPostURI, fanCIDB)
			runWorkerUntilIdle(t, worker)
			require.Equal(t, []string{"Create", "Create"}, innerTypes(t, groupAnnounces(t, w.db)),
				"setup: both posts are announced")

			if tc.statusRemoved {
				require.NoError(t, reconcile.SetVisibilityFrozenAndStatusRemoved(ctx, fanGroupDID, "public", nil, true),
					"the reconcile sets status_removed")
			} else {
				_, err := w.db.ExecContext(ctx,
					`UPDATE hosted_communities SET label_removed = true WHERE did = $1`, fanGroupDID)
				require.NoError(t, err)
			}

			sent := len(inbox.received())
			labeler.takedown(t, fanGroupDID, "", false)
			assert.Equal(t, enqueued("Delete"), moderationRowsSince(t, w, 0), "one Delete per post is enqueued")
			runWorkerUntilIdle(t, worker)
			assert.Equal(t, received("Delete"), receivedModeration(inbox.received()[sent:]),
				"each post's Delete reaches each follower inbox while the Group is removed")

			if !tc.statusRemoved {
				return
			}
			sent = len(inbox.received())
			labeler.takedown(t, fanGroupDID, "", true)
			runWorkerUntilIdle(t, worker)
			assert.Equal(t, []string{}, receivedModeration(inbox.received()[sent:]),
				"nothing reaches the inboxes while status_removed holds")

			sent = len(inbox.received())
			require.NoError(t, reconcile.SetVisibilityFrozenAndStatusRemoved(ctx, fanGroupDID, "public", nil, false),
				"the reconcile clears status_removed")
			runWorkerUntilIdle(t, worker)
			assert.Equal(t, received("Undo"), receivedModeration(inbox.received()[sent:]),
				"one Undo{Delete} per post reaches each follower inbox once status_removed clears")
		})
	}
}

// B6 (DoD 6): with the bridged takedowns applier and the hosted-Group
// applier both registered, as cmd/tidepool registers them, an admin
// removeContent (removal record plus record `!takedown`) or an account
// `!takedown` on a hosted post's native author is announced only by the
// Group: one Delete by the service Person, no bare author Delete, and no
// inbox resolution of the Group's own actor. The post's outbound state is
// made accepted, so the bridged path would act on it.
func TestFanoutLabels_OnlyTheHostedPathAnnouncesAHostedTakedown(t *testing.T) {
	const deleted = "Delete https://coves.social/ap/actor/did:tidepool:moderation https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"

	for _, tc := range []struct {
		name     string
		takedown func(t *testing.T, svc *Service, labeler *labelWorld)
	}{
		{
			name: "admin removeContent: removal record and record !takedown",
			takedown: func(t *testing.T, svc *Service, labeler *labelWorld) {
				removal(t, svc, "create", fanPostURI, "")
				labeler.takedown(t, fanPostURI, "", false)
			},
		},
		{
			name: "account !takedown on the native author",
			takedown: func(t *testing.T, _ *Service, labeler *labelWorld) {
				labeler.takedown(t, fanAuthorDID, "", false)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			testutil.TruncateIfExists(t, w.db, "repo_state")
			w.mintServicePerson(t)
			svc := w.newService(t)
			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			require.Equal(t, []string{"Create"}, innerTypes(t, groupAnnounces(t, w.db)), "setup: the post is announced")
			acceptedOutboundObject(t, w.db, store.OutboundObject{
				ATURI:              fanPostURI,
				APObjectID:         fanPageID,
				LastCID:            fanCIDA,
				LastRev:            "3mfanrev00001",
				CommunityDID:       fanGroupDID,
				CommunityAPID:      fanGroupActorID,
				TranslatedSnapshot: postSnapshot(t, fanPostURI, fanGroupDID, fanGroupActorID),
			})

			inboxes := &recordingInboxes{t: t}
			enqueuer, err := outbound.NewEnqueuer(outbound.EnqueuerOptions{
				DB:         w.db,
				Translator: outbound.NewTranslator(fanUserOrigin, ""),
				Inboxes:    inboxes,
				Actors:     store.NewAPActors(w.db),
				UserOrigin: fanUserOrigin,
			})
			require.NoError(t, err)
			takedowns, err := outbound.NewTakedowns(outbound.TakedownsOptions{
				DB:       w.db,
				Enqueuer: enqueuer,
				Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			require.NoError(t, err)
			labeler := &labelWorld{
				store: labels.NewPostgresStore(w.db, svc.LabelApplier(), takedowns.LabelApplier()),
				key:   labelstest.NewKey(t),
			}

			tc.takedown(t, svc, labeler)

			assert.Equal(t, []string{deleted}, moderationRows(t, w),
				"exactly one Announce{Delete}, signed by the Group, its inner actor the service Person")
			assert.Equal(t, []string{}, deleteActivities(t, w.db, fanAuthorDID), "no bare author-signed Delete")
			assert.NotContains(t, inboxes.resolved(), fanGroupActorID, "the Group's own inbox is never resolved")
		})
	}
}

// I12 (final review): lifting a confirmed account takedown restores the
// author's subjects as Coves does. The author's post and comment were
// removed by the community first; the author edited the comment and replied
// in the removed thread (held); then their account was taken down and the
// community restored both, which the takedown still held removed. The lift
// sends each Undo{Delete}, the comment's catch-up Update and the held reply.
// The lift runs before the dispatcher clears the takedown pause, so the ban
// check must not read the pause being lifted.
func TestFanoutLabels_AccountTakedownLiftSendsTheAuthorsCatchUp(t *testing.T) {
	const heldReplyRKey = "3mfanlblc002"
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t, atClock(fanNow))
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	accounts := w.newAccountDispatcher(t, svc)

	announcePost(t, svc, fanPostRKey, fanPostURI)
	comment(t, svc, fanAuthorDID, "create", fanLabelCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "first words"))
	removal(t, svc, "create", fanLabelCommentURI, "")
	accept(t, svc, "delete", fanPostURI, "")
	removal(t, svc, "create", fanPostURI, "")
	comment(t, svc, fanAuthorDID, "update", fanLabelCommentRKey, fanCIDB,
		commentRecord(fanPostURI, fanPostURI, "edited while removed"))
	comment(t, svc, fanAuthorDID, "create", heldReplyRKey, fanCIDC,
		commentRecord(fanPostURI, fanPostURI, "replied while removed"))
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Create", "Delete", "Delete"},
		"setup: the community removes both; the edit and the reply are held")

	accounts.confirmed(t, fanAuthorDID, "takendown")
	removal(t, svc, "delete", fanLabelCommentURI, "")
	removal(t, svc, "delete", fanPostURI, "")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Create", "Delete", "Delete"},
		"setup: the takedown keeps both removed after the community restores them")

	accounts.confirmed(t, fanAuthorDID, "")
	runWorkerUntilIdle(t, worker)

	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		posts := receivedAt(inbox.received(), path)
		require.Equal(t, []string{"Create", "Create", "Delete", "Delete", "Undo", "Undo", "Update", "Create"},
			receivedInnerTypes(posts), "%s: the lift restores both, then sends the edit and the held reply", path)
		updated, _ := receivedInnersOf(posts, "Update")[0]["object"].(map[string]any)
		assert.Contains(t, updated["content"], "edited while removed", path)
		created := receivedInnersOf(posts, "Create")
		reply, _ := created[len(created)-1]["object"].(map[string]any)
		assert.Contains(t, reply["content"], "replied while removed", path)
	}
}

// I12 edge (final review r2, Suggestion 5): a relay inactive frame the PDS
// answers active lifts the account-status source but keeps the confirmed
// takedown pause (pauseActorKeepingTakedownTx). The lift's restores still
// treat that pause as no ban, so the author's catch-up Update and held reply
// are enqueued rather than refused for good, and the takedown pause holds
// them at the worker. They go out after the Undos once a confirmed active
// frame clears the pause.
func TestFanoutLabels_AccountLiftKeepingThePauseHoldsTheCatchUp(t *testing.T) {
	const heldReplyRKey = "3mfanlblc002"
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t, atClock(fanNow))
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	accounts := w.newAccountDispatcher(t, svc)

	announcePost(t, svc, fanPostRKey, fanPostURI)
	comment(t, svc, fanAuthorDID, "create", fanLabelCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "first words"))
	removal(t, svc, "create", fanLabelCommentURI, "")
	accept(t, svc, "delete", fanPostURI, "")
	removal(t, svc, "create", fanPostURI, "")
	comment(t, svc, fanAuthorDID, "update", fanLabelCommentRKey, fanCIDB,
		commentRecord(fanPostURI, fanPostURI, "edited while removed"))
	comment(t, svc, fanAuthorDID, "create", heldReplyRKey, fanCIDC,
		commentRecord(fanPostURI, fanPostURI, "replied while removed"))
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Create", "Delete", "Delete"},
		"setup: the community removes both; the edit and the reply are held")
	accounts.confirmed(t, fanAuthorDID, "takendown")
	removal(t, svc, "delete", fanLabelCommentURI, "")
	removal(t, svc, "delete", fanPostURI, "")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Create", "Delete", "Delete"},
		"setup: the takedown keeps both removed after the community restores them")

	accounts.frame(t, fanAuthorDID, false, "takendown", consume.RepoStatus{Active: true})
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Create", "Delete", "Delete", "Undo", "Undo"},
		"the lift restores both; the kept takedown pause holds the author's catch-up")

	accounts.confirmed(t, fanAuthorDID, "")
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Create", "Delete", "Delete", "Undo", "Undo", "Update", "Create"},
		"clearing the pause releases the catch-up Update and the held reply")
}

// frame delivers the relay #account frame for did (active, status) while
// the PDS answers pds, and requires it handled.
func (d *accountDispatcher) frame(t *testing.T, did string, active bool, status string, pds consume.RepoStatus) {
	t.Helper()
	d.seq++
	d.pds.status = pds
	statusField := ""
	if status != "" {
		statusField = fmt.Sprintf(`,"status":%q`, status)
	}
	frame := fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"account",`+
		`"account":{"did":%q,"seq":%d,"time":"2026-12-01T12:00:00.000Z","active":%t%s}}`,
		did, 1_796_212_800_000_000+d.seq, did, d.seq, active, statusField)
	var event consume.JetstreamEvent
	require.NoError(t, json.Unmarshal([]byte(frame), &event), "the test frame is valid wire JSON")
	require.NoError(t, d.dispatcher.HandleEvent(context.Background(), &event),
		"the #account frame of %s is handled", did)
}

// takedownSourceCount counts atURI's outbound_takedown_sources rows: the
// bridged-community takedown set.
func takedownSourceCount(t *testing.T, w *fanoutWorld, atURI string) int {
	t.Helper()
	var n int
	require.NoError(t, w.db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM outbound_takedown_sources WHERE at_uri = $1`, atURI).Scan(&n))
	return n
}

// S18 (final review r4): a record `!takedown` that arrives before a hosted
// Group subject's record and announce state is recorded in the bridged takedown
// set (the subject is not yet known as hosted); its negation, once the
// subject is the Group's, removes that source, so no row is left to hold
// the subject's deliveries on HeldReasonObject.
func TestFanoutLabels_RecordTakedownNegationClearsAnEarlyBridgedTakedownSource(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	takedowns, err := outbound.NewTakedowns(outbound.TakedownsOptions{
		DB: w.db, Enqueuer: w.enqueuer, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	labeler := &labelWorld{
		store: labels.NewPostgresStore(w.db, svc.LabelApplier(), takedowns.LabelApplier()),
		key:   labelstest.NewKey(t),
	}
	labeler.takedown(t, fanPostURI, "", false)
	require.Equal(t, 1, takedownSourceCount(t, w, fanPostURI), "setup: the early label is a bridged takedown source")
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	require.NotNil(t, announceState(t, w.db, fanPostURI), "setup: the subject is now the Group's")

	labeler.takedown(t, fanPostURI, "", true)

	assert.Equal(t, 0, takedownSourceCount(t, w, fanPostURI), "the negation removes the bridged takedown source")
}
