package fanout

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/moderationactor"
	"tidepool/internal/store"
)

// Chunk 14 review round 1: a removal consumed before its subject, pause-held
// Announces of a removed subject, a Group's owed removals retried while it
// federates, a moderator who left the roster, and the service Person absent
// at claim. When in doubt, the removal goes out: a removed subject is never
// announced or served.

// C1 (native comment): a removal consumed before the comment it names (the
// two live in different repos, so the firehose does not order them) sticks:
// the comment's create announces no Create, it is never served (404, as a
// subject peers never received), and neither its restore nor a retry pass
// announces anything for it later.
func TestFanout_RemovalBeforeTheNativeCommentSticks(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	require.Equal(t, []string{"Create"}, innerTypes(t, groupAnnounces(t, w.db)), "setup: the post is announced")

	removal(t, svc, "create", fanCommentURI, "")
	assert.Nil(t, announceState(t, w.db, fanCommentURI), "a removal of an unknown subject records only its source")

	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "removed before it arrived"))

	assert.Equal(t, []string{"Create"}, innerTypes(t, groupAnnounces(t, w.db)),
		"the removed comment's create announces nothing")
	state := announceState(t, w.db, fanCommentURI)
	require.NotNil(t, state, "the comment is recorded")
	assert.Equal(t, "removed", state.State)
	assertNeverServed(t, w, fanNoteID)

	require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	assert.Equal(t, []string{"Create"}, innerTypes(t, groupAnnounces(t, w.db)),
		"a removal peers never saw the subject of owes them nothing")

	removal(t, svc, "delete", fanCommentURI, "")
	assert.Equal(t, []string{"Create"}, innerTypes(t, groupAnnounces(t, w.db)),
		"its restore announces neither an Undo nor a Create")
}

// C1 (post): a removal consumed before the post's first acceptance, the
// acceptance applied in line or deferred until the author's record arrives,
// leaves the post removed: no Create is announced and it is never served.
func TestFanout_RemovalBeforeTheFirstAcceptanceSticks(t *testing.T) {
	t.Run("acceptance applied in line", func(t *testing.T) {
		w := newFanoutWorld(t)
		w.mintServicePerson(t)
		svc := w.newService(t)
		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
		removal(t, svc, "create", fanPostURI, "")

		accept(t, svc, "create", fanPostURI, fanCIDA)

		assert.Empty(t, groupAnnounces(t, w.db), "no Create of a removed post")
		state := announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Equal(t, "removed", state.State)
		assertNeverServed(t, w, fanPageID)

		removal(t, svc, "delete", fanPostURI, "")
		assert.Empty(t, groupAnnounces(t, w.db), "its restore announces neither an Undo nor a Create")
	})

	t.Run("acceptance deferred until the author's record arrives", func(t *testing.T) {
		w := newFanoutWorld(t)
		w.mintServicePerson(t)
		pds := newFakePDS(t, pdsServesNewer)
		server := httptest.NewServer(pds)
		t.Cleanup(server.Close)
		fetcher := NewPDSRecordFetcher(server.Client(),
			pdsResolver{endpoints: map[string]string{fanAuthorDID: server.URL}})
		svc := w.newService(t, func(o *Options) { o.Fetcher = fetcher })
		acceptedCID := pds.accepted.cid.String()
		require.NoError(t, acceptCommit(svc, "create", fanPostURI, acceptedCID))
		require.Equal(t, acceptedCID, announceState(t, w.db, fanPostURI).DeferredAcceptedCID,
			"setup: the acceptance is deferred")

		removal(t, svc, "create", fanPostURI, "")
		authorPost(t, svc, "create", fanPostRKey, acceptedCID, "fetched title")

		assert.Empty(t, groupAnnounces(t, w.db), "the deferred acceptance announces no Create of a removed post")
		state := announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Equal(t, "removed", state.State)
		assertNeverServed(t, w, fanPageID)
	})
}

// I2: an Announce{Create} held on its author's pause, whose post the
// community removes during the pause, is not released when the pause
// lifts: it stays held on the subject behind the moderation Delete, and the
// restore releases it.
func TestFanoutQueue_PauseHeldAnnounceCreateStaysHeldWhileTheSubjectIsRemoved(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	createID := announceOf(t, groupAnnounces(t, w.db), "Create", fanPageID).ActivityID

	setAuthorTakedownStatus(t, w.db, fanAuthorDID, true)
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	runWorkerUntilIdle(t, worker)

	removal(t, svc, "create", fanPostURI, "")
	require.Equal(t, "removed", announceState(t, w.db, fanPostURI).State)

	setAuthorTakedownStatus(t, w.db, fanAuthorDID, false)
	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "held", HeldReason: "object", HeldSubject: fanPostURI},
		{Inbox: "https://b.test/inbox", State: "held", HeldReason: "object", HeldSubject: fanPostURI},
	}, deliveriesOf(t, w.db, createID), "the lift re-keys the Create onto its removed subject")
	runWorkerUntilIdle(t, worker)
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		assert.Equal(t, []string{"Delete"}, receivedInnerTypes(receivedAt(inbox.received(), path)),
			"%s receives the removal and not the removed post", path)
	}

	removal(t, svc, "delete", fanPostURI, "")
	runWorkerUntilIdle(t, worker)
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		assert.Equal(t, []string{"Delete", "Undo", "Create"}, receivedInnerTypes(receivedAt(inbox.received(), path)),
			"%s receives the post once it is restored", path)
	}
}

// I7: a Group that federates again without its resume hook (the hook's
// replay rolled back, or a Delete cancelled at claim after the resume)
// still sends its owed removal and its owed restore through the retry
// pass, RetryOwed.
func TestFanoutResume_RetrySendsOwedRemovalsAndRestores(t *testing.T) {
	ctx := context.Background()
	remove := func(t *testing.T, svc *Service) {
		accept(t, svc, "delete", fanPostURI, "")
		removal(t, svc, "create", fanPostURI, "")
	}
	restore := func(t *testing.T, svc *Service) {
		removal(t, svc, "delete", fanPostURI, "")
		accept(t, svc, "create", fanPostURI, fanCIDA)
	}
	for _, tc := range []struct {
		name string
		// arrange leaves the last moderation Announce cancelled at claim.
		arrange      func(t *testing.T, svc *Service, drain func(t *testing.T), w *fanoutWorld)
		wantReceived []string
	}{
		{
			name: "removal Delete cancelled at claim",
			arrange: func(t *testing.T, svc *Service, drain func(t *testing.T), w *fanoutWorld) {
				remove(t, svc)
				freezeGroup(t, w)
				drain(t)
			},
			wantReceived: []string{"Create", "Delete"},
		},
		{
			name: "restore Undo cancelled at claim",
			arrange: func(t *testing.T, svc *Service, drain func(t *testing.T), w *fanoutWorld) {
				remove(t, svc)
				drain(t)
				restore(t, svc)
				freezeGroup(t, w)
				drain(t)
			},
			wantReceived: []string{"Create", "Delete", "Undo"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			svc := w.newService(t)
			inbox, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)
			drain := func(t *testing.T) { runWorkerUntilIdle(t, worker) }
			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			drain(t)

			tc.arrange(t, svc, drain, w)
			require.NoError(t, w.hosted.SetFrozen(ctx, fanGroupDID, nil), "unfreeze without the resume hook")
			require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
			drain(t)

			for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
				assert.Equal(t, tc.wantReceived, receivedInnerTypes(receivedAt(inbox.received(), path)),
					"what %s received", path)
			}
		})
	}
}

// I5 (replay): a removal recorded while the Group was frozen, acted by a
// roster moderator who left the roster before the Group federates again,
// is replayed as the service Person's Delete, not the former moderator's.
func TestFanoutReplay_RemovalOfAModeratorWhoLeftTheRosterIsActedByTheServicePerson(t *testing.T) {
	for _, tc := range []struct {
		name          string
		leavesRoster  bool
		wantAuthorDID string
		wantActorID   string
	}{
		{"moderator still on the roster: acted as recorded", false, fanRosterModeratorDID, fanRosterModeratorActorID},
		{"moderator left the roster: the service Person acts", true, "", fanServicePersonID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replayRemovalOfARosterModerator(t, tc.leavesRoster, tc.wantAuthorDID, tc.wantActorID)
		})
	}
}

func replayRemovalOfARosterModerator(t *testing.T, leavesRoster bool, wantAuthorDID, wantActorID string) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	w.seedRemovalModerator(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	freezeGroup(t, w)
	accept(t, svc, "delete", fanPostURI, "")
	removal(t, svc, "create", fanPostURI, fanRosterModeratorDID)
	require.Equal(t, "did:plc:fanoutrostermod000000001", announceState(t, w.db, fanPostURI).RemovalAuthorDID,
		"setup: the removal is recorded as the moderator's")

	if leavesRoster {
		_, err := w.db.ExecContext(ctx, `DELETE FROM hosted_community_roles WHERE community_did = $1 AND member_did = $2`,
			fanGroupDID, fanRosterModeratorDID)
		require.NoError(t, err, "the moderator leaves the roster")
	}
	resumeGroupWith(t, w, svc)

	rows := groupAnnounces(t, w.db)
	require.Equal(t, []string{"Create", "Delete"}, innerTypes(t, rows), "the removal is replayed once")
	requireRemovalDelete(t, rows[1], wantAuthorDID, wantActorID, fanPageID)
}

// I4: when the moderator cannot act at claim and the service Person is
// absent, the moderation delivery is not lost: it is owed, and the retry
// pass sends it as the service Person's once the service Person exists.
func TestFanoutDelivery_RemovalWithNoActorAtClaimIsOwed(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	w.seedRemovalModerator(t)
	svc := w.newService(t)
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	runWorkerUntilIdle(t, worker)

	accept(t, svc, "delete", fanPostURI, "")
	removal(t, svc, "create", fanPostURI, fanRosterModeratorDID)
	require.Equal(t, []string{"Create", "Delete"}, innerTypes(t, groupAnnounces(t, w.db)),
		"setup: the moderator's Delete is enqueued")
	w.consumeFederationRecord(t, svc, federationOptOutOf(fanRosterModeratorDID))
	runWorkerUntilIdle(t, worker)
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		require.Equal(t, []string{"Create"}, receivedInnerTypes(receivedAt(inbox.received(), path)),
			"setup: with no one to act, %s is sent nothing", path)
	}

	w.mintServicePerson(t)
	require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	runWorkerUntilIdle(t, worker)

	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		posts := receivedAt(inbox.received(), path)
		require.Equal(t, []string{"Create", "Delete"}, receivedInnerTypes(posts), "%s receives the removal", path)
		deleted := receivedInnersOf(posts, "Delete")[0]
		assert.Equal(t, fanServicePersonID, deleted["actor"], "%s's Delete is the service Person's", path)
		assert.Equal(t, "spam", deleted["summary"])
	}
}

// I8: the moderator standing read from the bridge database. A member of
// another Group's roster only, an opted-out member, a member with no
// persona and a roster DID whose actor is a Group are each acted by the
// service Person; the roster member with a persona acts.
func TestModerationActorStoreLookup(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	w.seedRemovalModerator(t)
	svc := w.newService(t)
	const (
		otherGroupDID   = "did:plc:fanoutothergroup00000001"
		elsewhereDID    = "did:plc:fanoutelsewheremod000001"
		optedOutDID     = "did:plc:fanoutoptedoutmod0000001"
		personalessDID  = "did:plc:fanoutpersonaless0000001"
		groupAsModDID   = "did:plc:fanoutothergroup00000001"
		elsewhereHandle = "elsewhere.coves.social"
		optedOutHandle  = "optedout.coves.social"
	)
	other, err := w.personas.CreateGroupForCommunity(ctx, otherGroupDID, "othergroup")
	require.NoError(t, err)
	require.NoError(t, w.hosted.Upsert(ctx, store.HostedCommunity{
		DID: otherGroupDID, ActorID: other.ActorID, Name: "othergroup",
		Handle: "c-othergroup.coves.social", Visibility: "public",
	}))
	role := func(community, member string) {
		recordURI := "at://" + community + "/social.coves.community.moderator/" + member[len(member)-6:]
		require.NoError(t, w.hosted.UpsertRole(ctx, store.HostedCommunityRole{
			CommunityDID: community, MemberDID: member, Role: "moderator",
			RecordURI: recordURI, RecordCreatedAt: fanNow,
		}))
		w.listModerator(t, community, member, "https://coves.social/ap/actor/"+member, recordURI)
	}
	_, err = w.personas.CreateActorForDID(ctx, elsewhereDID, elsewhereHandle)
	require.NoError(t, err)
	role(otherGroupDID, elsewhereDID)
	_, err = w.personas.CreateActorForDID(ctx, optedOutDID, optedOutHandle)
	require.NoError(t, err)
	role(fanGroupDID, optedOutDID)
	w.consumeFederationRecord(t, svc, federationOptOutOf(optedOutDID))
	role(fanGroupDID, personalessDID)
	role(fanGroupDID, groupAsModDID)

	lookup := func(ctx context.Context, moderatorDID string) (moderationactor.Actor, error) {
		return moderationactor.Resolve(ctx, moderationactor.NewStoreLookup(w.db), fanGroupDID, "create",
			moderatorDID, fanServicePersonID, nil)
	}
	for _, tc := range []struct {
		name, moderatorDID      string
		wantActorID, wantAuthor string
	}{
		{"a roster member with a persona", fanRosterModeratorDID, fanRosterModeratorActorID, fanRosterModeratorDID},
		{"a moderator of another Group only", elsewhereDID, fanServicePersonID, ""},
		{"a roster member who opted out", optedOutDID, fanServicePersonID, ""},
		{"a roster member with no persona", personalessDID, fanServicePersonID, ""},
		{"a roster DID whose actor is a Group", groupAsModDID, fanServicePersonID, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actor, err := lookup(ctx, tc.moderatorDID)
			require.NoError(t, err)
			assert.Equal(t, tc.wantActorID, actor.ActorID)
			assert.Equal(t, tc.wantAuthor, actor.AuthorDID)
		})
	}
}

// assertNeverServed asserts GET /ap/object of objectID answers 404, as for a
// subject the Group never announced.
func assertNeverServed(t *testing.T, w *fanoutWorld, objectID string) {
	t.Helper()
	code, _, _ := getObject(t, w, objectID)
	assert.Equal(t, http.StatusNotFound, code, "GET %s: a subject never announced is not served", objectID)
}

// A held post whose restore is still owed (its removal deleted, its
// acceptance not back) is removed again under another record: no second
// Delete is sent, and the restore that follows undoes the Delete peers
// hold, its summary the removal code, never empty.
func TestFanout_ReRemovalOfAPostAwaitingItsRestoreKeepsTheCode(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	w.seedRemovalModerator(t)
	svc := w.newService(t)
	removeAnnouncedPost(t, w, svc, true)
	removal(t, svc, "delete", fanPostURI, "")
	require.Equal(t, "held", announceState(t, w.db, fanPostURI).State, "setup: the restore waits for the acceptance")

	removal(t, svc, "create", fanPostURI, "")
	require.Equal(t, []string{"Create", "Delete"}, innerTypes(t, groupAnnounces(t, w.db)), "no second Delete")
	removal(t, svc, "delete", fanPostURI, "")
	accept(t, svc, "create", fanPostURI, fanCIDA)

	rows := groupAnnounces(t, w.db)
	require.Equal(t, []string{"Create", "Delete", "Undo"}, innerTypes(t, rows))
	requireRestoreUndo(t, rows[2], fanPageID)
	assert.Equal(t, referenceID(innerActivity(t, rows[1])["id"]),
		referenceID(objectAt(t, rows[2].Payload, "object", "object")["id"]), "the Undo embeds the Delete peers hold")
}

// Round 2: with the service Person absent and the recorded moderator still
// on the roster but disabled or delivery-paused, the replay and the worker
// agree that nobody can act the removal: retry passes enqueue nothing while
// it stays owed, and once the service Person exists the removal goes out
// as theirs.
func TestFanoutResume_RemovalNobodyCanActIsKeptOwedWithoutNewRows(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		stop func(t *testing.T, w *fanoutWorld)
	}{
		{"moderator persona disabled", func(t *testing.T, w *fanoutWorld) {
			require.NoError(t, store.NewAPActors(w.db).SetEnabled(ctx, fanRosterModeratorDID, false))
		}},
		{"moderator delivery-paused", func(t *testing.T, w *fanoutWorld) {
			require.NoError(t, store.NewAPActors(w.db).SetPaused(ctx, fanRosterModeratorDID, true))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.seedRemovalModerator(t)
			svc := w.newService(t)
			inbox, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)
			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			runWorkerUntilIdle(t, worker)
			accept(t, svc, "delete", fanPostURI, "")
			removal(t, svc, "create", fanPostURI, fanRosterModeratorDID)
			tc.stop(t, w)
			runWorkerUntilIdle(t, worker)
			activities, deliveries := outboundActivityCount(t, w.db), outboundDeliveryCount(t, w.db)

			for range 3 {
				require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
				runWorkerUntilIdle(t, worker)
			}
			assert.Equal(t, activities, outboundActivityCount(t, w.db), "no activity is enqueued while nobody can act")
			assert.Equal(t, deliveries, outboundDeliveryCount(t, w.db), "no delivery is enqueued while nobody can act")

			w.mintServicePerson(t)
			require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
			runWorkerUntilIdle(t, worker)
			for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
				posts := receivedAt(inbox.received(), path)
				require.Equal(t, []string{"Create", "Delete"}, receivedInnerTypes(posts), "%s receives the removal", path)
				assert.Equal(t, fanServicePersonID, receivedInnersOf(posts, "Delete")[0]["actor"])
			}
		})
	}
}

// I2 (final review): a removal Delete left owed in a Group removed by
// status or by label (the service Person absent when the removal was
// consumed) is retried while the Group stays removed: RetryOwed selects
// Groups the AnnouncesRemovalsOnly predicate holds for and replays only
// their removals. A restore of a removed Group stays owed: its Undo would
// be cancelled at claim.
func TestFanoutRetry_OwedRemovalOfARemovedGroupIsSent(t *testing.T) {
	for _, removedBy := range []string{"status_removed", "label_removed"} {
		t.Run(removedBy, func(t *testing.T) {
			ctx := context.Background()
			w := newFanoutWorld(t)
			svc := w.newService(t)
			inbox, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)
			announcePost(t, svc, fanPostRKey, fanPostURI)
			authorPost(t, svc, "create", fanSecondPostRKey, fanCIDB, "second post")
			accept(t, svc, "create", fanSecondPostURI, fanCIDB)
			runWorkerUntilIdle(t, worker)
			requireInboxesReceived(t, inbox, []string{"Create", "Create"}, "setup: both posts are delivered")

			_, err := w.db.ExecContext(ctx, `UPDATE hosted_communities SET `+removedBy+` = true WHERE did = $1`, fanGroupDID)
			require.NoError(t, err)
			removal(t, svc, "create", fanPostURI, "")
			removal(t, svc, "create", fanSecondPostURI, "")
			removal(t, svc, "delete", fanSecondPostURI, "")
			runWorkerUntilIdle(t, worker)
			requireInboxesReceived(t, inbox, []string{"Create", "Create"},
				"setup: with no service Person, the removals are owed")

			w.mintServicePerson(t)
			require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
			runWorkerUntilIdle(t, worker)

			requireInboxesReceived(t, inbox, []string{"Create", "Create", "Delete"},
				"the owed removal is sent while the Group is removed; nothing for the post removed and restored")
			for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
				deleted := receivedInnersOf(receivedAt(inbox.received(), path), "Delete")[0]
				assert.Equal(t, fanServicePersonID, deleted["actor"], path)
				assert.Equal(t, fanPageID, referenceID(deleted["object"]), path)
			}
			require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
			assert.Len(t, groupAnnounces(t, w.db), 3, "a second pass sends nothing more")
		})
	}
}
