package fanout

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/bluesky-social/indigo/atproto/labeling"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/acceptrec"
	"tidepool/internal/consume"
	"tidepool/internal/labels"
	"tidepool/internal/labels/labelstest"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

const (
	fanSecondGroupDID  = "did:plc:fanoutgroup0000000000002"
	fanSecondGroupName = "fanoutsecond"
	fanBridgedPostRKey = "3mfanbridge01"
)

// retargeted is the author's post record naming another community.
func retargeted(title, communityDID string) map[string]any {
	record := postRecord(title)
	record["community"] = communityDID
	return record
}

// bridgedPostBinding stores the direct delivery of fanOtherAuthorDID's post
// to the bridged Lemmy community.
func bridgedPostBinding(t *testing.T, w *fanoutWorld) {
	t.Helper()
	acceptedOutboundObject(t, w.db, store.OutboundObject{
		ATURI:              fanBridgedPostURI,
		APObjectID:         fanBridgedPageID,
		LastCID:            fanCIDA,
		LastRev:            "3mfanrev00001",
		CommunityDID:       fanBridgedCommunityDID,
		CommunityAPID:      fanBridgedCommunityAPID,
		TranslatedSnapshot: postSnapshot(t, fanBridgedPostURI, fanBridgedCommunityDID, fanBridgedCommunityAPID),
	})
}

// A post belongs to the community its first record names: postv2's
// community is immutable, so a later record naming another community is
// refused, and its post keeps one announce state.
func TestFanout_APostBelongsToOneCommunity(t *testing.T) {
	ctx := context.Background()

	t.Run("a hosted post retargeted at another hosted Group stays in its own", func(t *testing.T) {
		w := newFanoutWorld(t)
		second, err := w.personas.CreateGroupForCommunity(ctx, fanSecondGroupDID, fanSecondGroupName)
		require.NoError(t, err)
		require.NoError(t, w.hosted.Upsert(ctx, store.HostedCommunity{
			DID: fanSecondGroupDID, ActorID: second.ActorID, Name: fanSecondGroupName,
			Handle: "c-" + fanSecondGroupName + ".coves.social", Visibility: "public",
		}))
		svc := w.newService(t)
		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
		accept(t, svc, "create", fanPostURI, fanCIDA)

		require.NoError(t, svc.HandleAuthorPost(ctx, fanAuthorDID, fanPostRKey, "update", fanCIDB,
			retargeted("moved title", fanSecondGroupDID)), "the retargeting record is refused, not failed")
		require.NoError(t, svc.HandleAcceptance(ctx, fanSecondGroupDID, acceptrec.SubjectRKey(fanPostURI), "create",
			acceptance(fanPostURI, fanCIDB)), "an acceptance in the other Group is refused, not failed")

		assert.Equal(t, []string{"Create"}, innerKinds(groupAnnounces(t, w.db)), "the other Group announces nothing")
		other, err := store.NewAnnounceStates(w.db).Get(ctx, fanSecondGroupDID, fanPostURI)
		require.NoError(t, err)
		assert.Nil(t, other, "the other Group holds no state for the post")
		own := announceState(t, w.db, fanPostURI)
		require.NotNil(t, own)
		assert.Equal(t, fanGroupDID, own.GroupDID)
		assert.Equal(t, fanCIDA, own.RecordCID, "the refused record is not stored")

		authorPost(t, svc, "delete", fanPostRKey, "", "")
		assert.Equal(t, []string{"Create", "Delete"}, innerKinds(groupAnnounces(t, w.db)),
			"the author's delete retracts the post from its Group")
	})

	t.Run("a hosted post retargeted at a bridged community is claimed and refused", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t)
		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")

		err := svc.HandleAuthorPost(ctx, fanAuthorDID, fanPostRKey, "update", fanCIDB,
			retargeted("moved title", fanBridgedCommunityDID))
		require.NoError(t, err, "claimed, so the bridged engine never admits it")
		own := announceState(t, w.db, fanPostURI)
		require.NotNil(t, own)
		assert.Equal(t, fanCIDA, own.RecordCID)
	})

	t.Run("a bridged post retargeted at a hosted Group gets no announce state", func(t *testing.T) {
		w := newFanoutWorld(t)
		bridgedPostBinding(t, w)
		svc := w.newService(t)

		err := svc.HandleAuthorPost(ctx, fanOtherAuthorDID, fanBridgedPostRKey, "update", fanCIDB,
			retargeted("moved title", fanGroupDID))
		require.NoError(t, err)
		require.False(t, errors.Is(err, consume.ErrSkipUnclaimed))
		state, err := store.NewAnnounceStates(w.db).GetBySubject(ctx, fanBridgedPostURI)
		require.NoError(t, err)
		assert.Nil(t, state)
		require.NoError(t, svc.HandleAcceptance(ctx, fanGroupDID, acceptrec.SubjectRKey(fanBridgedPostURI), "create",
			acceptance(fanBridgedPostURI, fanCIDB)))
		state, err = store.NewAnnounceStates(w.db).GetBySubject(ctx, fanBridgedPostURI)
		require.NoError(t, err)
		assert.Nil(t, state, "an acceptance of it in the hosted Group writes none either")
		assert.Empty(t, groupAnnounces(t, w.db))
	})

	t.Run("a subject has one announce state", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t)
		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
		tx, err := w.db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		state := newSubjectState(fanSecondGroupDID, fanPostURI, fanAuthorDID)
		assert.Error(t, store.NewAnnounceStates(w.db).UpsertTx(ctx, tx, state),
			"a second Group's row for the subject violates UNIQUE (subject_uri)")
	})
}

// The bridged-community takedown of a post Tidepool delivered to a bridged
// community is decided by that delivery's binding: retargeting the post at a
// hosted Group, even with an announce state row present, never moves its
// takedown off the bridged path.
func TestFanoutTakedown_RetargetingABridgedPostDoesNotEvadeItsTakedown(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	testutil.TruncateIfExists(t, w.db, "coves_labels", "coves_label_cursor", "repo_state",
		"outbound_takedown_sources", "outbound_takedowns")
	_, err := w.personas.CreateActorForDID(ctx, fanOtherAuthorDID, fanOtherAuthorHandle)
	require.NoError(t, err)
	bridgedPostBinding(t, w)
	svc := w.newService(t)
	require.NoError(t, svc.HandleAuthorPost(ctx, fanOtherAuthorDID, fanBridgedPostRKey, "update", fanCIDB,
		retargeted("moved title", fanGroupDID)))

	// A state row for the subject, as one written before the refusal
	// existed would be.
	tx, err := w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, store.NewAnnounceStates(w.db).UpsertTx(ctx, tx,
		newSubjectState(fanGroupDID, fanBridgedPostURI, fanOtherAuthorDID)))
	require.NoError(t, tx.Commit())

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
	labelStore := labels.NewPostgresStore(w.db, takedowns.LabelApplier())
	labelKey := labelstest.NewKey(t)
	require.NoError(t, labelStore.Commit(ctx, labels.Cursor{Epoch: 0, Seq: 1}, labelstest.Sign(t, labelKey, labeling.Label{
		SourceDID: "did:web:coves.social", URI: fanBridgedPostURI, Val: "!takedown",
	})))

	assert.Equal(t, []string{fanBridgedPageID}, deleteActivities(t, w.db, fanOtherAuthorDID),
		"the takedown reaches the bridged community")
	assert.Contains(t, inboxes.resolved(), fanBridgedCommunityAPID)
}

// The acceptance collection is wanted from every repo: an acceptance in a
// repo that is not a minted hosted Group is skipped unclaimed before its
// record is read, so a malformed one there never becomes a DLQ row.
func TestFanout_AcceptanceOutsideAHostedGroupIsSkippedBeforeParsing(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	svc := w.newService(t)
	malformed := map[string]any{"$type": "social.coves.community.acceptance", "subject": "not a strong ref"}

	for _, repo := range []string{fanBridgedCommunityDID, "did:plc:someuserrepo000000000001"} {
		err := svc.HandleAcceptance(ctx, repo, "3mnotakey", "create", malformed)
		assert.ErrorIs(t, err, consume.ErrSkipUnclaimed, "repo %s", repo)
		assert.NotErrorIs(t, err, consume.ErrPermanentEvent, "repo %s", repo)
	}
	err := svc.HandleAcceptance(ctx, fanGroupDID, "3mnotakey", "create", malformed)
	assert.ErrorIs(t, err, consume.ErrPermanentEvent, "a malformed acceptance in a hosted Group is permanent")
}
