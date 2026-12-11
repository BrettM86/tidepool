package hostedcommunities_test

import (
	"context"
	"database/sql"
	stderrors "errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostedcommunities"
	"tidepool/internal/store"
)

// Chunk 14a: the reconciler's resume paths run the resume hook (the fan-out
// replay of owed transitions) in the transaction that makes the Group
// federate again.

// resumeCall is what a recording resume hook saw: the Group, and whether it
// federates as read on the hook's transaction.
type resumeCall struct {
	GroupDID  string
	Federates bool
}

// resumeRecorder is a resume hook that records each call and returns err.
type resumeRecorder struct {
	mu    sync.Mutex
	calls []resumeCall
	err   error
}

func (r *resumeRecorder) hook(database *sql.DB) store.ResumeHook {
	return func(ctx context.Context, tx *sql.Tx, groupDID string) error {
		state, err := store.NewHostedCommunities(database).GetFederationStateForUpdateTx(ctx, tx, groupDID)
		if err != nil {
			return err
		}
		r.mu.Lock()
		r.calls = append(r.calls, resumeCall{GroupDID: groupDID, Federates: state.Federates(true)})
		r.mu.Unlock()
		return r.err
	}
}

func (r *resumeRecorder) seen() []resumeCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]resumeCall(nil), r.calls...)
}

// resumingReconciler is a fresh reconciler over the fixture's database and
// AppView whose store runs recorder's hook.
func resumingReconciler(t *testing.T, f *recordsFixture, recorder *resumeRecorder) *hostedcommunities.Reconciler {
	t.Helper()
	return newReconciler(t, hostedcommunities.Options{
		DB:         f.db,
		AppViewURL: f.appView.URL(),
		Personas:   f.svc,
		Resolver:   f.resolver,
		Resume:     recorder.hook(f.db),
	})
}

// B9: a live profile record making a frozen private Group public again
// (writeProfile) and a reconcile clearing status_removed (reconcileOne) each
// run the resume hook in the transaction that makes the Group federate; a
// failing hook commits nothing of the change.
func TestReconciler_ResumePathsRunTheResumeHook(t *testing.T) {
	const (
		community = "did:plc:r14acommunitytech"
		owner     = "did:plc:r14aowner"
		name      = "r14atech"
	)
	for _, tc := range []struct {
		name string
		// stop makes the minted Group not federate.
		stop func(t *testing.T, f *recordsFixture)
		// resume makes it federate again through r.
		resume func(t *testing.T, f *recordsFixture, r *hostedcommunities.Reconciler) error
		// stillStopped reports whether the stop is still in force.
		stillStopped func(t *testing.T, f *recordsFixture) bool
	}{
		{
			name: "a public profile record unfreezes a private Group",
			stop: func(t *testing.T, f *recordsFixture) {
				f.profile(t, community, "update", profileRecord(name, "", "", instanceDID, "private"))
				require.True(t, frozenAt(t, f.db, community).Valid, "setup: the private profile freezes the Group")
			},
			resume: func(t *testing.T, f *recordsFixture, r *hostedcommunities.Reconciler) error {
				return r.HandleCommunityRecord(t.Context(), community, collectionProfile, "self", "update",
					profileRecord(name, "", "", instanceDID, "public"))
			},
			stillStopped: func(t *testing.T, f *recordsFixture) bool {
				return frozenAt(t, f.db, community).Valid
			},
		},
		{
			name: "a live status clears status_removed",
			stop: func(t *testing.T, f *recordsFixture) {
				f.appView.setStatus(community, "removed")
				require.NoError(t, f.reconciler.Reconcile(t.Context()))
				require.True(t, hostedStateOf(t, f.db, community).StatusRemoved, "setup: stored status-removed")
				f.appView.setStatus(community, "")
			},
			resume: func(t *testing.T, f *recordsFixture, r *hostedcommunities.Reconciler) error {
				return r.Reconcile(t.Context())
			},
			stillStopped: func(t *testing.T, f *recordsFixture) bool {
				return hostedStateOf(t, f.db, community).StatusRemoved
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMintedFixture(t, community, "c-r14atech.coves.social", name, owner)
			tc.stop(t, f)
			require.False(t, federating(t, f.db, community), "setup: the Group does not federate")
			recorder := &resumeRecorder{}

			require.NoError(t, tc.resume(t, f, resumingReconciler(t, f, recorder)))

			assert.Contains(t, recorder.seen(), resumeCall{GroupDID: "did:plc:r14acommunitytech", Federates: true},
				"the hook runs in the transaction where the Group federates again")
			assert.True(t, federating(t, f.db, community))
		})

		t.Run(tc.name+": a failing hook commits nothing", func(t *testing.T) {
			f := newMintedFixture(t, community, "c-r14atech.coves.social", name, owner)
			tc.stop(t, f)
			recorder := &resumeRecorder{err: stderrors.New("injected resume failure")}

			require.Error(t, tc.resume(t, f, resumingReconciler(t, f, recorder)), "the hook's failure fails the change")

			assert.True(t, tc.stillStopped(t, f), "the change is rolled back")
			assert.False(t, federating(t, f.db, community))
		})
	}
}

// B10 (guard): a frozen Group with an owed Update that is then deleted
// announces only its Delete{Group}, which reaches each follower inbox, and
// no Update.
func TestHandleCommunityRecord_DeletedFrozenGroupWithAnOwedUpdateAnnouncesOnlyItsDelete(t *testing.T) {
	const postURI = "at://did:plc:u1author/social.coves.community.postv2/3mr14apost01"
	f := newUpdateFixture(t)
	ctx := t.Context()
	inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, updateCommunity)

	tx, err := f.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	announcedAt := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	require.NoError(t, store.NewAnnounceStates(f.db).UpsertTx(ctx, tx, store.AnnounceState{
		GroupDID:         updateCommunity,
		SubjectURI:       postURI,
		SubjectKind:      store.AnnounceSubjectPost,
		AuthorDID:        "did:plc:u1author",
		AcceptanceRKey:   "3mr14aaccept1",
		State:            "announced",
		LastAnnouncedCID: "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4",
		AcceptedCID:      "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqrsqxi3jgxte",
		RecordCID:        "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqrsqxi3jgxte",
		Record:           []byte(`{"$type":"social.coves.community.postv2","title":"edited while frozen","createdAt":"2026-12-01T10:00:00.000Z"}`),
		AnnounceSeq:      1,
		AnnouncedAt:      &announcedAt,
		UnsentTransition: store.UnsentUpdateOwed,
	}))
	require.NoError(t, tx.Commit())
	frozen := time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)
	require.NoError(t, store.NewHostedCommunities(f.db).SetFrozen(ctx, updateCommunity, &frozen))

	f.profile(t, updateCommunity, "delete", nil)
	drainGroupDeliveries(t, f.db, f.svc, client)

	assertOneGroupDelete(t, "a.test", inboxA)
	assertOneGroupDelete(t, "b.test", inboxB)
	assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, groupDeliveryInboxes(t, f.db, updateCommunity),
		"the Delete{Group} is the Group's only activity")
	assert.Empty(t, groupDeliveryInboxesOfKind(t, f.db, updateCommunity, "Update"), "no Update is enqueued")
}
