package hostedcommunities_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/store"
)

// Chunk 07 fix round 1: the ban mirror is loaded when a Group is minted
// live, a failed load is retried, a load running beside the firehose never
// undoes a ban delete, each community's mirror is its own, and an invalid
// ban record never drops a ban Coves enforces.

const banOtherCommunityDID = "did:plc:b13othercommunity"

// TestHandleCommunityRecord_LiveMintLoadsTheCommunityBans (I5): a Group
// minted from the firehose loads its community's ban records; a failed load
// leaves the mint standing and is loaded by the retry.
func TestHandleCommunityRecord_LiveMintLoadsTheCommunityBans(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failPage int
	}{
		{"the load succeeds", -1},
		{"the load fails and is retried", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := hostedTestDB(t)
			svc, _ := newPersonasService(t, database)
			appView := newFakeAppView(t, [][]*fakeCommunity{{{
				DID: banCommunityDID, Handle: "c-b13bans.coves.social", Name: "b13bans",
				HostedBy: instanceDID, GetVisibility: "public", SubscriberCount: 2,
				Roster: []fakeRole{{Subject: banOwnerDID, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
			}}})
			pds := newFakePDS(t, banCommunityDID)
			pds.setPages(tc.failPage, []listedBan{{RKey: banAlphaRKey, CID: banCIDA, Record: mirrorBanRecord(banAlphaDID, "")}})
			reconciler := newReconciler(t, hostedcommunities.Options{
				DB:         database,
				AppViewURL: appView.URL(),
				Personas:   svc,
				Resolver:   fakeResolver{banCommunityDID: "c-b13bans.coves.social", banOwnerDID: "b13bansowner.coves.social"},
				PDS:        pds,
			})
			f := &banFixture{db: database, bans: store.NewHostedCommunityBans(database), pds: pds, reconciler: reconciler}

			require.NoError(t, reconciler.HandleCommunityRecord(t.Context(), banCommunityDID, collectionProfile, "self", "create",
				profileRecord("b13bans", "Bans", "Ban mirror.", instanceDID, "public")))
			require.True(t, federating(t, database, banCommunityDID), "the profile create mints the Group")

			if tc.failPage >= 0 {
				assert.Nil(t, f.mirrored(t, banAlphaDID), "the failed load mirrors nothing")
				pds.setPages(-1, []listedBan{{RKey: banAlphaRKey, CID: banCIDA, Record: mirrorBanRecord(banAlphaDID, "")}})
				require.NoError(t, reconciler.RetryFailedBanLoads(t.Context()))
			}
			assert.NotNil(t, f.mirrored(t, banAlphaDID), "the community's existing ban is mirrored")
		})
	}
}

// TestHandleCommunityRecord_PartialLiveMintLoadsTheCommunityBans (round 2
// N1): a live mint that commits the Group but fails on a roster persona
// fails the event and still loads the community's bans; a failed load there
// is queued for the retry, since the replay finds the Group minted and does
// not load bans again.
func TestHandleCommunityRecord_PartialLiveMintLoadsTheCommunityBans(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failPage int
	}{
		{"the load succeeds", -1},
		{"the load fails and is retried", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := hostedTestDB(t)
			svc, _ := newPersonasService(t, database)
			appView := newFakeAppView(t, [][]*fakeCommunity{{{
				DID: banCommunityDID, Handle: "c-b13bans.coves.social", Name: "b13bans",
				HostedBy: instanceDID, GetVisibility: "public", SubscriberCount: 2,
				Roster: []fakeRole{{Subject: banOwnerDID, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
			}}})
			pds := newFakePDS(t, banCommunityDID)
			pds.setPages(tc.failPage, []listedBan{{RKey: banAlphaRKey, CID: banCIDA, Record: mirrorBanRecord(banAlphaDID, "")}})
			// The owner's handle does not resolve: the roster persona fails.
			resolver := fakeResolver{banCommunityDID: "c-b13bans.coves.social"}
			reconciler := newReconciler(t, hostedcommunities.Options{
				DB:         database,
				AppViewURL: appView.URL(),
				Personas:   svc,
				Resolver:   resolver,
				PDS:        pds,
			})
			f := &banFixture{db: database, bans: store.NewHostedCommunityBans(database), pds: pds, reconciler: reconciler}
			record := profileRecord("b13bans", "Bans", "Ban mirror.", instanceDID, "public")

			err := reconciler.HandleCommunityRecord(t.Context(), banCommunityDID, collectionProfile, "self", "create", record)
			require.Error(t, err, "the roster persona failure fails the event")
			require.True(t, federating(t, database, banCommunityDID), "the Group is minted before the persona fails")

			// The replay finds the Group minted and finishes the roster.
			resolver[banOwnerDID] = "b13bansowner.coves.social"
			require.NoError(t, reconciler.HandleCommunityRecord(t.Context(), banCommunityDID, collectionProfile, "self", "create", record))

			if tc.failPage >= 0 {
				assert.Nil(t, f.mirrored(t, banAlphaDID), "the failed load mirrors nothing")
				pds.setPages(-1, []listedBan{{RKey: banAlphaRKey, CID: banCIDA, Record: mirrorBanRecord(banAlphaDID, "")}})
				require.NoError(t, reconciler.RetryFailedBanLoads(t.Context()))
			}
			assert.NotNil(t, f.mirrored(t, banAlphaDID), "the community's existing ban is mirrored")
		})
	}
}

// TestReconcile_FailedBanLoadIsRetried (I5): a ban listing that fails at the
// reconcile is loaded by the retry, and a retry with nothing failed reads
// nothing.
func TestReconcile_FailedBanLoadIsRetried(t *testing.T) {
	f := newBanFixture(t)
	f.pds.setPages(0, []listedBan{{RKey: banAlphaRKey, CID: banCIDA, Record: mirrorBanRecord(banAlphaDID, "")}})
	require.Error(t, f.reconciler.Reconcile(t.Context()), "the listing fails")
	require.Nil(t, f.mirrored(t, banAlphaDID))

	f.pds.setPages(-1, []listedBan{{RKey: banAlphaRKey, CID: banCIDA, Record: mirrorBanRecord(banAlphaDID, "")}})
	require.NoError(t, f.reconciler.RetryFailedBanLoads(t.Context()))
	assert.NotNil(t, f.mirrored(t, banAlphaDID), "the retry loads the ban")

	f.pds.setPages(0)
	require.NoError(t, f.reconciler.RetryFailedBanLoads(t.Context()), "nothing is left to retry")
}

// TestReplaceForCommunity_FirehoseDeleteDuringAListingStands (I5): a listing
// that read a ban record before the firehose deleted it does not put the ban
// back, whether or not the mirror held it; a firehose re-create after the
// delete is mirrored.
func TestReplaceForCommunity_FirehoseDeleteDuringAListingStands(t *testing.T) {
	listed := func(subject, rkey, cid string) store.HostedCommunityBan {
		return store.HostedCommunityBan{
			CommunityDID: banCommunityDID, SubjectDID: subject,
			RecordURI: "at://" + banCommunityDID + "/" + collectionBan + "/" + rkey, RecordCID: cid,
		}
	}
	t.Run("a mirrored ban", func(t *testing.T) {
		f := newBanFixture(t)
		f.handleBan(t, banAlphaRKey, "create", banCIDA, mirrorBanRecord(banAlphaDID, ""))
		listedSince, err := f.bans.ListingClock(t.Context())
		require.NoError(t, err)
		f.handleBan(t, banAlphaRKey, "delete", "", nil)

		require.NoError(t, f.bans.ReplaceForCommunity(t.Context(), banCommunityDID,
			[]store.HostedCommunityBan{listed(banAlphaDID, banAlphaRKey, banCIDA)}, nil, listedSince))
		assert.Nil(t, f.mirrored(t, banAlphaDID), "the listing does not undo the delete")
	})
	t.Run("a ban the mirror never held", func(t *testing.T) {
		f := newBanFixture(t)
		listedSince, err := f.bans.ListingClock(t.Context())
		require.NoError(t, err)
		f.handleBan(t, banAlphaRKey, "delete", "", nil)

		require.NoError(t, f.bans.ReplaceForCommunity(t.Context(), banCommunityDID,
			[]store.HostedCommunityBan{listed(banAlphaDID, banAlphaRKey, banCIDA)}, nil, listedSince))
		assert.Nil(t, f.mirrored(t, banAlphaDID), "the listing does not undo the delete")
	})
	t.Run("re-created after the delete", func(t *testing.T) {
		f := newBanFixture(t)
		f.handleBan(t, banAlphaRKey, "delete", "", nil)
		f.handleBan(t, banAlphaRKey, "create", banCIDB, mirrorBanRecord(banAlphaDID, ""))
		ban := f.mirrored(t, banAlphaDID)
		require.NotNil(t, ban, "a create after a delete is mirrored")
		assert.Equal(t, banCIDB, ban.RecordCID)

		listedSince, err := f.bans.ListingClock(t.Context())
		require.NoError(t, err)
		require.NoError(t, f.bans.ReplaceForCommunity(t.Context(), banCommunityDID,
			[]store.HostedCommunityBan{listed(banAlphaDID, banAlphaRKey, banCIDB)}, nil, listedSince))
		assert.NotNil(t, f.mirrored(t, banAlphaDID), "a later listing keeps it")
	})
}

// TestReplaceForCommunity_WaitsForAFirehoseDeleteInFlight (final review
// suggestion): a listing replace that runs while a firehose ban delete holds
// the Group's row (HandleBanRecord's transaction, not yet committed) waits
// for it, then sees the delete's tombstone: the ban the listing read is not
// put back.
func TestReplaceForCommunity_WaitsForAFirehoseDeleteInFlight(t *testing.T) {
	ctx := t.Context()
	f := newBanFixture(t)
	f.handleBan(t, banAlphaRKey, "create", banCIDA, mirrorBanRecord(banAlphaDID, ""))
	recordURI := "at://" + banCommunityDID + "/" + collectionBan + "/" + banAlphaRKey
	listedSince, err := f.bans.ListingClock(ctx)
	require.NoError(t, err)

	deleting, err := f.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = deleting.Rollback() }()
	_, err = store.NewHostedCommunities(f.db).GetFederationStateForUpdateTx(ctx, deleting, banCommunityDID)
	require.NoError(t, err)
	require.NoError(t, f.bans.DeleteByRecordURITx(ctx, deleting, banCommunityDID, recordURI))

	replaced := make(chan error, 1)
	go func() {
		replaced <- f.bans.ReplaceForCommunity(ctx, banCommunityDID, []store.HostedCommunityBan{{
			CommunityDID: banCommunityDID, SubjectDID: banAlphaDID, RecordURI: recordURI, RecordCID: banCIDA,
		}}, nil, listedSince)
	}()
	require.Eventually(t, func() bool {
		var waiting int
		require.NoError(t, f.db.QueryRowContext(ctx, `
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'
			  AND query LIKE '%hosted_communities%'`).Scan(&waiting))
		return waiting > 0
	}, 10*time.Second, 10*time.Millisecond, "the replace waits on the delete's transaction")
	require.NoError(t, deleting.Commit())

	select {
	case err := <-replaced:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the replace did not finish after the delete committed")
	}
	assert.Nil(t, f.mirrored(t, banAlphaDID), "the listing does not put the deleted ban back")
}

// TestBanMirror_EachCommunityIsItsOwn (I8): replacing one community's
// mirror leaves another's rows, and a ban is in force only in its own
// community.
func TestBanMirror_EachCommunityIsItsOwn(t *testing.T) {
	ctx := t.Context()
	f := newBanFixture(t)
	require.NoError(t, f.bans.Upsert(ctx, store.HostedCommunityBan{
		CommunityDID: banOtherCommunityDID, SubjectDID: banAlphaDID,
		RecordURI: "at://" + banOtherCommunityDID + "/" + collectionBan + "/" + banAlphaRKey, RecordCID: banCIDA,
	}))

	listedSince, err := f.bans.ListingClock(ctx)
	require.NoError(t, err)
	require.NoError(t, f.bans.ReplaceForCommunity(ctx, banCommunityDID, nil, nil, listedSince))
	other, err := f.bans.Get(ctx, banOtherCommunityDID, banAlphaDID)
	require.NoError(t, err, "the other community's ban survives")
	assert.Equal(t, banAlphaDID, other.SubjectDID)

	now := time.Now()
	reason, err := f.bans.InForce(ctx, banOtherCommunityDID, banAlphaDID, now)
	require.NoError(t, err)
	assert.Equal(t, store.BanReasonCommunityBan, reason)
	reason, err = f.bans.InForce(ctx, banCommunityDID, banAlphaDID, now)
	require.NoError(t, err)
	assert.Equal(t, store.BanReasonNone, reason, "the ban is not in force in another community")
}

// TestBanMirror_InvalidRecordsNeverDropABan (S3): a ban whose moderator is
// not a DID, or whose createdAt does not parse, is still mirrored (the
// mirror does not store createdAt, and Coves enforces the ban); a listed
// record that does not parse keeps the ban the mirror already holds.
func TestBanMirror_InvalidRecordsNeverDropABan(t *testing.T) {
	t.Run("an unusable moderator or createdAt", func(t *testing.T) {
		f := newBanFixture(t)
		record := mirrorBanRecord(banAlphaDID, "")
		record["moderator"] = "not a did"
		record["createdAt"] = "yesterday"
		f.handleBan(t, banAlphaRKey, "create", banCIDA, record)
		ban := f.mirrored(t, banAlphaDID)
		require.NotNil(t, ban, "the ban is mirrored")
		assert.Empty(t, ban.ModeratorDID, "an unusable moderator is not stored")
	})
	t.Run("a listed record that does not parse", func(t *testing.T) {
		f := newBanFixture(t)
		f.handleBan(t, banAlphaRKey, "create", banCIDA, mirrorBanRecord(banAlphaDID, ""))
		broken := mirrorBanRecord(banAlphaDID, "next tuesday")
		f.pds.setPages(-1, []listedBan{{RKey: banAlphaRKey, CID: banCIDB, Record: broken}})
		require.NoError(t, f.reconciler.Reconcile(t.Context()))
		ban := f.mirrored(t, banAlphaDID)
		require.NotNil(t, ban, "the mirrored ban is kept")
		assert.Equal(t, banCIDA, ban.RecordCID)
	})
}

// TestHandleBanRecord_UnknownOperationIsPermanent (S9): an operation the
// firehose never sends is a permanent event, not a silent success.
func TestHandleBanRecord_UnknownOperationIsPermanent(t *testing.T) {
	f := newBanFixture(t)
	err := f.reconciler.HandleBanRecord(t.Context(), banCommunityDID, banAlphaRKey, "upsert", banCIDA,
		mirrorBanRecord(banAlphaDID, ""))
	assert.ErrorIs(t, err, consume.ErrPermanentEvent)
}
