package fanout

import (
	"context"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/labeling"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/labels"
	"tidepool/internal/labels/labelstest"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Chunk 07 batch 2: a ban in force on a native user in a hosted Group (the
// community's mirrored ban record, an account `!takedown` label, or a
// confirmed takedown #account status) keeps their comments and votes from
// being announced.

const (
	fanBannedCommentRKey       = "3mfanbanc0001"
	fanBannedSecondCommentRKey = "3mfanbanc0002"
	fanBannedVoteRKey          = "3mfanbanv0001"
	fanBannedNoteID            = "https://coves.social/ap/object/did:plc:fanoutbanned000000000001/social.coves.community.comment/3mfanbanc0001"

	fanLabelerDID = "did:web:coves.social"
	fanBridgedDID = "did:plc:fanoutbridged00000000001"
)

// banReconciler is the real hosted community reconciler, through which a
// ban record commit reaches the mirror. Unless mutate points it at a fake,
// its AppView is never called. mutate adjusts the options (AppView, PDS).
func banReconciler(t *testing.T, w *fanoutWorld, mutate ...func(*hostedcommunities.Options)) *hostedcommunities.Reconciler {
	t.Helper()
	opts := hostedcommunities.Options{
		DB:          w.db,
		AppViewURL:  "http://127.0.0.1:1",
		HTTPClient:  ap.NewGuardedHTTPClient(true, 5*time.Second),
		InstanceDID: "did:web:coves.social",
		Personas:    w.personas,
		Resolver:    handleResolver{handles: map[string]string{}},
		Enabled:     true,
		// Ban loads enqueue nothing; the reconciler requires an enqueuer.
		GroupDeliveries: w.enqueuer,
	}
	for _, m := range mutate {
		m(&opts)
	}
	r, err := hostedcommunities.NewReconciler(opts)
	require.NoError(t, err)
	return r
}

// banRecord is the Group's social.coves.moderation.ban record of subject
// expiring at expiresAt.
func banRecord(subject, expiresAt string) map[string]any {
	return map[string]any{
		"$type":     "social.coves.moderation.ban",
		"subject":   subject,
		"reason":    "spam",
		"moderator": fanModeratorDID,
		"createdAt": "2026-11-20T09:00:00.000Z",
		"expiresAt": expiresAt,
	}
}

// B5 (DoD4): a mirrored ban whose expiry has passed does not stop the user's
// comment; once the ban record is updated in place to a future expiry (one
// day after the fan-out clock and already past on the wall clock, so the
// predicate must read the clock seam), the user's next comment and vote
// announce nothing and are counted as community_ban refusals, and deleting
// the refused vote announces nothing.
func TestFanout_CommunityBanUpdatedInPlaceRefusesCommentsAndVotes(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	reconciler := banReconciler(t, w)
	bans := store.NewHostedCommunityBans(w.db)
	announcePost(t, svc, fanPostRKey, fanPostURI)

	require.NoError(t, reconciler.HandleBanRecord(ctx, fanGroupDID, fanBannedBanRKey, "create", fanBanCIDA,
		banRecord(fanBannedDID, "2026-11-30T12:00:00.000Z")))
	comment(t, svc, fanBannedDID, "create", fanBannedCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "before the ban"))
	rows := announcesBy(groupAnnounces(t, w.db), fanBannedDID)
	require.Equal(t, []string{"Create"}, innerKinds(rows), "an expired ban stops nothing")
	assert.Equal(t, fanBannedNoteID, innerObjectID(rows[0].Payload))

	require.NoError(t, reconciler.HandleBanRecord(ctx, fanGroupDID, fanBannedBanRKey, "update", fanBanCIDB,
		banRecord(fanBannedDID, "2026-12-02T12:00:00.000Z")))
	ban, err := bans.Get(ctx, fanGroupDID, fanBannedDID)
	require.NoError(t, err)
	require.NotNil(t, ban, "the update keeps one mirror row")
	assert.Equal(t, "did:plc:fanoutgroup0000000000001", ban.CommunityDID)
	assert.Equal(t, "did:plc:fanoutbanned000000000001", ban.SubjectDID)
	assert.Equal(t, fanBannedBanURI, ban.RecordURI)
	assert.Equal(t, "bafyreihcc5v7vs3wwofsarbzevgdpc5ptqy5tlubukbx7fvddv5yt5qdue", ban.RecordCID)
	assert.Equal(t, "did:plc:fanoutmoderator000000001", ban.ModeratorDID)
	require.NotNil(t, ban.ExpiresAt)
	assert.True(t, time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC).Equal(*ban.ExpiresAt),
		"the mirror holds the updated expiry, got %v", *ban.ExpiresAt)

	refusals := banRefusalsDelta(store.BanReasonCommunityBan)
	comment(t, svc, fanBannedDID, "create", fanBannedSecondCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "during the ban"))
	vote(t, svc, fanBannedDID, "create", fanBannedVoteRKey, fanCIDA, fanPostURI, "up")
	assert.Equal(t, []string{"Create"}, innerKinds(announcesBy(groupAnnounces(t, w.db), fanBannedDID)),
		"the banned user's comment and vote announce nothing")
	assert.Equal(t, int64(2), refusals(), "the comment and the vote are counted as community_ban refusals")

	vote(t, svc, fanBannedDID, "delete", fanBannedVoteRKey, "", fanPostURI, "")
	assert.Equal(t, []string{"Create"}, innerKinds(announcesBy(groupAnnounces(t, w.db), fanBannedDID)),
		"the delete of a vote never announced announces nothing")
}

// labelWorld commits labels through the production label store with the
// takedowns applier, which adds a persona's account-label pause source.
type labelWorld struct {
	store *labels.PostgresStore
	key   atcrypto.PrivateKey
	seq   int64
}

func newLabelWorld(t *testing.T, w *fanoutWorld) *labelWorld {
	t.Helper()
	takedowns, err := outbound.NewTakedowns(outbound.TakedownsOptions{DB: w.db, Enqueuer: w.enqueuer})
	require.NoError(t, err)
	return &labelWorld{
		store: labels.NewPostgresStore(w.db, takedowns.LabelApplier()),
		key:   labelstest.NewKey(t),
	}
}

// takedown commits `!takedown` on subject's bare DID, expiring at exp ("" for
// none), or its negation.
func (l *labelWorld) takedown(t *testing.T, subject, exp string, negate bool) {
	t.Helper()
	l.seq++
	label := labeling.Label{SourceDID: fanLabelerDID, URI: subject, Val: "!takedown"}
	if exp != "" {
		label.ExpiresAt = &exp
	}
	if negate {
		label.Negated = &negate
	}
	require.NoError(t, l.store.Commit(context.Background(), labels.Cursor{Epoch: 0, Seq: l.seq},
		labelstest.Sign(t, l.key, label)), "commit label seq %d", l.seq)
}

// hasPauseSource reports whether did's persona holds the pause source key.
func hasPauseSource(t *testing.T, w *fanoutWorld, did, key string) bool {
	t.Helper()
	var has bool
	require.NoError(t, w.db.QueryRowContext(context.Background(),
		`SELECT pause_sources ? $2 FROM ap_actors WHERE did = $1`, did, key).Scan(&has))
	return has
}

// seedBridgedPerson registers fanBridgedDID as a bridged Lemmy person whose
// repo Tidepool hosts.
func seedBridgedPerson(t *testing.T, w *fanoutWorld) {
	t.Helper()
	testutil.Truncate(t, w.db, "bridged_actors", "repo_state")
	_, err := w.db.Exec(`
		INSERT INTO bridged_actors (ap_actor_id, actor_type, did, handle, consent_state)
		VALUES ('https://lemmy.test/u/bridgedlabeled', 'person', $1,
		        'bridgedlabeled.lemmy-test.tidepool.test', 'ok')`, fanBridgedDID)
	require.NoError(t, err, "seed the bridged person")
	_, err = w.db.Exec(`INSERT INTO repo_state (did, head_cid, rev) VALUES ($1, $2, $3)`,
		fanBridgedDID, "bafyreihostedbridgedlabeledhead", "3mfanbridrev01")
	require.NoError(t, err, "seed repo_state for the bridged person's hosted repo")
}

// B6 (DoD5): the in-force predicate reads a standing account `!takedown`
// label at the caller's now, for a native persona and for a bridged actor
// alike; a negation or an exp before now lifts it even while the persona's
// label-derived pause source lingers; a confirmed takedown #account status on
// a persona is in force on its own.
func TestBanPredicate_AccountTakedownLabelsAndStatuses(t *testing.T) {
	const (
		exp      = "2040-01-01T00:00:00.000Z"
		pauseKey = "account-label:did:web:coves.social"
	)
	afterExp := time.Date(2040, time.January, 2, 0, 0, 0, 0, time.UTC)
	labeledWorld := func(t *testing.T) (*fanoutWorld, *labelWorld) {
		t.Helper()
		w := newFanoutWorld(t)
		seedBridgedPerson(t, w)
		_, err := w.personas.CreateActorForDID(context.Background(), fanLabeledDID, fanLabeledHandle)
		require.NoError(t, err)
		l := newLabelWorld(t, w)
		l.takedown(t, fanLabeledDID, exp, false)
		l.takedown(t, fanBridgedDID, exp, false)
		require.True(t, hasPauseSource(t, w, fanLabeledDID, pauseKey),
			"the production label path paused the persona under its account label")
		return w, l
	}

	t.Run("standing labels are in force for a persona and a bridged actor until negated", func(t *testing.T) {
		ctx := context.Background()
		w, l := labeledWorld(t)
		bans := store.NewHostedCommunityBans(w.db)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)

		for _, did := range []string{fanLabeledDID, fanBridgedDID} {
			reason, err := bans.InForce(ctx, fanGroupDID, did, fanNow)
			require.NoError(t, err)
			assert.Equal(t, store.BanReasonAccountTakedownLabel, reason, "%s is labeled", did)
		}

		refusals := banRefusalsDelta(store.BanReasonAccountTakedownLabel)
		comment(t, svc, fanLabeledDID, "create", fanCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "from a labeled account"))
		assert.Empty(t, announcesBy(groupAnnounces(t, w.db), fanLabeledDID), "the labeled user's comment announces nothing")
		assert.Equal(t, int64(1), refusals(), "the comment is counted as an account_takedown_label refusal")

		l.takedown(t, fanLabeledDID, "", true)
		l.takedown(t, fanBridgedDID, "", true)
		for _, did := range []string{fanLabeledDID, fanBridgedDID} {
			reason, err := bans.InForce(ctx, fanGroupDID, did, fanNow)
			require.NoError(t, err)
			assert.Equal(t, store.BanReasonNone, reason, "%s's label is negated", did)
		}
	})

	t.Run("a label past its exp is not in force while its pause source lingers", func(t *testing.T) {
		ctx := context.Background()
		w, _ := labeledWorld(t)
		bans := store.NewHostedCommunityBans(w.db)

		for _, did := range []string{fanLabeledDID, fanBridgedDID} {
			reason, err := bans.InForce(ctx, fanGroupDID, did, fanNow)
			require.NoError(t, err)
			assert.Equal(t, store.BanReasonAccountTakedownLabel, reason, "%s is labeled before the exp", did)
		}
		require.True(t, hasPauseSource(t, w, fanLabeledDID, pauseKey),
			"no lapse sweep ran, so the label-derived pause source lingers")
		for _, did := range []string{fanLabeledDID, fanBridgedDID} {
			reason, err := bans.InForce(ctx, fanGroupDID, did, afterExp)
			require.NoError(t, err)
			assert.Equal(t, store.BanReasonNone, reason, "%s's label lapsed at its exp", did)
		}
	})

	for _, tc := range []struct {
		status, did, handle string
	}{
		{"takendown", "did:plc:fanouttakendown000000001", "takendown.coves.social"},
		{"suspended", "did:plc:fanoutsuspended000000001", "suspended.coves.social"},
	} {
		t.Run("a confirmed "+tc.status+" account status is in force", func(t *testing.T) {
			ctx := context.Background()
			w := newFanoutWorld(t)
			_, err := w.personas.CreateActorForDID(ctx, tc.did, tc.handle)
			require.NoError(t, err)
			tx, err := w.db.BeginTx(ctx, nil)
			require.NoError(t, err)
			require.NoError(t, store.AddPauseSourceTx(ctx, tx, tc.did,
				store.PauseSource{Kind: store.PauseSourceAccountStatus, Key: tc.did, Status: tc.status}))
			require.NoError(t, tx.Commit())

			reason, err := store.NewHostedCommunityBans(w.db).InForce(ctx, fanGroupDID, tc.did, fanNow)
			require.NoError(t, err)
			assert.Equal(t, store.BanReasonAccountStatusTakedown, reason)
		})
	}
}
