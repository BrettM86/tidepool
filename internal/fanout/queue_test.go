package fanout

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// Chunk 06 batch 3a: a Group-signed Announce is held to the same per-author
// rules as the author's own bare activity: opt-out, the consent recheck at
// claim time, the per-actor kill switch and a takedown pause all read the
// inner author, and a retraction (an Announce{Delete}) still goes out. The
// claim-time federating check applies to the Group itself.

// announceTwoAndDeleteSecond announces post X (first) and post Y (second),
// then the author deletes Y: the queue holds Announce{Create} of X and Y and
// Announce{Delete} of Y, all pending.
func announceTwoAndDeleteSecond(t *testing.T, svc *Service) {
	t.Helper()
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	authorPost(t, svc, "create", fanSecondPostRKey, fanCIDB, "second title")
	accept(t, svc, "create", fanSecondPostURI, fanCIDB)
	authorPost(t, svc, "delete", fanSecondPostRKey, "", "")
}

// optOutPreference records the author's federation opt-out preference only:
// no sweep, no actor mirror.
func optOutPreference(t *testing.T, db *sql.DB, did string) {
	t.Helper()
	_, err := store.NewFederationPrefs(db).Upsert(context.Background(), store.FederationPref{
		DID:     did,
		Enabled: false,
		Source:  store.FederationPrefSourceRecord,
	})
	require.NoError(t, err)
}

// optOutWithSweep is the consumer's non-destructive opt-out
// (consume.Dispatcher.applyOptOut) on one transaction: the preference, the
// actor row lock, the consent sweep and the actor mirror.
func optOutWithSweep(t *testing.T, db *sql.DB, did string) {
	t.Helper()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = store.NewFederationPrefs(db).UpsertTx(ctx, tx, store.FederationPref{
		DID:     did,
		Enabled: false,
		Source:  store.FederationPrefSourceRecord,
	})
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, `SELECT 1 FROM ap_actors WHERE did = $1 FOR NO KEY UPDATE`, did)
	require.NoError(t, err)
	_, err = store.NewOutboundDeliveries(db).CancelOutwardForActorTx(ctx, tx, did)
	require.NoError(t, err, "the consent sweep for %s", did)
	require.NoError(t, store.NewAPActors(db).SetEnabledTx(ctx, tx, did, false))
	require.NoError(t, tx.Commit())
}

// A second native author in the same Group, who stays opted in.
const (
	fanOtherAuthorDID    = "did:plc:fanoutother0000000000001"
	fanOtherAuthorHandle = "other.coves.social"
	fanOtherPostRKey     = "3mfanpost0003"
	fanOtherPostURI      = "at://did:plc:fanoutother0000000000001/social.coves.community.postv2/3mfanpost0003"
)

// B10a: an author who opted out of federation is not fanned out when their
// post is accepted, while an opted-in author's post accepted into the same
// Group is.
func TestFanoutQueue_OptedOutAuthorIsNotAnnounced(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, func(o *Options) {
		o.Resolver = handleResolver{handles: map[string]string{
			fanAuthorDID:      fanAuthorHandle,
			fanOtherAuthorDID: fanOtherAuthorHandle,
		}}
	})
	optOutPreference(t, w.db, fanAuthorDID)

	// Control: the opted-in author's post is announced to both inboxes.
	require.NoError(t, svc.HandleAuthorPost(context.Background(), fanOtherAuthorDID, fanOtherPostRKey,
		"create", fanCIDB, postRecord("other title")))
	accept(t, svc, "create", fanOtherPostURI, fanCIDB)
	control := groupAnnounces(t, w.db)
	require.Len(t, control, 1, "the opted-in author's post is announced")
	require.Equal(t, sql.NullString{String: "did:plc:fanoutother0000000000001", Valid: true}, control[0].InnerAuthorDID)
	require.Equal(t, sql.NullString{String: "Create", Valid: true}, control[0].InnerKind)
	require.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, control[0].Inboxes)

	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)

	rows := groupAnnounces(t, w.db)
	assert.Len(t, rows, 1, "nothing more is enqueued for the opted-out author")
	for _, r := range rows {
		assert.NotEqual(t, "did:plc:fanoutauthor000000000001", r.InnerAuthorDID.String,
			"no Announce carries the opted-out author")
	}
	var deliveries int
	require.NoError(t, w.db.QueryRow(`SELECT count(*) FROM outbound_deliveries`).Scan(&deliveries))
	assert.Equal(t, 2, deliveries, "only the control post's two deliveries are queued")

	inbox, client := w.serveFollowerInbox(t)
	runWorkerUntilIdle(t, w.worker(t, client))
	assert.ElementsMatch(t, []string{
		"a.test/inbox Create https://coves.social/ap/object/did:plc:fanoutother0000000000001/social.coves.community.postv2/3mfanpost0003",
		"b.test/inbox Create https://coves.social/ap/object/did:plc:fanoutother0000000000001/social.coves.community.postv2/3mfanpost0003",
	}, receivedInner(inbox.received()), "only the opted-in author's post reaches the followers")
}

// B10b and B10c: an author with pending Announce{Create}s and a pending
// Announce{Delete} opts out. The Creates are cancelled, by the consent sweep
// or by the worker's recheck at claim time; the Delete still reaches every
// follower inbox.
func TestFanoutQueue_OptOutCancelsAnnouncedCreatesButDeliversTheDelete(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sweep bool
	}{
		{name: "consent sweep then worker", sweep: true},
		{name: "worker recheck without a sweep", sweep: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t)
			announceTwoAndDeleteSecond(t, svc)

			rows := groupAnnounces(t, w.db)
			require.Equal(t, []string{"Create", "Create", "Delete"}, innerKinds(rows))
			createX := announceOf(t, rows, "Create", fanPageID)
			createY := announceOf(t, rows, "Create", fanSecondPageID)
			deleteY := announceOf(t, rows, "Delete", fanSecondPageID)
			for _, r := range rows {
				require.Equal(t, sql.NullString{String: "did:plc:fanoutauthor000000000001", Valid: true}, r.InnerAuthorDID)
			}

			pending := []deliveryOutcome{
				{Inbox: "https://a.test/inbox", State: "pending"},
				{Inbox: "https://b.test/inbox", State: "pending"},
			}
			cancelled := []deliveryOutcome{
				{Inbox: "https://a.test/inbox", State: "cancelled"},
				{Inbox: "https://b.test/inbox", State: "cancelled"},
			}

			if tc.sweep {
				optOutWithSweep(t, w.db, fanAuthorDID)
				assert.Equal(t, cancelled, deliveriesOf(t, w.db, createX.ActivityID),
					"the sweep cancels the Announce{Create} of X, matched by its inner author")
				assert.Equal(t, cancelled, deliveriesOf(t, w.db, createY.ActivityID),
					"the sweep cancels the Announce{Create} of Y")
				assert.Equal(t, pending, deliveriesOf(t, w.db, deleteY.ActivityID),
					"the sweep leaves the Announce{Delete} of Y pending: it is a retraction")
			} else {
				optOutPreference(t, w.db, fanAuthorDID)
			}

			inbox, client := w.serveFollowerInbox(t)
			runWorkerUntilIdle(t, w.worker(t, client))

			assert.Equal(t, cancelled, deliveriesOf(t, w.db, createX.ActivityID), "X's Announce{Create} is never sent")
			assert.Equal(t, cancelled, deliveriesOf(t, w.db, createY.ActivityID), "Y's Announce{Create} is never sent")
			assert.Equal(t, []deliveryOutcome{
				{Inbox: "https://a.test/inbox", State: "delivered"},
				{Inbox: "https://b.test/inbox", State: "delivered"},
			}, deliveriesOf(t, w.db, deleteY.ActivityID), "Y's Announce{Delete} is delivered")
			assert.ElementsMatch(t, []string{
				"a.test/inbox Delete https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0002",
				"b.test/inbox Delete https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0002",
			}, receivedInner(inbox.received()), "only the Delete of Y reaches the followers")
		})
	}
}

// authorKillSwitch denies outbound delivery for one actor DID and allows
// every other scope.
type authorKillSwitch struct{ deniedActorDID string }

func (s authorKillSwitch) OutboundAllowed(scope outbound.DeliveryScope) bool {
	return scope.ActorDID != s.deniedActorDID
}

func (authorKillSwitch) DryRun() bool { return false }

// B11: the per-actor kill switch on the inner author parks the claimed
// Announce{Create} exactly as it parks the author's bare Create: pending,
// labelled switch_parked, nothing sent. A switch on an unrelated DID lets it
// through.
func TestFanoutQueue_PerActorKillSwitchOnTheAuthorParksTheAnnounce(t *testing.T) {
	for _, tc := range []struct {
		name           string
		deniedActorDID string
		wantDeliveries []deliveryOutcome
		wantReceived   []string
	}{
		{
			name:           "switch on the author",
			deniedActorDID: "did:plc:fanoutauthor000000000001",
			wantDeliveries: []deliveryOutcome{
				{Inbox: "https://a.test/inbox", State: "pending", LastErrorClass: "switch_parked"},
				{Inbox: "https://b.test/inbox", State: "pending", LastErrorClass: "switch_parked"},
			},
			wantReceived: []string{},
		},
		{
			name:           "switch on an unrelated actor",
			deniedActorDID: "did:plc:unrelatedactor00000000001",
			wantDeliveries: []deliveryOutcome{
				{Inbox: "https://a.test/inbox", State: "delivered"},
				{Inbox: "https://b.test/inbox", State: "delivered"},
			},
			wantReceived: []string{
				"a.test/inbox Create https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
				"b.test/inbox Create https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t)
			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			rows := groupAnnounces(t, w.db)
			require.Len(t, rows, 1, "one Announce{Create} is queued")

			inbox, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client, func(o *outbound.WorkerOptions) {
				o.Switches = authorKillSwitch{deniedActorDID: tc.deniedActorDID}
			})
			runWorkerUntilIdle(t, worker)

			assert.Equal(t, tc.wantDeliveries, deliveriesOf(t, w.db, rows[0].ActivityID))
			assert.ElementsMatch(t, tc.wantReceived, receivedInner(inbox.received()))
		})
	}
}

// B12: a Group frozen after its Announce{Create} was queued sends nothing:
// the claimed delivery is cancelled as group_not_federating.
func TestFanoutQueue_GroupFrozenBeforeClaimCancelsTheAnnounce(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	rows := groupAnnounces(t, w.db)
	require.Len(t, rows, 1, "one Announce{Create} is queued while the Group federates")

	frozenAt := time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC)
	require.NoError(t, w.hosted.SetFrozen(context.Background(), fanGroupDID, &frozenAt))

	inbox, client := w.serveFollowerInbox(t)
	runWorkerUntilIdle(t, w.worker(t, client))

	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "cancelled", LastErrorClass: "group_not_federating"},
		{Inbox: "https://b.test/inbox", State: "cancelled", LastErrorClass: "group_not_federating"},
	}, deliveriesOf(t, w.db, rows[0].ActivityID))
	assert.Empty(t, inbox.received(), "nothing reaches a follower inbox")
}

// setAuthorTakedownStatus adds (or removes) the author persona's
// account-status pause source with a confirmed takedown status, and runs the
// pause-held release on the same transaction: the consumer's #account path
// (setActorPausedTx, then releasePauseHeldTx).
func setAuthorTakedownStatus(t *testing.T, db *sql.DB, did string, paused bool) {
	t.Helper()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	src := store.PauseSource{Kind: store.PauseSourceAccountStatus, Key: did, Status: "takendown"}
	if paused {
		require.NoError(t, store.AddPauseSourceTx(ctx, tx, did, src))
	} else {
		require.NoError(t, store.RemovePauseSourceTx(ctx, tx, did, src))
	}
	_, err = store.NewOutboundDeliveries(db).ReleaseConsentHeldTx(ctx, tx, did)
	require.NoError(t, err, "release %s's pause-held deliveries", did)
	require.NoError(t, tx.Commit())
}

// B18: an Announce{Create} whose author is under a takedown pause is held on
// the author's pause when claimed, and once the pause lifts it is released
// and delivered.
func TestFanoutQueue_AuthorTakedownPauseHoldsThenReleasesTheAnnounce(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	rows := groupAnnounces(t, w.db)
	require.Len(t, rows, 1, "one Announce{Create} is queued")
	announceID := rows[0].ActivityID

	setAuthorTakedownStatus(t, w.db, fanAuthorDID, true)

	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	runWorkerUntilIdle(t, worker)

	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "held", HeldReason: "pause", HeldSubject: "did:plc:fanoutauthor000000000001"},
		{Inbox: "https://b.test/inbox", State: "held", HeldReason: "pause", HeldSubject: "did:plc:fanoutauthor000000000001"},
	}, deliveriesOf(t, w.db, announceID), "held on the author's pause, keyed by the author DID")
	require.Empty(t, inbox.received(), "nothing is sent while the author is paused")

	setAuthorTakedownStatus(t, w.db, fanAuthorDID, false)
	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "pending"},
		{Inbox: "https://b.test/inbox", State: "pending"},
	}, deliveriesOf(t, w.db, announceID), "the lift releases the rows held on the author's pause")

	runWorkerUntilIdle(t, worker)
	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "delivered"},
		{Inbox: "https://b.test/inbox", State: "delivered"},
	}, deliveriesOf(t, w.db, announceID))
	assert.ElementsMatch(t, []string{
		"a.test/inbox Create https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
		"b.test/inbox Create https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
	}, receivedInner(inbox.received()))
}
