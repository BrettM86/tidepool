package hostedcommunities_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	tperrors "tidepool/internal/errors"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Chunk 15 B2–B5: a ban record in a minted, federating hosted community
// reaches the Group's followers as an Announce{Block} of the banned actor,
// and its delete as an Announce{Undo{Block}}, through HandleBanRecord.

const (
	banAnnounceCommunity = "did:plc:b15bancommunity"
	banAnnounceGroupID   = "https://coves.social/ap/actor/did:plc:b15bancommunity"
	banAnnounceOwner     = "did:plc:b15owner"

	// Roster moderators, with personas minted at the Group's mint.
	banAnnounceModOne        = "did:plc:b15moderatorone"
	banAnnounceModOnePersona = "https://coves.social/ap/actor/did:plc:b15moderatorone"
	banAnnounceModTwo        = "did:plc:b15moderatortwo"
	banAnnounceModTwoPersona = "https://coves.social/ap/actor/did:plc:b15moderatortwo"
	// An instance admin who is not on the community's roster.
	banAnnounceAdmin = "did:plc:b15instanceadmin"

	// A bridged Lemmy user.
	banBridgedBobDID = "did:plc:b15bridgedbob"
	banBridgedBobID  = "https://lemmy.test/u/bob"
	// A native account with a persona.
	banNativeCarolDID     = "did:plc:b15nativecarol"
	banNativeCarolPersona = "https://coves.social/ap/actor/did:plc:b15nativecarol"
	// A native account with no persona, not bridged.
	banNativeDaveDID = "did:plc:b15nativedave"

	banAnnounceExpiry = "2030-01-02T03:04:05Z"
)

// banAnnounceT0 is the reconciler's clock when a ban fixture starts.
var banAnnounceT0 = time.Date(2026, time.December, 10, 0, 0, 0, 0, time.UTC)

// banAnnounceFixture is an announcing records fixture whose community is
// minted, federating and followed from a.test and b.test, with a faked
// community PDS and a manual reconciler clock.
type banAnnounceFixture struct {
	*recordsFixture
	clock *manualClock
}

func newBanAnnounceFixture(t *testing.T) *banAnnounceFixture {
	t.Helper()
	f := newAnnouncingFixture(t,
		fakeResolver{
			banAnnounceCommunity: "c-b15bans.coves.social",
			banAnnounceOwner:     "b15owner.coves.social",
			banAnnounceModOne:    "b15moderatorone.coves.social",
			banAnnounceModTwo:    "b15moderatortwo.coves.social",
		},
		&fakeCommunity{
			DID: banAnnounceCommunity, Handle: "c-b15bans.coves.social", Name: "b15bans",
			HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 2,
			Roster: []fakeRole{
				{Subject: banAnnounceOwner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"},
				{Subject: banAnnounceModOne, Role: "moderator", CreatedAt: "2026-11-02T00:00:00Z"},
				{Subject: banAnnounceModTwo, Role: "moderator", CreatedAt: "2026-11-03T00:00:00Z"},
			},
		})
	testutil.Truncate(t, f.db, "bridged_actors")
	clock := &manualClock{now: banAnnounceT0}
	f.pds = newFakePDS(t, banAnnounceCommunity)
	f.now = clock.Now
	f.reconciler = restartedAnnouncingReconciler(t, f)
	require.NoError(t, f.reconciler.Reconcile(t.Context()), "mint the community's Group")
	require.True(t, federating(t, f.db, banAnnounceCommunity), "setup: the community's Group federates")
	require.Equal(t, banAnnounceModOnePersona, personaID(t, f.db, banAnnounceModOne), "setup: moderator one has a persona")
	require.Equal(t, banAnnounceModTwoPersona, personaID(t, f.db, banAnnounceModTwo), "setup: moderator two has a persona")
	seedGroupFollowers(t, f.db, banAnnounceCommunity)

	_, err := store.NewBridgedActors(f.db).UpsertActor(t.Context(), store.BridgedActor{
		APActorID:    banBridgedBobID,
		ActorType:    store.ActorTypePerson,
		DID:          banBridgedBobDID,
		ConsentState: store.ConsentStateOK,
	})
	require.NoError(t, err, "setup: bob is bridged")
	_, err = f.svc.CreateActorForDID(t.Context(), banNativeCarolDID, "b15nativecarol.coves.social")
	require.NoError(t, err, "setup: carol has a persona")
	require.Equal(t, banNativeCarolPersona, personaID(t, f.db, banNativeCarolDID))
	return &banAnnounceFixture{recordsFixture: f, clock: clock}
}

// ban consumes one ban record commit of subject (at its ban key) in the
// community repo.
func (f *banAnnounceFixture) ban(t *testing.T, subject, operation, cid string, record map[string]any) {
	t.Helper()
	require.NoError(t, f.reconciler.HandleBanRecord(t.Context(), banAnnounceCommunity,
		hostedcommunities.BanRecordKey(subject), operation, cid, record), "ban %s of %s", operation, subject)
}

// mirrored reports whether the community's ban mirror holds subject.
func (f *banAnnounceFixture) mirrored(t *testing.T, subject string) bool {
	t.Helper()
	_, err := store.NewHostedCommunityBans(f.db).Get(t.Context(), banAnnounceCommunity, subject)
	if err != nil {
		require.True(t, tperrors.IsNotFound(err), "Get ban of %s: %v", subject, err)
		return false
	}
	return true
}

// banRecordBy is mirrorBanRecord of subject with moderator as its moderator
// ("" leaves moderator out).
func banRecordBy(subject, moderator, expiresAt string) map[string]any {
	record := mirrorBanRecord(subject, expiresAt)
	if moderator == "" {
		delete(record, "moderator")
	} else {
		record["moderator"] = moderator
	}
	return record
}

// blocks lists the community Group's Announce{Block}s, oldest first.
func (f *banAnnounceFixture) blocks(t *testing.T) []groupAnnounce {
	t.Helper()
	return groupAnnouncesOfKind(t, f.db, banAnnounceCommunity, "Block")
}

// undos lists the community Group's Announce{Undo}s, oldest first.
func (f *banAnnounceFixture) undos(t *testing.T) []groupAnnounce {
	t.Helper()
	return groupAnnouncesOfKind(t, f.db, banAnnounceCommunity, "Undo")
}

// embeddedBlock is the Block an announced Undo undoes.
func embeddedBlock(t *testing.T, undo groupAnnounce) map[string]any {
	t.Helper()
	block, ok := undo.Inner["object"].(map[string]any)
	require.True(t, ok, "the Undo embeds the Block it undoes, got %v", undo.Inner["object"])
	return block
}

// TestHandleBanRecord_AnnouncesBlockAndUndo (B2, B5): a ban of an actor
// with an AP id is announced to each follower inbox as a Block of that
// actor on the Group, with the ban's expiry as endTime, and its delete as
// an Undo of that Block, even when a ban listing dropped the mirror row
// first. A ban of a native account with no persona announces nothing and
// mints nothing.
func TestHandleBanRecord_AnnouncesBlockAndUndo(t *testing.T) {
	for _, row := range []struct {
		name    string
		subject string
		// wantObject is the Block's object; "" means nothing is announced.
		wantObject string
		// listingBeforeDelete runs a ban listing that no longer has the
		// ban before the firehose delete.
		listingBeforeDelete bool
	}{
		{name: "bridged remote actor", subject: banBridgedBobDID, wantObject: "https://lemmy.test/u/bob"},
		{name: "native account with a persona", subject: banNativeCarolDID, wantObject: "https://coves.social/ap/actor/did:plc:b15nativecarol"},
		{name: "listing reconcile before the delete", subject: banBridgedBobDID, wantObject: "https://lemmy.test/u/bob", listingBeforeDelete: true},
		{name: "native account without a persona", subject: banNativeDaveDID},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newBanAnnounceFixture(t)

			f.ban(t, row.subject, "create", banCIDA, banRecordBy(row.subject, banAnnounceModOne, banAnnounceExpiry))
			require.True(t, f.mirrored(t, row.subject), "the ban is mirrored")

			if row.wantObject == "" {
				assert.Empty(t, groupDeliveryInboxes(t, f.db, banAnnounceCommunity), "nothing is enqueued for a subject with no AP actor")
				assert.Zero(t, personaRowCount(t, f.db, row.subject), "no persona is minted for the banned account")
				var actorRows int
				require.NoError(t, f.db.QueryRowContext(t.Context(),
					`SELECT count(*) FROM ap_actors WHERE did = $1`, row.subject).Scan(&actorRows))
				assert.Zero(t, actorRows, "no ap_actors row is created for the banned account")
				f.ban(t, row.subject, "delete", "", nil)
				assert.Empty(t, groupDeliveryInboxes(t, f.db, banAnnounceCommunity), "nothing is enqueued for the delete")
				return
			}

			assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"},
				groupDeliveryInboxesOfKind(t, f.db, banAnnounceCommunity, "Block"), "one Announce{Block} per follower inbox")
			blocks := f.blocks(t)
			require.Len(t, blocks, 1, "want 1 Block announced for the ban create")
			block := blocks[0].Inner
			assert.Equal(t, row.wantObject, block["object"], "the Block's object is the banned actor")
			assert.Equal(t, "https://coves.social/ap/actor/did:plc:b15bancommunity", block["target"], "the Block's target is the Group")
			assert.Equal(t, "2030-01-02T03:04:05Z", block["endTime"], "the Block ends when the ban expires")

			if row.listingBeforeDelete {
				f.pds.setPages(-1)
				require.NoError(t, f.reconciler.Reconcile(t.Context()), "the reconcile's ban listing runs")
				require.False(t, f.mirrored(t, row.subject), "setup: the listing without the ban dropped its mirror row")
			}

			f.ban(t, row.subject, "delete", "", nil)
			assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"},
				groupDeliveryInboxesOfKind(t, f.db, banAnnounceCommunity, "Undo"), "one Announce{Undo} per follower inbox")
			undos := f.undos(t)
			require.Len(t, undos, 1, "want 1 Undo{Block} announced for the ban delete")
			undone := embeddedBlock(t, undos[0])
			assert.Equal(t, "Block", undone["type"], "the Undo undoes a Block")
			assert.Equal(t, row.wantObject, undone["object"], "the undone Block's object is the banned actor")
			assert.Equal(t, "https://coves.social/ap/actor/did:plc:b15bancommunity", undone["target"], "the undone Block's target is the Group")
			assert.Len(t, f.blocks(t), 1, "the delete announces no new Block")
		})
	}
}

// TestHandleBanRecord_AttributesBlockToModerator (B3): a ban's Block is
// acted by the persona of its moderator when that moderator is on the
// roster, and by the service Person otherwise; the Undo of a deleted ban
// and its embedded Block are acted by the service Person. Nothing reads
// the Coves modlog.
func TestHandleBanRecord_AttributesBlockToModerator(t *testing.T) {
	for _, row := range []struct {
		name, moderator string
		wantActor       string
		wantAuthor      string // "" means inner author NULL
	}{
		{name: "roster moderator", moderator: banAnnounceModOne,
			wantActor: "https://coves.social/ap/actor/did:plc:b15moderatorone", wantAuthor: "did:plc:b15moderatorone"},
		{name: "admin not on the roster", moderator: banAnnounceAdmin,
			wantActor: "https://coves.social/ap/actor/did:tidepool:moderation"},
		{name: "no moderator", moderator: "",
			wantActor: "https://coves.social/ap/actor/did:tidepool:moderation"},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newBanAnnounceFixture(t)

			f.ban(t, banBridgedBobDID, "create", banCIDA, banRecordBy(banBridgedBobDID, row.moderator, banAnnounceExpiry))
			blocks := f.blocks(t)
			require.Len(t, blocks, 1, "want 1 Block announced for the ban create")
			assert.Equal(t, row.wantActor, blocks[0].Inner["actor"], "the Block's actor")
			if row.wantAuthor == "" {
				assert.False(t, blocks[0].InnerAuthorDID.Valid, "the service Person's Block has no inner author, got %v", blocks[0].InnerAuthorDID)
			} else {
				assert.Equal(t, row.wantAuthor, blocks[0].InnerAuthorDID.String, "the Block's inner author is the moderator")
			}

			f.ban(t, banBridgedBobDID, "delete", "", nil)
			undos := f.undos(t)
			require.Len(t, undos, 1, "want 1 Undo{Block} announced for the ban delete")
			assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", undos[0].Inner["actor"], "the Undo is acted by the service Person")
			assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", embeddedBlock(t, undos[0])["actor"],
				"the undone Block is acted by the service Person")
			assert.False(t, undos[0].InnerAuthorDID.Valid, "the service Person's Undo has no inner author, got %v", undos[0].InnerAuthorDID)

			for _, path := range append(f.appView.requestedPaths(), f.pds.requestedPaths()...) {
				assert.NotContains(t, path, "listActions", "nothing reads the Coves modlog")
			}
		})
	}
}

// banStep is one ban record commit of bob's ban, after the clock is set to
// at (zero: unchanged), and how many Blocks and Undos it must newly
// announce (-1: not this test's concern), with the newest Block's endTime
// ("" none) and actor. A new Undo must undo the Block announced last before
// the step (its embedded Block's id) and be delivered before a new Block.
type banStep struct {
	at        time.Time
	operation string
	cid       string
	record    map[string]any
	newBlocks int
	newUndos  int
	endTime   string
	actor     string
}

// deliverySeq is the lowest delivery seq of activityID.
func deliverySeq(t *testing.T, f *banAnnounceFixture, activityID string) int64 {
	t.Helper()
	var seq int64
	require.NoError(t, f.db.QueryRowContext(t.Context(),
		`SELECT min(seq) FROM outbound_deliveries WHERE activity_id = $1`, activityID).Scan(&seq))
	return seq
}

// TestHandleBanRecord_UpdatesAnnounceNewBlock (B4): a ban whose expiry
// changes (later, earlier, set or removed) is announced as an Undo of the
// Block announced before it followed by a new Block, so a peer that keeps
// an existing ban as it is (PieFed) takes the new expiry; a ban whose
// expiry has passed announces nothing, at its create or at an update
// (PieFed reads a past endTime as a permanent ban); a reason-only update or
// a replayed create announces nothing; an unbanned subject banned again
// gets a new Block. Every announced Block has its own id.
func TestHandleBanRecord_UpdatesAnnounceNewBlock(t *testing.T) {
	const (
		reasonOnly = "harassment"
		modOne     = "https://coves.social/ap/actor/did:plc:b15moderatorone"
		modTwo     = "https://coves.social/ap/actor/did:plc:b15moderatortwo"
	)
	bob := func(moderator, expiresAt string) map[string]any {
		return banRecordBy(banBridgedBobDID, moderator, expiresAt)
	}
	withReason := func(record map[string]any, reason string) map[string]any {
		record["reason"] = reason
		return record
	}
	dec21 := time.Date(2026, time.December, 21, 0, 0, 0, 0, time.UTC)
	for _, row := range []struct {
		name  string
		steps []banStep
	}{
		{name: "(a) later expiry by another moderator", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, "2027-01-01T00:00:00Z"),
				newBlocks: 1, endTime: "2027-01-01T00:00:00Z", actor: modOne},
			{operation: "update", cid: banCIDB, record: bob(banAnnounceModTwo, "2027-06-01T00:00:00Z"),
				newBlocks: 1, newUndos: 1, endTime: "2027-06-01T00:00:00Z", actor: modTwo},
		}},
		{name: "(a2) earlier expiry", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, "2027-06-01T00:00:00Z"),
				newBlocks: 1, endTime: "2027-06-01T00:00:00Z", actor: modOne},
			{operation: "update", cid: banCIDB, record: bob(banAnnounceModOne, "2027-01-01T00:00:00Z"),
				newBlocks: 1, newUndos: 1, endTime: "2027-01-01T00:00:00Z", actor: modOne},
		}},
		{name: "(b) created already lapsed, then renewed", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, "2026-12-01T00:00:00Z"), newBlocks: 0},
			{operation: "update", cid: banCIDB, record: bob(banAnnounceModOne, "2027-01-01T00:00:00Z"),
				newBlocks: 1, endTime: "2027-01-01T00:00:00Z", actor: modOne},
		}},
		{name: "(b2) lapse alone, reason-only update", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, "2026-12-20T00:00:00Z"),
				newBlocks: 1, endTime: "2026-12-20T00:00:00Z", actor: modOne},
			{at: dec21, operation: "update", cid: banCIDB,
				record: withReason(bob(banAnnounceModOne, "2026-12-20T00:00:00Z"), reasonOnly), newBlocks: 0},
		}},
		{name: "(b3) lapsed Block renewed", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, "2026-12-20T00:00:00Z"),
				newBlocks: 1, endTime: "2026-12-20T00:00:00Z", actor: modOne},
			{at: dec21, operation: "update", cid: banCIDB, record: bob(banAnnounceModOne, "2027-01-01T00:00:00Z"),
				newBlocks: 1, newUndos: 1, endTime: "2027-01-01T00:00:00Z", actor: modOne},
		}},
		{name: "(b4) permanent ban shortened, consumed after its new expiry", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, ""),
				newBlocks: 1, endTime: "", actor: modOne},
			{at: dec21, operation: "update", cid: banCIDB, record: bob(banAnnounceModOne, "2026-12-20T00:00:00Z"),
				newBlocks: 0, newUndos: 1},
			{operation: "delete", newBlocks: 0, newUndos: 0},
		}},
		{name: "(b5) longer ban shortened, consumed after its new expiry", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, "2027-06-01T00:00:00Z"),
				newBlocks: 1, endTime: "2027-06-01T00:00:00Z", actor: modOne},
			{at: dec21, operation: "update", cid: banCIDB, record: bob(banAnnounceModOne, "2026-12-20T00:00:00Z"),
				newBlocks: 0, newUndos: 1},
		}},
		{name: "(c) reason change only", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, "2027-01-01T00:00:00Z"),
				newBlocks: 1, endTime: "2027-01-01T00:00:00Z", actor: modOne},
			{operation: "update", cid: banCIDB, record: withReason(bob(banAnnounceModOne, "2027-01-01T00:00:00Z"), reasonOnly),
				newBlocks: 0},
		}},
		{name: "(d) expiry removed", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, "2027-01-01T00:00:00Z"),
				newBlocks: 1, endTime: "2027-01-01T00:00:00Z", actor: modOne},
			{operation: "update", cid: banCIDB, record: bob(banAnnounceModOne, ""),
				newBlocks: 1, newUndos: 1, endTime: "", actor: modOne},
		}},
		{name: "(d2) permanent ban given an expiry", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, ""),
				newBlocks: 1, endTime: "", actor: modOne},
			{operation: "update", cid: banCIDB, record: bob(banAnnounceModOne, "2027-01-01T00:00:00Z"),
				newBlocks: 1, newUndos: 1, endTime: "2027-01-01T00:00:00Z", actor: modOne},
		}},
		{name: "(d3) expiry changed and changed back", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, "2027-01-01T00:00:00Z"),
				newBlocks: 1, endTime: "2027-01-01T00:00:00Z", actor: modOne},
			{operation: "update", cid: banCIDB, record: bob(banAnnounceModOne, "2027-06-01T00:00:00Z"),
				newBlocks: 1, newUndos: 1, endTime: "2027-06-01T00:00:00Z", actor: modOne},
			{operation: "update", cid: banCIDC, record: bob(banAnnounceModOne, "2027-01-01T00:00:00Z"),
				newBlocks: 1, newUndos: 1, endTime: "2027-01-01T00:00:00Z", actor: modOne},
		}},
		{name: "(e) create replayed", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, "2027-01-01T00:00:00Z"),
				newBlocks: 1, endTime: "2027-01-01T00:00:00Z", actor: modOne},
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, "2027-01-01T00:00:00Z"),
				newBlocks: 0},
		}},
		{name: "(f) unbanned, then banned again", steps: []banStep{
			{operation: "create", cid: banCIDA, record: bob(banAnnounceModOne, ""),
				newBlocks: 1, endTime: "", actor: modOne},
			{operation: "delete", newBlocks: 0, newUndos: 1},
			{operation: "create", cid: banCIDB, record: bob(banAnnounceModOne, ""),
				newBlocks: 1, endTime: "", actor: modOne},
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newBanAnnounceFixture(t)
			for i, step := range row.steps {
				if !step.at.IsZero() {
					f.clock.Set(step.at)
				}
				blocksBefore, undosBefore := f.blocks(t), f.undos(t)
				f.ban(t, banBridgedBobDID, step.operation, step.cid, step.record)
				blocks, undos := f.blocks(t), f.undos(t)
				require.Equal(t, step.newBlocks, len(blocks)-len(blocksBefore),
					"step %d (%s %s): want %d new Block, got %d", i, step.operation, step.cid, step.newBlocks, len(blocks)-len(blocksBefore))
				require.Equal(t, step.newUndos, len(undos)-len(undosBefore),
					"step %d (%s %s): want %d new Undo, got %d", i, step.operation, step.cid, step.newUndos, len(undos)-len(undosBefore))
				if step.newUndos == 1 {
					undo := undos[len(undos)-1]
					require.NotEmpty(t, blocksBefore, "step %d: an Undo follows an announced Block", i)
					assert.Equal(t, blocksBefore[len(blocksBefore)-1].Inner["id"], embeddedBlock(t, undo)["id"],
						"step %d: the Undo undoes the Block announced last", i)
					assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, undo.Inboxes,
						"step %d: the Undo goes to each follower inbox", i)
					if step.newBlocks == 1 {
						assert.Less(t, deliverySeq(t, f, undo.ActivityID), deliverySeq(t, f, blocks[len(blocks)-1].ActivityID),
							"step %d: the Undo is delivered before the new Block", i)
					}
				}
				if step.newBlocks == 0 {
					continue
				}
				newest := blocks[len(blocks)-1]
				assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, newest.Inboxes,
					"step %d: the Block goes to each follower inbox", i)
				assert.Equal(t, "https://lemmy.test/u/bob", newest.Inner["object"], "step %d", i)
				assert.Equal(t, step.actor, newest.Inner["actor"], "step %d: the Block's actor", i)
				if step.endTime == "" {
					assert.NotContains(t, newest.Inner, "endTime", "step %d: a permanent ban's Block has no endTime", i)
				} else {
					assert.Equal(t, step.endTime, newest.Inner["endTime"], "step %d: the Block's endTime", i)
				}
			}
			ids := map[string]bool{}
			for _, block := range f.blocks(t) {
				id, _ := block.Inner["id"].(string)
				require.NotEmpty(t, id, "every Block has an id")
				assert.False(t, ids[id], "Block id %s is announced once", id)
				ids[id] = true
			}
		})
	}
}

// TestModerationAnnounces_GroupNotFederatingAnnouncesNothing (I7): while
// the Group does not federate (frozen by a private profile), a ban, an
// unban, a roster Add and a roster Remove announce nothing to its accepted
// followers.
func TestModerationAnnounces_GroupNotFederatingAnnouncesNothing(t *testing.T) {
	for _, row := range []struct {
		name string
		kind string
		// before runs while the Group federates; during, once it is frozen.
		before, during func(t *testing.T, f *banAnnounceFixture)
	}{
		{name: "ban", kind: "Block", during: func(t *testing.T, f *banAnnounceFixture) {
			f.ban(t, banBridgedBobDID, "create", banCIDA, banRecordBy(banBridgedBobDID, banAnnounceModOne, ""))
		}},
		{name: "unban", kind: "Undo", before: func(t *testing.T, f *banAnnounceFixture) {
			f.ban(t, banBridgedBobDID, "create", banCIDA, banRecordBy(banBridgedBobDID, banAnnounceModOne, ""))
		}, during: func(t *testing.T, f *banAnnounceFixture) {
			f.ban(t, banBridgedBobDID, "delete", "", nil)
		}},
		{name: "roster add", kind: "Add", during: func(t *testing.T, f *banAnnounceFixture) {
			f.resolver[rosterNewMember] = "b15newmember.coves.social"
			f.role(t, rosterNewMember, "create", roleRecordBy(rosterNewMember, "moderator", banAnnounceOwner, "2026-12-01T00:00:00Z"))
		}},
		{name: "roster remove", kind: "Remove", during: func(t *testing.T, f *banAnnounceFixture) {
			f.role(t, banAnnounceModOne, "delete", nil)
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newBanAnnounceFixture(t)
			if row.before != nil {
				row.before(t, f)
			}
			freezeBanCommunity(t, f)
			row.during(t, f)
			assert.Empty(t, groupAnnouncesOfKind(t, f.db, banAnnounceCommunity, row.kind),
				"a Group that does not federate announces no %s", row.kind)
		})
	}
}

// freezeBanCommunity makes the ban fixture's community private, which
// freezes its Group.
func freezeBanCommunity(t *testing.T, f *banAnnounceFixture) {
	t.Helper()
	record := profileRecord("b15bans", "", "", instanceDID, "private")
	f.pds.setProfile(record)
	f.profile(t, banAnnounceCommunity, "update", record)
	require.False(t, federating(t, f.db, banAnnounceCommunity), "setup: the Group does not federate")
}

// resumeBanCommunity makes the ban fixture's community public again (its
// repo's current profile record too, so the commit is not superseded), which
// makes its Group federate (and runs the resume replay).
func resumeBanCommunity(t *testing.T, f *banAnnounceFixture) {
	t.Helper()
	record := profileRecord("b15bans", "", "", instanceDID, "public")
	f.pds.setProfile(record)
	f.profile(t, banAnnounceCommunity, "update", record)
	require.True(t, federating(t, f.db, banAnnounceCommunity), "setup: the Group federates again")
}

// TestHandleBanRecord_RevertedBanGetsFreshBlockIDs (final review
// suggestion): a ban updated A -> B -> A (the third commit has A's CID again)
// announces a third Block whose id, and Announce id, are new, so peers that
// already saw A's first Block do not drop the re-ban as a duplicate, and each
// Undo undoes the Block kept before it.
func TestHandleBanRecord_RevertedBanGetsFreshBlockIDs(t *testing.T) {
	const laterExpiry = "2031-01-02T03:04:05Z"
	f := newBanAnnounceFixture(t)

	f.ban(t, banBridgedBobDID, "create", banCIDA, banRecordBy(banBridgedBobDID, banAnnounceModOne, banAnnounceExpiry))
	f.ban(t, banBridgedBobDID, "update", banCIDB, banRecordBy(banBridgedBobDID, banAnnounceModOne, laterExpiry))
	f.ban(t, banBridgedBobDID, "update", banCIDA, banRecordBy(banBridgedBobDID, banAnnounceModOne, banAnnounceExpiry))

	blocks := f.blocks(t)
	require.Len(t, blocks, 3, "each ban state is announced")
	blockIDs := map[string]bool{}
	announceIDs := map[string]bool{}
	for _, block := range blocks {
		blockIDs[block.Inner["id"].(string)] = true
		announceIDs[block.ActivityID] = true
		assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, block.Inboxes)
	}
	assert.Len(t, blockIDs, 3, "every announced Block has its own id")
	assert.Len(t, announceIDs, 3, "every Announce{Block} has its own id")

	undos := f.undos(t)
	require.Len(t, undos, 2)
	assert.Equal(t, blocks[0].Inner["id"], embeddedBlock(t, undos[0])["id"])
	assert.Equal(t, blocks[1].Inner["id"], embeddedBlock(t, undos[1])["id"])
	assert.NotEqual(t, undos[0].ActivityID, undos[1].ActivityID)
}
