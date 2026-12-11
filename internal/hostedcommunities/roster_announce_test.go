package hostedcommunities_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostedcommunities"
)

// Chunk 15 B6–B8: a live role record that brings a member into a federating
// Group's served moderators collection is announced to its followers as an
// Announce{Add} of the member's persona to <groupActorID>/moderators, and
// its delete as an Announce{Remove}; moderation announces whose roster actor
// opted out before delivery go out as the service Person.

const (
	// A member who joins the roster live; no persona until the role record.
	rosterNewMember        = "did:plc:b15newmember"
	rosterNewMemberPersona = "https://coves.social/ap/actor/did:plc:b15newmember"
	rosterOwnerPersona     = "https://coves.social/ap/actor/did:plc:b15owner"
	rosterModerators       = "https://coves.social/ap/actor/did:plc:b15bancommunity/moderators"
)

// role consumes one role record commit of subject (at its role key) in the
// ban fixture's community repo.
func (f *banAnnounceFixture) role(t *testing.T, subject, operation string, record map[string]any) {
	t.Helper()
	f.moderator(t, banAnnounceCommunity, hostedcommunities.RoleRecordKey(subject), operation, record)
}

// roleRecordBy is moderatorRecord of subject with moderator as its moderator
// ("" leaves moderator out).
func roleRecordBy(subject, role, moderator, createdAt string) map[string]any {
	record := moderatorRecord(subject, role, createdAt)
	if moderator != "" {
		record["moderator"] = moderator
	}
	return record
}

// adds lists the community Group's Announce{Add}s, oldest first.
func (f *banAnnounceFixture) adds(t *testing.T) []groupAnnounce {
	t.Helper()
	return groupAnnouncesOfKind(t, f.db, banAnnounceCommunity, "Add")
}

// removes lists the community Group's Announce{Remove}s, oldest first.
func (f *banAnnounceFixture) removes(t *testing.T) []groupAnnounce {
	t.Helper()
	return groupAnnouncesOfKind(t, f.db, banAnnounceCommunity, "Remove")
}

// assertRosterChange asserts announce is a roster change of object on the
// community's moderators collection, acted by actor (author "" means inner
// author NULL), delivered to each follower inbox.
func assertRosterChange(t *testing.T, announce groupAnnounce, object, actor, author, msg string) {
	t.Helper()
	assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, announce.Inboxes, "%s: to each follower inbox", msg)
	assert.Equal(t, object, announce.Inner["object"], "%s: the object is the member's persona", msg)
	assert.Equal(t, rosterModerators, announce.Inner["target"], "%s: the target is the moderators collection", msg)
	assert.Equal(t, actor, announce.Inner["actor"], "%s: the actor", msg)
	if author == "" {
		assert.False(t, announce.InnerAuthorDID.Valid, "%s: the service Person's activity has no inner author, got %v", msg, announce.InnerAuthorDID)
	} else {
		assert.Equal(t, author, announce.InnerAuthorDID.String, "%s: the inner author", msg)
	}
}

// TestHandleCommunityRecord_AnnouncesRosterAddAndRemove (B7): minting the
// Group with its roster announces no Add; a role create for a new member
// mints the member's persona and announces one Add of it, acted by the
// record's moderator when that moderator is on the roster and by the
// service Person otherwise; deleting the role record announces one Remove
// of it by the service Person.
func TestHandleCommunityRecord_AnnouncesRosterAddAndRemove(t *testing.T) {
	for _, row := range []struct {
		name, moderator string
		wantActor       string
		wantAuthor      string // "" means inner author NULL
	}{
		{name: "roster owner", moderator: banAnnounceOwner,
			wantActor: "https://coves.social/ap/actor/did:plc:b15owner", wantAuthor: "did:plc:b15owner"},
		{name: "admin not on the roster", moderator: banAnnounceAdmin,
			wantActor: "https://coves.social/ap/actor/did:tidepool:moderation"},
		{name: "no moderator", moderator: "",
			wantActor: "https://coves.social/ap/actor/did:tidepool:moderation"},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newBanAnnounceFixture(t)
			require.Equal(t, rosterOwnerPersona, personaID(t, f.db, banAnnounceOwner), "setup: the owner has a persona")
			assert.Empty(t, f.adds(t), "minting the Group with its roster announces no Add")
			f.resolver[rosterNewMember] = "b15newmember.coves.social"

			f.role(t, rosterNewMember, "create", roleRecordBy(rosterNewMember, "moderator", row.moderator, "2026-12-01T00:00:00Z"))
			assert.Equal(t, 1, personaRowCount(t, f.db, rosterNewMember), "the new member's persona is minted")
			adds := f.adds(t)
			require.Len(t, adds, 1, "want 1 Add announced for the role create")
			assertRosterChange(t, adds[0], "https://coves.social/ap/actor/did:plc:b15newmember", row.wantActor, row.wantAuthor, "the Add")

			f.role(t, rosterNewMember, "delete", nil)
			removes := f.removes(t)
			require.Len(t, removes, 1, "want 1 Remove announced for the role delete")
			assertRosterChange(t, removes[0], "https://coves.social/ap/actor/did:plc:b15newmember",
				"https://coves.social/ap/actor/did:tidepool:moderation", "", "the Remove")
			assert.Len(t, f.adds(t), 1, "the delete announces no new Add")
		})
	}
}

// TestHandleCommunityRecord_RosterAnnounceEdges (B7 rows): an opted-out
// member's role announces nothing; a role create whose persona mint fails
// announces one Add once the event is retried; deleting the role of a
// member listed at the Group's mint announces one Remove; a live-added
// member dropped by a reconcile refresh before the firehose delete still
// gets one Remove.
func TestHandleCommunityRecord_RosterAnnounceEdges(t *testing.T) {
	const service = "https://coves.social/ap/actor/did:tidepool:moderation"

	t.Run("opted-out member", func(t *testing.T) {
		f := newBanAnnounceFixture(t)
		f.resolver[rosterNewMember] = "b15newmember.coves.social"
		optOut(t, f.db, rosterNewMember)

		f.role(t, rosterNewMember, "create", roleRecordBy(rosterNewMember, "moderator", banAnnounceOwner, "2026-12-01T00:00:00Z"))
		f.role(t, rosterNewMember, "delete", nil)
		assert.Empty(t, groupDeliveryInboxes(t, f.db, banAnnounceCommunity), "nothing is announced for an opted-out member")
		assert.Zero(t, personaRowCount(t, f.db, rosterNewMember), "an opted-out member gets no persona")
	})

	t.Run("persona mint fails once, event retried", func(t *testing.T) {
		f := newBanAnnounceFixture(t)
		record := roleRecordBy(rosterNewMember, "moderator", banAnnounceOwner, "2026-12-01T00:00:00Z")
		// The member's handle does not resolve yet: the mint fails transiently.
		require.Error(t, f.reconciler.HandleCommunityRecord(t.Context(), banAnnounceCommunity, collectionModerator,
			hostedcommunities.RoleRecordKey(rosterNewMember), "create", record), "setup: the persona mint fails")
		require.Zero(t, personaRowCount(t, f.db, rosterNewMember), "setup: no persona after the failed mint")

		f.resolver[rosterNewMember] = "b15newmember.coves.social"
		f.role(t, rosterNewMember, "create", record)
		require.Equal(t, rosterNewMemberPersona, personaID(t, f.db, rosterNewMember), "setup: the retry mints the persona")
		adds := f.adds(t)
		require.Len(t, adds, 1, "want exactly 1 Add after the retried event")
		assertRosterChange(t, adds[0], "https://coves.social/ap/actor/did:plc:b15newmember",
			"https://coves.social/ap/actor/did:plc:b15owner", "did:plc:b15owner", "the Add")
	})

	t.Run("member listed at mint, role deleted", func(t *testing.T) {
		f := newBanAnnounceFixture(t)
		f.role(t, banAnnounceModOne, "delete", nil)
		assert.Empty(t, f.adds(t), "no Add is ever announced for a member listed at mint")
		removes := f.removes(t)
		require.Len(t, removes, 1, "want 1 Remove announced for the role delete")
		assertRosterChange(t, removes[0], "https://coves.social/ap/actor/did:plc:b15moderatorone", service, "", "the Remove")
	})

	t.Run("reconcile refresh drops a live-added member before the delete", func(t *testing.T) {
		f := newBanAnnounceFixture(t)
		f.resolver[rosterNewMember] = "b15newmember.coves.social"
		f.role(t, rosterNewMember, "create", roleRecordBy(rosterNewMember, "moderator", banAnnounceOwner, "2026-12-01T00:00:00Z"))
		assert.Len(t, f.adds(t), 1, "want 1 Add announced for the live role create")

		// The fixture's roster, which never listed the new member.
		f.appView.setRoster(banAnnounceCommunity, []fakeRole{
			{Subject: banAnnounceOwner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"},
			{Subject: banAnnounceModOne, Role: "moderator", CreatedAt: "2026-11-02T00:00:00Z"},
			{Subject: banAnnounceModTwo, Role: "moderator", CreatedAt: "2026-11-03T00:00:00Z"},
		})
		require.NoError(t, f.reconciler.Reconcile(t.Context()), "the reconcile refresh runs")
		var roles int
		require.NoError(t, f.db.QueryRowContext(t.Context(),
			`SELECT count(*) FROM hosted_community_roles WHERE community_did = $1 AND member_did = $2`,
			banAnnounceCommunity, rosterNewMember).Scan(&roles))
		require.Zero(t, roles, "setup: the refresh dropped the new member's role row")

		f.role(t, rosterNewMember, "delete", nil)
		removes := f.removes(t)
		require.Len(t, removes, 1, "want 1 Remove announced for the firehose role delete")
		assertRosterChange(t, removes[0], "https://coves.social/ap/actor/did:plc:b15newmember", service, "", "the Remove")
	})
}

// TestHandleCommunityRecord_OwnershipTransferAnnouncesNothing (B8, guard):
// an ownership transfer to an existing moderator, two role updates consumed
// in either order, announces no Add or Remove, and the served moderators
// collection lists the new owner first.
func TestHandleCommunityRecord_OwnershipTransferAnnouncesNothing(t *testing.T) {
	incoming := roleRecordBy(banAnnounceModOne, "owner", banAnnounceOwner, "2026-12-01T00:00:00Z")
	outgoing := roleRecordBy(banAnnounceOwner, "moderator", banAnnounceOwner, "2026-11-01T00:00:00Z")
	for _, row := range []struct {
		name  string
		order []string // subjects, in consume order
	}{
		{name: "incoming first", order: []string{banAnnounceModOne, banAnnounceOwner}},
		{name: "outgoing first", order: []string{banAnnounceOwner, banAnnounceModOne}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newBanAnnounceFixture(t)
			records := map[string]map[string]any{banAnnounceModOne: incoming, banAnnounceOwner: outgoing}
			for _, subject := range row.order {
				f.role(t, subject, "update", records[subject])
			}
			assert.Empty(t, f.adds(t), "an ownership transfer announces no Add")
			assert.Empty(t, f.removes(t), "an ownership transfer announces no Remove")
			served := moderatorsOf(t, f.svc, banAnnounceCommunity)
			require.NotEmpty(t, served)
			assert.Equal(t, "https://coves.social/ap/actor/did:plc:b15moderatorone", served[0], "the new owner is listed first")
			assert.ElementsMatch(t, []string{
				"https://coves.social/ap/actor/did:plc:b15moderatorone",
				"https://coves.social/ap/actor/did:plc:b15owner",
				"https://coves.social/ap/actor/did:plc:b15moderatortwo",
				"https://coves.social/ap/actor/did:tidepool:moderation",
			}, served, "the transfer keeps every member in the collection")
		})
	}
}

// TestModerationAnnounce_RosterActorOptedOutGoesOutAsServicePerson (B6): a
// Block or Add enqueued with a roster member as its actor, whose member then
// opts out of federation before the worker claims it, reaches each follower
// inbox acted by the service Person; it is neither cancelled nor held.
func TestModerationAnnounce_RosterActorOptedOutGoesOutAsServicePerson(t *testing.T) {
	for _, row := range []struct {
		name, kind string
		member     string // the roster member who acts and then opts out
		memberID   string
		enqueue    func(t *testing.T, f *banAnnounceFixture)
		wantObject string
	}{
		{
			name: "Block", kind: "Block",
			member: banAnnounceModOne, memberID: "https://coves.social/ap/actor/did:plc:b15moderatorone",
			enqueue: func(t *testing.T, f *banAnnounceFixture) {
				f.ban(t, banBridgedBobDID, "create", banCIDA, banRecordBy(banBridgedBobDID, banAnnounceModOne, banAnnounceExpiry))
			},
			wantObject: "https://lemmy.test/u/bob",
		},
		{
			name: "Add", kind: "Add",
			member: banAnnounceOwner, memberID: "https://coves.social/ap/actor/did:plc:b15owner",
			enqueue: func(t *testing.T, f *banAnnounceFixture) {
				f.resolver[rosterNewMember] = "b15newmember.coves.social"
				f.role(t, rosterNewMember, "create", roleRecordBy(rosterNewMember, "moderator", banAnnounceOwner, "2026-12-01T00:00:00Z"))
			},
			wantObject: "https://coves.social/ap/actor/did:plc:b15newmember",
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newBanAnnounceFixture(t)
			inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, banAnnounceCommunity)

			row.enqueue(t, f)
			enqueued := groupAnnouncesOfKind(t, f.db, banAnnounceCommunity, row.kind)
			if assert.Len(t, enqueued, 1, "want 1 Announce{%s} enqueued", row.kind) {
				assert.Equal(t, row.memberID, enqueued[0].Inner["actor"], "the %s is enqueued as the roster member", row.kind)
			}

			consumeFederationOptOut(t, f.recordsFixture, row.member)
			drainGroupDeliveries(t, f.db, f.svc, client)

			for host, inbox := range map[string]*verifyingInbox{"a.test": inboxA, "b.test": inboxB} {
				posts := inbox.received()
				require.Len(t, posts, 1, "%s receives the Announce{%s}", host, row.kind)
				post := posts[0]
				require.NoError(t, post.verifyErr, "%s verifies the signature against the Group key", host)
				assert.Equal(t, "Announce", post.body["type"], host)
				assert.Equal(t, "https://coves.social/ap/actor/did:plc:b15bancommunity", post.body["actor"], host)
				inner, ok := post.body["object"].(map[string]any)
				require.True(t, ok, "%s: the Announce embeds the %s, got %v", host, row.kind, post.body["object"])
				assert.Equal(t, row.kind, inner["type"], host)
				assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", inner["actor"],
					"%s: the %s is acted by the service Person once its roster actor opted out", host, row.kind)
				assert.Equal(t, row.wantObject, inner["object"], host)
			}
		})
	}
}

// TestHandleCommunityRecord_RosterListingLifecycle: a reconcile refresh of
// a federating Group with followers that reads a new member before the
// firehose delivers their role create lists nothing, so the create still
// announces their Add (I3); a member removed and added again gets a second
// Add with its own id, even when the role record keeps its createdAt (I6);
// with the service moderation Person absent, a role create that only it
// could act announces nothing, lists nothing and is recorded owed, so the
// reconciler's retry pass announces the Add once the Person is back (I4).
func TestHandleCommunityRecord_RosterListingLifecycle(t *testing.T) {
	const service = "https://coves.social/ap/actor/did:tidepool:moderation"
	record := roleRecordBy(rosterNewMember, "moderator", banAnnounceOwner, "2026-12-01T00:00:00Z")

	t.Run("reconcile refresh before the firehose create", func(t *testing.T) {
		f := newBanAnnounceFixture(t)
		f.resolver[rosterNewMember] = "b15newmember.coves.social"
		f.appView.setRoster(banAnnounceCommunity, []fakeRole{
			{Subject: banAnnounceOwner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"},
			{Subject: banAnnounceModOne, Role: "moderator", CreatedAt: "2026-11-02T00:00:00Z"},
			{Subject: banAnnounceModTwo, Role: "moderator", CreatedAt: "2026-11-03T00:00:00Z"},
			{Subject: rosterNewMember, Role: "moderator", CreatedAt: "2026-12-01T00:00:00Z"},
		})
		require.NoError(t, f.reconciler.Reconcile(t.Context()), "the reconcile refresh runs")
		require.Equal(t, rosterNewMemberPersona, personaID(t, f.db, rosterNewMember), "setup: the refresh mints the new member's persona")
		assert.Empty(t, f.adds(t), "the refresh announces no Add")

		f.role(t, rosterNewMember, "create", record)
		adds := f.adds(t)
		require.Len(t, adds, 1, "want 1 Add announced for the firehose create after the refresh")
		assertRosterChange(t, adds[0], rosterNewMemberPersona,
			"https://coves.social/ap/actor/did:plc:b15owner", "did:plc:b15owner", "the Add")
	})

	t.Run("removed and added again", func(t *testing.T) {
		f := newBanAnnounceFixture(t)
		f.resolver[rosterNewMember] = "b15newmember.coves.social"
		f.role(t, rosterNewMember, "create", record)
		f.role(t, rosterNewMember, "delete", nil)
		require.Len(t, f.removes(t), 1, "setup: the delete announces a Remove")
		f.role(t, rosterNewMember, "create", record)
		adds := f.adds(t)
		require.Len(t, adds, 2, "want a second Add for the member added again")
		assertRosterChange(t, adds[1], rosterNewMemberPersona,
			"https://coves.social/ap/actor/did:plc:b15owner", "did:plc:b15owner", "the second Add")
		assert.NotEqual(t, adds[0].Inner["id"], adds[1].Inner["id"], "each Add has its own id")
	})

	t.Run("service moderation Person absent", func(t *testing.T) {
		f := newBanAnnounceFixture(t)
		f.resolver[rosterNewMember] = "b15newmember.coves.social"
		_, err := f.db.ExecContext(t.Context(), `DELETE FROM ap_actors WHERE did = 'did:tidepool:moderation'`)
		require.NoError(t, err, "setup: the service moderation Person is absent")
		byAdmin := roleRecordBy(rosterNewMember, "moderator", banAnnounceAdmin, "2026-12-01T00:00:00Z")

		f.role(t, rosterNewMember, "create", byAdmin)
		assert.Empty(t, f.adds(t), "nobody can act the Add")

		_, err = f.svc.EnsureModerationPerson(t.Context())
		require.NoError(t, err, "setup: the service moderation Person is back")
		// The consumer's rev gate never replays the consumed event: the
		// reconciler's retry pass sends the owed Add.
		require.NoError(t, f.reconciler.RetryOwedModeration(t.Context()))
		adds := f.adds(t)
		require.Len(t, adds, 1, "the retry pass announces the owed Add")
		assertRosterChange(t, adds[0], rosterNewMemberPersona, service, "", "the Add")
	})
}

// TestModerationAnnounce_DisabledActorIsEnqueuedAsServicePerson (chunk 20
// B3): a ban Block or a roster Add whose record's moderator is in the
// reconciler's disabled actors (OUTBOUND_DISABLED_ACTORS) is enqueued acted
// by the service Person, with no inner author, though the moderator is on
// the roster with a persona that can send.
func TestModerationAnnounce_DisabledActorIsEnqueuedAsServicePerson(t *testing.T) {
	for _, row := range []struct {
		name, kind string
		member     string // the roster member the operator disabled
		enqueue    func(t *testing.T, f *banAnnounceFixture)
		wantObject string
	}{
		{
			name: "Block", kind: "Block", member: "did:plc:b15moderatorone",
			enqueue: func(t *testing.T, f *banAnnounceFixture) {
				f.ban(t, banBridgedBobDID, "create", banCIDA, banRecordBy(banBridgedBobDID, banAnnounceModOne, banAnnounceExpiry))
			},
			wantObject: "https://lemmy.test/u/bob",
		},
		{
			name: "Add", kind: "Add", member: "did:plc:b15owner",
			enqueue: func(t *testing.T, f *banAnnounceFixture) {
				f.resolver[rosterNewMember] = "b15newmember.coves.social"
				f.role(t, rosterNewMember, "create", roleRecordBy(rosterNewMember, "moderator", banAnnounceOwner, "2026-12-01T00:00:00Z"))
			},
			wantObject: "https://coves.social/ap/actor/did:plc:b15newmember",
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newBanAnnounceFixture(t)
			f.reconciler = restartedAnnouncingReconciler(t, f.recordsFixture, func(o *hostedcommunities.Options) {
				o.DisabledActors = map[string]struct{}{row.member: {}}
			})

			row.enqueue(t, f)
			enqueued := groupAnnouncesOfKind(t, f.db, banAnnounceCommunity, row.kind)
			require.Len(t, enqueued, 1, "want 1 Announce{%s} enqueued", row.kind)
			assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", enqueued[0].Inner["actor"],
				"the %s is enqueued as the service Person", row.kind)
			assert.False(t, enqueued[0].InnerAuthorDID.Valid,
				"the service Person's %s has no inner author, got %v", row.kind, enqueued[0].InnerAuthorDID)
			assert.Equal(t, row.wantObject, enqueued[0].Inner["object"])
		})
	}
}
