package fanout

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostedcommunities"
	"tidepool/internal/outbound"
)

// Chunk 20 (a): an operator control aimed at one actor
// (OUTBOUND_DISABLED_ACTORS) never stops that actor's moderation work from
// reaching peers: it goes out with the service Person as inner actor. The
// global, host and community switches still park it.

// switchModeratorBanRecord is the Group's ban of the post author, by the
// roster moderator, expiring in 2030.
func switchModeratorBanRecord() map[string]any {
	return map[string]any{
		"$type":     "social.coves.moderation.ban",
		"subject":   fanAuthorDID,
		"reason":    "spam",
		"moderator": fanRosterModeratorDID,
		"createdAt": "2026-12-01T12:00:00.000Z",
		"expiresAt": "2030-01-02T03:04:05Z",
	}
}

// B3 (fan-out producer): a removal by a moderator in the fan-out's disabled
// actors is enqueued as the service Person's Delete, with no inner author.
func TestFanout_DisabledModeratorsRemovalIsEnqueuedAsTheServicePerson(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	w.seedRemovalModerator(t)
	svc := w.newService(t, func(o *Options) {
		o.DisabledActors = map[string]struct{}{"did:plc:fanoutrostermod000000001": {}}
	})

	removeAnnouncedPost(t, w, svc, true)

	rows := groupAnnounces(t, w.db)
	require.Equal(t, []string{"Create", "Delete"}, innerTypes(t, rows), "the removal is one Delete")
	requireRemovalDelete(t, rows[1], "",
		"https://coves.social/ap/actor/did:tidepool:moderation",
		"https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001")
}

// B1 (acceptance): pending moderation Announces (a removal Delete and a ban
// Block) by a moderator in ConfigSwitches.DisabledActors are delivered with
// the service Person as inner actor, not parked; an ordinary Announce by the
// same moderator (their comment) stays parked. The global, community and
// host switches still park the moderation Announces, and a moderation
// Announce no inbox was sent keeps its moderator's attribution.
func TestFanoutDelivery_DisabledActorsModerationGoesOutAsTheServicePerson(t *testing.T) {
	const (
		moderatorDID     = "did:plc:fanoutrostermod000000001"
		moderatorActorID = "https://coves.social/ap/actor/did:plc:fanoutrostermod000000001"
		servicePerson    = "https://coves.social/ap/actor/did:tidepool:moderation"
		pageID           = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
		authorActorID    = "https://coves.social/ap/actor/did:plc:fanoutauthor000000000001"
		moderatorComment = "3mfanmodc0001"
	)
	disabledActor := map[string]struct{}{moderatorDID: {}}
	for _, tc := range []struct {
		name     string
		switches func() *outbound.ConfigSwitches
		// sentTo are the inbox paths that receive the removal Delete and
		// the ban Block as the service Person's; parkedAt are the inboxes
		// whose deliveries of them stay parked.
		sentTo   []string
		parkedAt []string
		// parkClass is why the parked deliveries are parked
		// (switch_parked when empty).
		parkClass string
		// unclaimed: the emergency stop claims nothing, so the parked
		// deliveries carry no class at all.
		unclaimed bool
	}{
		{
			name:     "actor disabled",
			switches: func() *outbound.ConfigSwitches { return &outbound.ConfigSwitches{DisabledActors: disabledActor} },
			sentTo:   []string{"a.test/inbox", "b.test/inbox"},
		},
		{
			name: "actor disabled and inbox host a.test disabled",
			switches: func() *outbound.ConfigSwitches {
				s := &outbound.ConfigSwitches{DisabledActors: disabledActor}
				s.SetDisabledSets(map[string]struct{}{"a.test": {}}, nil)
				return s
			},
			sentTo:   []string{"b.test/inbox"},
			parkedAt: []string{"https://a.test/inbox"},
		},
		{
			name: "actor disabled and global switch",
			switches: func() *outbound.ConfigSwitches {
				return &outbound.ConfigSwitches{Disabled: true, DisabledActors: disabledActor}
			},
			parkedAt:  []string{"https://a.test/inbox", "https://b.test/inbox"},
			unclaimed: true,
		},
		{
			name: "actor disabled and community disabled",
			switches: func() *outbound.ConfigSwitches {
				s := &outbound.ConfigSwitches{DisabledActors: disabledActor}
				s.SetDisabledSets(nil, map[string]struct{}{"https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001": {}})
				return s
			},
			parkedAt: []string{"https://a.test/inbox", "https://b.test/inbox"},
		},
		{
			name: "actor disabled and every inbox host disabled",
			switches: func() *outbound.ConfigSwitches {
				s := &outbound.ConfigSwitches{DisabledActors: disabledActor}
				s.SetDisabledSets(map[string]struct{}{"a.test": {}, "b.test": {}}, nil)
				return s
			},
			parkedAt: []string{"https://a.test/inbox", "https://b.test/inbox"},
		},
		{
			// A dry run sends nothing and rewrites nothing: the stored
			// Announces keep their moderator.
			name: "actor disabled and dry run",
			switches: func() *outbound.ConfigSwitches {
				return &outbound.ConfigSwitches{Dry: true, DisabledActors: disabledActor}
			},
			parkedAt:  []string{"https://a.test/inbox", "https://b.test/inbox"},
			parkClass: "dry_run",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			w.seedRemovalModerator(t)
			svc := w.newService(t)
			inbox, client := w.serveFollowerInbox(t)
			runWorkerUntilIdle(t, w.worker(t, client))

			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			authorPost(t, svc, "create", fanSecondPostRKey, fanCIDB, "second title")
			accept(t, svc, "create", fanSecondPostURI, fanCIDB)
			runWorkerUntilIdle(t, w.worker(t, client))
			require.Equal(t, []string{"Create", "Create"}, receivedInnerTypes(receivedAt(inbox.received(), "b.test/inbox")),
				"setup: both posts reached B")
			sentBefore := len(inbox.received())

			// The moderator removes the first post and bans its author, then
			// comments on the second post as a member.
			accept(t, svc, "delete", fanPostURI, "")
			removal(t, svc, "create", fanPostURI, moderatorDID)
			require.NoError(t, banReconciler(t, w).HandleBanRecord(ctx, fanGroupDID,
				hostedcommunities.BanRecordKey(fanAuthorDID), "create", fanBanCIDA, switchModeratorBanRecord()))
			comment(t, svc, moderatorDID, "create", moderatorComment, fanCIDC,
				commentRecord(fanSecondPostURI, fanSecondPostURI, "a member's reply"))
			rows := groupAnnounces(t, w.db)
			require.Equal(t, []string{"Create", "Create", "Delete", "Block", "Create"}, innerTypes(t, rows),
				"precondition: the Delete, the Block and the comment are enqueued in that order")
			deleteRow, blockRow, commentRow := rows[2], rows[3], rows[4]
			for _, row := range []announceRow{deleteRow, blockRow, commentRow} {
				require.Equal(t, moderatorDID, row.InnerAuthorDID.String, "precondition: the moderator is the inner author")
			}

			runWorkerUntilIdle(t, w.worker(t, client, func(o *outbound.WorkerOptions) { o.Switches = tc.switches() }))

			sent := inbox.received()[sentBefore:]
			for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
				at := receivedAt(sent, path)
				if !slices.Contains(tc.sentTo, path) {
					assert.Empty(t, receivedInnerTypes(at), "%s receives nothing", path)
					continue
				}
				require.Equal(t, []string{"Delete", "Block"}, receivedInnerTypes(at),
					"%s receives the Delete and the Block, and not the moderator's comment", path)
				deleted := receivedInnersOf(at, "Delete")[0]
				assert.Equal(t, servicePerson, deleted["actor"], "%s: the Delete is the service Person's", path)
				assert.Equal(t, pageID, referenceID(deleted["object"]), path)
				assert.Equal(t, "spam", deleted["summary"], path)
				block := receivedInnersOf(at, "Block")[0]
				assert.Equal(t, servicePerson, block["actor"], "%s: the Block is the service Person's", path)
				assert.Equal(t, authorActorID, block["object"], path)
			}

			for _, d := range deliveriesOf(t, w.db, commentRow.ActivityID) {
				assert.Equal(t, "pending", d.State, "the moderator's comment to %s stays parked", d.Inbox)
			}
			for _, row := range []announceRow{deleteRow, blockRow} {
				for _, d := range deliveriesOf(t, w.db, row.ActivityID) {
					want := "delivered"
					if slices.Contains(tc.parkedAt, d.Inbox) {
						want = "pending"
					}
					assert.Equal(t, want, d.State, "%s to %s", row.InnerKind.String, d.Inbox)
				}
			}
			// The Delete heads each parked inbox's queue: it is the row the
			// switch parked.
			for _, d := range deliveriesOf(t, w.db, deleteRow.ActivityID) {
				if slices.Contains(tc.parkedAt, d.Inbox) {
					parkClass := tc.parkClass
					if parkClass == "" && !tc.unclaimed {
						parkClass = "switch_parked"
					}
					assert.Equal(t, parkClass, d.LastErrorClass, "the Delete to %s is parked by the switch", d.Inbox)
				}
			}
			if len(tc.sentTo) == 0 {
				stored := groupAnnounces(t, w.db)
				for _, row := range stored[2:4] {
					assert.Equal(t, moderatorDID, row.InnerAuthorDID.String,
						"a moderation Announce no inbox was sent keeps its moderator as inner author")
					assert.Equal(t, moderatorActorID, innerActivity(t, row)["actor"],
						"a moderation Announce no inbox was sent keeps its moderator as inner actor")
				}
			}
		})
	}
}
