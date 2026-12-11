package hostedcommunities_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// I5: a ban's Block or Undo{Block}, or a roster Add or Remove, whose
// deliveries are cancelled at claim because the Group stopped federating
// is owed: once the Group federates again, the resume replay (or the
// reconciler's retry pass) sends the record's current state.

// innerTypes lists the type of each moderation activity (Block, Undo, Add,
// Remove) inbox received inside a Group Announce, in arrival order, with
// the Undo's undone type appended ("Undo Block").
func innerTypes(t *testing.T, inbox *verifyingInbox) []string {
	t.Helper()
	types := []string{}
	for _, post := range inbox.received() {
		require.NoError(t, post.verifyErr, "the delivery verifies against the Group key")
		inner, ok := post.body["object"].(map[string]any)
		if !ok {
			continue
		}
		kind, _ := inner["type"].(string)
		switch kind {
		case "Block", "Add", "Remove":
			types = append(types, kind)
		case "Undo":
			undone, _ := inner["object"].(map[string]any)
			if undone["type"] == "Block" {
				types = append(types, "Undo Block")
			}
		}
	}
	return types
}

func TestModerationAnnounce_CancelledWhileNotFederatingIsSentOnResume(t *testing.T) {
	banBob := func(t *testing.T, f *banAnnounceFixture) {
		f.ban(t, banBridgedBobDID, "create", banCIDA, banRecordBy(banBridgedBobDID, banAnnounceModOne, ""))
	}
	unbanBob := func(t *testing.T, f *banAnnounceFixture) {
		f.ban(t, banBridgedBobDID, "delete", "", nil)
	}
	for _, row := range []struct {
		name string
		// delivered runs and is delivered while the Group federates.
		delivered func(t *testing.T, f *banAnnounceFixture)
		// cancelled runs while the Group federates; its deliveries are
		// cancelled at claim once the Group is frozen.
		cancelled func(t *testing.T, f *banAnnounceFixture)
		// frozen runs while the Group is frozen.
		frozen func(t *testing.T, f *banAnnounceFixture)
		// tick resumes the Group with a plain write and runs the
		// reconciler's retry pass instead of the resume hook.
		tick bool
		// want is what each follower inbox receives after the resume,
		// in order.
		want []string
	}{
		{name: "Block", cancelled: banBob, want: []string{"Block"}},
		{name: "Block, retry pass", cancelled: banBob, tick: true, want: []string{"Block"}},
		{name: "Undo{Block}", delivered: banBob, cancelled: unbanBob, want: []string{"Undo Block"}},
		{name: "Block, then unbanned while frozen", cancelled: banBob, frozen: unbanBob,
			want: []string{"Block", "Undo Block"}},
		{name: "Add", cancelled: func(t *testing.T, f *banAnnounceFixture) {
			f.resolver[rosterNewMember] = "b15newmember.coves.social"
			f.role(t, rosterNewMember, "create", roleRecordBy(rosterNewMember, "moderator", banAnnounceOwner, "2026-12-01T00:00:00Z"))
		}, want: []string{"Add"}},
		{name: "Remove", cancelled: func(t *testing.T, f *banAnnounceFixture) {
			f.role(t, banAnnounceModOne, "delete", nil)
		}, want: []string{"Remove"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newBanAnnounceFixture(t)
			inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, banAnnounceCommunity)
			before := []string{}
			if row.delivered != nil {
				row.delivered(t, f)
				drainGroupDeliveries(t, f.db, f.svc, client)
				before = innerTypes(t, inboxA)
			}
			row.cancelled(t, f)
			freezeBanCommunity(t, f)
			drainGroupDeliveries(t, f.db, f.svc, client)
			require.Equal(t, before, innerTypes(t, inboxA), "setup: nothing more reaches a.test while the Group is frozen")
			var cancelled int
			require.NoError(t, f.db.QueryRowContext(t.Context(),
				`SELECT count(*) FROM outbound_deliveries WHERE state = 'cancelled'`).Scan(&cancelled))
			require.Positive(t, cancelled, "setup: the deliveries are cancelled at claim")
			if row.frozen != nil {
				row.frozen(t, f)
			}

			if row.tick {
				_, err := f.db.ExecContext(t.Context(),
					`UPDATE hosted_communities SET visibility = 'public', frozen_at = NULL WHERE did = $1`, banAnnounceCommunity)
				require.NoError(t, err)
				require.True(t, federating(t, f.db, banAnnounceCommunity), "setup: the Group federates again")
				require.NoError(t, f.reconciler.RetryOwedModeration(t.Context()), "the retry pass runs")
			} else {
				resumeBanCommunity(t, f)
			}
			drainGroupDeliveries(t, f.db, f.svc, client)

			for host, inbox := range map[string]*verifyingInbox{"a.test": inboxA, "b.test": inboxB} {
				assert.Equal(t, append(append([]string{}, before...), row.want...), innerTypes(t, inbox),
					"%s receives the record's owed state once the Group federates again", host)
			}

			// A second pass sends nothing more: nothing is owed any longer.
			require.NoError(t, f.reconciler.RetryOwedModeration(t.Context()))
			drainGroupDeliveries(t, f.db, f.svc, client)
			assert.Equal(t, append(append([]string{}, before...), row.want...), innerTypes(t, inboxA),
				"a later retry pass sends nothing again")
		})
	}
}

// TestModerationAnnounce_ServicePersonAbsentIsSentByRetryPass (I4): an
// unban, an expiry change and a roster Remove that need the absent service
// moderation Person announce nothing and are recorded owed; once the
// Person is back, the reconciler's retry pass sends them.
func TestModerationAnnounce_ServicePersonAbsentIsSentByRetryPass(t *testing.T) {
	for _, row := range []struct {
		name   string
		before func(t *testing.T, f *banAnnounceFixture)
		absent func(t *testing.T, f *banAnnounceFixture)
		// kind is the Announce kind the retry pass sends, want how many.
		kind string
		want int
	}{
		{name: "unban", kind: "Undo", want: 1,
			before: func(t *testing.T, f *banAnnounceFixture) {
				f.ban(t, banBridgedBobDID, "create", banCIDA, banRecordBy(banBridgedBobDID, banAnnounceModOne, ""))
			},
			absent: func(t *testing.T, f *banAnnounceFixture) { f.ban(t, banBridgedBobDID, "delete", "", nil) }},
		{name: "expiry change", kind: "Block", want: 2,
			before: func(t *testing.T, f *banAnnounceFixture) {
				f.ban(t, banBridgedBobDID, "create", banCIDA, banRecordBy(banBridgedBobDID, banAnnounceModOne, ""))
			},
			absent: func(t *testing.T, f *banAnnounceFixture) {
				f.ban(t, banBridgedBobDID, "update", banCIDB, banRecordBy(banBridgedBobDID, banAnnounceModOne, "2027-01-01T00:00:00Z"))
			}},
		{name: "roster remove", kind: "Remove", want: 1,
			absent: func(t *testing.T, f *banAnnounceFixture) { f.role(t, banAnnounceModOne, "delete", nil) }},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newBanAnnounceFixture(t)
			if row.before != nil {
				row.before(t, f)
			}
			before := len(groupAnnouncesOfKind(t, f.db, banAnnounceCommunity, row.kind))
			_, err := f.db.ExecContext(t.Context(), `DELETE FROM ap_actors WHERE did = 'did:tidepool:moderation'`)
			require.NoError(t, err, "setup: the service moderation Person is absent")
			row.absent(t, f)
			assert.Len(t, groupAnnouncesOfKind(t, f.db, banAnnounceCommunity, row.kind), before,
				"nothing is announced while nobody can act it")
			require.NoError(t, f.reconciler.RetryOwedModeration(t.Context()))
			assert.Len(t, groupAnnouncesOfKind(t, f.db, banAnnounceCommunity, row.kind), before,
				"the retry pass waits for the service Person")

			_, err = f.svc.EnsureModerationPerson(t.Context())
			require.NoError(t, err, "setup: the service moderation Person is back")
			require.NoError(t, f.reconciler.RetryOwedModeration(t.Context()))
			assert.Len(t, groupAnnouncesOfKind(t, f.db, banAnnounceCommunity, row.kind), row.want,
				"the retry pass sends the owed %s", row.kind)
			if row.kind == "Block" {
				assert.Len(t, groupAnnouncesOfKind(t, f.db, banAnnounceCommunity, "Undo"), 1,
					"the expiry change's Undo of the kept Block goes out with it")
			}
		})
	}
}

// TestModerationAnnounce_EndedBlockIsNeverSent (N1): a Block whose endTime
// has passed is not revived by the resume replay after its delivery was
// cancelled while the Group was frozen, and a Block still queued past its
// endTime is cancelled at claim; no inbox receives either.
func TestModerationAnnounce_EndedBlockIsNeverSent(t *testing.T) {
	t.Run("cancelled while frozen, resumed after its endTime", func(t *testing.T) {
		f := newBanAnnounceFixture(t)
		inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, banAnnounceCommunity)
		f.ban(t, banBridgedBobDID, "create", banCIDA, banRecordBy(banBridgedBobDID, banAnnounceModOne, "2026-12-20T00:00:00Z"))
		require.Len(t, f.blocks(t), 1, "setup: the Block is enqueued")
		freezeBanCommunity(t, f)
		drainGroupDeliveries(t, f.db, f.svc, client)

		f.clock.Set(time.Date(2026, time.December, 21, 0, 0, 0, 0, time.UTC))
		resumeBanCommunity(t, f)
		require.NoError(t, f.reconciler.RetryOwedModeration(t.Context()))
		drainGroupDeliveries(t, f.db, f.svc, client)
		assert.Empty(t, innerTypes(t, inboxA), "a.test receives no ended Block")
		assert.Empty(t, innerTypes(t, inboxB), "b.test receives no ended Block")
	})

	t.Run("still queued when its endTime passes", func(t *testing.T) {
		f := newBanAnnounceFixture(t)
		inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, banAnnounceCommunity)
		// The worker claims on the wall clock; this ban ends before it.
		f.clock.Set(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))
		f.ban(t, banBridgedBobDID, "create", banCIDA, banRecordBy(banBridgedBobDID, banAnnounceModOne, "2026-02-01T00:00:00Z"))
		require.Len(t, f.blocks(t), 1, "setup: the Block is enqueued")
		drainGroupDeliveries(t, f.db, f.svc, client)
		assert.Empty(t, innerTypes(t, inboxA), "a.test receives no ended Block")
		assert.Empty(t, innerTypes(t, inboxB), "b.test receives no ended Block")
		var cancelled int
		require.NoError(t, f.db.QueryRowContext(t.Context(),
			`SELECT count(*) FROM outbound_deliveries WHERE state = 'cancelled' AND last_error_class = 'block_ended'`).Scan(&cancelled))
		assert.Equal(t, 2, cancelled, "each delivery is cancelled as block_ended")
	})
}
