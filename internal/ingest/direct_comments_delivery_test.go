package ingest

import (
	"context"
	"database/sql"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/materialize"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// commentAnnounceStateCount counts the Group's comment announce-state rows.
func commentAnnounceStateCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(context.Background(), `
		SELECT count(*) FROM group_announce_states
		 WHERE group_did = $1 AND subject_kind = 'comment'`, groupFollowDID).Scan(&n))
	return n
}

// B6, B7: the Announce of bob's direct comment is subject to the outbound
// controls on bob's DID at claim: the per-actor kill switch parks it (still
// pending, nothing sent), and bob withdrawing consent before the claim
// cancels it. Either way the follower's inbox never receives it.
func TestDirectCommentReannounceFollowsAuthorControls(t *testing.T) {
	rows := []struct {
		name string
		// switches is the worker's outbound switches for bob's DID.
		switches func(bobDID string) outbound.Switches
		// before runs after the Announce is enqueued, before the claim.
		before     func(t *testing.T, h *harness)
		wantStates map[string]string
		// wantClass is the parked deliveries' error class ("" not checked).
		wantClass string
	}{
		{
			name: "bob's DID in the kill switch",
			switches: func(bobDID string) outbound.Switches {
				return &outbound.ConfigSwitches{DisabledActors: map[string]struct{}{bobDID: {}}}
			},
			before:     func(*testing.T, *harness) {},
			wantStates: map[string]string{"https://lemmy2.test/inbox": "pending"},
			wantClass:  "switch_parked",
		},
		{
			name:     "bob's consent nobridge before the claim",
			switches: func(string) outbound.Switches { return nil },
			before: func(t *testing.T, h *harness) {
				require.NoError(t, h.actors.SetConsentState(context.Background(), groupFollowBobID, store.ConsentStateNoBridge))
			},
			wantStates: map[string]string{"https://lemmy2.test/inbox": "cancelled"},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectCommentWorld(t)
			h := w.h
			ctx := context.Background()
			lemmy2Inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
			_, bobDID, _ := createBobComment(t, w)
			announces := reannouncesOf(t, h.db, directBobCreateID)
			require.Len(t, announces, 1, "the Group announces bob's Create once")
			worker := newReannounceWorker(t, w, row.switches(bobDID))

			row.before(t, h)
			drainDeliveries(t, ctx, worker)

			assert.Equal(t, row.wantStates, deliveryStatesOnly(t, h.db, announces[0].ActivityID))
			if row.wantClass != "" {
				for inbox, state := range announceDeliveryStates(t, h.db, announces[0].ActivityID) {
					assert.Equal(t, row.wantClass, state[1], "%s's delivery error class", inbox)
				}
			}
			_, bodies := lemmy2Inbox.received()
			for _, body := range bodies {
				object, _ := body["object"].(map[string]any)
				assert.NotEqual(t, directBobCreateID, object["id"], "lemmy2.test never receives bob's comment's Announce")
			}
		})
	}
}

// groupAnnounceStateCount counts the Group's announce-state rows, of any kind.
func groupAnnounceStateCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM group_announce_states WHERE group_did = $1`, groupFollowDID).Scan(&n))
	return n
}

// B9 (chunk 11) and B10 (chunk 12): with the PLC write budget spent, a
// Create{Note} or Create{Page} from an unminted author is parked by the queue
// without spending an attempt and leaves nothing behind; once the budget has
// a slot again the event lands: bob is minted and his comment or post
// written (a comment announced once, a post stored and not announced).
func TestDirectPostAndCommentFromUnmintedAuthorWaitOutThePLCBudget(t *testing.T) {
	rows := []struct {
		name       string
		world      func(t *testing.T) *groupFollowWorld
		activityID string
		activity   map[string]any
		landed     func(t *testing.T, w *groupFollowWorld, bobDID string)
	}{
		{name: "Create{Note}", world: newDirectCommentWorld, activityID: directBobCreateID,
			activity: lemmyCreateNote(directBobCreateID, groupFollowBobID, directBobNoteID, directPostObjectID, "hello from bob"),
			landed: func(t *testing.T, w *groupFollowWorld, bobDID string) {
				h := w.h
				records := commentRecordsOf(t, h, bobDID)
				require.Len(t, records, 1, "bob's comment is written in his repo")
				assert.Equal(t, "hello from bob", records[0].Value["content"])
				kind, state := announceStateOf(t, h.db, commentATURI(bobDID, records[0]))
				assert.Equal(t, [2]string{"comment", "announced"}, [2]string{kind, state})
				announces := reannouncesOf(t, h.db, directBobCreateID)
				require.Len(t, announces, 1, "the Group announces bob's Create once")
				assert.Equal(t, sql.NullString{String: bobDID, Valid: true}, announces[0].InnerAuthorDID)
			}},
		{name: "Create{Page}", world: newDirectPostWorld, activityID: directBobPageCreateID,
			activity: lemmyCreatePage(directBobPageCreateID, groupFollowBobID, directBobPageID, "A post from bob", "hello from bob"),
			landed: func(t *testing.T, w *groupFollowWorld, bobDID string) {
				h := w.h
				records := postRecordsOf(t, h, bobDID)
				require.Len(t, records, 1, "bob's post is written in his repo")
				assert.Equal(t, "A post from bob", records[0].Value["title"])
				postURI := "at://" + bobDID + "/social.coves.community.postv2/" + records[0].Rkey
				assert.Equal(t, postAnnounceState{Found: true, SubjectKind: "post", AuthorDID: bobDID},
					postAnnounceStateOf(t, h.db, postURI), "bob's post is stored, not announced")
				assert.Equal(t, 0, groupAnnounceCount(t, h.db), "nothing is announced before Coves accepts the post")
			}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := row.world(t)
			h := w.h
			ctx := context.Background()
			materializer, fixture := newBudgetedMaterializer(t, h)
			h.rebuildDispatch(materializer, h.client, QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour})
			require.NoError(t, fixture.budget.Wait(ctx), "spend the budget's one free write")
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			statesBefore := groupAnnounceStateCount(t, h.db)

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, row.activity))
			h.drain()

			parked, err := h.events.GetEvent(ctx, row.activityID)
			require.NoError(t, err)
			require.Nilf(t, parked.ProcessedAt,
				"bob's Create must wait for the PLC budget to mint him, not be finished (error %q)", parked.Error)
			assert.Nil(t, parked.FailedAt, "a throttled Create is never poisoned")
			assert.Equal(t, 0, parked.Attempts, "the park spends no attempt")
			assert.Contains(t, parked.Error, "DID mint rate exceeded")
			assert.Equal(t, "", bridgedDIDOf(t, h.db, groupFollowBobID), "bob is not minted")
			assert.Empty(t, fixture.plc.recordedPosts(), "nothing was POSTed to PLC")
			assert.Equal(t, statesBefore, groupAnnounceStateCount(t, h.db), "no announce state")
			assert.Empty(t, storedInboundOf(t, h.db, row.activityID), "bob's Create is not stored")
			assert.Empty(t, reannouncesOf(t, h.db, row.activityID), "nothing announced")

			fixture.clock.Advance(time.Minute)
			_, err = h.db.ExecContext(ctx,
				`UPDATE inbox_events SET next_attempt_at = CURRENT_TIMESTAMP - interval '1 second' WHERE activity_id = $1`,
				row.activityID)
			require.NoError(t, err, "the park lapses")
			h.drain()

			landed, err := h.events.GetEvent(ctx, row.activityID)
			require.NoError(t, err)
			require.NotNilf(t, landed.ProcessedAt, "bob's Create lands once the budget has a slot (error %q)", landed.Error)
			assert.Equal(t, 1, landed.Attempts, "only the landing claim is counted")
			assert.Len(t, fixture.plc.recordedPosts(), 1, "one PLC POST: bob's mint")
			assert.Len(t, storedInboundOf(t, h.db, row.activityID), 1, "bob's Create is stored once")
			row.landed(t, w, bridgedDIDOf(t, h.db, groupFollowBobID))
		})
	}
}

// B12: the comment record, its announce state, the stored Create and the
// Group's Announce are one write: when the Announce's delivery rows cannot be
// inserted, processing fails retryably and none of them remain; once the
// failure is gone, the retry writes each exactly once.
func TestDirectCommentWriteIsOneTransactionWithItsAnnounce(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyCreateNote(directBobCreateID, groupFollowBobID, directBobNoteID, directPostObjectID, "hello from bob")))
	event := inboxEventOf(t, h.db, directBobCreateID)
	drop := installFaultTrigger(t, h, "direct_comment_test_fail_delivery", "outbound_deliveries", "INSERT", "true",
		"RAISE EXCEPTION 'injected outbound_deliveries insert failure'")

	err := h.handler.Process(ctx, event)
	require.Error(t, err, "bob's Create fails while the Announce cannot be enqueued")
	require.Falsef(t, materialize.IsSkip(err), "the failure is retried, not a refusal: %v", err)
	assert.Falsef(t, errors.IsValidation(err), "the failure is retried, not poisoned: %v", err)

	bobDID := bridgedDIDOf(t, h.db, groupFollowBobID)
	assert.Empty(t, commentRecordsOf(t, h, bobDID), "no comment record remains in bob's repo")
	assert.Equal(t, 0, commentAnnounceStateCount(t, h.db), "no comment announce state remains")
	assert.Empty(t, storedInboundOf(t, h.db, directBobCreateID), "bob's Create is not stored")
	assert.Empty(t, reannouncesOf(t, h.db, directBobCreateID), "no Announce activity remains")

	drop()
	require.NoError(t, h.handler.Process(ctx, event), "the retry succeeds")

	bobDID = bridgedDIDOf(t, h.db, groupFollowBobID)
	records := commentRecordsOf(t, h, bobDID)
	require.Len(t, records, 1, "one comment record in bob's repo")
	assert.Equal(t, "hello from bob", records[0].Value["content"])
	assert.Equal(t, 1, commentAnnounceStateCount(t, h.db), "one comment announce state")
	kind, state := announceStateOf(t, h.db, commentATURI(bobDID, records[0]))
	assert.Equal(t, [2]string{"comment", "announced"}, [2]string{kind, state})
	assert.Len(t, storedInboundOf(t, h.db, directBobCreateID), 1, "bob's Create is stored once")
	announces := reannouncesOf(t, h.db, directBobCreateID)
	require.Len(t, announces, 1, "the Group announces bob's Create once")
	assert.Equal(t, []string{"https://lemmy2.test/inbox"}, announces[0].Inboxes)
}
