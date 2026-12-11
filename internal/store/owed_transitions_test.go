package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// ReviveGroupNotFederatingTx sets back to pending only the deliveries of the
// activity, to the given inboxes, cancelled because the Group did not
// federate; a delivery cancelled for another reason (a blocked host), one
// already delivered, and one to an inbox that no longer follows are left.
func TestReviveGroupNotFederatingRevivesOnlyItsOwnCancels(t *testing.T) {
	database := testDB(t)
	testutil.Truncate(t, database, "outbound_deliveries", "outbound_activities")
	ctx := context.Background()
	const activityID = "https://coves.social/ap/activity/revive-test"
	_, err := database.ExecContext(ctx, `
		INSERT INTO outbound_activities (activity_id, actor_did, kind, payload)
		VALUES ($1, 'did:plc:revivegroup', 'Announce', '{"type":"Announce"}'::jsonb)`, activityID)
	require.NoError(t, err)
	for _, row := range []struct{ inbox, state, class string }{
		{"https://a.test/inbox", "cancelled", CancelClassGroupNotFederating},
		{"https://b.test/inbox", "cancelled", "host_blocked"},
		{"https://c.test/inbox", "delivered", ""},
		{"https://d.test/inbox", "cancelled", CancelClassGroupNotFederating},
	} {
		_, err := database.ExecContext(ctx, `
			INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state, attempts, last_error_class)
			VALUES ($1, $2, 'did:plc:revivegroup', $3, 1, $4)`, activityID, row.inbox, row.state, row.class)
		require.NoError(t, err)
	}

	tx, err := database.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, ReviveGroupNotFederatingTx(ctx, tx, activityID,
		[]string{"https://a.test/inbox", "https://b.test/inbox", "https://c.test/inbox"}))
	require.NoError(t, tx.Commit())

	states := map[string]string{}
	rows, err := database.QueryContext(ctx,
		`SELECT target_inbox, state FROM outbound_deliveries WHERE activity_id = $1`, activityID)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var inbox, state string
		require.NoError(t, rows.Scan(&inbox, &state))
		states[inbox] = state
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, map[string]string{
		"https://a.test/inbox": "pending",
		"https://b.test/inbox": "cancelled",
		"https://c.test/inbox": "delivered",
		"https://d.test/inbox": "cancelled",
	}, states)
}

// S31: a cancelled Announce with no inner kind of a deleted Group whose
// payload does not parse as the Delete{Group} shape clears the Group's
// enqueued mark, so the owed-Delete retry still revives its Delete, instead
// of leaving the mark set and the Delete cancelled for good.
func TestRecordOwedFromCancelledAnnounceTx_MalformedGroupDeleteClearsTheMark(t *testing.T) {
	database := testDB(t)
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		payload string
	}{
		{name: "object is not an activity", payload: `{"type":"Announce","object":"https://x.test/delete"}`},
		{name: "Delete names the Group as an object", payload: `{"type":"Announce","object":{"type":"Delete","object":{"id":"https://x.test/c/group"}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const did = "did:plc:owedmalformeddelete01"
			insertServedHostedCommunity(t, database, did)
			_, err := database.ExecContext(ctx, `
				UPDATE hosted_communities SET deleted_at = now(), group_delete_enqueued_at = now() WHERE did = $1`, did)
			require.NoError(t, err)

			tx, err := database.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			require.NoError(t, RecordOwedFromCancelledAnnounceTx(ctx, tx, &OutboundActivity{
				ActivityID: "https://x.test/announce", ActorDID: did, Kind: "Announce", Payload: []byte(tc.payload),
			}))
			var marked bool
			require.NoError(t, tx.QueryRowContext(ctx,
				`SELECT group_delete_enqueued_at IS NOT NULL FROM hosted_communities WHERE did = $1`, did).Scan(&marked))
			assert.False(t, marked, "the enqueued mark is cleared for the owed-Delete retry")
		})
	}
}

// S31: a cancelled Announce of an Update, Delete or Undo whose payload names
// no inner activity fails the cancel (the worker logs it) instead of
// dropping the transition it owes; one that records nothing (a Create)
// still cancels.
func TestRecordOwedFromCancelledAnnounceTx_UnreadableOwedAnnounceFails(t *testing.T) {
	database := testDB(t)
	ctx := context.Background()
	for _, tc := range []struct {
		innerKind string
		wantErr   bool
	}{
		{innerKind: "Update", wantErr: true},
		{innerKind: "Delete", wantErr: true},
		{innerKind: "Undo", wantErr: true},
		{innerKind: "Create", wantErr: false},
	} {
		t.Run(tc.innerKind, func(t *testing.T) {
			tx, err := database.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			err = RecordOwedFromCancelledAnnounceTx(ctx, tx, &OutboundActivity{
				ActivityID: "https://x.test/announce", ActorDID: "did:plc:owedunreadable0001", Kind: "Announce",
				InnerKind: sql.NullString{String: tc.innerKind, Valid: true},
				Payload:   []byte(`{"type":"Announce","object":"https://x.test/inner"}`),
			})
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// S36: a held reply whose held parent its author deleted is owed (the Go
// flush, flushHeldReplyTx, withholds it: its parent never reaches peers), as
// heldReply does not count a deleted row as held; a parent still held keeps
// the reply waiting.
func TestFederatingGroupsWithOwedTransitions_HeldReplyUnderADeletedHeldParent(t *testing.T) {
	database := testDB(t)
	ctx := context.Background()
	const (
		did    = "did:plc:owedheldreplyparent01"
		author = "did:plc:owedheldreplyauthor01"
		root   = "at://" + author + "/social.coves.community.postv2/3mroot"
		parent = "at://" + author + "/social.coves.community.comment/3mparent"
		reply  = "at://" + author + "/social.coves.community.comment/3mreply"
	)
	thread := func(parentURI string) json.RawMessage {
		return json.RawMessage(`{"reply":{"root":{"uri":"` + root + `"},"parent":{"uri":"` + parentURI + `"}}}`)
	}
	for _, tc := range []struct {
		parentState string
		wantOwed    bool
	}{
		{parentState: "deleted", wantOwed: true},
		{parentState: "removed", wantOwed: false},
	} {
		t.Run(tc.parentState, func(t *testing.T) {
			insertServedHostedCommunity(t, database, did)
			t.Cleanup(func() {
				_, _ = database.ExecContext(context.Background(), `DELETE FROM group_announce_states WHERE group_did = $1`, did)
			})
			states := NewAnnounceStates(database)
			tx, err := database.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			for _, state := range []AnnounceState{
				{GroupDID: did, SubjectURI: root, SubjectKind: AnnounceSubjectPost, AuthorDID: author,
					AcceptanceRKey: "3mroot", State: "announced", LastAnnouncedCID: "cid", AcceptedCID: "cid"},
				{GroupDID: did, SubjectURI: parent, SubjectKind: AnnounceSubjectComment, AuthorDID: author,
					State: tc.parentState, UnsentTransition: UnsentReplyHeld, Record: thread(root)},
				{GroupDID: did, SubjectURI: reply, SubjectKind: AnnounceSubjectComment, AuthorDID: author,
					State: "announced", UnsentTransition: UnsentReplyHeld, Record: thread(parent)},
			} {
				require.NoError(t, states.UpsertTx(ctx, tx, state))
			}
			require.NoError(t, tx.Commit())

			groups, err := FederatingGroupsWithOwedTransitions(ctx, database, "", 100)
			require.NoError(t, err)
			if tc.wantOwed {
				assert.Contains(t, groups, did, "the reply under a deleted held parent is owed its withhold")
			} else {
				assert.NotContains(t, groups, did, "the reply waits for its held parent")
			}
		})
	}
}
