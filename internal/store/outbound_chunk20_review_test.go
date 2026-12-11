package store

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Chunk 20 review round 1.

const (
	reviewGroupDID     = "did:plc:reviewgroup0000000000001"
	reviewModeratorDID = "did:plc:reviewmoderator000000001"
	reviewSubjectURI   = "at://did:plc:reviewauthor00000000001/social.coves.community.postv2/3mreviewpost1"
)

// reviewAnnounce is a Group Announce of reviewSubjectURI wrapping innerKind
// by innerAuthor.
func reviewAnnounce(id, innerAuthor, innerKind string) OutboundActivity {
	return OutboundActivity{
		ActivityID:     "https://coves.social/ap/activity/" + id,
		ActorDID:       reviewGroupDID,
		Kind:           "Announce",
		Payload:        []byte(`{"type":"Announce"}`),
		ObjectATURI:    reviewSubjectURI,
		InnerAuthorDID: sql.NullString{String: innerAuthor, Valid: innerAuthor != ""},
		InnerKind:      sql.NullString{String: innerKind, Valid: innerKind != ""},
	}
}

// Activities one transaction inserts keep their insert order under ORDER BY
// created_at, activity_id: a restore's Undo{Delete} and then its Update. The
// Update's id sorts first here, so only the insert clock orders them.
func TestOutboundActivities_OneTransactionsInsertsKeepTheirOrder(t *testing.T) {
	database := deliveryTestDB(t)
	activities := NewOutboundActivities(database)
	deliveries := NewOutboundDeliveries(database)
	ctx := context.Background()

	undo := reviewAnnounce("zz-undo", "", InnerKindModerationUndoDelete)
	update := reviewAnnounce("aa-update", "did:plc:reviewauthor00000000001", "Update")
	tx, err := database.BeginTx(ctx, nil)
	require.NoError(t, err)
	for _, activity := range []OutboundActivity{undo, update} {
		inserted, err := activities.InsertTx(ctx, tx, activity)
		require.NoError(t, err)
		require.True(t, inserted)
		_, err = deliveries.EnqueueTx(ctx, tx, OutboundDelivery{
			ActivityID: activity.ActivityID, TargetInbox: delTargetInbox, OrderingKey: reviewGroupDID,
		})
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit())
	_, err = database.ExecContext(ctx, `
		UPDATE outbound_deliveries SET state = 'cancelled', last_error_class = $2 WHERE activity_id = $1`,
		update.ActivityID, CancelClassGroupNotFederating)
	require.NoError(t, err)

	tx, err = database.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	cancelled, err := LatestAnnounceCancelledTx(ctx, tx, reviewGroupDID, reviewSubjectURI)
	require.NoError(t, err)
	assert.True(t, cancelled, "the latest Announce is the Update inserted last, whatever its id")
}

// The actor cancel leaves the actor's moderation Announces pending (they go
// out as the service Person) and cancels the actor's own work. The
// exclusion covers only what the actor acts as a moderator: a Group's own
// moderation Announces are cancelled by a cancel of the Group.
func TestOutboundDeliveries_CancelForActorKeepsTheActorsModerationPending(t *testing.T) {
	database := deliveryTestDB(t)
	activities := NewOutboundActivities(database)
	deliveries := NewOutboundDeliveries(database)
	ctx := context.Background()

	removalDelete := reviewAnnounce("moderation-delete", reviewModeratorDID, InnerKindModerationDelete)
	ban := reviewAnnounce("moderation-block", reviewModeratorDID, InnerKindModerationBlock)
	own := reviewAnnounce("own-create", reviewModeratorDID, "Create")
	serviceRestore := reviewAnnounce("service-undo", "", InnerKindModerationUndoDelete)
	for i, activity := range []OutboundActivity{removalDelete, ban, own, serviceRestore} {
		seedActivity(t, activities, activity)
		_, err := deliveries.Enqueue(ctx, OutboundDelivery{
			ActivityID: activity.ActivityID, TargetInbox: delTargetInbox,
			OrderingKey: delOrderingKey + "/" + string(rune('a'+i)),
		})
		require.NoError(t, err)
	}
	stateOf := func(activity OutboundActivity) DeliveryState {
		got, err := deliveries.Get(ctx, activity.ActivityID, delTargetInbox)
		require.NoError(t, err)
		return got.State
	}

	cancelled, err := deliveries.CancelForActor(ctx, reviewModeratorDID)
	require.NoError(t, err)
	assert.EqualValues(t, 1, cancelled, "only the moderator's own Create")
	assert.Equal(t, DeliveryStatePending, stateOf(removalDelete), "the removal Delete stays pending")
	assert.Equal(t, DeliveryStatePending, stateOf(ban), "the ban Block stays pending")
	assert.Equal(t, DeliveryStateCancelled, stateOf(own), "the moderator's own Announce is cancelled")
	assert.Equal(t, DeliveryStatePending, stateOf(serviceRestore))

	cancelled, err = deliveries.CancelForActor(ctx, reviewGroupDID)
	require.NoError(t, err)
	assert.EqualValues(t, 3, cancelled, "a Group cancel stops every Announce the Group signs")
	for _, activity := range []OutboundActivity{removalDelete, ban, serviceRestore} {
		assert.Equal(t, DeliveryStateCancelled, stateOf(activity), activity.ActivityID)
	}
}
