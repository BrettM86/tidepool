package store

import (
	stderrors "errors"
	"testing"

	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// Chunk 20 B5: a reply made under a removed post is held until the post's
// restore, marked by group_announce_states.unsent_transition 'reply_held'.
// The column's CHECK accepts that value and still rejects a value it does
// not know.
func TestAnnounceStates_UnsentTransitionAcceptsReplyHeld(t *testing.T) {
	db := testDB(t)
	testutil.Truncate(t, db, "group_announce_states")
	ctx := t.Context()
	const insert = `
		INSERT INTO group_announce_states (group_did, subject_uri, subject_kind, author_did, unsent_transition)
		VALUES ('did:plc:replyheldgroup000000001', $1, 'comment', 'did:plc:replyheldauthor00000001', $2)`

	_, err := db.ExecContext(ctx, insert,
		"at://did:plc:replyheldauthor00000001/social.coves.community.comment/3mreplyheld01", "reply_held")
	require.NoError(t, err, "unsent_transition accepts reply_held")

	_, err = db.ExecContext(ctx, insert,
		"at://did:plc:replyheldauthor00000001/social.coves.community.comment/3mreplyheld02", "reply_parked")
	require.Error(t, err, "unsent_transition rejects a value it does not know")
	var pqErr *pq.Error
	require.True(t, stderrors.As(err, &pqErr), "expected a postgres error, got %v", err)
	assert.EqualValues(t, "23514", pqErr.Code,
		"an unknown unsent_transition is rejected by a CHECK constraint (23514), got %s: %v", pqErr.Code, err)
}
