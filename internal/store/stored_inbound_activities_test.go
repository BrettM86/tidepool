package store_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// storeInbound stores activity in its own transaction.
func storeInbound(t *testing.T, db *sql.DB, activity store.StoredInboundActivity) {
	t.Helper()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	stored, err := store.InsertStoredInboundActivityTx(ctx, tx, activity)
	require.NoError(t, err)
	require.True(t, stored)
	require.NoError(t, tx.Commit())
}

// inTx runs read in a read-only transaction.
func inTx[T any](t *testing.T, db *sql.DB, read func(tx *sql.Tx) (T, error)) T {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	value, err := read(tx)
	require.NoError(t, err)
	return value
}

// H1: a stored activity with no record CID (a remote vote on a native post)
// does not make its subject a remote author's post, while one that produced
// a record version does.
func TestHasStoredInboundForSubjectNeedsARecordCID(t *testing.T) {
	db := testutil.DB(t)
	testutil.Truncate(t, db, "stored_inbound_activities")
	ctx := context.Background()
	const (
		group  = "did:plc:storedinboundgroup00000001"
		native = "at://did:plc:nativeauthor000000000001/social.coves.community.postv2/3mnative"
		remote = "at://did:plc:remoteauthor000000000001/social.coves.community.postv2/3mremote"
	)
	received := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	storeInbound(t, db, store.StoredInboundActivity{ActivityID: "https://lemmy.test/activities/like/1", GroupDID: group,
		ActorID: "https://lemmy.test/u/bob", ActivityType: "Like", Body: []byte(`{}`), SubjectURI: native, ReceivedAt: received})
	storeInbound(t, db, store.StoredInboundActivity{ActivityID: "https://lemmy.test/activities/create/1", GroupDID: group,
		ActorID: "https://lemmy.test/u/bob", ActivityType: "Create", Body: []byte(`{}`), SubjectURI: remote,
		RecordCID: "bafyreia", ReceivedAt: received})

	has := func(subject string) bool {
		return inTx(t, db, func(tx *sql.Tx) (bool, error) {
			return store.HasStoredInboundForSubjectTx(ctx, tx, group, subject)
		})
	}
	assert.False(t, has(native), "a vote's stored row does not make the native post remote")
	assert.True(t, has(remote), "a Create that produced a record version does")
}

// I1: the stored activity for an accepted record version is the latest of
// the activity type asked for that produced it.
func TestStoredInboundForRecordIsTheLatestOfItsType(t *testing.T) {
	db := testutil.DB(t)
	testutil.Truncate(t, db, "stored_inbound_activities")
	ctx := context.Background()
	const (
		group   = "did:plc:storedinboundgroup00000002"
		subject = "at://did:plc:remoteauthor000000000002/social.coves.community.postv2/3mremote"
	)
	base := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	for i, row := range []struct{ id, kind, cid string }{
		{"https://lemmy.test/activities/create/a", "Create", "bafyreiA"},
		{"https://lemmy.test/activities/update/b", "Update", "bafyreiB"},
		{"https://lemmy.test/activities/update/a2", "Update", "bafyreiA"},
	} {
		storeInbound(t, db, store.StoredInboundActivity{ActivityID: row.id, GroupDID: group, ActorID: "https://lemmy.test/u/bob",
			ActivityType: row.kind, Body: []byte(`{}`), SubjectURI: subject, RecordCID: row.cid,
			ReceivedAt: base.Add(time.Duration(i) * time.Minute)})
	}
	idOf := func(kind, cid string) string {
		return inTx(t, db, func(tx *sql.Tx) (string, error) {
			activity, err := store.StoredInboundForRecordTx(ctx, tx, group, subject, kind, cid)
			if activity == nil {
				return "", err
			}
			return activity.ActivityID, err
		})
	}
	assert.Equal(t, "https://lemmy.test/activities/update/a2", idOf("Update", "bafyreiA"), "the revert, not the Create")
	assert.Equal(t, "https://lemmy.test/activities/create/a", idOf("Create", "bafyreiA"))
	assert.Equal(t, "", idOf("Create", "bafyreiB"), "no Create produced B")
}
