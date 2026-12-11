package store

import (
	"context"
	"database/sql"
	"regexp"
	"sync"
	"testing"

	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/db"
	"tidepool/internal/testutil"
)

// migration072Fixture clears the outbound tables 072 reads and writes, and
// restores the latest schema afterwards, whatever the test did to it.
func migration072Fixture(t *testing.T) *sql.DB {
	t.Helper()
	database := testDB(t)
	testutil.Truncate(t, database, "outbound_deliveries", "outbound_activities", "outbound_objects")
	t.Cleanup(func() {
		ctx := context.Background()
		_, err := database.ExecContext(ctx,
			`TRUNCATE outbound_deliveries, outbound_activities, outbound_objects CASCADE`)
		assert.NoError(t, err)
		assert.NoError(t, db.MigrateUp(ctx, database))
	})
	return database
}

const (
	m072PostATURI     = "at://" + testDID + "/social.coves.community.postv2/3lzm072posta"
	m072PostAPID      = "https://coves.social/ap/object/" + testDID + "/social.coves.community.postv2/3lzm072posta"
	m072CommentATURI  = "at://" + testDID + "/social.coves.community.comment/3lzm072cmntb"
	m072CommentAPID   = "https://coves.social/ap/object/" + testDID + "/social.coves.community.comment/3lzm072cmntb"
	m072ParentATURI   = "at://" + testCommunityDID + "/social.coves.community.postv2/3lzm072parnt"
	m072OrphanAPID    = "https://coves.social/ap/object/" + testDID + "/social.coves.community.postv2/3lzm072orphn"
	m072CreateID      = "https://coves.social/ap/activity/m072-create"
	m072UpdateID      = "https://coves.social/ap/activity/m072-update"
	m072OrphanID      = "https://coves.social/ap/activity/m072-orphan"
	m072DeleteID      = "https://coves.social/ap/activity/m072-delete"
	m072LikeID        = "https://coves.social/ap/activity/m072-like"
	m072CommunityAPID = "https://lemmy.world/c/technology"
)

// migration072Object inserts one outbound_objects row by raw SQL.
func migration072Object(t *testing.T, database *sql.DB, atURI, apObjectID string) {
	t.Helper()
	_, err := database.ExecContext(context.Background(), `
		INSERT INTO outbound_objects (at_uri, ap_object_id, community_did, community_ap_id, translated_snapshot)
		VALUES ($1, $2, $3, $4, '{"record":{}}'::jsonb)`,
		atURI, apObjectID, testCommunityDID, m072CommunityAPID)
	require.NoError(t, err)
}

// migration072Activity inserts one outbound_activities row by raw SQL, with a
// causal parent and a settled media gate, so a backfill that touched either
// would show in the column snapshot.
func migration072Activity(t *testing.T, database *sql.DB, activityID, kind, payload string) {
	t.Helper()
	_, err := database.ExecContext(context.Background(), `
		INSERT INTO outbound_activities (activity_id, actor_did, kind, payload, parent_at_uri, created_at, media_ready_at)
		VALUES ($1, $2, $3, $4::jsonb, $5, '2026-11-01T10:00:00Z', '2026-11-01T10:05:00Z')`,
		activityID, testDID, kind, payload, m072ParentATURI)
	require.NoError(t, err)
}

// column 072 adds and the columns 089 adds (null on every replayed row),
// keyed by its primary key.
func migration072Snapshot(t *testing.T, database *sql.DB, table, key string) map[string]string {
	t.Helper()
	rows, err := database.QueryContext(context.Background(),
		`SELECT `+key+`, (to_jsonb(t) - 'object_at_uri' - 'inner_author_did' - 'inner_kind')::text FROM `+table+` t`)
	require.NoError(t, err)
	defer rows.Close()
	snapshot := map[string]string{}
	for rows.Next() {
		var id, row string
		require.NoError(t, rows.Scan(&id, &row))
		snapshot[id] = row
	}
	require.NoError(t, rows.Err())
	return snapshot
}

// noticeDB opens a test-local connection pool to the package database that
// records every notice-channel message the server sends, as "SEVERITY: message".
// Production registers no notice handler, so 072 must raise at WARNING, the
// lowest level Postgres writes to its server log by default.
func noticeDB(t *testing.T) (*sql.DB, func() []string) {
	t.Helper()
	connector, err := pq.NewConnector(testutil.DatabaseURL(t))
	require.NoError(t, err)
	var mu sync.Mutex
	var notices []string
	conn := sql.OpenDB(pq.ConnectorWithNoticeHandler(connector, func(notice *pq.Error) {
		mu.Lock()
		defer mu.Unlock()
		notices = append(notices, notice.Severity+": "+notice.Message)
	}))
	t.Cleanup(func() { _ = conn.Close() })
	return conn, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), notices...)
	}
}

// TestMigration072_BackfillsCreateAndUpdateObjectLinks: 072 links each stored
// Create/Update to its native object by an exact join on the payload's object
// id, leaves every other row unlinked, changes no other column, and reports
// the Create/Update rows it could not link.
func TestMigration072_BackfillsCreateAndUpdateObjectLinks(t *testing.T) {
	database := migration072Fixture(t)
	ctx := context.Background()

	require.NoError(t, db.MigrateDownTo(ctx, database, 71), "roll back to before 072 (this also runs the Downs of 073 and later)")

	migration072Object(t, database, m072PostATURI, m072PostAPID)
	migration072Object(t, database, m072CommentATURI, m072CommentAPID)
	migration072Activity(t, database, m072CreateID, "Create",
		`{"type":"Create","object":{"id":"`+m072PostAPID+`","type":"Page"}}`)
	migration072Activity(t, database, m072UpdateID, "Update",
		`{"type":"Update","object":{"id":"`+m072CommentAPID+`","type":"Note"}}`)
	migration072Activity(t, database, m072OrphanID, "Create",
		`{"type":"Create","object":{"id":"`+m072OrphanAPID+`","type":"Page"}}`)
	migration072Activity(t, database, m072DeleteID, "Delete",
		`{"type":"Delete","object":{"id":"`+m072PostAPID+`","type":"Tombstone"}}`)
	migration072Activity(t, database, m072LikeID, "Like",
		`{"type":"Like","object":"`+m072CommentAPID+`"}`)

	activitiesBefore := migration072Snapshot(t, database, "outbound_activities", "activity_id")
	objectsBefore := migration072Snapshot(t, database, "outbound_objects", "at_uri")

	noticeConn, notices := noticeDB(t)
	require.NoError(t, db.MigrateUp(ctx, noticeConn), "072 must apply without failing")

	links := map[string]string{}
	rows, err := database.QueryContext(ctx, `SELECT activity_id, object_at_uri FROM outbound_activities`)
	require.NoError(t, err)
	for rows.Next() {
		var id, link string
		require.NoError(t, rows.Scan(&id, &link))
		links[id] = link
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())

	assert.Equal(t, map[string]string{
		m072CreateID: "at://did:plc:ewvi7nxzyoun6zhxrhs64oiz/social.coves.community.postv2/3lzm072posta",
		m072UpdateID: "at://did:plc:ewvi7nxzyoun6zhxrhs64oiz/social.coves.community.comment/3lzm072cmntb",
		m072OrphanID: "",
		m072DeleteID: "",
		m072LikeID:   "",
	}, links, "only Create/Update rows whose object id matches an outbound object are linked")

	assert.Equal(t, activitiesBefore, migration072Snapshot(t, database, "outbound_activities", "activity_id"),
		"072 writes no other outbound_activities column")
	assert.Equal(t, objectsBefore, migration072Snapshot(t, database, "outbound_objects", "at_uri"),
		"072 writes no outbound_objects column")

	// Exactly one Create/Update (the orphan) is left unlinked. The count must
	// stand alone as a number, so a warning reporting 0, 2, 10 or 11 fails, and
	// it must be a WARNING: a NOTICE never reaches the production server log.
	unlinkedCount := regexp.MustCompile(`^WARNING: (.*[^0-9])?1([^0-9].*)?$`)
	received := notices()
	require.NotEmpty(t, received, "072's DO block must RAISE WARNING the unlinked count")
	reported := false
	for _, message := range received {
		if unlinkedCount.MatchString(message) {
			reported = true
		}
	}
	assert.True(t, reported, "a WARNING must report 1 unlinked Create/Update row; got %q", received)

	require.NoError(t, db.MigrateDownTo(ctx, database, 71), "072 Down must apply")
	require.NoError(t, db.MigrateUp(ctx, database), "072 Up must apply again after Down")
}
