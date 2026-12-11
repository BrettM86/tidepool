package consume

import (
	"context"
	"database/sql"
	stderrors "errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// communityRecordCall is one record the dispatcher handed to the community
// record handler.
type communityRecordCall struct {
	RepoDID    string
	Collection string
	RKey       string
	Operation  string
	Record     map[string]any
}

type recordingCommunityRecords struct {
	mu    sync.Mutex
	calls []communityRecordCall
	// fail, when set, is what every call returns.
	fail error
}

func (r *recordingCommunityRecords) HandleCommunityRecord(_ context.Context, repoDID, collection, rkey, operation string, record map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, communityRecordCall{
		RepoDID: repoDID, Collection: collection, RKey: rkey, Operation: operation, Record: record,
	})
	return r.fail
}

func (r *recordingCommunityRecords) Calls() []communityRecordCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]communityRecordCall(nil), r.calls...)
}

// TestDispatch_CommunityRecordsReachHandler (W1): the consumer subscribes to
// community.profile and community.moderator, and forwards each commit in a
// community repo to the configured handler; with none configured it skips
// them.
func TestDispatch_CommunityRecordsReachHandler(t *testing.T) {
	const (
		communityDID = "did:plc:w1communitytech"
		moderatorRK  = "3lzmod0000001"
	)
	profileFrame := communityRecordFrame(communityDID, "3lzw1rev00001", "social.coves.community.profile", "self", "create",
		`{"$type":"social.coves.community.profile","name":"w1tech","hostedBy":"did:web:coves.social",`+
			`"visibility":"public","createdAt":"2026-11-01T00:00:00Z"}`)
	moderatorDeleteFrame := communityRecordFrame(communityDID, "3lzw1rev00002", "social.coves.community.moderator", moderatorRK, "delete", "")

	assert.Contains(t, WantedCollections(), "social.coves.community.profile")
	assert.Contains(t, WantedCollections(), "social.coves.community.moderator")

	t.Run("forwarded to the configured handler", func(t *testing.T) {
		database := dispatchTestDB(t)
		handler := &recordingCommunityRecords{}
		fixture := newDispatchFixture(t, database, func(o *Options) { o.CommunityRecords = handler })

		require.NoError(t, fixture.handle(t, profileFrame))
		require.NoError(t, fixture.handle(t, moderatorDeleteFrame))

		calls := handler.Calls()
		require.Len(t, calls, 2, "each community record reaches the handler once")
		assert.Equal(t, communityRecordCall{
			RepoDID:    "did:plc:w1communitytech",
			Collection: "social.coves.community.profile",
			RKey:       "self",
			Operation:  "create",
			Record: map[string]any{
				"$type":      "social.coves.community.profile",
				"name":       "w1tech",
				"hostedBy":   "did:web:coves.social",
				"visibility": "public",
				"createdAt":  "2026-11-01T00:00:00Z",
			},
		}, calls[0])
		assert.Equal(t, "did:plc:w1communitytech", calls[1].RepoDID)
		assert.Equal(t, "social.coves.community.moderator", calls[1].Collection)
		assert.Equal(t, "3lzmod0000001", calls[1].RKey)
		assert.Equal(t, "delete", calls[1].Operation)
		assert.Empty(t, calls[1].Record, "a delete carries no record")
	})

	t.Run("skipped with no handler", func(t *testing.T) {
		database := dispatchTestDB(t)
		fixture := newDispatchFixture(t, database)

		assert.NoError(t, fixture.handle(t, profileFrame))
		assert.NoError(t, fixture.handle(t, moderatorDeleteFrame))
		assert.Zero(t, gateRowsFor(t, database, communityDID),
			"with no handler the records claim no gate row, so a later start with one replays them")
	})

	t.Run("a profile delete reaches the handler", func(t *testing.T) {
		database := dispatchTestDB(t)
		handler := &recordingCommunityRecords{}
		fixture := newDispatchFixture(t, database, func(o *Options) { o.CommunityRecords = handler })

		profileDeleteFrame := communityRecordFrame(communityDID, "3lzw1rev00003", "social.coves.community.profile", "self", "delete", "")
		require.NoError(t, fixture.handle(t, profileDeleteFrame))
		calls := handler.Calls()
		require.Len(t, calls, 1, "a profile delete is handed to the handler")
		assert.Equal(t, "did:plc:w1communitytech", calls[0].RepoDID)
		assert.Equal(t, "social.coves.community.profile", calls[0].Collection)
		assert.Equal(t, "self", calls[0].RKey)
		assert.Equal(t, "delete", calls[0].Operation)
	})

	t.Run("a handler skip claims no gate row", func(t *testing.T) {
		database := dispatchTestDB(t)
		handler := &recordingCommunityRecords{fail: ErrSkipUnclaimed}
		fixture := newDispatchFixture(t, database, func(o *Options) { o.CommunityRecords = handler })

		require.NoError(t, fixture.handle(t, profileFrame), "an unclaimed skip is handled")
		assert.Len(t, handler.Calls(), 1)
		assert.Zero(t, gateRowsFor(t, database, communityDID), "the skip leaves the gate unclaimed")
	})

	t.Run("a handler error propagates", func(t *testing.T) {
		database := dispatchTestDB(t)
		failure := stderrors.New("appview unreachable")
		handler := &recordingCommunityRecords{fail: failure}
		fixture := newDispatchFixture(t, database, func(o *Options) { o.CommunityRecords = handler })

		err := fixture.handle(t, profileFrame)
		require.Error(t, err, "a handler failure is the event's failure, so it is retried")
		assert.ErrorIs(t, err, failure)
		assert.Zero(t, gateRowsFor(t, database, communityDID), "a failed event claims no gate row")
	})
}

// gateRowsFor counts the rev gate rows held for records in repoDID.
func gateRowsFor(t *testing.T, database *sql.DB, repoDID string) int {
	t.Helper()
	var n int
	require.NoError(t, database.QueryRowContext(t.Context(),
		`SELECT count(*) FROM jetstream_record_revs WHERE record_uri LIKE $1`, "at://"+repoDID+"/%").Scan(&n))
	return n
}
