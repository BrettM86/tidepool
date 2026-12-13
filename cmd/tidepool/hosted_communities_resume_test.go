package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// TestStartHostedCommunities_ResumeReplaysOwedTransitions (chunk 14a I5):
// the started reconciler's store runs the fan-out's resume replay, so a
// profile record making a frozen Group public again re-announces the owed
// Delete of a remote author's comment to the Group's follower.
func TestStartHostedCommunities_ResumeReplaysOwedTransitions(t *testing.T) {
	const (
		subjectURI = "at://did:plc:resumebob/social.coves.community.comment/3mresumecmnt1"
		deleteID   = "https://lemmy.test/activities/delete/resume-0001"
	)
	database, opts := startPersonasFixture(t)
	tables := []string{"hosted_communities", "hosted_community_roles", "group_followers", "group_announce_states",
		"stored_inbound_activities", "outbound_deliveries", "outbound_activities"}
	testutil.TruncateIfExists(t, database, tables...)
	t.Cleanup(func() {
		for _, table := range tables {
			_, _ = database.ExecContext(context.Background(), `DELETE FROM `+table)
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := hostedConfig(newStartAppView(t), true)
	svc, err := startPersonas(ctx, cfg, opts, testLogger())
	require.NoError(t, err)
	reconciler, err := startHostedCommunities(ctx, cfg, svc, database,
		publicProfilePDSResolver{startResolver: startResolver{hostedOwnerDID: "alice.coves.social",
			hostedCommunityDID: "c-tech.coves.social"}, endpoint: newPublicProfilePDS(t)}, testLogger())
	require.NoError(t, err)
	awaitGroupMinted(t, database)

	_, err = database.ExecContext(ctx, `
		INSERT INTO group_followers (group_did, follower_actor_id, follower_inbox, state)
		VALUES ($1, 'https://lemmy2.test/u/frank', 'https://lemmy2.test/inbox', 'accepted')`, hostedCommunityDID)
	require.NoError(t, err)
	_, err = database.ExecContext(ctx, `
		INSERT INTO stored_inbound_activities (activity_id, group_did, actor_id, activity_type, body, subject_uri, received_at)
		VALUES ($1, $2, 'https://lemmy.test/u/bob', 'Delete', $3, $4, now())`,
		deleteID, hostedCommunityDID,
		[]byte(`{"id":"`+deleteID+`","type":"Delete","actor":"https://lemmy.test/u/bob","object":"https://lemmy.test/comment/1"}`),
		subjectURI)
	require.NoError(t, err)
	tx, err := database.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, store.NewAnnounceStates(database).UpsertTx(ctx, tx, store.AnnounceState{
		GroupDID:         hostedCommunityDID,
		SubjectURI:       subjectURI,
		SubjectKind:      store.AnnounceSubjectComment,
		AuthorDID:        "did:plc:resumebob",
		State:            "deleted",
		AnnounceSeq:      1,
		UnsentTransition: store.UnsentDeleteOwed,
	}))
	require.NoError(t, tx.Commit())
	frozenAt := time.Now()
	require.NoError(t, store.NewHostedCommunities(database).SetFrozen(ctx, hostedCommunityDID, &frozenAt))

	require.NoError(t, reconciler.HandleCommunityRecord(ctx, hostedCommunityDID, "social.coves.community.profile", "self", "update",
		map[string]any{
			"$type": "social.coves.community.profile", "name": "tech", "hostedBy": hostedInstanceDID,
			"visibility": "public", "createdAt": "2026-11-01T00:00:00Z",
		}))

	var replayed int
	require.NoError(t, database.QueryRowContext(ctx, `
		SELECT count(*) FROM outbound_activities
		WHERE actor_did = $1 AND kind = 'Announce' AND inner_kind = 'Delete'
		  AND payload -> 'object' ->> 'id' = $2`, hostedCommunityDID, deleteID).Scan(&replayed))
	require.Equal(t, 1, replayed, "the owed Delete is re-announced once")
	var unsent *string
	require.NoError(t, database.QueryRowContext(ctx,
		`SELECT unsent_transition FROM group_announce_states WHERE subject_uri = $1`, subjectURI).Scan(&unsent))
	require.Nil(t, unsent, "the marker is cleared")
}

// TestStartHostedCommunities_RunRetriesOwedTransitions (chunk 14a fix round
// 2): a Group that keeps federating while it holds an owed transition (its
// replay at the unfreeze could not send it) gets it on a later reconciler
// tick, through the production wiring.
func TestStartHostedCommunities_RunRetriesOwedTransitions(t *testing.T) {
	const (
		subjectURI = "at://did:plc:retrybob/social.coves.community.comment/3mretrycmnt01"
		deleteID   = "https://lemmy.test/activities/delete/retry-0001"
	)
	database, opts := startPersonasFixture(t)
	tables := []string{"hosted_communities", "hosted_community_roles", "group_followers", "group_announce_states",
		"stored_inbound_activities", "outbound_deliveries", "outbound_activities"}
	testutil.TruncateIfExists(t, database, tables...)
	t.Cleanup(func() {
		for _, table := range tables {
			_, _ = database.ExecContext(context.Background(), `DELETE FROM `+table)
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := hostedConfig(newStartAppView(t), true)
	svc, err := startPersonas(ctx, cfg, opts, testLogger())
	require.NoError(t, err)
	_, err = startHostedCommunities(ctx, cfg, svc, database,
		startResolver{hostedOwnerDID: "alice.coves.social"}, testLogger())
	require.NoError(t, err)
	awaitGroupMinted(t, database)

	_, err = database.ExecContext(ctx, `
		INSERT INTO group_followers (group_did, follower_actor_id, follower_inbox, state)
		VALUES ($1, 'https://lemmy2.test/u/frank', 'https://lemmy2.test/inbox', 'accepted')`, hostedCommunityDID)
	require.NoError(t, err)
	_, err = database.ExecContext(ctx, `
		INSERT INTO stored_inbound_activities (activity_id, group_did, actor_id, activity_type, body, subject_uri, received_at)
		VALUES ($1, $2, 'https://lemmy.test/u/bob', 'Delete', $3, $4, now())`,
		deleteID, hostedCommunityDID,
		[]byte(`{"id":"`+deleteID+`","type":"Delete","actor":"https://lemmy.test/u/bob","object":"https://lemmy.test/comment/1"}`),
		subjectURI)
	require.NoError(t, err)
	// The Group federates throughout: no state change will run the replay.
	tx, err := database.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, store.NewAnnounceStates(database).UpsertTx(ctx, tx, store.AnnounceState{
		GroupDID:         hostedCommunityDID,
		SubjectURI:       subjectURI,
		SubjectKind:      store.AnnounceSubjectComment,
		AuthorDID:        "did:plc:retrybob",
		State:            "deleted",
		AnnounceSeq:      1,
		UnsentTransition: store.UnsentDeleteOwed,
	}))
	require.NoError(t, tx.Commit())

	require.Eventually(t, func() bool {
		var unsent *string
		if err := database.QueryRowContext(ctx,
			`SELECT unsent_transition FROM group_announce_states WHERE subject_uri = $1`, subjectURI).Scan(&unsent); err != nil {
			return false
		}
		return unsent == nil
	}, 10*time.Second, 50*time.Millisecond, "a reconciler tick replays the owed Delete")
	var replayed int
	require.NoError(t, database.QueryRowContext(ctx, `
		SELECT count(*) FROM outbound_activities
		WHERE actor_did = $1 AND kind = 'Announce' AND inner_kind = 'Delete'
		  AND payload -> 'object' ->> 'id' = $2`, hostedCommunityDID, deleteID).Scan(&replayed))
	require.Equal(t, 1, replayed, "the owed Delete is re-announced once")
}

// publicProfilePDSResolver is startResolver with every repo on one loopback
// PDS (newPublicProfilePDS): a public profile commit that lifts a freeze is
// checked against the repo's current profile record before it resumes the
// Group.
type publicProfilePDSResolver struct {
	startResolver
	endpoint string
}

func (r publicProfilePDSResolver) PDSEndpoint(context.Context, string) (string, error) {
	return r.endpoint, nil
}

// newPublicProfilePDS answers getRecord of community.profile self with a
// public profile, and every listRecords with no records.
func newPublicProfilePDS(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/xrpc/com.atproto.repo.getRecord":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"uri": "at://" + req.URL.Query().Get("repo") + "/social.coves.community.profile/self",
				"value": map[string]any{
					"$type": "social.coves.community.profile", "name": "tech", "hostedBy": hostedInstanceDID,
					"visibility": "public", "createdAt": "2026-11-01T00:00:00Z",
				},
			})
		case "/xrpc/com.atproto.repo.listRecords":
			_ = json.NewEncoder(w).Encode(map[string]any{"records": []any{}})
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(server.Close)
	return server.URL
}
