package accept

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/fanout"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Chunk 06 guard (B4b): with the hosted-community fan-out wired into the
// dispatcher, a native post in a BRIDGED Lemmy community still federates as
// today's direct Create{Page} from the author to that community's inbox.
//
// It lives here rather than in internal/consume because it drives the real
// acceptance engine and outbound enqueuer, both of which import consume.

// recordingHostedPosts records what reaches the fan-out seam. Like the real
// fan-out, it skips unclaimed a post whose community is not a hosted Group:
// the dispatcher hands every post to the fan-out first.
type recordingHostedPosts struct {
	mu    sync.Mutex
	calls int
}

func (r *recordingHostedPosts) HandleAcceptance(context.Context, string, string, string, map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return nil
}

func (r *recordingHostedPosts) HandleAuthorPost(context.Context, string, string, string, string, map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return consume.ErrSkipUnclaimed
}

func (r *recordingHostedPosts) HandleComment(context.Context, string, string, string, string, map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return consume.ErrSkipUnclaimed
}

func (r *recordingHostedPosts) HandleVote(context.Context, string, string, string, string, map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return consume.ErrSkipUnclaimed
}

func (r *recordingHostedPosts) Calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func TestBridgedCommunityPostIsDeliveredDirectlyWithHostedPostsWired(t *testing.T) {
	conn := acceptanceDB(t)
	ctx := context.Background()
	seedBridgedCommunity(t, conn)

	hosted := &recordingHostedPosts{}
	repos := newRepos(t, conn)
	engine := wireEngine(t, conn, repos, realEnqueuer(t, conn))
	dispatcher := wireDispatcher(t, conn, engine, realEnqueuer(t, conn),
		func(o *consume.Options) { o.HostedPosts = hosted })

	require.NoError(t, dispatcher.HandleEvent(ctx, postV2CreateEvent(t)))

	assert.Equal(t, 1, hosted.Calls(), "the fan-out sees the post first (it refuses a community move) and skips it")
	require.Equal(t, 1, countRows(t, conn, "outbound_activities"))
	require.Equal(t, 1, countRows(t, conn, "outbound_deliveries"))

	activityID := consume.ActivityID("https://coves.social",
		"at://did:plc:7iza6de2dwap2sbkpav7c6c6/social.coves.community.postv2/3lzpostaaaa11", "create", 0)
	activity, err := store.NewOutboundActivities(conn).Get(ctx, activityID)
	require.NoError(t, err)
	require.NotNil(t, activity)
	assert.Equal(t, "did:plc:7iza6de2dwap2sbkpav7c6c6", activity.ActorDID, "the author signs a bridged post")
	assert.Equal(t, "Create", activity.Kind)
	assert.False(t, activity.InnerAuthorDID.Valid, "a direct Create has no inner author")
	assert.False(t, activity.InnerKind.Valid, "a direct Create has no inner kind")

	delivery, err := store.NewOutboundDeliveries(conn).Get(ctx, activityID, "https://lemmy.world/c/technology/inbox")
	require.NoError(t, err, "the delivery goes to the bridged community's inbox")
	require.NotNil(t, delivery)
	assert.Equal(t, store.DeliveryStatePending, delivery.State)
}

// refusingFetcher fails every fetch: a bridged community's comment never
// reaches the fan-out's record fetch.
type refusingFetcher struct{}

func (refusingFetcher) FetchRecord(_ context.Context, uri, cid string) (map[string]any, error) {
	return nil, fmt.Errorf("no fetch expected for %s@%s", uri, cid)
}

// Chunk 07 guard (B11, DoD8): with the real hosted-community fan-out wired
// into the dispatcher, a native comment on an accepted post in a BRIDGED
// Lemmy community still federates as today's direct Create{Note} from the
// commenter to that community's inbox.
func TestBridgedCommunityCommentIsDeliveredDirectlyWithHostedPostsWired(t *testing.T) {
	conn := acceptanceDB(t)
	testutil.TruncateIfExists(t, conn, "hosted_communities", "hosted_community_roles", "group_followers",
		"group_announce_states", "hosted_community_bans")
	ctx := context.Background()
	seedBridgedCommunity(t, conn)

	enqueuer := realEnqueuer(t, conn)
	hosted, err := fanout.New(fanout.Options{
		DB:                        conn,
		UserOrigin:                acUserOrigin,
		Enqueuer:                  enqueuer,
		Fetcher:                   refusingFetcher{},
		Actors:                    newMinter(t, conn),
		Resolver:                  stubResolver{},
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)
	repos := newRepos(t, conn)
	engine := wireEngine(t, conn, repos, enqueuer)
	dispatcher := wireDispatcher(t, conn, engine, enqueuer,
		func(o *consume.Options) { o.HostedPosts = hosted })

	require.NoError(t, dispatcher.HandleEvent(ctx, postV2CreateEvent(t)), "the post is accepted into the bridged community")
	require.NoError(t, dispatcher.HandleEvent(ctx, commentEvent()))

	require.Equal(t, 2, countRows(t, conn, "outbound_activities"), "the post's Create and the comment's Create")
	require.Equal(t, 2, countRows(t, conn, "outbound_deliveries"))
	activityID := consume.ActivityID("https://coves.social",
		"at://did:plc:7iza6de2dwap2sbkpav7c6c6/social.coves.community.comment/3lzcmntaaaa11", "create", 0)
	activity, err := store.NewOutboundActivities(conn).Get(ctx, activityID)
	require.NoError(t, err)
	require.NotNil(t, activity)
	assert.Equal(t, "did:plc:7iza6de2dwap2sbkpav7c6c6", activity.ActorDID, "the commenter signs a bridged comment")
	assert.Equal(t, "Create", activity.Kind)
	assert.False(t, activity.InnerAuthorDID.Valid, "a direct Create has no inner author")
	assert.False(t, activity.InnerKind.Valid, "a direct Create has no inner kind")

	delivery, err := store.NewOutboundDeliveries(conn).Get(ctx, activityID, "https://lemmy.world/c/technology/inbox")
	require.NoError(t, err, "the delivery goes to the bridged community's inbox")
	require.NotNil(t, delivery)
	assert.Equal(t, store.DeliveryStatePending, delivery.State)
}

// commitEvent is one commit by the post's author in collection.
func commitEvent(collection, operation, rkey, rev, cid string, timeUS int64, record map[string]any) *consume.JetstreamEvent {
	return &consume.JetstreamEvent{
		DID:    acAuthorDID,
		TimeUS: timeUS,
		Kind:   "commit",
		Commit: &consume.CommitEvent{
			Rev:        rev,
			Operation:  operation,
			Collection: collection,
			RKey:       rkey,
			CID:        cid,
			Record:     record,
		},
	}
}

// Chunk 07 fix round 1 (I9): with the real hosted-community fan-out wired
// into the dispatcher, a native comment's delete and a native vote and its
// delete in a BRIDGED Lemmy community still federate directly from the
// author to that community's inbox.
func TestBridgedCommunityCommentDeleteAndVoteAreDeliveredDirectlyWithHostedPostsWired(t *testing.T) {
	conn := acceptanceDB(t)
	testutil.TruncateIfExists(t, conn, "hosted_communities", "hosted_community_roles", "group_followers",
		"group_announce_states", "hosted_community_bans", "outbound_votes")
	ctx := context.Background()
	seedBridgedCommunity(t, conn)

	enqueuer := realEnqueuer(t, conn)
	hosted, err := fanout.New(fanout.Options{
		DB:                        conn,
		UserOrigin:                acUserOrigin,
		Enqueuer:                  enqueuer,
		Fetcher:                   refusingFetcher{},
		Actors:                    newMinter(t, conn),
		Resolver:                  stubResolver{},
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)
	repos := newRepos(t, conn)
	engine := wireEngine(t, conn, repos, enqueuer)
	dispatcher := wireDispatcher(t, conn, engine, enqueuer,
		func(o *consume.Options) { o.HostedPosts = hosted })

	require.NoError(t, dispatcher.HandleEvent(ctx, postV2CreateEvent(t)), "the post is accepted into the bridged community")
	require.NoError(t, dispatcher.HandleEvent(ctx, commentEvent()))
	require.NoError(t, dispatcher.HandleEvent(ctx, commitEvent("social.coves.community.comment", "delete",
		atCommentRKey, "3lzcmntrev002", "", acPostTimeUS+11, nil)))
	vote := map[string]any{
		"$type":     "social.coves.feed.vote",
		"subject":   map[string]any{"uri": acPostURI, "cid": acPostCID},
		"direction": "up",
		"createdAt": "2026-08-12T10:06:00.000Z",
	}
	require.NoError(t, dispatcher.HandleEvent(ctx, commitEvent("social.coves.feed.vote", "create",
		"3lzvoteaaaa11", "3lzvoterev001", acPostCID, acPostTimeUS+12, vote)))
	require.NoError(t, dispatcher.HandleEvent(ctx, commitEvent("social.coves.feed.vote", "delete",
		"3lzvoteaaaa11", "3lzvoterev002", "", acPostTimeUS+13, nil)))

	rows, err := conn.QueryContext(ctx, `
		SELECT a.kind, a.actor_did, d.target_inbox
		  FROM outbound_activities a JOIN outbound_deliveries d ON d.activity_id = a.activity_id
		 ORDER BY d.seq`)
	require.NoError(t, err)
	defer rows.Close()
	var got []string
	for rows.Next() {
		var kind, actor, inbox string
		require.NoError(t, rows.Scan(&kind, &actor, &inbox))
		got = append(got, kind+" "+actor+" "+inbox)
	}
	require.NoError(t, rows.Err())
	const direct = " did:plc:7iza6de2dwap2sbkpav7c6c6 https://lemmy.world/c/technology/inbox"
	assert.Equal(t, []string{
		"Create" + direct, "Create" + direct, "Delete" + direct, "Like" + direct, "Undo" + direct,
	}, got, "the comment's delete and the vote and its Undo go directly to the bridged community")
}
