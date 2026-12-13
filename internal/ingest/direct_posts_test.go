package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/acceptrec"
	"tidepool/internal/fanout"
	"tidepool/internal/repo"
)

// Remote posts in the hosted Group of newDirectPostWorld (chunk 12): a Lemmy
// user posts in the Group by delivering Create{Page} straight to the Coves
// inbox; the Group announces it only once Coves accepts it.
const (
	directPostCollection = "social.coves.community.postv2"

	directBobPageCreateID = "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000001b1"
	directBobPageID       = "https://lemmy.test/post/9101"
)

// newDirectPostWorld is newDirectCommentWorld (frank on lemmy2.test follows
// the Group) with alice on lemmy.test following it too: the Group's follower
// inboxes are https://lemmy.test/inbox and https://lemmy2.test/inbox.
func newDirectPostWorld(t *testing.T) *groupFollowWorld {
	t.Helper()
	w := newDirectCommentWorld(t)
	w.seedFollower(t, groupFollowAliceID)
	return w
}

// lemmyCreatePage is a Create{Page} as Lemmy 0.19 sends it to a community:
// actor's Page pageID titled title, with markdown as its source and
// <p>markdown</p> as its content, addressed to the public collection with
// the Group in cc and audience. The activity carries an extension property
// ("tidepoolTestExtension": "kept") Tidepool does not read.
func lemmyCreatePage(createID, actor, pageID, title, markdown string) map[string]any {
	return map[string]any{
		"id":                    createID,
		"type":                  "Create",
		"actor":                 actor,
		"to":                    []any{"https://www.w3.org/ns/activitystreams#Public"},
		"cc":                    []any{groupFollowActorID},
		"audience":              groupFollowActorID,
		"tidepoolTestExtension": "kept",
		"object": map[string]any{
			"id":           pageID,
			"type":         "Page",
			"attributedTo": actor,
			"to":           []any{groupFollowActorID, "https://www.w3.org/ns/activitystreams#Public"},
			"cc":           []any{},
			"audience":     groupFollowActorID,
			"name":         title,
			"content":      "<p>" + markdown + "</p>",
			"mediaType":    "text/html",
			"source":       map[string]any{"content": markdown, "mediaType": "text/markdown"},
			"sensitive":    false,
			"published":    "2026-12-05T10:00:00Z",
		},
	}
}

// postRecordsOf lists the postv2 records in did's Tidepool repo.
func postRecordsOf(t *testing.T, h *harness, did string) []repo.RecordEntry {
	t.Helper()
	return collectionRecordsOf(t, h, did, directPostCollection)
}

// postAnnounceState is a subject's group_announce_states author and state
// (NULL while no acceptance was applied) in the Group.
type postAnnounceState struct {
	Found       bool
	SubjectKind string
	AuthorDID   string
	State       sql.NullString
}

// postAnnounceStateOf reads subjectURI's announce state in the Group.
func postAnnounceStateOf(t *testing.T, db *sql.DB, subjectURI string) postAnnounceState {
	t.Helper()
	got := postAnnounceState{Found: true}
	err := db.QueryRowContext(context.Background(), `
		SELECT subject_kind, author_did, state FROM group_announce_states
		 WHERE group_did = $1 AND subject_uri = $2`, groupFollowDID, subjectURI).
		Scan(&got.SubjectKind, &got.AuthorDID, &got.State)
	if stderrors.Is(err, sql.ErrNoRows) {
		return postAnnounceState{}
	}
	require.NoError(t, err)
	return got
}

// outboundRow is one outbound_activities row, whoever signs it.
type outboundRow struct {
	ActivityID     string
	Kind           string
	InnerAuthorDID sql.NullString
	ObjectATURI    sql.NullString
	Payload        map[string]any
}

// outboundActivities lists every outbound_activities row.
func outboundActivities(t *testing.T, db *sql.DB) []outboundRow {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `
		SELECT activity_id, kind, inner_author_did, object_at_uri, payload
		  FROM outbound_activities ORDER BY activity_id`)
	require.NoError(t, err)
	defer rows.Close()
	var out []outboundRow
	for rows.Next() {
		var row outboundRow
		var payload []byte
		require.NoError(t, rows.Scan(&row.ActivityID, &row.Kind, &row.InnerAuthorDID, &row.ObjectATURI, &payload))
		require.NoError(t, json.Unmarshal(payload, &row.Payload))
		out = append(out, row)
	}
	require.NoError(t, rows.Err())
	return out
}

// outboundDeliveryCount counts every outbound_deliveries row.
func outboundDeliveryCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM outbound_deliveries`).Scan(&n))
	return n
}

// createBobPost has bob deliver his Create{Page} (lemmyCreatePage,
// directBobPageCreateID) to the Group and returns his DID and his post's
// postv2 record.
func createBobPost(t *testing.T, w *groupFollowWorld) (string, repo.RecordEntry) {
	t.Helper()
	h := w.h
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyCreatePage(directBobPageCreateID, groupFollowBobID, directBobPageID, "A post from bob", "hello from bob")))
	h.drain()
	bobDID := bridgedDIDOf(t, h.db, groupFollowBobID)
	records := postRecordsOf(t, h, bobDID)
	require.Len(t, records, 1, "setup: bob's direct Create{Page} is admitted and his post written (bob's DID %q)", bobDID)
	return bobDID, records[0]
}

// failingFetcher fails the test on any record fetch: a remote post's record
// is in Tidepool's own repo, never fetched from a PDS.
type failingFetcher struct{ t *testing.T }

func (f failingFetcher) FetchRecord(_ context.Context, uri, cid string) (map[string]any, error) {
	f.t.Errorf("the fan-out fetched %s@%s; a remote post's record is never fetched", uri, cid)
	return nil, fmt.Errorf("no fetch expected for %s@%s", uri, cid)
}

// refusingDIDResolver resolves no DID: a remote author is no native persona.
type refusingDIDResolver struct{}

func (refusingDIDResolver) ResolveDIDHandle(_ context.Context, did string) (string, error) {
	return "", fmt.Errorf("no handle for %s", did)
}

// newPostFanout is the fan-out service over the world, as production wires
// it, with a fetcher that fails the test if called.
func newPostFanout(t *testing.T, w *groupFollowWorld) *fanout.Service {
	t.Helper()
	svc, err := fanout.New(fanout.Options{
		DB:                        w.h.db,
		UserOrigin:                groupFollowOrigin,
		Enqueuer:                  w.enqueuer,
		Fetcher:                   failingFetcher{t: t},
		Actors:                    w.personas,
		Resolver:                  refusingDIDResolver{},
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)
	return svc
}

// acceptPost feeds Coves's acceptance record of postURI at cid, in the
// Group's repo, to the fan-out as operation.
func acceptPost(t *testing.T, svc *fanout.Service, operation, postURI, cid string) {
	t.Helper()
	acceptPostIn(t, svc, groupFollowDID, operation, postURI, cid)
}

// acceptPostIn is acceptPost for the hosted Group groupDID.
func acceptPostIn(t *testing.T, svc *fanout.Service, groupDID, operation, postURI, cid string) {
	t.Helper()
	record := map[string]any{
		"$type":     "social.coves.community.acceptance",
		"subject":   map[string]any{"uri": postURI, "cid": cid},
		"createdAt": "2026-12-05T10:00:01.000Z",
	}
	require.NoError(t, svc.HandleAcceptance(context.Background(), groupDID,
		acceptrec.SubjectRKey(postURI), operation, record), "acceptance %s of %s", operation, postURI)
}

// B3 (acceptance, DoD 1): an unminted Lemmy user's Create{Page} to the
// federating Group is written as a postv2 in the author's Tidepool repo
// naming the hosted community; the Create is stored with the post as its
// subject, the post's announce state names bob as author with no state, and
// nothing is announced before Coves accepts it.
func TestDirectPostFromRemoteAuthorIsWrittenAndNotAnnounced(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	require.Equal(t, "", bridgedDIDOf(t, h.db, groupFollowBobID), "bob is not minted before he posts")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyCreatePage(directBobPageCreateID, groupFollowBobID, directBobPageID, "A post from bob", "hello from bob")))
	h.drain()

	bobDID := bridgedDIDOf(t, h.db, groupFollowBobID)
	assert.True(t, strings.HasPrefix(bobDID, "did:plc:"), "bob is minted a bridged actor with a DID, got %q", bobDID)
	records := postRecordsOf(t, h, bobDID)
	require.Len(t, records, 1, "one postv2 record in bob's repo")
	assert.Equal(t, "did:plc:gfollowtech00000000000001", records[0].Value["community"],
		"bob's post names the hosted community")
	assert.Equal(t, "A post from bob", records[0].Value["title"])
	postURI := "at://" + bobDID + "/social.coves.community.postv2/" + records[0].Rkey

	assert.Equal(t, 0, groupAnnounceCount(t, h.db), "nothing is announced before Coves accepts the post")
	stored := storedInboundOf(t, h.db, directBobPageCreateID)
	require.Len(t, stored, 1, "bob's Create is stored once")
	assert.Equal(t, storedInbound{
		GroupDID: "did:plc:gfollowtech00000000000001", ActorID: "https://lemmy.test/u/bob",
		ActivityType: "Create", SubjectURI: postURI, Body: stored[0].Body,
	}, stored[0], "the stored Create names bob's post as its subject")
	assert.Equal(t, postAnnounceState{Found: true, SubjectKind: "post", AuthorDID: bobDID},
		postAnnounceStateOf(t, h.db, postURI), "bob's post is stored, not announced")
}

// B4 (DoD 2): once Coves's acceptance create of bob's post is consumed, the
// Group announces bob's Create exactly as he sent it (extension property
// included), with bob's DID as the inner author and the post as its object,
// queued to each follower inbox but the one on bob's own host; no record is
// fetched.
func TestDirectPostAcceptanceAnnouncesTheStoredCreate(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	bobDID, record := createBobPost(t, w)
	postURI := "at://" + bobDID + "/social.coves.community.postv2/" + record.Rkey
	require.Equal(t, 0, groupAnnounceCount(t, h.db), "setup: nothing is announced before the acceptance")

	acceptPost(t, newPostFanout(t, w), "create", postURI, record.CID)

	activities := outboundActivities(t, h.db)
	require.Len(t, activities, 1, "the acceptance enqueues exactly one activity")
	announce := activities[0]
	assert.Equal(t, "Announce", announce.Kind)
	assert.Equal(t, "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001", announce.Payload["actor"],
		"the Group announces")
	assert.Equal(t,
		lemmyCreatePage(directBobPageCreateID, groupFollowBobID, directBobPageID, "A post from bob", "hello from bob"),
		announce.Payload["object"], "the Announce embeds bob's Create as he sent it")
	assert.Equal(t, sql.NullString{String: bobDID, Valid: true}, announce.InnerAuthorDID,
		"the Announce's inner author is bob's DID")
	assert.Equal(t, sql.NullString{String: postURI, Valid: true}, announce.ObjectATURI,
		"the Announce's object is bob's post")
	assert.Equal(t, []string{"https://lemmy2.test/inbox"},
		deliveryInboxesOf(t, h.db, announce.ActivityID), "queued to the follower inbox that is not on bob's own host")
}

// B5 (DoD 3): bob's Create{Page} with no acceptance is processed (his post
// written, his Create stored) and sends nothing anywhere.
func TestDirectPostWithoutAcceptanceSendsNothing(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	bobDID, record := createBobPost(t, w)
	postURI := "at://" + bobDID + "/social.coves.community.postv2/" + record.Rkey
	stored := storedInboundOf(t, h.db, directBobPageCreateID)
	require.Len(t, stored, 1, "bob's Create is stored")
	require.Equal(t, postURI, stored[0].SubjectURI, "the stored Create names bob's post")

	h.drain()

	assert.Empty(t, outboundActivities(t, h.db), "no activity is enqueued")
	assert.Equal(t, 0, outboundDeliveryCount(t, h.db), "no delivery is queued, to lemmy.test or anywhere")
}
