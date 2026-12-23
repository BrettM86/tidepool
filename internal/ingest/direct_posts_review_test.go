package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"expvar"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rivo/uniseg"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/fanout"
	"tidepool/internal/store"
	"tidepool/internal/votes"
)

// Activities of the chunk 12 review fixes.
const (
	directBobPageRevertID = "https://lemmy.test/activities/update/0c0e0000-0000-4000-8000-0000000001b9"
	directAlicePageLikeID = "https://lemmy.test/activities/like/0c0e0000-0000-4000-8000-0000000001d1"
)

// lastAnnouncedCIDOf is the CID peers were last sent for subjectURI.
func lastAnnouncedCIDOf(t *testing.T, db *sql.DB, subjectURI string) string {
	t.Helper()
	var cid sql.NullString
	require.NoError(t, db.QueryRowContext(context.Background(), `
		SELECT last_announced_cid FROM group_announce_states WHERE group_did = $1 AND subject_uri = $2`,
		groupFollowDID, subjectURI).Scan(&cid))
	return cid.String
}

// I1: bob's post is accepted at CID A, his edit U1 at CID B, and his edit U2
// restoring the original text produces CID A again. Coves's acceptance of A
// announces U2, the revert, as bob sent it (a new Announce peers apply),
// and the post's last announced CID is A. Coves then moving its acceptance
// back to B, with no new edit, has nothing peers would apply (U1's Announce
// went out already): nothing is enqueued and the last announced CID stays A.
func TestDirectPostRevertEditIsAnnouncedAsTheRevert(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	bob, bobDID, postURI, cidA, svc := acceptedBobPost(t, w)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyUpdatePage(directBobPageUpdateBID, groupFollowBobID, directBobPageID, "A post from bob", "edit B from bob")))
	h.drain()
	records := postRecordsOf(t, h, bobDID)
	require.Len(t, records, 1)
	cidB := records[0].CID
	acceptPost(t, svc, "update", postURI, cidB)
	require.Equal(t, cidB, lastAnnouncedCIDOf(t, h.db, postURI), "setup: edit B is announced")

	revert := lemmyUpdatePage(directBobPageRevertID, groupFollowBobID, directBobPageID, "A post from bob", "hello from bob")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, revert))
	h.drain()
	records = postRecordsOf(t, h, bobDID)
	require.Len(t, records, 1)
	require.Equal(t, cidA, records[0].CID, "setup: the revert produces the original record CID")

	before := outboundActivities(t, h.db)
	acceptPost(t, svc, "update", postURI, cidA)
	added := newOutboundRows(t, h.db, before)
	require.Len(t, added, 1, "the acceptance of the revert enqueues exactly one activity")
	assert.Equal(t, "Announce", added[0].Kind)
	assert.Equal(t, revert, added[0].Payload["object"], "the Announce embeds the revert as bob sent it")
	assert.Equal(t, []string{"https://lemmy2.test/inbox"}, deliveryInboxesOf(t, h.db, added[0].ActivityID),
		"queued to the follower host that is not the sender's own")
	assert.Equal(t, cidA, lastAnnouncedCIDOf(t, h.db, postURI), "peers were last sent A")

	before = outboundActivities(t, h.db)
	acceptPost(t, svc, "update", postURI, cidB)
	assert.Empty(t, newOutboundRows(t, h.db, before), "an already-announced edit is not announced again")
	assert.Equal(t, cidA, lastAnnouncedCIDOf(t, h.db, postURI), "the last announced CID stays what peers hold")
}

// I3: a Create{Page} whose nested Link, Language or Source carries a key
// that only case-folds to a field the decoder reads is refused
// malformed_body: Tidepool would read it, peers would not.
func TestDirectPostNestedCaseVariantKeysAreRefused(t *testing.T) {
	rows := []struct {
		name string
		edit func(page map[string]any)
	}{
		{"attachment HREF", func(p map[string]any) {
			p["attachment"] = []any{map[string]any{"type": "Link", "HREF": "https://evil.test/phish"}}
		}},
		{"attachment Url", func(p map[string]any) {
			p["attachment"] = []any{map[string]any{"type": "Image", "Url": "https://evil.test/x.png"}}
		}},
		{"language Identifier", func(p map[string]any) {
			p["language"] = map[string]any{"Identifier": "en", "name": "English"}
		}},
		{"tag Href", func(p map[string]any) {
			p["tag"] = []any{map[string]any{"type": "Mention", "Href": "https://evil.test/u/x", "name": "@x"}}
		}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			create := lemmyCreatePage(directBobPageCreateID, groupFollowBobID, directBobPageID, "A post from bob", "hello")
			row.edit(create["object"].(map[string]any))
			body := []byte(mustJSON(t, create))
			assert.Equal(t, refusalMalformedBody, directBodyRefusal(body, directKindPost))
		})
	}
}

// I4 and N2: a Create or Update of a Page whose Page audience is absent, or
// whose activity or Page audience names a community other than the Group, is
// refused foreign_audience: the Group would vouch for a post filed elsewhere
// (Lemmy files a Page with no audience under a community in its to or cc).
func TestGateDirectPageAudienceMustBeTheGroup(t *testing.T) {
	refused := directVerdict{Outcome: directRefused, Refusal: refusalForeignAudience}
	rows := []struct {
		name     string
		activity map[string]any
		want     directVerdict
	}{
		{"activity audience elsewhere", gatePublicPage("Create", func(a, _ map[string]any) {
			a["audience"] = "https://lemmy.ml/c/foo"
		}), refused},
		{"Page audience elsewhere", gatePublicPage("Create", func(_, p map[string]any) {
			p["audience"] = "https://lemmy.ml/c/foo"
		}), refused},
		{"Page audience the Group and another", gatePublicPage("Update", func(_, p map[string]any) {
			p["audience"] = []any{gateGroupID, "https://lemmy.ml/c/foo"}
		}), refused},
		{"no audience", gatePublicPage("Create", func(a, p map[string]any) {
			delete(a, "audience")
			delete(p, "audience")
		}), refused},
		{"no Page audience, a foreign community in to", gatePublicPage("Create", func(a, p map[string]any) {
			delete(a, "audience")
			delete(p, "audience")
			p["to"] = []any{"https://lemmy.ml/c/foo", gateGroupID, "https://www.w3.org/ns/activitystreams#Public"}
		}), refused},
		{"no Page audience, the activity's the Group", gatePublicPage("Update", func(a, p map[string]any) {
			a["audience"] = gateGroupID
			delete(p, "audience")
		}), refused},
		{"no activity audience, the Page's the Group", gatePublicPage("Create", func(a, p map[string]any) {
			delete(a, "audience")
			p["audience"] = gateGroupID
		}), directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: directKindPost}},
		{"audience the Group", gatePublicPage("Create", func(a, p map[string]any) {
			a["audience"] = gateGroupID
			p["audience"] = gateGroupID
		}), directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: directKindPost}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			assert.Equal(t, row.want, gateDirect(gateParse(t, row.activity), gateBobID, gateHostedGroups))
		})
	}
}

// fanoutRefusals reads the fan-out's stored-inbound refusal counter key.
func fanoutRefusals(t *testing.T, key string) int64 {
	t.Helper()
	m, ok := expvar.Get(fanout.MetricStoredInboundRefusals).(*expvar.Map)
	require.True(t, ok, "%s is published", fanout.MetricStoredInboundRefusals)
	if v, ok := m.Get(key).(*expvar.Int); ok {
		return v.Value()
	}
	return 0
}

// I5: an acceptance whose stored activity Postgres cannot take as jsonb is a
// counted permanent refusal: the acceptance is consumed without error (not
// retried), nothing is enqueued and the post stays unannounced.
func TestDirectPostAcceptanceOfAnUnstorableBodyIsCountedNotRetried(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	bobDID, record := createBobPost(t, w)
	postURI := "at://" + bobDID + "/social.coves.community.postv2/" + record.Rkey
	_, err := h.db.ExecContext(context.Background(), `
		UPDATE stored_inbound_activities SET body = convert_to($1, 'UTF8') WHERE activity_id = $2`,
		`{"id":"`+directBobPageCreateID+`","type":"Create","object":"\u0000"}`, directBobPageCreateID)
	require.NoError(t, err)
	before := fanoutRefusals(t, "body_unstorable")

	acceptPost(t, newPostFanout(t, w), "create", postURI, record.CID)

	assert.Equal(t, int64(1), fanoutRefusals(t, "body_unstorable")-before, "one body_unstorable refusal")
	assert.Empty(t, outboundActivities(t, h.db), "nothing is enqueued")
	assert.False(t, postAnnounceStateOf(t, h.db, postURI).State.Valid, "the post stays unannounced")
}

// I5 (S12): an acceptance naming a CID no stored activity produced is a
// counted no_stored_activity: nothing is enqueued.
func TestDirectPostAcceptanceOfAnUnknownCIDIsCounted(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	bobDID, record := createBobPost(t, w)
	postURI := "at://" + bobDID + "/social.coves.community.postv2/" + record.Rkey
	before := fanoutRefusals(t, "no_stored_activity")

	acceptPost(t, newPostFanout(t, w), "create", postURI, "bafyreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku")

	assert.Equal(t, int64(1), fanoutRefusals(t, "no_stored_activity")-before, "one no_stored_activity refusal")
	assert.Empty(t, outboundActivities(t, h.db), "nothing is enqueued")
}

// recordingEmitter records every bridged-stats stamp asked of it.
type recordingEmitter struct {
	mu    sync.Mutex
	calls []string
}

func (e *recordingEmitter) EmitBridgedStats(_ context.Context, mapping *store.APObjectMapping, _, _ int, _ time.Time) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, mapping.ATURI)
	return true, nil
}

// I6: alice's direct Like of bob's accepted remote post, by its Page id, is
// counted on the post's at-uri and re-announced by the Group to every
// follower host but alice's own; the stats refresher never stamps the remote post (Coves polls
// its counts, and Tidepool holds no key to repin its acceptance).
func TestDirectLikeOfAnAcceptedRemotePostIsCountedAndAnnounced(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	_, bobDID, postURI, cid, _ := acceptedBobPost(t, w)
	alice := lemmyTestUser(h, groupFollowAliceID, "alice")
	before := outboundActivities(t, h.db)
	like := lemmy019Vote(directAlicePageLikeID, "Like", groupFollowAliceID, directBobPageID, groupFollowActorID)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(alice, like))
	h.drain()

	view, found := getVoteAggregates(t, h.db, postURI)
	require.True(t, found, "getVoteAggregates answers bob's post after alice's Like")
	assert.Equal(t, voteAggregateView{URI: postURI, Upvotes: 1}, view)
	added := newOutboundRows(t, h.db, before)
	require.Len(t, added, 1, "the Like is re-announced once")
	assert.Equal(t, "Announce", added[0].Kind)
	assert.Equal(t, like, added[0].Payload["object"], "the Announce embeds alice's Like as she sent it")
	assert.Equal(t, []string{"https://lemmy2.test/inbox"}, deliveryInboxesOf(t, h.db, added[0].ActivityID),
		"queued to the follower host that is not the sender's own")

	emitter := &recordingEmitter{}
	refresher, err := votes.NewRefresher(h.db, h.objects, emitter, time.Hour, 10, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	require.NoError(t, refresher.RefreshSubject(context.Background(), directBobPageID))
	assert.Empty(t, emitter.calls, "the refresher never stamps a hosted Group's remote post")
	records := postRecordsOf(t, h, bobDID)
	require.Len(t, records, 1)
	assert.Equal(t, cid, records[0].CID, "bob's record is unchanged")
}

// H2: bob's Delete of his announced post while the Group does not federate
// deletes the record and records the delete as owed (delete_owed), sending
// nothing; a Delete of a post never accepted while frozen just deletes it.
func TestDirectPostDeleteWhileTheGroupDoesNotFederate(t *testing.T) {
	frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	t.Run("announced post", func(t *testing.T) {
		w := newDirectPostWorld(t)
		h := w.h
		bob, bobDID, postURI, _, _ := acceptedBobPost(t, w)
		require.NoError(t, w.hosted.SetFrozen(context.Background(), groupFollowDID, &frozenAt))
		before := outboundActivities(t, h.db)

		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, bobPageDelete()))
		h.drain()

		assert.Empty(t, postRecordsOf(t, h, bobDID), "bob's post is gone from his repo")
		assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, postURI).State)
		assert.Equal(t, "delete_owed", unsentTransitionOf(t, h.db, postURI), "the delete is owed to peers")
		assert.Len(t, storedInboundOf(t, h.db, directBobPageDeleteID), 1, "bob's Delete is stored for the replay")
		assert.Empty(t, newOutboundRows(t, h.db, before), "nothing is enqueued")
	})
	t.Run("never accepted", func(t *testing.T) {
		w := newDirectPostWorld(t)
		h := w.h
		bobDID, record := createBobPost(t, w)
		bob := lemmyTestUser(h, groupFollowBobID, "bob")
		postURI := "at://" + bobDID + "/social.coves.community.postv2/" + record.Rkey
		require.NoError(t, w.hosted.SetFrozen(context.Background(), groupFollowDID, &frozenAt))

		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, bobPageDelete()))
		h.drain()

		assert.Empty(t, postRecordsOf(t, h, bobDID), "bob's post is gone from his repo")
		assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, postURI).State)
		assert.Equal(t, "", unsentTransitionOf(t, h.db, postURI), "nothing is owed for a post peers never got")
		assert.Empty(t, outboundActivities(t, h.db), "nothing is enqueued")
	})
}

// M1: a post first accepted while the Group did not federate
// (create_withheld) was never sent, so bob's Delete after the Group
// federates again announces nothing.
func TestDirectPostDeleteOfAWithheldCreateIsNotAnnounced(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	ctx := context.Background()
	bobDID, record := createBobPost(t, w)
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	postURI := "at://" + bobDID + "/social.coves.community.postv2/" + record.Rkey
	frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	require.NoError(t, w.hosted.SetFrozen(ctx, groupFollowDID, &frozenAt))
	acceptPost(t, newPostFanout(t, w), "create", postURI, record.CID)
	require.Equal(t, "create_withheld", unsentTransitionOf(t, h.db, postURI), "setup: the create is withheld")
	require.NoError(t, w.hosted.SetFrozen(ctx, groupFollowDID, nil))

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, bobPageDelete()))
	h.drain()

	assert.Empty(t, postRecordsOf(t, h, bobDID), "bob's post is gone from his repo")
	assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, postURI).State)
	assert.Empty(t, outboundActivities(t, h.db), "peers never got the post, so its Delete is not announced")
}

// H3: a post's text is never cut: a title over 300 graphemes or 3000 bytes,
// content over the postv2 bounds, or more spoilers than facets fit is
// refused under its key, as is a Page with no published time; a title of
// exactly 300 graphemes is written unchanged.
func TestDirectPostTextBoundsAreRefusalsNotCuts(t *testing.T) {
	rows := []struct {
		name, title, markdown string
		edit                  func(page map[string]any)
		wantKey               string
	}{
		{name: "301-grapheme title", title: strings.Repeat("t", 301), markdown: "hi", wantKey: "content_too_long"},
		{name: "title over 3000 bytes", title: strings.Repeat(familyEmoji, 121), markdown: "hi", wantKey: "content_too_long"},
		{name: "content over the post bound", title: "t", markdown: strings.Repeat("a", 50001), wantKey: "content_too_long"},
		{name: "record over 1 MiB", title: "t", markdown: oversizedRecordPage("a")["source"].(map[string]any)["content"].(string), wantKey: "content_too_long"},
		{name: "more spoilers than the facet cap", title: "t", markdown: spoilers(201), wantKey: "too_many_spoilers"},
		{name: "excessive list nesting", title: "t", markdown: strings.Repeat("- ", 33) + "item", wantKey: "malformed_body"},
		{name: "no published time", title: "t", markdown: "hi",
			edit: func(p map[string]any) { delete(p, "published") }, wantKey: "malformed_body"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectPostWorld(t)
			h := w.h
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			create := lemmyCreatePage(directBobPageCreateID, groupFollowBobID, directBobPageID, row.title, row.markdown)
			if row.edit != nil {
				row.edit(create["object"].(map[string]any))
			}
			require.Empty(t, directBodyRefusal([]byte(mustJSON(t, create)), directKindPost))
			before := directRefusals(t, row.wantKey)

			h.deliverToUserInbox(bob, create)
			h.drain()

			event := queuedEventOf(t, h, directBobPageCreateID)
			assert.Equal(t, 1, event.Attempts)
			assert.NotNil(t, event.ProcessedAt)
			assert.Equal(t, int64(1), directRefusals(t, row.wantKey)-before, "one %s refusal", row.wantKey)
			assert.Empty(t, postRecordsOf(t, h, bridgedDIDOf(t, h.db, groupFollowBobID)), "no post is written")
			assert.Empty(t, storedInboundOf(t, h.db, directBobPageCreateID), "nothing is stored")
		})
	}
	t.Run("300-grapheme title", func(t *testing.T) {
		w := newDirectPostWorld(t)
		h := w.h
		bob := lemmyTestUser(h, groupFollowBobID, "bob")
		title := strings.Repeat("t", 299) + familyEmoji
		require.Equal(t, 300, uniseg.GraphemeClusterCount(title))

		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
			lemmyCreatePage(directBobPageCreateID, groupFollowBobID, directBobPageID, title, "hi")))
		h.drain()

		records := postRecordsOf(t, h, bridgedDIDOf(t, h.db, groupFollowBobID))
		require.Len(t, records, 1, "the post is written")
		assert.Equal(t, title, records[0].Value["title"], "the title is written unchanged")
	})
}

// S5: the Create{Page} Lemmy 1.0 and Mbin send straight to a community
// (Mbin's with "content": null, "source": null and "inReplyTo": null),
// addressed to a hosted Group, is admitted as a post and its body passes the
// post kind's body check.
func TestGateDirectPeerCreatePageFixtures(t *testing.T) {
	cases := []struct{ name, fixture, community, signer string }{
		{"Lemmy 1.0 Create{Page}", "lemmy-1.0.0-beta.3/in_create_page.json",
			"https://lemmy10.test/c/tech", "https://lemmy10.test/u/alice"},
		{"Mbin Create{Page}", "mbin-1.11.0/in_create_entry.json",
			"https://mbin.test/m/tech", "https://mbin.test/u/alice"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			activity := loadFixture(t, tc.fixture)
			readdressCreate(t, activity, tc.community, gateGroupID)
			got := gateDirect(gateParse(t, activity), tc.signer, gateHostedGroups)
			assert.Equal(t, directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: directKindPost}, got)
			assert.Equal(t, directRefusal(""), directBodyRefusal([]byte(mustJSON(t, activity)), directKindPost),
				"the readdressed body passes")
		})
	}
}

// S2: a remote author who withdrew consent (nobridge) after posting gets no
// Announce of the post when Coves accepts it: no outbox item, nothing
// enqueued.
func TestDirectPostOfAWithdrawnAuthorIsNotAnnounced(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	bobDID, record := createBobPost(t, w)
	postURI := "at://" + bobDID + "/social.coves.community.postv2/" + record.Rkey
	_, err := h.db.ExecContext(context.Background(),
		`UPDATE bridged_actors SET consent_state = 'nobridge' WHERE did = $1`, bobDID)
	require.NoError(t, err)

	acceptPost(t, newPostFanout(t, w), "create", postURI, record.CID)

	assert.Empty(t, outboundActivities(t, h.db), "nothing is enqueued for a withdrawn author")
	assert.False(t, postAnnounceStateOf(t, h.db, postURI).State.Valid, "the post stays unannounced")
}

// N1: bob's remote post has one vote identity. alice's Like by its Page id
// and carol's Like by the Group origin's object URL for the same at-uri land
// on one aggregate row keyed by the Page id, so the tally is their sum; a
// later Dislike by alice through the object URL supersedes her Like instead
// of standing beside it.
func TestDirectLikesOfARemotePostByEitherIDShareOneAggregate(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	_, _, postURI, _, _ := acceptedBobPost(t, w)
	alice := lemmyTestUser(h, groupFollowAliceID, "alice")
	carol := lemmyTestUser(h, directCarolID, "carol")
	objectURL := groupFollowOrigin + "/ap/object/" + strings.TrimPrefix(postURI, "at://")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(alice,
		lemmy019Vote(directAlicePageLikeID, "Like", groupFollowAliceID, directBobPageID, groupFollowActorID)))
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(carol,
		lemmy019Vote("https://lemmy.test/activities/like/0c0e0000-0000-4000-8000-0000000001d2", "Like",
			directCarolID, objectURL, groupFollowActorID)))
	h.drain()

	view, found := getVoteAggregates(t, h.db, postURI)
	require.True(t, found)
	assert.Equal(t, voteAggregateView{URI: postURI, Upvotes: 2}, view, "both Likes count on one tally")
	var rows int
	var subject string
	require.NoError(t, h.db.QueryRowContext(context.Background(), `
		SELECT count(*), min(subject_ap_id) FROM vote_aggregates WHERE subject_at_uri = $1`, postURI).Scan(&rows, &subject))
	assert.Equal(t, 1, rows, "one aggregate row for the post")
	assert.Equal(t, directBobPageID, subject, "keyed by the Page id")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(alice,
		lemmy019Vote("https://lemmy.test/activities/dislike/0c0e0000-0000-4000-8000-0000000001d3", "Dislike",
			groupFollowAliceID, objectURL, groupFollowActorID)))
	h.drain()
	view, _ = getVoteAggregates(t, h.db, postURI)
	assert.Equal(t, voteAggregateView{URI: postURI, Upvotes: 1, Downvotes: 1}, view,
		"alice's Dislike by the object URL supersedes her Like by the Page id")

	// carol's Undo embeds her Like as she sent it, by the object URL.
	carolLike := lemmy019Vote("https://lemmy.test/activities/like/0c0e0000-0000-4000-8000-0000000001d2", "Like",
		directCarolID, objectURL, groupFollowActorID)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(carol,
		directUndo("https://lemmy.test/activities/undo/0c0e0000-0000-4000-8000-0000000001d5", directCarolID, carolLike)))
	h.drain()
	view, _ = getVoteAggregates(t, h.db, postURI)
	assert.Equal(t, voteAggregateView{URI: postURI, Downvotes: 1}, view, "carol's Undo by the object URL retracts her Like")
}

// N1: a Like through the Group origin's object URL of a subject that is not
// one of the Group's is refused subject_not_in_group and counts nothing.
func TestDirectLikeByObjectURLOfAnotherSubjectIsRefused(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	_, bobDID, _, _, _ := acceptedBobPost(t, w)
	carol := lemmyTestUser(h, directCarolID, "carol")
	otherURI := "at://" + bobDID + "/social.coves.community.postv2/3kzzzzzzzzzz2"
	before := directRefusals(t, "subject_not_in_group")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(carol,
		lemmy019Vote("https://lemmy.test/activities/like/0c0e0000-0000-4000-8000-0000000001d4", "Like",
			directCarolID, groupFollowOrigin+"/ap/object/"+strings.TrimPrefix(otherURI, "at://"), groupFollowActorID)))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "subject_not_in_group")-before)
	_, found := getVoteAggregates(t, h.db, otherURI)
	assert.False(t, found, "nothing is counted for the other subject")
}

// N2: every Create or Update of a Page the peer fixtures hold (Lemmy 0.19,
// Lemmy 1.0, PieFed, Mbin, PyLova), delivered to a hosted Group in place of
// its community, is admitted as a post or post_edit: the audience rule
// refuses no legitimate shape.
func TestGateDirectAdmitsEveryPeerPageFixture(t *testing.T) {
	fixtures := []struct{ path, community string }{
		{"lemmy-0.19.20/in_announce_create_page.json", "https://lemmy019.test/c/tech"},
		{"lemmy-1.0.0-beta.3/in_announce_create_page.json", "https://lemmy10.test/c/tech"},
		{"lemmy-1.0.0-beta.3/in_announce_create_page_piefed_author.json", "https://lemmy10.test/c/tech"},
		{"piefed-1.8.8/in_announce_create_page_image.json", "https://piefed.test/c/tidetest"},
		{"piefed-1.8.8/in_announce_update_page_link.json", "https://piefed.test/c/tidetest"},
		{"mbin-1.11.0/in_create_entry.json", "https://mbin.test/m/tech"},
		{"mbin-1.11.0/in_update_entry.json", "https://mbin.test/m/tech"},
		{"pylova-0.3.0/in_announce_create_page_image.json", "https://pylova.test/c/gardening"},
		{"pylova-0.3.0/in_announce_create_page_link.json", "https://pylova.test/c/gardening"},
	}
	for _, fixture := range fixtures {
		t.Run(fixture.path, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("..", "ap", "testdata", fixture.path))
			require.NoError(t, err)
			raw = []byte(strings.ReplaceAll(string(raw), `"`+fixture.community+`"`, `"`+gateGroupID+`"`))
			var doc map[string]any
			require.NoError(t, json.Unmarshal(raw, &doc))
			activity := doc
			if doc["type"] == "Announce" {
				activity = doc["object"].(map[string]any)
			}
			require.Contains(t, []any{"Create", "Update"}, activity["type"])
			signer, _ := activity["actor"].(string)
			verdict := gateDirect(gateParse(t, activity), signer, gateHostedGroups)
			assert.True(t, verdict.admitted(), "verdict %+v", verdict)
			assert.Contains(t, []directKind{directKindPost, directKindPostEdit}, verdict.Kind)
		})
	}
}

// N2: bob's Create{Page} with the Group as its audience that also names, in
// to, a remote community Tidepool bridges is refused foreign_audience: peers
// could file it there. Nothing is written.
func TestDirectPostNamingABridgedCommunityInToIsRefused(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	const other = "https://lemmy.test/c/other"
	_, err := h.db.ExecContext(context.Background(), `
		INSERT INTO communities (ap_group_id, did, preferred_username, instance)
		VALUES ($1, 'did:plc:othercommunity000000000001', 'other', 'lemmy.test')`, other)
	require.NoError(t, err)
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	create := lemmyCreatePage(directBobPageCreateID, groupFollowBobID, directBobPageID, "A post from bob", "hello")
	create["object"].(map[string]any)["to"] = []any{other, groupFollowActorID, "https://www.w3.org/ns/activitystreams#Public"}
	before := directRefusals(t, "foreign_audience")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, create))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "foreign_audience")-before)
	var stored int
	require.NoError(t, h.db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM stored_inbound_activities WHERE activity_id = $1`, directBobPageCreateID).Scan(&stored))
	assert.Zero(t, stored, "nothing is stored")
	var mapped int
	require.NoError(t, h.db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM ap_objects WHERE ap_id = $1`, directBobPageID).Scan(&mapped))
	assert.Zero(t, mapped, "bob's Page is not written")
}
