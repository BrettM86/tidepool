package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/fanout"
	"tidepool/internal/outbound"
)

// Chunk 21: a remote author's delete reaches every follower of a hosted
// Group however the author's instance sends it: a Delete{Person} (account
// deletion) or a Delete of the post or comment delivered to a shared inbox
// without naming the Group.
const (
	remoteDeleteServicePerson = "https://coves.test/ap/actor/did:tidepool:moderation"

	remoteDeleteBobPersonID   = "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000002b1"
	remoteDeleteCarolPersonID = "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000002c1"
	remoteDeleteCarolPageID   = "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000002c2"
	remoteDeleteBobPageID     = "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000002b3"
	remoteDeleteBobNoteID     = "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000002b4"

	// bob's post in the second hosted Group H (directOtherGroupDID).
	remoteDeleteOtherCreateID = "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000002b2"
	remoteDeleteOtherPageID   = "https://lemmy.test/post/9102"

	// H's one follower, gina on lemmy3.test (shared inbox https://lemmy3.test/inbox).
	remoteDeleteGinaID = "https://lemmy3.test/u/gina"
)

// lemmyDeletePerson is Lemmy 0.19's account deletion (DeleteUser): a Delete
// by actor of object, addressed to the public collection only.
func lemmyDeletePerson(id, actor, object string) map[string]any {
	return map[string]any{
		"id":         id,
		"type":       "Delete",
		"actor":      actor,
		"object":     object,
		"to":         []any{"https://www.w3.org/ns/activitystreams#Public"},
		"cc":         []any{},
		"removeData": true,
	}
}

// publicDelete is a Delete of object by actor addressed to the public
// collection alone: it names no Group in to, cc or audience.
func publicDelete(id, actor string, object any) map[string]any {
	return map[string]any{
		"id":     id,
		"type":   "Delete",
		"actor":  actor,
		"object": object,
		"to":     []any{"https://www.w3.org/ns/activitystreams#Public"},
	}
}

// groupAddressed is del with the Group in cc and audience, as Lemmy sends a
// Delete to a community.
func groupAddressed(del map[string]any) map[string]any {
	out := map[string]any{}
	for key, value := range del {
		out[key] = value
	}
	out["cc"] = []any{groupFollowActorID}
	out["audience"] = groupFollowActorID
	return out
}

// bobSubjects is the world of these tests: bob's announced post and
// announced comment in the Group G (followers' inboxes lemmy.test and
// lemmy2.test), optionally his announced post in the second hosted Group H
// (one follower inbox, lemmy3.test), every setup delivery drained.
type bobSubjects struct {
	w            *groupFollowWorld
	bob          *remoteActor
	bobDID       string
	postURI      string
	commentURI   string
	otherPostURI string
	svc          *fanout.Service
	worker       *outbound.Worker
	inboxes      map[string]*verifyingInbox
	delivered    map[string]int
}

func newBobSubjects(t *testing.T, withOtherGroup bool) *bobSubjects {
	t.Helper()
	ctx := context.Background()
	w := newDirectPostWorld(t)
	h := w.h
	_, err := w.personas.EnsureModerationPerson(ctx)
	require.NoError(t, err, "mint the service moderation Person, as the service does at start")
	s := &bobSubjects{w: w, inboxes: map[string]*verifyingInbox{
		"lemmy.test":  w.serveVerifyingInboxAt(t, "lemmy.test"),
		"lemmy2.test": w.serveVerifyingInboxAt(t, "lemmy2.test"),
	}}
	s.worker = newReannounceWorker(t, w, nil)
	_, bobDID, postURI, postCID, svc := acceptedBobPost(t, w)
	s.bobDID, s.postURI, s.svc = bobDID, postURI, svc
	// bob's last served key is the one createBobComment signs with.
	bob, _, comment := createBobComment(t, w)
	s.bob = bob
	s.commentURI = commentATURI(bobDID, comment)
	require.Len(t, reannouncesOf(t, h.db, directBobCreateID), 1, "setup: bob's comment is announced")

	if withOtherGroup {
		require.Equal(t, directOtherGroupActorID, w.addGroup(t, directOtherGroupDID, "other"))
		w.seedFollowerOf(t, directOtherGroupDID, remoteDeleteGinaID)
		s.inboxes["lemmy3.test"] = w.serveVerifyingInboxOf(t, "lemmy3.test", directOtherGroupDID)
		create := lemmyCreatePage(remoteDeleteOtherCreateID, groupFollowBobID, remoteDeleteOtherPageID, "Another post from bob", "hello H")
		readdressCreate(t, create, groupFollowActorID, directOtherGroupActorID)
		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, create))
		h.drain()
		records := postRecordsOf(t, h, bobDID)
		require.Len(t, records, 2, "setup: bob's post in H is written")
		for _, record := range records {
			uri := "at://" + bobDID + "/social.coves.community.postv2/" + record.Rkey
			if uri != postURI {
				s.otherPostURI = uri
				acceptPostIn(t, svc, directOtherGroupDID, "create", uri, record.CID)
			} else {
				require.Equal(t, postCID, record.CID)
			}
		}
		kind, state := announceStateIn(t, h.db, directOtherGroupDID, s.otherPostURI)
		require.Equal(t, [2]string{"post", "announced"}, [2]string{kind, state}, "setup: bob's post in H is announced")
	}

	drainDeliveries(t, ctx, s.worker)
	require.Equal(t, announced, postAnnounceStateOf(t, h.db, postURI).State, "setup: bob's post in G is announced")
	kind, state := announceStateOf(t, h.db, s.commentURI)
	require.Equal(t, [2]string{"comment", "announced"}, [2]string{kind, state}, "setup: bob's comment in G is announced")
	s.delivered = map[string]int{}
	for host, inbox := range s.inboxes {
		_, bodies := inbox.received()
		want := 2 // bob's post Create and his comment Create
		switch host {
		case "lemmy.test":
			want = 0 // bob's own host is sent no Announce of what he sent
		case "lemmy3.test":
			want = 1
		}
		require.Len(t, bodies, want, "setup: %s received bob's announced subjects", host)
		s.delivered[host] = len(bodies)
	}
	return s
}

// receivedSince is what host's inbox received after setup: each body's
// signature check and the body.
func (s *bobSubjects) receivedSince(host string) ([]error, []map[string]any) {
	verifyErrs, bodies := s.inboxes[host].received()
	return verifyErrs[s.delivered[host]:], bodies[s.delivered[host]:]
}

// receivedActivity is one delivered Announce as a peer reads it: the
// Announce's type and actor, and its inner activity's type, actor, object
// id and whether it carries a summary.
type receivedActivity struct {
	Type, Actor, InnerType, InnerActor, Object string
	Summarized                                 bool
}

func receivedActivities(bodies []map[string]any) []receivedActivity {
	out := []receivedActivity{}
	for _, body := range bodies {
		got := receivedActivity{}
		got.Type, _ = body["type"].(string)
		got.Actor, _ = body["actor"].(string)
		inner, _ := body["object"].(map[string]any)
		got.InnerType, _ = inner["type"].(string)
		got.InnerActor, _ = inner["actor"].(string)
		got.Object = objectReferenceID(inner["object"])
		summary, _ := inner["summary"].(string)
		got.Summarized = summary != ""
		out = append(out, got)
	}
	return out
}

// serviceDeleteIn is the Announce by the Group groupActorID of the service
// Person's Delete of objectID.
func serviceDeleteIn(groupActorID, objectID string) receivedActivity {
	return receivedActivity{Type: "Announce", Actor: groupActorID, InnerType: "Delete",
		InnerActor: remoteDeleteServicePerson, Object: objectID, Summarized: true}
}

// assertServiceDeletes asserts each inbox received, after setup, exactly the
// want Announces, each verifying against the Group's key.
func (s *bobSubjects) assertServiceDeletes(t *testing.T, want map[string][]receivedActivity) {
	t.Helper()
	for host, wantActivities := range want {
		verifyErrs, bodies := s.receivedSince(host)
		assert.ElementsMatch(t, wantActivities, receivedActivities(bodies), "%s receives one Group Announce{Delete} per subject", host)
		for i, verifyErr := range verifyErrs {
			assert.NoError(t, verifyErr, "%s: delivery %d verifies against the Group's key", host, i)
		}
	}
}

// B1 (acceptance): bob's verified Delete{Person} at /ap/inbox deletes each of
// his announced subjects in every hosted Group: each moves to deleted, each
// follower inbox of G receives one Group Announce of the service Person's
// Delete per subject, H's inbox one, and his records are gone.
func TestRemoteAuthorAccountDeleteReachesEveryHostedGroupFollower(t *testing.T) {
	s := newBobSubjects(t, true)
	h := s.w.h

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob,
		lemmyDeletePerson(remoteDeleteBobPersonID, groupFollowBobID, groupFollowBobID)))
	h.drain()
	drainDeliveries(t, context.Background(), s.worker)

	assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, s.postURI).State,
		"bob's post in G is deleted")
	_, commentState := announceStateOf(t, h.db, s.commentURI)
	assert.Equal(t, "deleted", commentState, "bob's comment in G is deleted")
	_, otherState := announceStateIn(t, h.db, directOtherGroupDID, s.otherPostURI)
	assert.Equal(t, "deleted", otherState, "bob's post in H is deleted")
	gDeletes := []receivedActivity{
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/post/9101"),
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/comment/9001"),
	}
	s.assertServiceDeletes(t, map[string][]receivedActivity{
		"lemmy.test":  gDeletes,
		"lemmy2.test": gDeletes,
		"lemmy3.test": {serviceDeleteIn("https://coves.test/ap/actor/did:plc:gfollowother00000000000001", "https://lemmy.test/post/9102")},
	})
	s.assertDeleteSummaries(t, fanout.AuthorAccountDeletedSummary)
	assert.Empty(t, postRecordsOf(t, h, s.bobDID), "bob's posts are gone")
	assert.Empty(t, commentRecordsOf(t, h, s.bobDID), "bob's comment is gone")
	s.assertAnnouncesServed(t)
}

// assertDeleteSummaries asserts every Announce the inboxes received after
// setup embeds a Delete whose summary is want: peers' public modlogs show
// it, and an account deletion is not a site ban or an opt-out.
func (s *bobSubjects) assertDeleteSummaries(t *testing.T, want string) {
	t.Helper()
	for host := range s.inboxes {
		_, bodies := s.receivedSince(host)
		for _, summary := range innerSummaries(bodies) {
			assert.Equal(t, want, summary, "%s: the Delete says why", host)
		}
	}
}

// assertAnnouncesServed asserts every Announce the inboxes received after
// setup is served at its own id (GET /ap/activity), as a peer dereferencing
// it fetches it: 200 with the payload, not gone because its subject is
// deleted.
func (s *bobSubjects) assertAnnouncesServed(t *testing.T) {
	t.Helper()
	for host := range s.inboxes {
		_, bodies := s.receivedSince(host)
		for _, body := range bodies {
			id, _ := body["id"].(string)
			require.NotEmpty(t, id, "%s: the Announce has an id", host)
			req := httptest.NewRequest(http.MethodGet, id, nil)
			req.Header.Set("Accept", ap.ContentTypeActivityJSON)
			rec := httptest.NewRecorder()
			s.w.personas.ServeHTTP(rec, req)
			if assert.Equal(t, http.StatusOK, rec.Code, "%s: GET %s serves the Announce", host, id) {
				assert.Equal(t, body["id"], jsonBody(t, rec.Body.Bytes())["id"], "%s: the served payload is the Announce", host)
			}
		}
	}
}

// jsonBody decodes a JSON object body.
func jsonBody(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}

// B2: bob's Delete{Person} while G does not federate (frozen at the Delete,
// or frozen after the Announces were enqueued and cancelled at the worker's
// claim) deletes his subjects and owes their Deletes (delete_owed), sending
// nothing; when G resumes each follower inbox receives each subject's Delete
// exactly once and the marker clears.
func TestRemoteAuthorAccountDeleteWhileTheGroupDoesNotFederate(t *testing.T) {
	frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	rows := []struct {
		name string
		// freezeFirst freezes G before the Delete{Person}; otherwise G
		// freezes after the Announces are enqueued, before the worker runs.
		freezeFirst bool
	}{
		{name: "frozen at the Delete{Person}", freezeFirst: true},
		{name: "frozen after the Announces are enqueued", freezeFirst: false},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			s := newBobSubjects(t, false)
			w, h := s.w, s.w.h
			ctx := context.Background()
			if row.freezeFirst {
				require.NoError(t, w.hosted.SetFrozen(ctx, groupFollowDID, &frozenAt))
			}

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob,
				lemmyDeletePerson(remoteDeleteBobPersonID, groupFollowBobID, groupFollowBobID)))
			h.drain()
			if !row.freezeFirst {
				require.Len(t, groupModerationAnnounces(t, w), 2, "the Group enqueues one Announce{Delete} per subject")
				require.NoError(t, w.hosted.SetFrozen(ctx, groupFollowDID, &frozenAt))
			}
			drainDeliveries(t, ctx, s.worker)

			assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, s.postURI).State,
				"bob's post is deleted")
			_, commentState := announceStateOf(t, h.db, s.commentURI)
			assert.Equal(t, "deleted", commentState, "bob's comment is deleted")
			assert.Equal(t, "delete_owed", unsentTransitionOf(t, h.db, s.postURI), "the post's Delete is owed")
			assert.Equal(t, "delete_owed", unsentTransitionOf(t, h.db, s.commentURI), "the comment's Delete is owed")
			s.assertServiceDeletes(t, map[string][]receivedActivity{"lemmy.test": {}, "lemmy2.test": {}})

			resumeGroupFollowGroup(t, w, s.svc)
			drainDeliveries(t, ctx, s.worker)

			gDeletes := []receivedActivity{
				serviceDeleteIn(groupFollowActorID, "https://lemmy.test/post/9101"),
				serviceDeleteIn(groupFollowActorID, "https://lemmy.test/comment/9001"),
			}
			s.assertServiceDeletes(t, map[string][]receivedActivity{"lemmy.test": gDeletes, "lemmy2.test": gDeletes})
			s.assertDeleteSummaries(t, fanout.AuthorAccountDeletedSummary)
			assert.Empty(t, unsentTransitionOf(t, h.db, s.postURI), "the post's owed Delete is sent")
			assert.Empty(t, unsentTransitionOf(t, h.db, s.commentURI), "the comment's owed Delete is sent")
		})
	}
}

// B3: bob's Delete of his post or comment that names no Group (a string
// object or an embedded Tombstone, addressed to the public collection only)
// delivered to /ap/inbox or the bridge /inbox, and a Group-addressed Delete
// delivered to the bridge /inbox, have the outcome of a Group-inbox
// delivery: the subject is deleted and the follower inbox that is not on
// bob's own host receives one Group Announce embedding bob's Delete as he
// sent it; bob's own host receives nothing. The same Delete then
// delivered Group-addressed to /ap/inbox announces nothing more.
func TestRemoteDeleteThroughASharedInboxReachesEachFollowerOnce(t *testing.T) {
	const (
		userInbox   = "/ap/inbox"
		bridgeInbox = "/inbox"
	)
	rows := []struct {
		name string
		// comment deletes bob's comment; otherwise his post.
		comment bool
		// tombstone embeds Tombstone{id} as the object; otherwise its id.
		tombstone      bool
		groupAddressed bool
		path           string
	}{
		{name: "post by its id to /ap/inbox", path: userInbox},
		{name: "comment by its id to /ap/inbox", comment: true, path: userInbox},
		{name: "post as an embedded Tombstone to /ap/inbox", tombstone: true, path: userInbox},
		{name: "comment by its id to the bridge inbox", comment: true, path: bridgeInbox},
		{name: "Group-addressed post Delete to the bridge inbox", groupAddressed: true, path: bridgeInbox},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			s := newBobSubjects(t, false)
			h := s.w.h
			ctx := context.Background()
			deleteID, objectID, subjectURI := remoteDeleteBobPageID, "https://lemmy.test/post/9101", s.postURI
			if row.comment {
				deleteID, objectID, subjectURI = remoteDeleteBobNoteID, "https://lemmy.test/comment/9001", s.commentURI
			}
			var object any = objectID
			if row.tombstone {
				object = map[string]any{"id": objectID, "type": "Tombstone"}
			}
			del := publicDelete(deleteID, groupFollowBobID, object)
			if row.groupAddressed {
				del = groupAddressed(del)
			}

			if row.path == userInbox {
				require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob, del))
			} else {
				require.Equal(t, http.StatusAccepted, h.deliver(s.bob, del))
			}
			h.drain()
			drainDeliveries(t, ctx, s.worker)

			_, state := announceStateOf(t, h.db, subjectURI)
			assert.Equal(t, "deleted", state, "bob's subject is deleted")
			if row.comment {
				assert.Empty(t, commentRecordsOf(t, h, s.bobDID), "bob's comment is gone")
			} else {
				assert.Empty(t, postRecordsOf(t, h, s.bobDID), "bob's post is gone")
			}
			assertOneVerbatimAnnounce := func(when string) {
				_, ownHostBodies := s.receivedSince("lemmy.test")
				assert.Empty(t, ownHostBodies, "%s: lemmy.test, bob's own host, receives nothing", when)
				verifyErrs, bodies := s.receivedSince("lemmy2.test")
				if !assert.Len(t, bodies, 1, "%s: lemmy2.test receives exactly one activity", when) {
					return
				}
				assert.NoError(t, verifyErrs[0], "the Announce verifies against the Group's key")
				assert.Equal(t, "Announce", bodies[0]["type"])
				assert.Equal(t, "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001", bodies[0]["actor"])
				assert.Equal(t, jsonRoundTrip(t, del), bodies[0]["object"], "the Announce embeds bob's Delete as he sent it")
			}
			assertOneVerbatimAnnounce("after the shared-inbox Delete")

			h.deliverToUserInbox(s.bob, groupAddressed(del))
			h.drain()
			drainDeliveries(t, ctx, s.worker)

			assertOneVerbatimAnnounce("after the same Delete at the Group's inbox")
			assert.Len(t, reannouncesOf(t, h.db, deleteID), 1, "the Group announces the Delete once")
		})
	}
}

// B4: a Delete from carol, who is not the author, changes nothing: her
// shared-inbox Delete of bob's post leaves bob's subjects announced, his
// records as they were, and enqueues nothing. dave's Delete{Person} naming
// bob, from another instance, is refused by the bridge's authority rule and
// changes nothing either. (carol's Delete{Person} naming bob, from bob's own
// instance, scrubs his records under that rule:
// TestSameInstanceAccountDeleteRetractsTheUsersHostedSubjects.)
func TestRemoteDeleteByAnotherActorChangesNothing(t *testing.T) {
	const (
		daveID           = "https://lemmy2.test/u/dave"
		davePersonDelete = "https://lemmy2.test/activities/delete/0c0e0000-0000-4000-8000-0000000002d1"
	)
	rows := []struct {
		name     string
		sender   func(h *harness) *remoteActor
		activity map[string]any
	}{
		{name: "carol's shared-inbox Delete of bob's post",
			sender:   func(h *harness) *remoteActor { return lemmyTestUser(h, directCarolID, "carol") },
			activity: publicDelete(remoteDeleteCarolPageID, directCarolID, directBobPageID)},
		{name: "dave's Delete{Person} naming bob from another instance",
			sender:   func(h *harness) *remoteActor { return lemmyTestUser(h, daveID, "dave") },
			activity: lemmyDeletePerson(davePersonDelete, daveID, groupFollowBobID)},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			s := newBobSubjects(t, false)
			h := s.w.h
			sender := row.sender(h)
			postsBefore := postRecordSnapshot(t, h, s.bobDID)
			commentsBefore := commentRecordSnapshot(t, h, groupFollowBobID)
			outboundBefore := outboundActivities(t, h.db)

			h.deliverToUserInbox(sender, row.activity)
			h.drain()
			drainDeliveries(t, context.Background(), s.worker)

			assert.Equal(t, announced, postAnnounceStateOf(t, h.db, s.postURI).State, "bob's post stays announced")
			_, commentState := announceStateOf(t, h.db, s.commentURI)
			assert.Equal(t, "announced", commentState, "bob's comment stays announced")
			assert.Equal(t, postsBefore, postRecordSnapshot(t, h, s.bobDID), "bob's post is unchanged")
			assert.Equal(t, commentsBefore, commentRecordSnapshot(t, h, groupFollowBobID), "bob's comment is unchanged")
			assert.Empty(t, newOutboundRows(t, h.db, outboundBefore), "nothing is enqueued")
			s.assertServiceDeletes(t, map[string][]receivedActivity{"lemmy.test": {}, "lemmy2.test": {}})
		})
	}
}

// setNativeFederation rebuilds the world's handler and user inbox with the
// native community federation switch set to on, the rest of the wiring kept.
func setNativeFederation(w *groupFollowWorld, on bool) {
	h := w.h
	previous := h.handlerExtras
	h.handlerExtras = func(options *HandlerOptions) {
		if previous != nil {
			previous(options)
		}
		options.NativeCommunityFederation = on
	}
	h.rebuildDispatch(h.mat, h.client, QueueOptions{MaxAttempts: 3})
	w.rebuildGroupInbox(func(options *InboxOptions) { options.NativeCommunityFederation = on })
}

// I1 (final review): a remote author's Delete received while the native
// federation switch is off, of a post or by deleting the account, takes the
// hosted-Group path all the same: the subject is deleted and its Delete
// recorded owed (delete_owed), so once the switch is back on the retry
// sends the Group's Announce of it once: bob's own Delete to the follower
// host that is not his, the service Person's Delete to each follower.
func TestRemoteDeleteWhileTheSwitchIsOffIsSentOnceItIsOn(t *testing.T) {
	rows := []struct {
		name string
		// account deletes bob's account; otherwise his post.
		account bool
		// wantOnBobsHost is how many Announces of the post's Delete
		// lemmy.test, bob's own host, receives: none of bob's own Delete,
		// one of the service Person's.
		wantOnBobsHost int
	}{
		{name: "post Delete to /ap/inbox", wantOnBobsHost: 0},
		{name: "account Delete{Person}", account: true, wantOnBobsHost: 1},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			s := newBobSubjects(t, false)
			w, h := s.w, s.w.h
			ctx := context.Background()
			setNativeFederation(w, false)

			del := publicDelete(remoteDeleteBobPageID, groupFollowBobID, "https://lemmy.test/post/9101")
			if row.account {
				del = lemmyDeletePerson(remoteDeleteBobPersonID, groupFollowBobID, groupFollowBobID)
			}
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob, del))
			h.drain()
			drainDeliveries(t, ctx, s.worker)

			assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, s.postURI).State,
				"bob's post is deleted while the switch is off")
			assert.Equal(t, "delete_owed", unsentTransitionOf(t, h.db, s.postURI), "the post's Delete is owed")
			for _, host := range []string{"lemmy.test", "lemmy2.test"} {
				_, bodies := s.receivedSince(host)
				assert.Empty(t, bodies, "%s is sent nothing while the switch is off", host)
			}

			setNativeFederation(w, true)
			for range 2 {
				require.NoError(t, s.svc.RetryOwed(ctx, fanout.DefaultOwedRetryLimits))
				drainDeliveries(t, ctx, s.worker)
			}
			assert.Empty(t, unsentTransitionOf(t, h.db, s.postURI), "the post's owed Delete is sent")
			for host, want := range map[string]int{"lemmy.test": row.wantOnBobsHost, "lemmy2.test": 1} {
				_, bodies := s.receivedSince(host)
				deletes := 0
				for _, body := range bodies {
					inner, _ := body["object"].(map[string]any)
					object := inner["object"]
					if embedded, ok := object.(map[string]any); ok {
						object = embedded["id"]
					}
					if body["type"] == "Announce" && inner["type"] == "Delete" && object == "https://lemmy.test/post/9101" {
						deletes++
					}
				}
				assert.Equal(t, want, deletes, "%s: Group Announces of the post's Delete received", host)
			}
		})
	}
}
