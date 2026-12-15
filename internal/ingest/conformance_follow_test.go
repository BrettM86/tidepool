package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// peerFollowFake is a PieFed 1.8.8 / PyLova 0.3.0 community's shared inbox,
// modelling the membership those peers keep for a follower:
//
//   - A Follow from a non-member adds the member and POSTs the Accept; a
//     Follow from an existing member does nothing and sends no Accept (piefed
//     app/activitypub/routes.py:942-959; pylova routes.py:922-940).
//   - In debug mode the inbox processes the activity before answering
//     (piefed routes.py:728-733), so the Accept reaches the follower before
//     the Follow POST is answered. The fake delivers the Accept to the bridge
//     inbox and drains the queue inside the Follow POST, then answers.
//   - Undo{Follow} with the Follow embedded removes the membership (piefed
//     routes.py:1653-1676; pylova routes.py:1576).
//   - acceptDuringUndo models a late Accept racing the Undo: the peer's
//     Accept of the last Follow it received (one whose Accept dropNextAccept
//     lost) reaches the bridge while the Undo POST is still open, after the
//     Undo has removed the membership that Accept was for.
//
// Each Accept is built from the peer's in_accept_follow.json with the received
// Follow's id as its inner id (piefed routes.py:955) and a distinct outer id,
// because the bridge inbox dedupes by activity id. The handler runs on an
// httptest goroutine, so it never calls require: failures are recorded in errs
// and checked on the test goroutine by assertNoErrors.
type peerFollowFake struct {
	h      *harness
	group  *remoteActor
	accept []byte // the peer's in_accept_follow.json

	mu         sync.Mutex
	members    map[string]bool
	received   []map[string]any
	receivedAt []time.Time // arrival time of each received activity
	sequence   int         // numbers the Accepts' outer ids
	errs       []error

	// Knobs, set through configure before the call that exercises them.
	dropNextAccept bool // record the member but lose its Accept
	followStatus   int  // status for a processed Follow (202 when zero)
	followOutage   int  // when set, every Follow is answered with it unprocessed
	undoOutage     int  // when set, every Undo is answered with it unprocessed
	// acceptDuringUndo (one-shot): the next processed Undo delivers the
	// Accept of the last Follow received before answering.
	acceptDuringUndo bool
	// afterUndo, when set, runs after a processed Undo (and any late Accept
	// it delivered), before the Undo POST is answered.
	afterUndo func()
	// beforeUndo (one-shot), when set, runs when the next Undo is received,
	// before it removes the membership: a test blocks in it to hold that Undo
	// in flight.
	beforeUndo func()
}

// newPeerFollowFake serves the peer's actor_group.json (with a generated key)
// at the Group IRI and the fake at the Group's sharedInbox.
func newPeerFollowFake(t *testing.T, h *harness, p peerFixtures) *peerFollowFake {
	t.Helper()
	servePeerMedia(h, p)
	doc := p.fixture(t, "actor_group.json")
	sharedInbox, ok := doc["endpoints"].(map[string]any)["sharedInbox"].(string)
	require.True(t, ok, "the peer Group advertises a sharedInbox")
	fake := &peerFollowFake{
		h:       h,
		group:   h.newRemoteActor(p.groupID, doc),
		accept:  p.fixtureBytes(t, "in_accept_follow.json"),
		members: map[string]bool{},
	}
	h.mux.HandleFunc("POST "+h.iriKey(sharedInbox), fake.serveInbox)
	return fake
}

func (f *peerFollowFake) configure(set func(*peerFollowFake)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	set(f)
}

func (f *peerFollowFake) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errs = append(f.errs, err)
}

func (f *peerFollowFake) serveInbox(w http.ResponseWriter, r *http.Request) {
	body, err := readAll(r)
	var activity map[string]any
	if err == nil {
		err = json.Unmarshal(body, &activity)
	}
	if err != nil {
		f.fail(fmt.Errorf("fake inbox: read activity: %w", err))
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	actor, _ := activity["actor"].(string)

	f.mu.Lock()
	f.received = append(f.received, activity)
	f.receivedAt = append(f.receivedAt, time.Now())
	var beforeUndo func()
	if activity["type"] == "Undo" {
		beforeUndo, f.beforeUndo = f.beforeUndo, nil
	}
	f.mu.Unlock()
	if beforeUndo != nil {
		beforeUndo()
	}

	f.mu.Lock()
	status := http.StatusAccepted
	sendAccept := false
	lateAcceptOf := ""
	var afterUndo func()
	switch activity["type"] {
	case "Follow":
		if f.followOutage != 0 {
			status = f.followOutage
			break
		}
		if f.followStatus != 0 {
			status = f.followStatus
		}
		if !f.members[actor] {
			f.members[actor] = true
			if f.dropNextAccept {
				f.dropNextAccept = false
			} else {
				sendAccept = true
			}
		}
	case "Undo":
		if f.undoOutage != 0 {
			status = f.undoOutage
			break
		}
		if inner, ok := activity["object"].(map[string]any); ok && inner["type"] == "Follow" {
			delete(f.members, actor)
		}
		afterUndo = f.afterUndo
		if f.acceptDuringUndo {
			f.acceptDuringUndo = false
			for i := len(f.received) - 1; i >= 0; i-- {
				if f.received[i]["type"] == "Follow" {
					lateAcceptOf, _ = f.received[i]["id"].(string)
					break
				}
			}
		}
	}
	f.sequence++
	n := f.sequence
	f.mu.Unlock()

	if sendAccept {
		followID, _ := activity["id"].(string)
		if err := f.deliverAccept(followID, n); err != nil {
			f.fail(err)
		}
	}
	if lateAcceptOf != "" {
		if err := f.deliverAccept(lateAcceptOf, n); err != nil {
			f.fail(err)
		}
	}
	if afterUndo != nil {
		afterUndo()
	}
	w.WriteHeader(status)
}

// deliverAccept POSTs the peer's Accept of followID to the bridge inbox,
// signed by the Group, and processes the queue before returning.
func (f *peerFollowFake) deliverAccept(followID string, n int) error {
	var accept map[string]any
	if err := json.Unmarshal(f.accept, &accept); err != nil {
		return fmt.Errorf("fake inbox: parse accept fixture: %w", err)
	}
	accept["id"] = fmt.Sprintf("%s-%d", accept["id"], n)
	accept["object"].(map[string]any)["id"] = followID
	code, err := deliverSigned(f.h.router, "/inbox", f.group, accept)
	if err != nil {
		return fmt.Errorf("fake inbox: deliver accept: %w", err)
	}
	if code != http.StatusAccepted {
		return fmt.Errorf("fake inbox: bridge answered the accept %d", code)
	}
	for f.h.queue.processNext(context.Background()) {
	}
	return nil
}

// receivedTypes is the type of every activity the fake inbox received, in
// order.
func (f *peerFollowFake) receivedTypes() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	types := make([]string, 0, len(f.received))
	for _, activity := range f.received {
		kind, _ := activity["type"].(string)
		types = append(types, kind)
	}
	return types
}

// arrivalGap is how long after the i-th received activity the j-th arrived.
func (f *peerFollowFake) arrivalGap(i, j int) time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.receivedAt[j].Sub(f.receivedAt[i])
}

// isMember reports whether the peer holds actor's membership.
func (f *peerFollowFake) isMember(actor string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.members[actor]
}

func (f *peerFollowFake) receivedActivity(i int) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.received[i]
}

// acceptFollow delivers, from the test goroutine, the peer's Accept of the
// i-th activity the fake received: the Follow whose Accept dropNextAccept
// lost, arriving late.
func (f *peerFollowFake) acceptFollow(t *testing.T, i int) {
	t.Helper()
	followID, _ := f.receivedActivity(i)["id"].(string)
	require.NotEmpty(t, followID, "activity %d carries an id", i)
	f.mu.Lock()
	f.sequence++
	n := f.sequence
	f.mu.Unlock()
	require.NoError(t, f.deliverAccept(followID, n))
}

// newPeerFollowRetrier is a FollowRetrier over the harness that re-sends every
// pending Follow on its next sweep.
func newPeerFollowRetrier(t *testing.T, h *harness) *FollowRetrier {
	t.Helper()
	retrier, err := NewFollowRetrier(FollowRetrierOptions{
		Client:      h.client,
		Communities: h.communities,
		Service:     h.service,
		ResendAfter: time.Nanosecond,
		MaxAttempts: 5,
	})
	require.NoError(t, err)
	return retrier
}

func (f *peerFollowFake) assertNoErrors(t *testing.T) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	assert.Empty(t, f.errs, "the fake peer inbox recorded failures")
}

// piefedAcceptDuringFollowPost: PieFed in debug mode POSTs the Accept of a
// non-member's Follow before it answers the Follow POST (piefed
// routes.py:728-733, 942-959), and never re-Accepts a Follow from an existing
// member (routes.py:942-943).
func piefedAcceptDuringFollowPost(t *testing.T) {
	p := piefedPeer
	t.Run("accept_before_post_answers", func(t *testing.T) {
		h := newHarness(t)
		ctx := context.Background()
		fake := newPeerFollowFake(t, h, p)
		backfill := newBackfill(t, h, 50)
		h.useBackfill(backfill)
		servePeerOutbox(t, h, p, p.outboxFixtureName())

		rec := h.adminRequest(http.MethodPost, "/admin/communities", map[string]any{"community": piefedGroupID})
		assert.True(t, rec.Code >= 200 && rec.Code < 300, "subscribe answered %d: %s", rec.Code, rec.Body.String())
		backfill.Wait()
		fake.assertNoErrors(t)

		community, err := h.communities.GetByAPGroupID(ctx, piefedGroupID)
		require.NoError(t, err)
		require.Equal(t, store.FollowStateAccepted, community.FollowState,
			"the Accept that arrived during the Follow POST must stand")
		assert.GreaterOrEqual(t, h.hitCountIRI(piefedOutbox), 1, "the accept must start a backfill that fetches the outbox")
		assert.NotNil(t, community.LastBackfillAt, "the triggered walk completes cleanly; log:\n%s", h.logs.String())
		for _, id := range []string{"https://piefed.test/post/44", "https://piefed.test/post/45"} {
			h.postRecord(t, id)
		}
	})

	t.Run("accept_then_post_fails", func(t *testing.T) {
		h := newHarness(t)
		fake := newPeerFollowFake(t, h, p)
		fake.configure(func(f *peerFollowFake) { f.followStatus = http.StatusInternalServerError })

		h.adminRequest(http.MethodPost, "/admin/communities", map[string]any{"community": piefedGroupID})
		fake.assertNoErrors(t)

		community, err := h.communities.GetByAPGroupID(context.Background(), piefedGroupID)
		require.NoError(t, err)
		assert.Equal(t, store.FollowStateAccepted, community.FollowState,
			"an Accept that landed before the Follow POST failed must stand")
	})

	// Guard for the reordered pending write: a Follow the peer never took
	// leaves no pending subscription behind.
	t.Run("post_fails_no_accept", func(t *testing.T) {
		h := newHarness(t)
		fake := newPeerFollowFake(t, h, p)
		fake.configure(func(f *peerFollowFake) { f.followOutage = http.StatusInternalServerError })

		rec := h.adminRequest(http.MethodPost, "/admin/communities", map[string]any{"community": piefedGroupID})
		assert.Equal(t, http.StatusBadGateway, rec.Code, rec.Body.String())
		fake.assertNoErrors(t)

		community, err := h.communities.GetByAPGroupID(context.Background(), piefedGroupID)
		require.NoError(t, err)
		assert.Equal(t, store.FollowStateNone, community.FollowState)
		list := h.adminRequest(http.MethodGet, "/admin/communities", nil)
		require.Equal(t, http.StatusOK, list.Code)
		assert.JSONEq(t, `{"communities":[]}`, list.Body.String())
	})

	t.Run("second_follow_never_accepted", func(t *testing.T) {
		h := newHarness(t)
		ctx := context.Background()
		fake := newPeerFollowFake(t, h, p)
		fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })

		rec := h.adminRequest(http.MethodPost, "/admin/communities", map[string]any{"community": piefedGroupID})
		require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
		community, err := h.communities.GetByAPGroupID(ctx, piefedGroupID)
		require.NoError(t, err)
		require.Equal(t, store.FollowStatePending, community.FollowState, "the first Accept was lost")

		retrier := newPeerFollowRetrier(t, h)
		retrier.Sweep(ctx)
		require.Equal(t, []string{"Follow", "Undo"}, fake.receivedTypes(),
			"the first re-send claim only withdraws the membership PieFed holds")
		requireFollowState(t, h, piefedGroupID, store.FollowStatePending, "the Undo claim leaves the row pending")
		retrier.Sweep(ctx)
		fake.assertNoErrors(t)

		require.Equal(t, []string{"Follow", "Undo", "Follow"}, fake.receivedTypes(),
			"the next claim follows afresh")
		undone := fake.receivedActivity(1)["object"].(map[string]any)
		assert.Equal(t, "Follow", undone["type"])
		assert.Equal(t, h.service.ID, undone["actor"])
		assert.Equal(t, piefedGroupID, undone["object"])

		community, err = h.communities.GetByAPGroupID(ctx, piefedGroupID)
		require.NoError(t, err)
		assert.Equal(t, store.FollowStateAccepted, community.FollowState)
	})
}

// subscribePeerAdmin subscribes to ref through POST /admin/communities and
// requires a success answer.
func subscribePeerAdmin(t *testing.T, h *harness, ref string) {
	t.Helper()
	rec := h.adminRequest(http.MethodPost, "/admin/communities", map[string]any{"community": ref})
	require.True(t, rec.Code >= 200 && rec.Code < 300, "subscribe answered %d: %s", rec.Code, rec.Body.String())
}

// requireFollowState reads groupIRI's community and requires its follow state.
func requireFollowState(t *testing.T, h *harness, groupIRI string, want store.FollowState, msg string) {
	t.Helper()
	community, err := h.communities.GetByAPGroupID(context.Background(), groupIRI)
	require.NoError(t, err)
	require.Equal(t, want, community.FollowState, msg)
}

// piefedResubscribeAfterLostUndo: an unsubscribe whose Undo{Follow} PieFed
// never processed leaves the bridge a member there (Undo removes the
// membership only when it is processed, piefed routes.py:1653-1676), and
// PieFed sends no Accept for a Follow from an existing member (routes.py:
// 942-943). The resubscribe's first Follow goes unanswered; the retrier's
// next claim withdraws the stale membership with Undo, the claim after it
// follows afresh, and PieFed Accepts it as a new member (routes.py:944-959).
func piefedResubscribeAfterLostUndo(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	fake := newPeerFollowFake(t, h, piefedPeer)

	// Subscribed and accepted: the Accept arrives after the subscribe returns.
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	subscribePeerAdmin(t, h, piefedGroupID)
	fake.acceptFollow(t, 0)
	requireFollowState(t, h, piefedGroupID, store.FollowStateAccepted, "the first subscription was accepted")

	// Unsubscribed while PieFed's inbox fails the Undo: the member stays.
	fake.configure(func(f *peerFollowFake) { f.undoOutage = http.StatusInternalServerError })
	rec := h.adminRequest(http.MethodDelete, "/admin/communities", map[string]any{"community": piefedGroupID})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	requireFollowState(t, h, piefedGroupID, store.FollowStateNone, "the unsubscribe clears local state")
	fake.configure(func(f *peerFollowFake) { f.undoOutage = 0 })

	subscribePeerAdmin(t, h, piefedGroupID)
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending,
		"PieFed does not Accept a Follow from a member it still holds")

	retrier := newPeerFollowRetrier(t, h)
	retrier.Sweep(ctx)
	require.Equal(t, []string{"Follow", "Undo", "Follow", "Undo"}, fake.receivedTypes(),
		"the retrier's first claim withdraws the stale membership")
	retrier.Sweep(ctx)
	fake.assertNoErrors(t)

	assert.Equal(t, []string{"Follow", "Undo", "Follow", "Undo", "Follow"}, fake.receivedTypes(),
		"the retrier's next claim follows afresh")
	community, err := h.communities.GetByAPGroupID(ctx, piefedGroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateAccepted, community.FollowState)
}

// pylovaDuplicateFollow: PyLova 0.3.0 Accepts a Follow only from a non-member
// and ignores a Follow from an existing member (pylova app/activitypub/
// routes.py:894-940, the Accept at :924-939 under `if not existing_member`).
// When the first Accept was lost, the operator's second subscribe of the
// pending community withdraws the membership with Undo{Follow} and follows
// afresh within that call, and PyLova Accepts the new member during the Follow
// POST.
func pylovaDuplicateFollow(t *testing.T) {
	h := newHarness(t)
	fake := newPeerFollowFake(t, h, pylovaPeer)
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	subscribePeerAdmin(t, h, pylovaGroupID)
	requireFollowState(t, h, pylovaGroupID, store.FollowStatePending, "the first Accept was lost")

	subscribePeerAdmin(t, h, pylovaGroupID)
	fake.assertNoErrors(t)

	require.Equal(t, []string{"Follow", "Undo", "Follow"}, fake.receivedTypes(),
		"the second subscribe withdraws the membership PyLova holds, then follows afresh")
	undone := fake.receivedActivity(1)["object"].(map[string]any)
	assert.Equal(t, "Follow", undone["type"])
	assert.Equal(t, h.service.ID, undone["actor"])
	assert.Equal(t, pylovaGroupID, undone["object"])
	community, err := h.communities.GetByAPGroupID(context.Background(), pylovaGroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateAccepted, community.FollowState)
}

// piefedMixedCaseGroupID is the tidetest community spelled as an operator
// might paste it.
const piefedMixedCaseGroupID = "https://piefed.test/c/TideTest"

// piefedMixedCaseGroup is PieFed's Group document for GET /c/TideTest: the
// lookup lowercases the name (piefed routes.py:491) but the document echoes
// the requested case in id, preferredUsername, inbox, outbox, followers,
// moderators, featured, attributedTo and url (routes.py:498-522), and in
// publicKey id/owner (routes.py:523-527, set by serveActorDoc). The shared
// inbox and everything else are unchanged.
func piefedMixedCaseGroup(t *testing.T) map[string]any {
	t.Helper()
	doc := piefedFixture(t, "actor_group.json")
	doc["id"] = piefedMixedCaseGroupID
	doc["preferredUsername"] = "TideTest"
	doc["inbox"] = piefedMixedCaseGroupID + "/inbox"
	doc["outbox"] = piefedMixedCaseGroupID + "/outbox"
	doc["followers"] = piefedMixedCaseGroupID + "/followers"
	doc["moderators"] = piefedMixedCaseGroupID + "/moderators"
	doc["featured"] = piefedMixedCaseGroupID + "/featured"
	doc["attributedTo"] = piefedMixedCaseGroupID + "/moderators"
	doc["url"] = piefedMixedCaseGroupID
	return doc
}

// servePiefedWebfinger answers piefed.test's WebFinger as PieFed does for the
// tidetest community (piefed routes.py:73-160): the name is matched
// case-insensitively, the subject echoes the requested name, and every link
// href is the community's public_url(), the lowercase /c/tidetest. A resource
// naming anything else is answered 404.
func servePiefedWebfinger(h *harness) {
	h.mux.HandleFunc("GET piefed.test/.well-known/webfinger", func(w http.ResponseWriter, r *http.Request) {
		resource := r.URL.Query().Get("resource")
		var name string
		if account, ok := strings.CutPrefix(resource, "acct:"); ok {
			name, _, _ = strings.Cut(account, "@")
		} else {
			name = resource[strings.LastIndex(resource, "/")+1:]
		}
		if !strings.EqualFold(name, "tidetest") {
			http.NotFound(w, r)
			return
		}
		body, err := json.Marshal(map[string]any{
			"subject": "acct:" + name + "@piefed.test",
			"aliases": []string{piefedGroupID},
			"links": []map[string]any{
				{"rel": "http://webfinger.net/rel/profile-page", "type": "text/html", "href": piefedGroupID},
				{
					"rel": "self", "type": "application/activity+json", "href": piefedGroupID,
					"properties": map[string]any{"https://www.w3.org/ns/activitystreams#type": "Group"},
				},
				{"rel": "https://w3id.org/fep/3b86/Follow", "template": "{object}/subscribe"},
			},
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/jrd+json")
		_, _ = w.Write(body)
	})
}

// piefedMixedCaseIRI: an operator subscribes with the community IRI spelled
// /c/TideTest. PieFed serves the Group under the requested case (piefed
// routes.py:480-527) with the same key as /c/tidetest, but signs and names
// everything it sends with community.public_url(), the lowercase /c/tidetest
// (models.py:822-824): the Accept's actor and inner object (routes.py:
// 950-959), the Announce's actor and its keyId <public_url>#main-key. The
// community is bridged once, accepted, and the announced post lands in it.
// Which spelling the bridge stores is not asserted.
func piefedMixedCaseIRI(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	fake := newPeerFollowFake(t, h, piefedPeer)
	h.serveActorDoc(piefedMixedCaseGroupID, piefedMixedCaseGroup(t), &fake.group.key.PublicKey)
	servePiefedWebfinger(h)
	h.newRemoteActor(piefedAliceID, piefedFixture(t, "actor_person.json"))

	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	subscribePeerAdmin(t, h, piefedMixedCaseGroupID)
	require.Equal(t, []string{"Follow"}, fake.receivedTypes(), "the subscribe sends one Follow")
	fake.acceptFollow(t, 0)
	require.Equal(t, http.StatusAccepted, h.deliver(fake.group, piefedFixture(t, "in_announce_create_page_link.json")))
	h.drain()
	fake.assertNoErrors(t)

	rows, err := h.db.QueryContext(ctx, `SELECT did, follow_state FROM communities WHERE instance = $1`, "piefed.test")
	require.NoError(t, err)
	type bridged struct{ did, state string }
	var communities []bridged
	for rows.Next() {
		var c bridged
		require.NoError(t, rows.Scan(&c.did, &c.state))
		communities = append(communities, c)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Len(t, communities, 1, "the community is bridged once")
	assert.Equal(t, "accepted", communities[0].state, "PieFed's Accept from /c/tidetest accepts the subscription")
	_, record := h.postRecord(t, piefedLinkPost)
	assert.Equal(t, communities[0].did, record["community"], "the announced post lands in the bridged community")
}

// listedCommunities is a CommunityLister answering each host with a fixed
// list of community actor ids, all on one page.
type listedCommunities map[string][]string

func (l listedCommunities) ListCommunities(_ context.Context, host string, _ ListingPosition) CommunityListing {
	return CommunityListing{ActorIDs: l[host], Next: firstListingPosition}
}

// piefedAcceptDuringFollowPostInstance: the communities.yaml instance entry
// for piefed.test subscribes each listed community through the same subscribe
// as the admin API, so PieFed's Accept POSTed before it answers the Follow
// (piefed routes.py:728-733, 942-959) must stand on this path too, and start
// the outbox backfill.
func piefedAcceptDuringFollowPostInstance(t *testing.T) {
	p := piefedPeer
	h := newHarness(t)
	ctx := context.Background()
	fake := newPeerFollowFake(t, h, p)
	backfill := newBackfill(t, h, 50)
	h.useBackfill(backfill)
	servePeerOutbox(t, h, p, p.outboxFixtureName())

	reconciler, err := NewFollowReconciler(FollowReconcilerOptions{
		Admin: h.admin, Path: writeFollowList(t, instanceFollowList("piefed.test")), Backfill: h.backfills,
		Lister: listedCommunities{"piefed.test": {piefedGroupID}}, Posts: noPostsReader{}, Budget: unlimitedBudget(t),
		IDWalks: noIDWalks{}, IDReader: noIDReader{}, OriginStats: noOriginStats{},
	})
	require.NoError(t, err)
	result, err := reconciler.Sweep(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{piefedGroupID}, result.Subscribed, "failed: %v", result.Failed)
	backfill.Wait()
	fake.assertNoErrors(t)

	community, err := h.communities.GetByAPGroupID(ctx, piefedGroupID)
	require.NoError(t, err)
	require.Equal(t, store.FollowStateAccepted, community.FollowState,
		"the Accept that arrived during the listed add's Follow POST must stand")
	assert.GreaterOrEqual(t, h.hitCountIRI(piefedOutbox), 1, "the accept must start a backfill that fetches the outbox")
	assert.NotNil(t, community.LastBackfillAt, "the triggered walk completes cleanly; log:\n%s", h.logs.String())
}

// sweepUntilAccepted runs up to sweeps retrier sweeps, stopping once groupIRI
// is accepted.
func sweepUntilAccepted(t *testing.T, h *harness, retrier *FollowRetrier, groupIRI string, sweeps int) {
	t.Helper()
	ctx := context.Background()
	for range sweeps {
		retrier.Sweep(ctx)
		community, err := h.communities.GetByAPGroupID(ctx, groupIRI)
		require.NoError(t, err)
		if community.FollowState == store.FollowStateAccepted {
			return
		}
	}
}

// TestFollowRetrierAcceptDuringUndoStaysRetryable: the retrier's Undo claim
// withdraws a membership whose Accept was lost, and that late Accept reaches
// the bridge while the Undo POST is open. The row must not become accepted
// (the peer no longer holds the membership the Accept was for): it stays
// pending with its attempt count unchanged, and later claims follow again
// until the peer Accepts.
func TestFollowRetrierAcceptDuringUndoStaysRetryable(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	fake := newPeerFollowFake(t, h, piefedPeer)
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	subscribePeerAdmin(t, h, piefedGroupID)
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending, "the first Accept was lost")

	fake.configure(func(f *peerFollowFake) { f.acceptDuringUndo = true })
	retrier := newPeerFollowRetrier(t, h)
	retrier.Sweep(ctx)
	require.Equal(t, []string{"Follow", "Undo"}, fake.receivedTypes(), "the claim sends only the Undo")
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending,
		"an Accept for the membership the Undo withdrew must not make the row accepted")
	requireFollowAttempts(t, h, piefedGroupID, 2, "the late Accept consumes no attempt")

	sweepUntilAccepted(t, h, retrier, piefedGroupID, 3)
	fake.assertNoErrors(t)
	types := fake.receivedTypes()
	assert.Equal(t, "Follow", types[len(types)-1], "a later claim follows again; got %v", types)
	requireFollowState(t, h, piefedGroupID, store.FollowStateAccepted, "the fresh Follow is Accepted")
}

// TestSubscribeAcceptDuringUndoThenFollowFails is the operator re-subscribe of
// a pending community whose Accept was lost: the late Accept lands while the
// Undo{Follow} POST is open (after the Undo withdrew that membership), and the
// Follow that follows fails. The subscribe answers 502 and the row must stay
// pending, so the retrier can claim it and follow again; left accepted, nothing
// would ever recover a subscription the peer no longer holds.
func TestSubscribeAcceptDuringUndoThenFollowFails(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	fake := newPeerFollowFake(t, h, piefedPeer)
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	subscribePeerAdmin(t, h, piefedGroupID)
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending, "the first Accept was lost")

	fake.configure(func(f *peerFollowFake) {
		f.acceptDuringUndo = true
		f.followOutage = http.StatusInternalServerError
	})
	rec := h.adminRequest(http.MethodPost, "/admin/communities", map[string]any{"community": piefedGroupID})
	assert.Equal(t, http.StatusBadGateway, rec.Code, rec.Body.String())
	require.Equal(t, []string{"Follow", "Undo", "Follow"}, fake.receivedTypes())
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending,
		"the failed re-subscribe leaves the row pending, not accepted without a membership")
	requireFollowAttempts(t, h, piefedGroupID, 1,
		"the re-subscribe restarts the budget at attempt 1, and the late Accept consumes no attempt")
	claimed, err := h.communities.ClaimStalePendingFollows(ctx, time.Now().Add(time.Minute), 5)
	require.NoError(t, err)
	require.Len(t, claimed, 1, "the row is claimable by the retrier")

	fake.configure(func(f *peerFollowFake) { f.followOutage = 0 })
	sweepUntilAccepted(t, h, newPeerFollowRetrier(t, h), piefedGroupID, 3)
	fake.assertNoErrors(t)
	requireFollowState(t, h, piefedGroupID, store.FollowStateAccepted, "a retrier Follow is Accepted")
}

// TestSubscribeWaitsBetweenUndoAndFollow: outside debug mode PieFed and PyLova
// queue each inbox POST on celery (piefed routes.py:728-731), so an Undo and a
// Follow sent back to back can be processed in either order. A re-subscribe
// of a pending community sends the Follow FollowAfterUndoDelay after the Undo.
func TestSubscribeWaitsBetweenUndoAndFollow(t *testing.T) {
	const delay = 50 * time.Millisecond
	h := newHarness(t)
	fake := newPeerFollowFake(t, h, piefedPeer)
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	subscribePeerAdmin(t, h, piefedGroupID)

	opts := h.adminOptions()
	opts.FollowAfterUndoDelay = delay
	admin, err := NewAdmin(opts)
	require.NoError(t, err)
	community, err := admin.subscribe(context.Background(), piefedGroupID, store.FollowProvenanceManual, false)
	require.NoError(t, err)
	fake.assertNoErrors(t)

	require.Equal(t, []string{"Follow", "Undo", "Follow"}, fake.receivedTypes())
	assert.GreaterOrEqual(t, fake.arrivalGap(1, 2), delay, "the Follow waits the configured delay after the Undo")
	assert.Equal(t, store.FollowStateAccepted, community.FollowState)
}

// moveOffPriorBeforePending flips the community to accepted just before
// subscribe's conditional pending write, as an Accept (or a concurrent
// subscribe) landing between subscribe's read and its write would.
type moveOffPriorBeforePending struct {
	store.Communities

	groupID string
}

func (c moveOffPriorBeforePending) SetFollowPendingIf(ctx context.Context, id string, from store.FollowState, followActivityID string, provenance store.FollowProvenance) (bool, error) {
	if id == c.groupID && from != store.FollowStateAccepted {
		if err := c.SetFollowState(ctx, id, store.FollowStateAccepted); err != nil {
			return false, err
		}
	}
	return c.Communities.SetFollowPendingIf(ctx, id, from, followActivityID, provenance)
}

// TestSubscribeDoesNotClobberAMovedRow: subscribe's pending write is
// conditional on the state it read. When the row moved off that state before
// the write, subscribe sends nothing and answers with the current row.
func TestSubscribeDoesNotClobberAMovedRow(t *testing.T) {
	h := newHarness(t)
	fake := newPeerFollowFake(t, h, piefedPeer)
	opts := h.adminOptions()
	opts.Communities = moveOffPriorBeforePending{Communities: h.communities, groupID: piefedGroupID}
	admin, err := NewAdmin(opts)
	require.NoError(t, err)

	community, err := admin.subscribe(context.Background(), piefedGroupID, store.FollowProvenanceManual, false)
	require.NoError(t, err)
	fake.assertNoErrors(t)
	assert.Empty(t, fake.receivedTypes(), "nothing is sent for a row that moved off the state subscribe read")
	assert.Equal(t, store.FollowStateAccepted, community.FollowState)
	requireFollowState(t, h, piefedGroupID, store.FollowStateAccepted, "the moved row is not clobbered")
}

// requireFollowAttempts reads groupIRI's community and requires its
// follow_attempts.
func requireFollowAttempts(t *testing.T, h *harness, groupIRI string, want int, msg string) {
	t.Helper()
	community, err := h.communities.GetByAPGroupID(context.Background(), groupIRI)
	require.NoError(t, err)
	require.Equal(t, want, community.FollowAttempts, msg)
}

// TestFollowRetrierStaleAcceptAfterWithdraw: the Accept for a Follow the
// retrier's Undo claim withdrew arrives after the claim finished, as it can
// from a peer that queues inbox POSTs (piefed routes.py:728-731). The peer no
// longer holds that membership, so the Accept must not make the row accepted;
// the next claim follows afresh, and that Follow's Accept is the one that
// counts.
func TestFollowRetrierStaleAcceptAfterWithdraw(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	fake := newPeerFollowFake(t, h, piefedPeer)
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	subscribePeerAdmin(t, h, piefedGroupID)
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending, "the first Accept was lost")

	retrier := newPeerFollowRetrier(t, h)
	retrier.Sweep(ctx)
	require.Equal(t, []string{"Follow", "Undo"}, fake.receivedTypes(), "the claim sends only the Undo")

	fake.acceptFollow(t, 0)
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending,
		"an Accept for the Follow the Undo withdrew must not make the row accepted")

	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	retrier.Sweep(ctx)
	require.Equal(t, []string{"Follow", "Undo", "Follow"}, fake.receivedTypes(), "the next claim follows afresh")
	assert.NotEqual(t, fake.receivedActivity(0)["id"], fake.receivedActivity(2)["id"],
		"the fresh Follow has a new activity id")
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending, "the fresh Follow's Accept was lost")

	fake.acceptFollow(t, 2)
	fake.assertNoErrors(t)
	requireFollowState(t, h, piefedGroupID, store.FollowStateAccepted, "the Accept of the fresh Follow counts")
}

// TestFollowRetrierAcceptDuringFourthAttemptUndo: with the default budget of
// five, the Accept for attempt 3's Follow lands while attempt 4's Undo POST is
// open. The Accept must consume no attempt and move no schedule: the row stays
// pending at four attempts and the fifth claim sends a Follow without operator
// action.
func TestFollowRetrierAcceptDuringFourthAttemptUndo(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	fake := newPeerFollowFake(t, h, piefedPeer)
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	subscribePeerAdmin(t, h, piefedGroupID)

	retrier := newPeerFollowRetrier(t, h)
	retrier.Sweep(ctx) // attempt 2: Undo
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	retrier.Sweep(ctx) // attempt 3: Follow, its Accept lost
	require.Equal(t, []string{"Follow", "Undo", "Follow"}, fake.receivedTypes())
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending, "attempt 3's Accept was lost")

	fake.configure(func(f *peerFollowFake) { f.acceptDuringUndo = true })
	retrier.Sweep(ctx) // attempt 4: Undo, attempt 3's Accept lands during it
	require.Equal(t, []string{"Follow", "Undo", "Follow", "Undo"}, fake.receivedTypes())
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending,
		"an Accept for the Follow the Undo withdrew must not make the row accepted")
	requireFollowAttempts(t, h, piefedGroupID, 4, "the late Accept consumes no attempt")

	retrier.Sweep(ctx) // attempt 5: Follow
	fake.assertNoErrors(t)
	require.Equal(t, []string{"Follow", "Undo", "Follow", "Undo", "Follow"}, fake.receivedTypes(),
		"the fifth claim follows without operator action")
	requireFollowState(t, h, piefedGroupID, store.FollowStateAccepted, "the fifth attempt's Follow is Accepted")
}

// requireAcceptedHasMembership requires that the row is accepted only while
// the peer holds the bridge's membership: an accepted row without one is never
// revisited by subscribe or the retrier.
func requireAcceptedHasMembership(t *testing.T, h *harness, fake *peerFollowFake, groupIRI string) {
	t.Helper()
	community, err := h.communities.GetByAPGroupID(context.Background(), groupIRI)
	require.NoError(t, err)
	if community.FollowState == store.FollowStateAccepted {
		require.True(t, fake.isMember(h.service.ID), "the row is accepted but the peer holds no membership")
	}
}

// TestSubscribeCancelledDuringDelayStillFollows is the operator re-subscribe
// of a pending community whose Accept was lost: the late Accept lands while
// the Undo{Follow} POST is open, then the request is cancelled during
// FollowAfterUndoDelay. The attempt is already consumed, so the cancel must
// not abandon the protocol: the Follow still goes out after the delay and its
// Accept makes the row accepted, with the peer holding the membership.
func TestSubscribeCancelledDuringDelayStillFollows(t *testing.T) {
	const delay = 300 * time.Millisecond
	h := newHarness(t)
	fake := newPeerFollowFake(t, h, piefedPeer)
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	subscribePeerAdmin(t, h, piefedGroupID)
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending, "the first Accept was lost")

	opts := h.adminOptions()
	opts.FollowAfterUndoDelay = delay
	admin, err := NewAdmin(opts)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fake.configure(func(f *peerFollowFake) {
		f.acceptDuringUndo = true
		f.afterUndo = func() { time.AfterFunc(50*time.Millisecond, cancel) }
	})
	community, err := admin.subscribe(ctx, piefedGroupID, store.FollowProvenanceManual, false)
	fake.assertNoErrors(t)
	require.Equal(t, []string{"Follow", "Undo", "Follow"}, fake.receivedTypes(),
		"the Follow goes out after a cancel during the delay")
	require.NoError(t, err, "the detached Follow was delivered")
	assert.Equal(t, store.FollowStateAccepted, community.FollowState)
	requireFollowState(t, h, piefedGroupID, store.FollowStateAccepted, "the fresh Follow is Accepted")
	requireAcceptedHasMembership(t, h, fake, piefedGroupID)
}

// cancelOnRecordFollow cancels the subscribe's context when the re-subscribe
// records its outstanding Follow, which happens after FollowAfterUndoDelay
// and just before the Follow is sent.
type cancelOnRecordFollow struct {
	store.Communities

	cancel context.CancelFunc
}

func (c cancelOnRecordFollow) SetPendingFollowActivity(ctx context.Context, id, followActivityID string) (bool, error) {
	if followActivityID != "" {
		c.cancel()
	}
	return c.Communities.SetPendingFollowActivity(ctx, id, followActivityID)
}

// TestSubscribeCancelledAtLastAttemptStillFollows: an operator re-subscribe of
// a pending community at four attempts restarts the retry budget at attempt 1.
// A cancel after the delay, just before the Follow send, must not leave the
// row pending with no Follow out: the Follow reaches the peer and its Accept
// makes the row accepted.
func TestSubscribeCancelledAtLastAttemptStillFollows(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	fake := newPeerFollowFake(t, h, piefedPeer)
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	subscribePeerAdmin(t, h, piefedGroupID)
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending, "the first Accept was lost")
	_, err := h.db.ExecContext(ctx, `UPDATE communities SET follow_attempts = $2 WHERE ap_group_id = $1`, piefedGroupID, 4)
	require.NoError(t, err)

	subscribeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	opts := h.adminOptions()
	opts.FollowAfterUndoDelay = 10 * time.Millisecond
	opts.Communities = cancelOnRecordFollow{Communities: h.communities, cancel: cancel}
	admin, err := NewAdmin(opts)
	require.NoError(t, err)
	community, err := admin.subscribe(subscribeCtx, piefedGroupID, store.FollowProvenanceManual, false)
	fake.assertNoErrors(t)
	require.Equal(t, []string{"Follow", "Undo", "Follow"}, fake.receivedTypes(),
		"the last attempt's Follow reaches the peer despite the cancel")
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateAccepted, community.FollowState)
	requireFollowAttempts(t, h, piefedGroupID, 1, "the re-subscribe restarts the budget at attempt 1")
	requireFollowState(t, h, piefedGroupID, store.FollowStateAccepted, "the last Follow is Accepted")
	requireAcceptedHasMembership(t, h, fake, piefedGroupID)
}

// TestRetrierUndoInFlightDuringResubscribe: the retrier's Undo claim clears
// the outstanding Follow and POSTs its Undo{Follow}; while that Undo is still
// on its way to the peer, the operator re-subscribes the same pending row. The
// re-subscribe must wait for the retrier's send: had it sent its own Undo and
// Follow and been Accepted first, the retrier's late Undo would remove the
// membership under an accepted row that nothing revisits.
func TestRetrierUndoInFlightDuringResubscribe(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	fake := newPeerFollowFake(t, h, piefedPeer)
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	subscribePeerAdmin(t, h, piefedGroupID)
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending, "the first Accept was lost")

	undoArrived := make(chan struct{})
	releaseUndo := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseUndo) }) }
	defer release()
	fake.configure(func(f *peerFollowFake) {
		f.beforeUndo = func() {
			close(undoArrived)
			<-releaseUndo
		}
	})
	retrier := newPeerFollowRetrier(t, h)
	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		retrier.Sweep(ctx)
	}()
	select {
	case <-undoArrived:
	case <-time.After(10 * time.Second):
		t.Fatal("the retrier's Undo never reached the peer")
	}
	requireFollowAttempts(t, h, piefedGroupID, 2, "the retrier claimed an Undo step")

	opts := h.adminOptions()
	opts.FollowAfterUndoDelay = 10 * time.Millisecond
	admin, err := NewAdmin(opts)
	require.NoError(t, err)
	type subscribeResult struct {
		community *store.Community
		err       error
	}
	subscribed := make(chan subscribeResult, 1)
	go func() {
		community, err := admin.subscribe(ctx, piefedGroupID, store.FollowProvenanceManual, false)
		subscribed <- subscribeResult{community, err}
	}()
	var result subscribeResult
	finishedEarly := false
	select {
	case result = <-subscribed:
		finishedEarly = true
	case <-time.After(500 * time.Millisecond):
	}
	sentDuringUndo := fake.receivedTypes()
	release()
	if !finishedEarly {
		select {
		case result = <-subscribed:
		case <-time.After(10 * time.Second):
			t.Fatal("the re-subscribe never finished")
		}
	}
	<-sweepDone
	fake.assertNoErrors(t)

	requireAcceptedHasMembership(t, h, fake, piefedGroupID)
	assert.Equal(t, []string{"Follow", "Undo"}, sentDuringUndo,
		"the re-subscribe sends nothing while the retrier's Undo is in flight")
	require.NoError(t, result.err)
	assert.Equal(t, []string{"Follow", "Undo", "Undo", "Follow"}, fake.receivedTypes(),
		"the re-subscribe withdraws and follows after the retrier's Undo")
	requireFollowState(t, h, piefedGroupID, store.FollowStateAccepted, "the re-subscribe's Follow is Accepted")
}

// pauseFirstLock blocks the first LockSubscription call until resume is
// closed, after closing entered: it holds a retrier claim between the claim
// UPDATE and the lock, where an operator re-subscribe can supersede it.
type pauseFirstLock struct {
	store.Communities

	once    *sync.Once
	entered chan struct{}
	resume  chan struct{}
}

func (c pauseFirstLock) LockSubscription(ctx context.Context, id string) (func() error, error) {
	c.once.Do(func() {
		close(c.entered)
		<-c.resume
	})
	return c.Communities.LockSubscription(ctx, id)
}

// runClaimSupersededByResubscribe claims the row at priorAttempts+1 with the
// retrier and holds that claim before it takes the subscription lock, while an
// operator re-subscribe restarts the budget at attempt 1, sends Undo then Follow, and
// loses that Follow's Accept. It then resumes the claim and returns the fake
// and the re-subscribe's recorded Follow id.
func runClaimSupersededByResubscribe(t *testing.T, priorAttempts int) (*harness, *peerFollowFake, string) {
	t.Helper()
	h := newHarness(t)
	ctx := context.Background()
	fake := newPeerFollowFake(t, h, piefedPeer)
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	subscribePeerAdmin(t, h, piefedGroupID)
	requireFollowState(t, h, piefedGroupID, store.FollowStatePending, "the first Accept was lost")
	_, err := h.db.ExecContext(ctx, `UPDATE communities SET follow_attempts = $2 WHERE ap_group_id = $1`,
		piefedGroupID, priorAttempts)
	require.NoError(t, err)

	paused := pauseFirstLock{
		Communities: h.communities,
		once:        &sync.Once{},
		entered:     make(chan struct{}),
		resume:      make(chan struct{}),
	}
	var resumeOnce sync.Once
	resume := func() { resumeOnce.Do(func() { close(paused.resume) }) }
	defer resume()
	retrier, err := NewFollowRetrier(FollowRetrierOptions{
		Client:      h.client,
		Communities: paused,
		Service:     h.service,
		ResendAfter: time.Nanosecond,
		MaxAttempts: 5,
	})
	require.NoError(t, err)
	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		retrier.Sweep(ctx)
	}()
	select {
	case <-paused.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the retrier never reached the subscription lock")
	}
	requireFollowAttempts(t, h, piefedGroupID, priorAttempts+1, "the retrier claimed the row")

	opts := h.adminOptions()
	opts.FollowAfterUndoDelay = 10 * time.Millisecond
	admin, err := NewAdmin(opts)
	require.NoError(t, err)
	fake.configure(func(f *peerFollowFake) { f.dropNextAccept = true })
	community, err := admin.subscribe(ctx, piefedGroupID, store.FollowProvenanceManual, false)
	require.NoError(t, err)
	require.Equal(t, store.FollowStatePending, community.FollowState, "the re-subscribe's Accept was lost")
	require.Equal(t, []string{"Follow", "Undo", "Follow"}, fake.receivedTypes())
	requireFollowAttempts(t, h, piefedGroupID, 1, "the re-subscribe restarts the budget at attempt 1")
	resubscribeFollow, _ := fake.receivedActivity(2)["id"].(string)
	require.NotEmpty(t, resubscribeFollow)

	resume()
	select {
	case <-sweepDone:
	case <-time.After(10 * time.Second):
		t.Fatal("the resumed claim never finished")
	}
	return h, fake, resubscribeFollow
}

// TestRetrierClaimSupersededByResubscribe: a retrier claim taken before an
// operator re-subscribe, but locking only after it, is stale. Resumed, it must
// send nothing and leave the re-subscribe's Follow recorded, so that Follow's
// Accept still counts: a stale Undo claim would withdraw the membership the
// re-subscribe requested at the last attempt, and a stale Follow claim would
// replace the recorded Follow with its own.
func TestRetrierClaimSupersededByResubscribe(t *testing.T) {
	for name, priorAttempts := range map[string]int{
		"undo claim at attempt 4":   3,
		"follow claim at attempt 3": 2,
	} {
		t.Run(name, func(t *testing.T) {
			h, fake, resubscribeFollow := runClaimSupersededByResubscribe(t, priorAttempts)
			assert.Equal(t, []string{"Follow", "Undo", "Follow"}, fake.receivedTypes(),
				"the superseded claim sends nothing")
			community, err := h.communities.GetByAPGroupID(context.Background(), piefedGroupID)
			require.NoError(t, err)
			assert.Equal(t, resubscribeFollow, community.FollowActivityID,
				"the re-subscribe's Follow stays recorded")

			fake.acceptFollow(t, 2)
			fake.assertNoErrors(t)
			requireFollowState(t, h, piefedGroupID, store.FollowStateAccepted,
				"the late Accept of the re-subscribe's Follow counts")
			requireAcceptedHasMembership(t, h, fake, piefedGroupID)
		})
	}
}
