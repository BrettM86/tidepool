package outbound

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// Lemmy 0.19.20 outbound rows (docs/PRD_PEER_INTEROP_TESTS.md §1.4).
// Upstream source: ~/Code/lemmy at tag 0.19.20 (e9d49b7).

// The Lemmy 0.19 community the row delivers into, and its shared inbox.
const (
	l019Host         = "lemmy019.test"
	l019CommunityAPI = "https://lemmy019.test/c/tech"
	l019Inbox        = "https://lemmy019.test/inbox"
)

// lemmy019Instance answers POST /inbox like Lemmy 0.19.20 for the one rule
// the row is about, the received-activity dedupe: each activity's receive
// first calls ReceivedActivity::create (crates/apub/src/lib.rs:206-214), which
// records the id or, for an id already recorded, fails with
// DatabaseError(UniqueViolation, "") (crates/db_schema/src/impls/activity.rs:
// 54-62), answered as 400 + err_dedupe_unknown_unique_violation.json
// (crates/utils/src/error.rs:201-213, :232-246). A Note must reply to a Page
// the instance accepted (the parent fetch is not modelled), and signatures are
// not checked here: the row's subject is the answer to a redelivery.
// answerLost lists the POST numbers, from 1, whose activity is recorded and
// processed but whose answer is lost (the connection is aborted).
type lemmy019Instance struct {
	dedupeBody []byte
	answerLost map[int]bool

	mu       sync.Mutex
	posts    int
	order    []string
	received map[string]bool
	known    map[string]bool
}

func (l *lemmy019Instance) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/inbox" {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var activity struct {
		ID     string `json:"id"`
		Type   string `json:"type"`
		Object struct {
			ID        string `json:"id"`
			Type      string `json:"type"`
			InReplyTo string `json:"inReplyTo"`
		} `json:"object"`
	}
	if err := json.Unmarshal(body, &activity); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	l.mu.Lock()
	l.posts++
	n := l.posts
	l.order = append(l.order, activity.ID)
	duplicate := l.received[activity.ID]
	l.received[activity.ID] = true
	knownParent := activity.Object.Type != "Note" || l.known[activity.Object.InReplyTo]
	if !duplicate && knownParent && activity.Object.Type == "Page" {
		l.known[activity.Object.ID] = true
	}
	l.mu.Unlock()

	switch {
	case duplicate:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write(l.dedupeBody)
	case !knownParent:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"couldnt_find_object"}`))
	case l.answerLost[n]:
		panic(http.ErrAbortHandler) // processed; the connection drops unanswered
	default:
		w.WriteHeader(http.StatusOK)
	}
}

func (l *lemmy019Instance) ids() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.order...)
}

// lemmy019OutboundDuplicate (B1, G2). The persona's Create{Page} is a stored,
// unaccepted bridge object, with its comment queued behind it. Lemmy 0.19.20
// records and processes the Create{Page}, and the answer is lost (a transport
// error). The retry carries the same activity id, so Lemmy answers 400
// {"error":"unknown","message":""}: the delivery ends delivered with that body
// kept, the Page is stamped accepted, and the comment is released and accepted
// as a reply to the Page Lemmy holds. The worker POSTs through the real
// ap.Client, so the body is the one read off the wire.
func lemmy019OutboundDuplicate(t *testing.T) {
	ctx := context.Background()
	conn := workerTestDB(t)
	seedWorkerActor(t, conn, true, false)

	dedupeBody, err := os.ReadFile(filepath.Join("..", "ap", "testdata", "lemmy-0.19.20", "err_dedupe_unknown_unique_violation.json"))
	require.NoError(t, err)
	lemmy := &lemmy019Instance{
		dedupeBody: dedupeBody, answerLost: map[int]bool{1: true},
		received: map[string]bool{}, known: map[string]bool{},
	}
	server := httptest.NewServer(lemmy)
	t.Cleanup(server.Close)
	client := ap.NewClient(ap.ClientOptions{HTTPClient: &http.Client{Transport: hostRewrite{routes: map[string]string{
		l019Host: server.Listener.Addr().String(),
	}}}})

	// The bridge object, stored and unaccepted, as the consumer leaves it.
	pageID := objectURLFor(gParentATURI)
	_, err = store.NewOutboundObjects(conn).Upsert(ctx, store.OutboundObject{
		ATURI: gParentATURI, APObjectID: pageID,
		CommunityDID: wCommunityDID, CommunityAPID: l019CommunityAPI,
		TranslatedSnapshot: []byte(`{"type":"Page"}`),
	})
	require.NoError(t, err)

	const (
		createID = "https://coves.social/ap/activity/l019create"
		replyID  = "https://coves.social/ap/activity/l019reply"
	)
	seed := func(activityID, parentATURI string, payload string) {
		_, err := store.NewOutboundActivities(conn).Insert(ctx, store.OutboundActivity{
			ActivityID: activityID, ActorDID: wActorDID, Kind: "Create",
			Payload: []byte(payload), ParentATURI: parentATURI,
		})
		require.NoError(t, err)
		_, err = store.NewOutboundDeliveries(conn).Enqueue(ctx, store.OutboundDelivery{
			ActivityID: activityID, TargetInbox: l019Inbox, OrderingKey: l019CommunityAPI,
		})
		require.NoError(t, err)
	}
	seed(createID, "", fmt.Sprintf(
		`{"id":%q,"type":"Create","actor":%q,"object":{"type":"Page","id":%q}}`, createID, wActorID, pageID))
	seed(replyID, gParentATURI, fmt.Sprintf(
		`{"id":%q,"type":"Create","actor":%q,"object":{"type":"Note","inReplyTo":%q}}`, replyID, wActorID, pageID))

	w := newWorker(t, conn, client, func(o *WorkerOptions) {
		o.Inboxes = staticInbox{inbox: l019Inbox}
		o.MaxAttempts = 8
	})
	get := func(activityID string) *store.OutboundDelivery {
		t.Helper()
		d, err := store.NewOutboundDeliveries(conn).Get(ctx, activityID, l019Inbox)
		require.NoError(t, err)
		require.NotNil(t, d)
		return d
	}

	deliverDue(t, conn, w) // the Create{Page}: processed, answer lost
	require.Equal(t, store.DeliveryStatePending, get(createID).State)
	deliverDue(t, conn, w) // its retry meets the dedupe
	deliverDue(t, conn, w) // the reply

	assert.Equal(t, []string{createID, createID, replyID}, lemmy.ids(),
		"the Page, its retry, then the reply")

	page := get(createID)
	assert.Equal(t, store.DeliveryStateDelivered, page.State,
		"the dedupe after a lost answer is Lemmy holding the Page: delivered")
	assert.Equal(t, "duplicate", page.LastErrorClass)
	assert.Equal(t, `{"error":"unknown","message":""}`, page.ResponseExcerpt)
	if assert.NotNil(t, page.LastStatusCode) {
		assert.Equal(t, http.StatusBadRequest, *page.LastStatusCode)
	}
	assert.True(t, rawAccepted(t, conn, gParentATURI), "the Page is stamped accepted, opening the causal gate")
	assert.Equal(t, store.DeliveryStateDelivered, get(replyID).State,
		"the reply is released behind its parent and delivered")
}
