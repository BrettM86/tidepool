package outbound

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/db"
	"tidepool/internal/hostgate"
	"tidepool/internal/store"
)

// THE DEDUPE CLASSIFICATION IS THE ONE PLACE A REJECTION BECOMES A SUCCESS.
//
// classify() maps Lemmy's received-activity dedupe onto DELIVERED, because a
// redelivery after a crash is expected and safe. The dedupe is one exact 400
// body per Lemmy line (lemmyDedupeBody019 and lemmyDedupeBody10 below), and it
// counts as delivered only after an earlier POST of the same delivery got no
// definitive answer. Everything else about a 400 is a refusal.
//
// Matching on the bare word "already" cannot tell those apart. Lemmy answers 400
// with a whole family of slugs carrying it — banned_from_community,
// person_is_blocked, already_invalid, duplicate_title — and reading any of them
// as a delivery is not a missed retry, it is a FABRICATED one:
//
//   - a Like the peer refused flips outbound_votes.delivered_state, and that
//     column is an input to the score users are served (task 17b);
//   - stampAccepted opens the causal gate for an object that never landed, so
//     every child delivered behind it is rejected in turn;
//   - the delivered path stores no excerpt, so the body that would have shown
//     an operator what really happened is discarded.
//
// Each case below is a real 400 body containing "already" that is NOT the
// dedupe, and each must follow the ordinary 4xx path.

func TestWorker_Non_DedupeFourHundredContainingAlreadyIsNotDelivered(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"banned from community", `{"error":"person_is_banned_from_community","message":"this person is already banned"}`},
		{"blocked by the recipient", `{"error":"You have already been blocked from this community"}`},
		{"already invalid", `{"error":"already_invalid"}`},
		{"duplicate title", `{"error":"duplicate_title","message":"a post with this title already exists"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := workerTestDB(t)
			seedWorkerActor(t, conn, true, false)
			id := seedDelivery(t, conn, "Create", "", createPayload("x"))
			setAttempts(t, conn, id, 2) // MaxAttempts is 3: the next 4xx decides

			w := newWorker(t, conn, senderReturning(httpErr(http.StatusBadRequest, tc.body)), nil)
			worked, err := w.DeliverNext(context.Background())
			require.NoError(t, err)
			require.True(t, worked)

			d := getDelivery(t, conn, id)
			assert.Equal(t, store.DeliveryStatePoisoned, d.State,
				"a 400 that merely CONTAINS \"already\" is a genuine rejection, not the "+
					"received-activity dedupe: it must follow the normal 4xx classification")
			assert.Equal(t, "4xx", d.LastErrorClass,
				"and it is labelled as the rejection it is")
			assert.Contains(t, d.ResponseExcerpt, "already",
				"with the peer's own words kept, which is the evidence the delivered path throws away")
		})
	}
}

// The Like case is the one with a number attached: a vote the peer REFUSED must
// not be recorded as delivered, because that column is subtracted from the score
// the API serves and nothing reconciles it afterwards.
func TestWorker_RefusedLikeDoesNotFlipTheVoteLedger(t *testing.T) {
	conn := workerTestDB(t)
	ctx := context.Background()
	seedWorkerActor(t, conn, true, false)

	likeID := "https://coves.social/ap/activity/" + repeatHex64("Like")
	voteATURI := "at://" + wActorDID + "/social.coves.feed.vote/3lzvotebanned"
	_, err := store.NewOutboundVotes(conn).Upsert(ctx, store.OutboundVote{
		VoteATURI:         voteATURI,
		ActorDID:          wActorDID,
		SubjectATURI:      "at://" + wCommunityDID + "/social.coves.community.postv2/3lzpost",
		SubjectAPID:       "https://lemmy.world/post/1",
		CommunityDID:      wCommunityDID,
		Direction:         "up",
		CurrentActivityID: likeID,
	})
	require.NoError(t, err)

	id := seedDelivery(t, conn, "Like", "", []byte(fmt.Sprintf(
		`{"id":%q,"type":"Like","actor":%q,"object":"https://lemmy.world/post/1"}`, likeID, wActorID)))
	setAttempts(t, conn, id, 2)

	// The author is banned in that community, so the vote is refused.
	w := newWorker(t, conn, senderReturning(
		httpErr(http.StatusBadRequest,
			`{"error":"person_is_banned_from_community","message":"this person is already banned"}`)), nil)
	worked, err := w.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked)

	assert.Equal(t, store.DeliveryStatePoisoned, getDelivery(t, conn, id).State,
		"a refused Like is a refusal")

	vote, err := store.NewOutboundVotes(conn).GetByATURI(ctx, voteATURI)
	require.NoError(t, err)
	assert.Equal(t, store.DeliveredStatePending, vote.DeliveredState,
		"and the vote ledger must NOT read delivered for a vote the peer refused — that column "+
			"is an input to the score users are served, and nothing reconciles it later")
}

// The two activity-dedupe bodies, exactly as each Lemmy line serializes them
// (internal/ap/testdata/lemmy-0.19.20/err_dedupe_unknown_unique_violation.json
// and lemmy-1.0.0-beta.3/err_dedupe_couldnt_create.json; their MANIFEST.md
// rows cite the source).
//
//   - 0.19.20: ReceivedActivity::create answers a recorded id with
//     DatabaseError(UniqueViolation, Box::<String>::default()) (lemmy
//     crates/db_schema/src/impls/activity.rs:54-62); `?` turns it into
//     LemmyErrorType::Unknown(cause.to_string()) (crates/utils/src/error.rs:
//     201-213), and diesel 2.2.12's Display of a DatabaseError is its empty
//     message. Adjacently tagged (error.rs:9), so message is "".
//   - 1.0.0-beta.3: Err(LemmyErrorType::CouldntCreate.into()) (lemmy-1.0
//     crates/db_schema/src/impls/activity.rs:45-61); From<LemmyErrorType> sets
//     cause to the variant's Display (crates/utils/src/error.rs:245-250), and
//     LemmyError serializes error_type flattened beside cause (:176-206).
const (
	lemmyDedupeBody019 = `{"error":"unknown","message":""}`
	lemmyDedupeBody10  = `{"error":"couldnt_create","cause":"CouldntCreate"}`
)

// ---------------------------------------------------------------------------
// dedupeVerdictFor: the body match and the POST history (unit)
// ---------------------------------------------------------------------------

// The verdict reads two things. The body must be exactly one of the two
// dedupe bodies, compared as a decoded JSON object (exactly those keys and
// values; no substring, no case folding) on a 400. And because Lemmy records
// the id BEFORE it processes the activity (lemmy crates/apub/src/lib.rs:
// 206-214, lemmy-1.0 crates/apub/apub/src/http/mod.rs:64-96), the body proves
// only that some earlier POST reached the hook:
//   - an earlier POST that was refused with a 4xx (RejectedStatusCode) means
//     every retry of this id meets the dedupe forever: afterRejection;
//   - otherwise an earlier POST with no definitive answer (UnansweredPosts)
//     may have been processed: delivered;
//   - otherwise (a first attempt) it is an ordinary rejection: none.
func TestDedupeVerdictFor(t *testing.T) {
	rejected := func(code int) *int { return &code }
	for _, tc := range []struct {
		name       string
		status     int
		body       string
		unanswered int
		rejected   *int
		want       dedupeVerdict
	}{
		// The two dedupe bodies after a POST that got no answer.
		{"0.19 dedupe after an unanswered POST", 400, lemmyDedupeBody019, 1, nil, dedupeDelivered},
		{"1.0 dedupe after an unanswered POST", 400, lemmyDedupeBody10, 1, nil, dedupeDelivered},
		{"0.19 dedupe after three unanswered POSTs", 400, lemmyDedupeBody019, 3, nil, dedupeDelivered},
		{"0.19 dedupe with its keys reordered", 400, `{"message":"","error":"unknown"}`, 1, nil, dedupeDelivered},
		{"1.0 dedupe with whitespace", 400, "{\"error\": \"couldnt_create\", \"cause\": \"CouldntCreate\"}\n", 1, nil, dedupeDelivered},

		// The same bodies on a first attempt are a rejection.
		{"0.19 dedupe on a first attempt", 400, lemmyDedupeBody019, 0, nil, dedupeNone},
		{"1.0 dedupe on a first attempt", 400, lemmyDedupeBody10, 0, nil, dedupeNone},

		// After a definitive 4xx, the dedupe is terminal whatever came between.
		{"0.19 dedupe after a 400 and an unanswered POST", 400, lemmyDedupeBody019, 1, rejected(400), dedupeAfterRejection},
		{"1.0 dedupe after a 400 and an unanswered POST", 400, lemmyDedupeBody10, 1, rejected(400), dedupeAfterRejection},
		{"1.0 dedupe after a 404 from receive", 400, lemmyDedupeBody10, 0, rejected(404), dedupeAfterRejection},
		{"1.0 dedupe after a 403", 400, lemmyDedupeBody10, 2, rejected(403), dedupeAfterRejection},

		// Only a 400 carries the dedupe.
		{"0.19 body at 409", 409, lemmyDedupeBody019, 1, nil, dedupeNone},
		{"1.0 body at 500", 500, lemmyDedupeBody10, 1, nil, dedupeNone},
		{"1.0 body at 404", 404, lemmyDedupeBody10, 1, nil, dedupeNone},
		{"0.19 body at 200", 200, lemmyDedupeBody019, 1, nil, dedupeNone},
		{"1.0 body at 409 after a rejection", 409, lemmyDedupeBody10, 1, rejected(400), dedupeNone},

		// 0.19 `unknown` that is not the dedupe: any real Postgres error
		// carries its diesel message (error.rs:201-213).
		{"0.19 unknown with a diesel message", 400,
			`{"error":"unknown","message":"duplicate key value violates unique constraint \"post_ap_id_key\""}`, 1, nil, dedupeNone},
		{"0.19 unknown with a connection error", 400,
			`{"error":"unknown","message":"connection refused"}`, 1, nil, dedupeNone},
		{"0.19 unknown without message", 400, `{"error":"unknown"}`, 1, nil, dedupeNone},
		{"0.19 unknown with an extra key", 400, `{"error":"unknown","message":"","cause":""}`, 1, nil, dedupeNone},
		{"0.19 unknown with a null message", 400, `{"error":"unknown","message":null}`, 1, nil, dedupeNone},
		{"0.19 Unknown capitalised", 400, `{"error":"Unknown","message":""}`, 1, nil, dedupeNone},
		{"0.19 body inside other text", 400, `upstream said {"error":"unknown","message":""}`, 1, nil, dedupeNone},
		{"0.19 body inside an array", 400, `[{"error":"unknown","message":""}]`, 1, nil, dedupeNone},
		{"0.19 body truncated", 400, `{"error":"unknown","message":"`, 1, nil, dedupeNone},

		// 1.0 `couldnt_create` that is not the dedupe: with_lemmy_type keeps
		// the diesel error as cause (lemmy-1.0 crates/utils/src/error.rs:277-286).
		{"1.0 couldnt_create with a diesel cause", 400,
			`{"error":"couldnt_create","cause":"duplicate key value violates unique constraint \"comment_ap_id_key\""}`, 1, nil, dedupeNone},
		{"1.0 couldnt_create without cause", 400, `{"error":"couldnt_create"}`, 1, nil, dedupeNone},
		{"1.0 couldnt_create with a lowercased cause", 400, `{"error":"couldnt_create","cause":"couldntcreate"}`, 1, nil, dedupeNone},
		{"1.0 couldnt_create with an extra key", 400, `{"error":"couldnt_create","message":"","cause":"CouldntCreate"}`, 1, nil, dedupeNone},
		{"1.0 couldnt_update", 400, `{"error":"couldnt_update","cause":"CouldntUpdate"}`, 1, nil, dedupeNone},
		{"the 1.0 slug with the 0.19 shape", 400, `{"error":"couldnt_create","message":""}`, 1, nil, dedupeNone},

		// The fabricated wording earlier tests and fakes used is not a body
		// either Lemmy sends.
		{"fabricated prose", 400, `{"error":"activity was already received"}`, 1, nil, dedupeNone},
		{"fabricated capitalised prose", 400, `{"error":"Activity was already received"}`, 1, nil, dedupeNone},
		{"fabricated slug", 400, `{"error":"already_received"}`, 1, nil, dedupeNone},
		{"empty body", 400, ``, 1, nil, dedupeNone},

		// B6: the vote, ban and "already…" slugs, as each line serializes them,
		// never read as delivered. 1.0 (lemmy-1.0 crates/utils/src/error.rs):
		// LemmyError flattens the unit variant beside cause = its Display.
		{"1.0 vote_not_allowed", 400, `{"error":"vote_not_allowed","cause":"VoteNotAllowed"}`, 1, nil, dedupeNone},
		{"1.0 person_is_banned_from_community", 400,
			`{"error":"person_is_banned_from_community","cause":"PersonIsBannedFromCommunity"}`, 1, nil, dedupeNone},
		{"1.0 person_is_banned_from_site", 400,
			`{"error":"person_is_banned_from_site","message":"spam","cause":"PersonIsBannedFromSite(\"spam\")"}`, 1, nil, dedupeNone},
		{"1.0 already_exists", 400, `{"error":"already_exists","cause":"AlreadyExists"}`, 1, nil, dedupeNone},
		{"1.0 email_already_taken", 400, `{"error":"email_already_taken","cause":"EmailAlreadyTaken"}`, 1, nil, dedupeNone},
		{"1.0 username_already_taken", 400, `{"error":"username_already_taken","cause":"UsernameAlreadyTaken"}`, 1, nil, dedupeNone},
		{"1.0 totp_already_enabled", 400, `{"error":"totp_already_enabled","cause":"TotpAlreadyEnabled"}`, 1, nil, dedupeNone},
		// 0.19 (lemmy crates/utils/src/error.rs, adjacently tagged: a unit
		// variant is {"error":<slug>}).
		{"0.19 banned_from_community", 400, `{"error":"banned_from_community"}`, 1, nil, dedupeNone},
		{"0.19 person_is_banned_from_community", 400, `{"error":"person_is_banned_from_community"}`, 1, nil, dedupeNone},
		{"0.19 person_is_banned_from_site", 400, `{"error":"person_is_banned_from_site","message":"spam"}`, 1, nil, dedupeNone},
		{"0.19 banned", 400, `{"error":"banned"}`, 1, nil, dedupeNone},
		{"0.19 community_already_exists", 400, `{"error":"community_already_exists"}`, 1, nil, dedupeNone},
		{"0.19 site_already_exists", 400, `{"error":"site_already_exists"}`, 1, nil, dedupeNone},
		{"0.19 email_already_exists", 400, `{"error":"email_already_exists"}`, 1, nil, dedupeNone},
		{"0.19 totp_already_enabled", 400, `{"error":"totp_already_enabled"}`, 1, nil, dedupeNone},
		{"0.19 community_moderator_already_exists", 400, `{"error":"community_moderator_already_exists"}`, 1, nil, dedupeNone},
		{"0.19 community_user_already_banned", 400, `{"error":"community_user_already_banned"}`, 1, nil, dedupeNone},
		{"0.19 community_block_already_exists", 400, `{"error":"community_block_already_exists"}`, 1, nil, dedupeNone},
		{"0.19 community_follower_already_exists", 400, `{"error":"community_follower_already_exists"}`, 1, nil, dedupeNone},
		{"0.19 person_block_already_exists", 400, `{"error":"person_block_already_exists"}`, 1, nil, dedupeNone},
		{"0.19 user_already_exists", 400, `{"error":"user_already_exists"}`, 1, nil, dedupeNone},
		{"0.19 instance_block_already_exists", 400, `{"error":"instance_block_already_exists"}`, 1, nil, dedupeNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			he := ap.HTTPError{URL: wInbox, StatusCode: tc.status, Body: tc.body}
			delivery := &store.OutboundDelivery{
				ActivityID: "https://coves.social/ap/activity/x", TargetInbox: wInbox,
				UnansweredPosts: tc.unanswered, RejectedStatusCode: tc.rejected,
			}
			assert.Equal(t, tc.want, dedupeVerdictFor(he, delivery))
		})
	}
}

// ---------------------------------------------------------------------------
// Worker integration: history is driven through the worker, POST by POST
// ---------------------------------------------------------------------------

// scriptedPeer answers each POST by the activity id in its payload: the n-th
// POST of an id gets answers[id][n-1], and every POST past the script repeats
// its last answer, the way Lemmy answers its dedupe to every later POST of an
// id it recorded. An id with no script is accepted.
type scriptedPeer struct {
	mu      sync.Mutex
	answers map[string][]error
	sent    map[string]int
	order   []string
}

func newScriptedPeer(answers map[string][]error) *scriptedPeer {
	return &scriptedPeer{answers: answers, sent: map[string]int{}}
}

func (p *scriptedPeer) SendActivityAs(_ context.Context, _ *ap.Signer, _ string, activity any) error {
	raw, err := json.Marshal(activity)
	if err != nil {
		return err
	}
	var body struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.order = append(p.order, body.ID)
	n := p.sent[body.ID]
	p.sent[body.ID] = n + 1
	script := p.answers[body.ID]
	if len(script) == 0 {
		return nil
	}
	if n >= len(script) {
		n = len(script) - 1
	}
	return script[n]
}

func (p *scriptedPeer) posts() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.order...)
}

// crashAfterPost is a sender whose process dies the moment its POST returns:
// the peer got the activity, and the worker never settles it. cancel stops the
// worker's context, so every write after the POST fails as it does in a killed
// process, and the row is left pending under its claim.
type crashAfterPost struct {
	sender ActivitySender
	cancel context.CancelFunc
}

func (c crashAfterPost) SendActivityAs(ctx context.Context, signer *ap.Signer, inbox string, activity any) error {
	err := c.sender.SendActivityAs(ctx, signer, inbox, activity)
	c.cancel()
	return err
}

// crashDuringDelivery runs one DeliverNext through a worker that dies after
// its POST, then lets that claim's lease lapse: the state a crashed process
// leaves behind. It requires the row is still pending and was not settled.
func crashDuringDelivery(t *testing.T, conn *sql.DB, peer ActivitySender, activityID string, opts func(*WorkerOptions)) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	crashed := newWorker(t, conn, crashAfterPost{sender: peer, cancel: cancel}, opts)
	// The dead worker's own error is the crash, not an outcome.
	_, _ = crashed.DeliverNext(ctx)

	d := getDelivery(t, conn, activityID)
	require.Equal(t, store.DeliveryStatePending, d.State, "the crash left the delivery unsettled")
	require.NotNil(t, d.ClaimedUntil, "the crash left the delivery under the dead worker's claim")
	lapseClaim(t, conn, activityID)
}

// lapseClaim expires a delivery's lease, the house idiom for a crashed claim
// (cf. park_bounce_test.go): the row keeps its claim token, in the past.
func lapseClaim(t *testing.T, conn *sql.DB, activityID string) {
	t.Helper()
	result, err := conn.ExecContext(context.Background(),
		`UPDATE outbound_deliveries SET claimed_until = now() - interval '1 minute'
		 WHERE activity_id = $1 AND claimed_until IS NOT NULL`, activityID)
	require.NoError(t, err)
	affected, err := result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), affected, "lapseClaim must expire exactly the crashed claim")
}

// deliverDue makes every pending delivery due and runs one DeliverNext: a
// retry's backoff is rewound, never slept out. A 429 also holds the host on
// the worker's gate for the backoff (1ms in these tests), so it first waits
// for that hold to lapse, or the claim would be parked instead of sent.
func deliverDue(t *testing.T, conn *sql.DB, w *Worker) {
	t.Helper()
	ctx := context.Background()
	rows, err := conn.QueryContext(ctx, `SELECT DISTINCT target_inbox FROM outbound_deliveries WHERE state = 'pending'`)
	require.NoError(t, err)
	var hosts []string
	for rows.Next() {
		var inbox string
		require.NoError(t, rows.Scan(&inbox))
		hosts = append(hosts, inboxHost(inbox))
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.True(t, within(5*time.Second, func() bool {
		for _, host := range hosts {
			if w.gate.Held(host, hostgate.Delivery) != nil {
				return false
			}
		}
		return true
	}), "a delivery hold on a pending delivery's host lapsed")
	_, err = conn.ExecContext(ctx, `UPDATE outbound_deliveries SET next_attempt_at = now() WHERE state = 'pending'`)
	require.NoError(t, err)
	worked, err := w.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked, "a due delivery was claimed")
}

// claimableAfterRewind reports whether anything is still claimable once every
// pending schedule is rewound: false proves a delivery is terminal.
func claimableAfterRewind(t *testing.T, conn *sql.DB, w *Worker) bool {
	t.Helper()
	ctx := context.Background()
	_, err := conn.ExecContext(ctx, `UPDATE outbound_deliveries SET next_attempt_at = now() WHERE state = 'pending'`)
	require.NoError(t, err)
	worked, err := w.DeliverNext(ctx)
	require.NoError(t, err)
	return worked
}

// assertDeliveredByDedupe checks the stored outcome of a delivery the dedupe
// settled: delivered, labelled duplicate, with the peer's body and status kept.
func assertDeliveredByDedupe(t *testing.T, d *store.OutboundDelivery, body string) {
	t.Helper()
	assert.Equal(t, store.DeliveryStateDelivered, d.State,
		"the dedupe after an unanswered POST is our own earlier POST coming back: delivered")
	assert.Equal(t, "duplicate", d.LastErrorClass, "the row says it was settled by the dedupe")
	assert.Equal(t, body, d.ResponseExcerpt, "the peer's dedupe body is kept as the evidence")
	if assert.NotNil(t, d.LastStatusCode) {
		assert.Equal(t, http.StatusBadRequest, *d.LastStatusCode)
	}
}

// Every no-answer history before the dedupe ends delivered, for both bodies.
// The crash rows are the redelivery the dedupe exists for: the earlier POST
// reached the peer, and its worker died before settling.
func TestWorker_ReceivedActivityDedupeStillDelivers(t *testing.T) {
	transport := fmt.Errorf("dial tcp 192.0.2.1:443: i/o timeout")
	for _, tc := range []struct {
		name    string
		body    string
		history []error // answers before the dedupe
		crash   bool    // the first POST is answered 2xx and its worker dies
	}{
		{"0.19 after a transport error", lemmyDedupeBody019, []error{transport}, false},
		{"0.19 after a 503", lemmyDedupeBody019, []error{httpErr(http.StatusServiceUnavailable, "")}, false},
		{"0.19 after a crash", lemmyDedupeBody019, nil, true},
		{"1.0 after a 408", lemmyDedupeBody10, []error{httpErr(http.StatusRequestTimeout, "")}, false},
		{"1.0 after a 502 and a transport error", lemmyDedupeBody10,
			[]error{httpErr(http.StatusBadGateway, ""), transport}, false},
		{"1.0 after a crash", lemmyDedupeBody10, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := workerTestDB(t)
			seedWorkerActor(t, conn, true, false)
			id := seedDelivery(t, conn, "Create", "", createPayload("x"))
			opts := func(o *WorkerOptions) { o.MaxAttempts = 8 }

			answers := append([]error(nil), tc.history...)
			if tc.crash {
				answers = append(answers, nil)
			}
			answers = append(answers, httpErr(http.StatusBadRequest, tc.body))
			peer := newScriptedPeer(map[string][]error{"x": answers})
			w := newWorker(t, conn, peer, opts)

			if tc.crash {
				crashDuringDelivery(t, conn, peer, id, opts)
			}
			for range tc.history {
				deliverDue(t, conn, w)
			}
			deliverDue(t, conn, w)

			assertDeliveredByDedupe(t, getDelivery(t, conn, id), tc.body)
			assert.Len(t, peer.posts(), len(answers), "one POST per scripted answer, nothing after the dedupe")
		})
	}
}

// B3 negatives: the dedupe body is a rejection when no earlier POST could have
// been recorded, and a near-miss body is a rejection whatever the history.
// Each stays pending on the 4xx budget.
func TestWorker_DedupeBodyWithoutAnUnansweredPostIsARejection(t *testing.T) {
	for _, tc := range []struct {
		name    string
		history []error
		body    string
	}{
		{"1.0 dedupe on a first attempt", nil, lemmyDedupeBody10},
		{"0.19 dedupe on a first attempt", nil, lemmyDedupeBody019},
		{"1.0 dedupe after a 401 (signature refused before the hook)",
			[]error{httpErr(http.StatusUnauthorized, "")}, lemmyDedupeBody10},
		{"1.0 dedupe after a 429 (rate limited before the hook)",
			[]error{httpErr(http.StatusTooManyRequests, "")}, lemmyDedupeBody10},
		{"1.0 couldnt_create with a diesel cause after a 408", []error{httpErr(http.StatusRequestTimeout, "")},
			`{"error":"couldnt_create","cause":"duplicate key value violates unique constraint \"comment_ap_id_key\""}`},
		{"0.19 unknown with a diesel message after a transport error",
			[]error{fmt.Errorf("dial tcp 192.0.2.1:443: i/o timeout")},
			`{"error":"unknown","message":"duplicate key value violates unique constraint \"post_ap_id_key\""}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := workerTestDB(t)
			seedWorkerActor(t, conn, true, false)
			id := seedDelivery(t, conn, "Create", "", createPayload("x"))
			answers := append(append([]error(nil), tc.history...), httpErr(http.StatusBadRequest, tc.body))
			w := newWorker(t, conn, newScriptedPeer(map[string][]error{"x": answers}),
				func(o *WorkerOptions) { o.MaxAttempts = 8 })

			for range answers {
				deliverDue(t, conn, w)
			}

			d := getDelivery(t, conn, id)
			assert.Equal(t, store.DeliveryStatePending, d.State, "a rejection on budget stays pending")
			assert.Equal(t, "4xx", d.LastErrorClass)
			assert.Equal(t, tc.body, d.ResponseExcerpt)
			assert.Equal(t, len(answers), d.Attempts, "budget is left: %d of 8 attempts", d.Attempts)
		})
	}
}

// B5b and the rotateInbox rule: a 404/410 is a definitive answer (Lemmy 1.0's
// NotFound can come from receive, after the id was recorded), so a dedupe that
// follows it poisons and never reads as delivered, even after an earlier
// unanswered POST.
func TestWorker_DedupeAfterInboxGoneIsPoisoned(t *testing.T) {
	transport := fmt.Errorf("dial tcp 192.0.2.1:443: i/o timeout")

	t.Run("404, the fresh resolution fails, then the dedupe", func(t *testing.T) {
		conn := workerTestDB(t)
		seedWorkerActor(t, conn, true, false)
		id := seedDelivery(t, conn, "Create", "", createPayload("x"))
		peer := newScriptedPeer(map[string][]error{"x": {
			transport,
			httpErr(http.StatusNotFound, `{"error":"not_found","cause":"NotFound"}`),
			httpErr(http.StatusBadRequest, lemmyDedupeBody10),
		}})
		w := newWorker(t, conn, peer, func(o *WorkerOptions) {
			o.MaxAttempts = 8
			o.Inboxes = failingFreshResolver{}
		})

		deliverDue(t, conn, w) // transport: unanswered
		deliverDue(t, conn, w) // 404, re-resolution fails: inbox_resolve
		deliverDue(t, conn, w) // the dedupe

		d := getDelivery(t, conn, id)
		assert.Equal(t, store.DeliveryStatePoisoned, d.State,
			"the 404 was a definitive answer, so the dedupe after it is terminal")
		assert.Equal(t, "4xx", d.LastErrorClass)
		assert.Equal(t, lemmyDedupeBody10, d.ResponseExcerpt)
		if assert.NotNil(t, d.LastStatusCode) {
			assert.Equal(t, http.StatusBadRequest, *d.LastStatusCode)
		}
		assert.Equal(t, 3, d.Attempts, "poisoned with budget left (3 of 8), not by the cap")
		assert.False(t, claimableAfterRewind(t, conn, w), "the poisoned delivery is never claimed again")
	})

	// Passes on base: rotateInbox already poisons on any non-2xx after the
	// re-resolution. It pins that the verdict is never consulted there.
	t.Run("404, then the dedupe from the re-resolved inbox", func(t *testing.T) {
		conn := workerTestDB(t)
		seedWorkerActor(t, conn, true, false)
		id := seedDelivery(t, conn, "Create", "", createPayload("x"))
		peer := newScriptedPeer(map[string][]error{"x": {
			transport,
			httpErr(http.StatusNotFound, ""),
			httpErr(http.StatusBadRequest, lemmyDedupeBody10),
		}})
		resolver := &rotatingResolver{normal: wInbox, fresh: "https://lemmy.world/inbox"}
		w := newWorker(t, conn, peer, func(o *WorkerOptions) {
			o.MaxAttempts = 8
			o.Inboxes = resolver
		})

		deliverDue(t, conn, w) // transport: unanswered
		deliverDue(t, conn, w) // 404, then the re-POST meets the dedupe

		d := getDelivery(t, conn, id)
		assert.Equal(t, store.DeliveryStatePoisoned, d.State,
			"a dedupe on the re-resolved inbox follows a definitive 404 in the same claim")
		assert.Equal(t, "inbox_gone", d.LastErrorClass)
		assert.Equal(t, 3, len(peer.posts()))
	})
}

// failingFreshResolver resolves the stored inbox but fails the cache-bypassing
// re-resolution a 404 triggers.
type failingFreshResolver struct{}

func (failingFreshResolver) ResolveInbox(context.Context, string) (string, error) { return wInbox, nil }

func (failingFreshResolver) ResolveInboxFresh(context.Context, string) (string, error) {
	return "", stderrors.New("fetch https://lemmy.world/c/tech: 503 Service Unavailable")
}

// A dedupe that reads delivered keeps its evidence through a settlement hold.
// The peer's body is what says why a 400 reads delivered, so a failed causal
// stamp must hold the row with that body (not the local error), and the resume
// must mark it duplicate with that body, without a second POST.
func TestWorker_DedupeDeliveredKeepsItsEvidenceThroughASettlementHold(t *testing.T) {
	transport := fmt.Errorf("dial tcp 192.0.2.1:443: i/o timeout")
	for _, tc := range []struct {
		name string
		body string
	}{
		{"0.19 dedupe body", lemmyDedupeBody019},
		{"1.0 dedupe body", lemmyDedupeBody10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := workerTestDB(t)
			seedWorkerActor(t, conn, true, false)
			seedBridgeParent(t, conn, false)
			id := seedParentDelivery(t, conn, pageParentPayload(gParentATURI))

			peer := newScriptedPeer(map[string][]error{"https://coves.social/ap/activity/parent": {
				transport,
				httpErr(http.StatusBadRequest, tc.body),
			}})
			objects := &faultObjects{OutboundObjects: store.NewOutboundObjects(conn)}
			w := newWorker(t, conn, peer, func(o *WorkerOptions) {
				o.MaxAttempts = 8
				o.Objects = objects
			})

			deliverDue(t, conn, w) // transport: unanswered

			objects.failSetAccepted = true
			deliverDue(t, conn, w) // the dedupe reads delivered; the stamp fails

			held := getDelivery(t, conn, id)
			require.Equal(t, store.DeliveryStatePending, held.State, "the failed stamp holds the row")
			require.Equal(t, store.DeliveryHeldForSettlement, held.LastErrorClass)
			assert.Equal(t, tc.body, held.ResponseExcerpt,
				"the hold keeps the peer's dedupe body, not the local settlement error")
			if assert.NotNil(t, held.LastStatusCode) {
				assert.Equal(t, http.StatusBadRequest, *held.LastStatusCode)
			}

			objects.failSetAccepted = false
			deliverDue(t, conn, w) // the resume settles without a POST

			assertDeliveredByDedupe(t, getDelivery(t, conn, id), tc.body)
			assert.True(t, rawAccepted(t, conn, gParentATURI), "the resume ran the causal stamp")
			assert.Len(t, peer.posts(), 2, "the resume never POSTs again")
		})
	}
}

// A delivery in flight at deploy whose pre-fix history was a refusal and then
// the dedupe (the old classifier released the dedupe answer as a plain 4xx) is
// seeded by migration 073 with the 400 as its rejection, so the next dedupe
// answer poisons it. 073 cannot tell this row from one whose earlier POST timed
// out (same columns), and it takes the refusal reading for both: a refused
// activity is never marked delivered.
func TestWorker_PreFixRefusalThenDedupeIsPoisonedAfterMigration073(t *testing.T) {
	for _, body := range []string{lemmyDedupeBody019, lemmyDedupeBody10} {
		t.Run(body, func(t *testing.T) {
			conn := workerTestDB(t)
			ctx := context.Background()
			seedWorkerActor(t, conn, true, false)
			id := seedDelivery(t, conn, "Create", "", createPayload("x"))
			t.Cleanup(func() { assert.NoError(t, db.MigrateUp(ctx, conn)) })

			// The pre-fix worker: POST 1 refused, POST 2 met the dedupe and was
			// released as a 4xx with the dedupe body as its excerpt.
			require.NoError(t, db.MigrateDownTo(ctx, conn, 72))
			_, err := conn.ExecContext(ctx, `
				UPDATE outbound_deliveries
				SET attempts = 2, last_error_class = '4xx', last_status_code = 400, response_excerpt = $2
				WHERE activity_id = $1`, id, body)
			require.NoError(t, err)
			require.NoError(t, db.MigrateUp(ctx, conn))

			peer := newScriptedPeer(map[string][]error{"x": {httpErr(http.StatusBadRequest, body)}})
			w := newWorker(t, conn, peer, func(o *WorkerOptions) { o.MaxAttempts = 8 })
			deliverDue(t, conn, w)

			d := getDelivery(t, conn, id)
			assert.Equal(t, store.DeliveryStatePoisoned, d.State,
				"the dedupe after a seeded rejection is terminal, never delivered")
			assert.Equal(t, "4xx", d.LastErrorClass)
			assert.Equal(t, body, d.ResponseExcerpt)
			assert.Equal(t, 3, d.Attempts, "poisoned with budget left (3 of 8), not by the cap")
			assert.False(t, claimableAfterRewind(t, conn, w), "the poisoned delivery is never claimed again")
		})
	}
}
