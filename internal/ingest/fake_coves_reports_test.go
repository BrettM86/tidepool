package ingest

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"tidepool/internal/covesreports"
	"tidepool/internal/identity"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// The Coves labeler remote reports are filed with (its DID is the audience
// of each service-auth token), and the createReport path on the AppView.
const (
	reportLabelerDID  = "did:web:coves.test"
	reportLabelerAud  = "did:web:coves.test#atproto_labeler"
	createReportPath  = "/xrpc/com.atproto.moderation.createReport"
	reportReasonOther = "com.atproto.moderation.defs#reasonOther"
	// reportFilingsTable is the dedupe table of filed flags (migration 103).
	reportFilingsTable = "remote_report_filings"
)

// fakeCovesRequest is one request the fake createReport endpoint received.
type fakeCovesRequest struct {
	Path          string
	Authorization string
	Body          map[string]any
	At            time.Time
}

// fakeCovesReply answers one createReport request.
type fakeCovesReply func(rw http.ResponseWriter)

// fakeCovesReports is an httptest Coves AppView serving createReport: it
// records every request (decoded body, Authorization header, arrival time)
// and answers with its scripted replies in order, the last repeating (200
// with a report view when none is scripted). Its handler runs on the server
// goroutine, so it records rather than asserts.
type fakeCovesReports struct {
	server   *httptest.Server
	mu       sync.Mutex
	replies  []fakeCovesReply
	answered int
	requests []fakeCovesRequest
}

func newFakeCovesReports(t *testing.T, replies ...fakeCovesReply) *fakeCovesReports {
	t.Helper()
	coves := &fakeCovesReports{replies: replies}
	coves.server = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		coves.mu.Lock()
		coves.requests = append(coves.requests, fakeCovesRequest{
			Path: r.URL.Path, Authorization: r.Header.Get("Authorization"), Body: body, At: time.Now(),
		})
		reply := covesReportFiled
		if len(coves.replies) > 0 {
			reply = coves.replies[min(coves.answered, len(coves.replies)-1)]
		}
		coves.answered++
		coves.mu.Unlock()
		reply(rw)
	}))
	t.Cleanup(coves.server.Close)
	return coves
}

// script replaces the replies: the next request gets the first.
func (c *fakeCovesReports) script(replies ...fakeCovesReply) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.replies = replies
	c.answered = 0
}

// received is every request so far, in arrival order.
func (c *fakeCovesReports) received() []fakeCovesRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]fakeCovesRequest(nil), c.requests...)
}

// covesReportFiled answers 200 with a createReport view.
func covesReportFiled(rw http.ResponseWriter) {
	rw.Header().Set("Content-Type", "application/json")
	_, _ = rw.Write([]byte(`{"id":1,"reasonType":"com.atproto.moderation.defs#reasonOther","reason":"",` +
		`"subject":{"$type":"com.atproto.repo.strongRef"},"reportedBy":"did:plc:x","createdAt":"2026-12-06T12:00:00Z"}`))
}

// covesReplyStatus answers status with an XRPC error body and, when header
// is not empty, header set to value.
func covesReplyStatus(status int, header, value string) fakeCovesReply {
	return func(rw http.ResponseWriter) {
		if header != "" {
			rw.Header().Set(header, value)
		}
		rw.Header().Set("Content-Type", "application/json")
		rw.WriteHeader(status)
		_, _ = fmt.Fprintf(rw, `{"error":"Scripted","message":"scripted %d"}`, status)
	}
}

// tokenClaimsOf decodes the payload of the bearer token in authorization
// without verifying it (covesreports' unit tests verify the signature), with
// aud normalized to a list.
func tokenClaimsOf(t *testing.T, authorization string) (iss string, aud []string) {
	t.Helper()
	token, ok := strings.CutPrefix(authorization, "Bearer ")
	require.True(t, ok, "a bearer token, got %q", authorization)
	parts := strings.Split(token, ".")
	require.Len(t, parts, 3, "a compact JWT")
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	require.NoError(t, err)
	var claims struct {
		Iss string          `json:"iss"`
		Aud json.RawMessage `json:"aud"`
	}
	require.NoError(t, json.Unmarshal(payload, &claims))
	var single string
	if json.Unmarshal(claims.Aud, &single) == nil {
		return claims.Iss, []string{single}
	}
	require.NoError(t, json.Unmarshal(claims.Aud, &aud), "aud is a string or a list")
	return claims.Iss, aud
}

// newReportFiler is the production filer over coves, signing with the
// harness's bridged actors' escrowed keys, with a 10ms first backoff;
// adjust, when not nil, changes the options.
func newReportFiler(t *testing.T, h *harness, coves *fakeCovesReports, adjust func(*covesreports.Options)) *covesreports.Client {
	t.Helper()
	options := covesreports.Options{
		AppViewURL: coves.server.URL,
		LabelerDID: reportLabelerDID,
		HTTPClient: coves.server.Client(),
		Keys:       identity.NewActorKeys(store.NewBridgedActors(h.db), h.custodian),
		Backoff:    10 * time.Millisecond,
	}
	if adjust != nil {
		adjust(&options)
	}
	filer, err := covesreports.New(options)
	require.NoError(t, err)
	return filer
}

// wireReports gives the dispatcher filer and reporterMints and rebuilds it
// over the current materializer with queueOptions.
func (w *groupFollowWorld) wireReports(t *testing.T, filer ReportFiler, reporterMints *FollowerSubscriptions,
	queueOptions QueueOptions) {
	t.Helper()
	h := w.h
	previous := h.handlerExtras
	h.handlerExtras = func(options *HandlerOptions) {
		if previous != nil {
			previous(options)
		}
		options.Reports = filer
		options.ReporterMints = reporterMints
	}
	h.rebuildDispatch(h.mat, h.client, queueOptions)
}

// reportQueueOptions is the queue the report tests drain: a parked event
// waits an hour unless a test makes it due.
var reportQueueOptions = QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour}

// directReportWorld is a federating hosted Group whose native post
// (directPostATURI, directPostCID) is announced, wired to file Flags on a
// fake Coves through the production filer; reporters are minted by the
// budgeted materializer through the follower mint limits.
type directReportWorld struct {
	*groupFollowWorld
	coves *fakeCovesReports
	mint  *mintFixture
	subs  *FollowerSubscriptions
}

// newDirectReportWorld builds the world with Coves answering replies (200
// when none).
func newDirectReportWorld(t *testing.T, replies ...fakeCovesReply) *directReportWorld {
	t.Helper()
	return newDirectReportWorldCapped(t, 0, replies...)
}

// newDirectReportWorldCapped is newDirectReportWorld with the per-host
// follower (and reporter) mint cap set to mintsPerHostPerHour (0 for the
// default).
func newDirectReportWorldCapped(t *testing.T, mintsPerHostPerHour int, replies ...fakeCovesReply) *directReportWorld {
	t.Helper()
	w := newGroupFollowWorld(t, true)
	testutil.TruncateIfExists(t, w.h.db, "group_announce_states", "stored_inbound_activities",
		"hosted_community_bans", reportFilingsTable)
	w.seedAnnouncedPost(t, groupFollowDID, directPostATURI, directPostRKey, directPostCID)
	materializer, fixture := newBudgetedMaterializer(t, w.h)
	subs := w.wireFollowerSubscriptionsCapped(t, materializer, fixture.clock.Now, mintsPerHostPerHour, reportQueueOptions)
	coves := newFakeCovesReports(t, replies...)
	w.wireReports(t, newReportFiler(t, w.h, coves, nil), subs, reportQueueOptions)
	return &directReportWorld{groupFollowWorld: w, coves: coves, mint: fixture, subs: subs}
}

// lemmyFlag is a Flag as Lemmy 0.19 sends a report of object to the Group:
// addressed to the Group in to and audience, the reason in summary and
// content.
func lemmyFlag(id, actor string, object any, summary, content string) map[string]any {
	return map[string]any{
		"@context": []any{"https://join-lemmy.org/context.json", "https://www.w3.org/ns/activitystreams"},
		"id":       id,
		"type":     "Flag",
		"actor":    actor,
		"to":       []any{groupFollowActorID},
		"object":   object,
		"summary":  summary,
		"content":  content,
		"audience": groupFollowActorID,
	}
}

// lemmyFlagID is a Lemmy Flag id on host, distinct per seq.
func lemmyFlagID(host string, seq int) string {
	return fmt.Sprintf("https://%s/activities/flag/5f1a0000-0000-4000-8000-%012d", host, seq)
}
