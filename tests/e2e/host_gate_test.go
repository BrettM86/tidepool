//go:build e2e

package e2e

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

// gate-peer (e2e/gate-peer, docker-compose.e2e.yml) is a minimal ActivityPub
// peer on the bridge's network at http://gate-peer. Its loopback control port
// arms 429s, makes its Groups Announce to the bridge, and lists every request
// it received with its arrival time.
const (
	gatePeerOrigin = "http://gate-peer"
	gatePeerHost   = "gate-peer"
	// gatePeerRetryAfter is the Retry-After the armed 429 carries, and
	// gatePeerHold the hold it must set.
	gatePeerRetryAfter = "40"
	gatePeerHold       = 40 * time.Second
	// gatePeerReleaseWindow bounds how long after the hold ends the parked
	// event's fetch must reach the peer.
	gatePeerReleaseWindow = 60 * time.Second
	// gatePeerHoldSlack is how far a stored time may sit after the literal
	// T+40s: the bridge stamps the hold when the 429's answer reaches it, a
	// moment after the peer recorded the request at T.
	gatePeerHoldSlack = 3 * time.Second
)

func gatePeerControlURL() string {
	return "http://127.0.0.1:" + envOr("GATE_PEER_E2E_PORT", "3014")
}

// gatePeerRequest is one request gate-peer received.
type gatePeerRequest struct {
	At     time.Time `json:"at"`
	Method string    `json:"method"`
	Path   string    `json:"path"`
	Signed bool      `json:"signed"`
	KeyID  string    `json:"key_id"`
	Status int       `json:"status"`
}

func (r gatePeerRequest) String() string {
	return fmt.Sprintf("%s %s %s signed=%t key=%q status=%d",
		r.At.Format(time.RFC3339Nano), r.Method, r.Path, r.Signed, r.KeyID, r.Status)
}

// gatePeerControl calls one gate-peer control endpoint, decoding a JSON answer
// into out when out is not nil.
func gatePeerControl(method, path string, body, out any) error {
	var reader *bytes.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(raw)
	} else {
		reader = bytes.NewReader(nil)
	}
	request, err := http.NewRequest(method, gatePeerControlURL()+path, reader)
	if err != nil {
		return err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{Timeout: 30 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode/100 != 2 {
		return fmt.Errorf("gate-peer %s %s: status %d", method, path, response.StatusCode)
	}
	if out != nil {
		return json.NewDecoder(response.Body).Decode(out)
	}
	return nil
}

func gatePeerRequests(t *testing.T) []gatePeerRequest {
	t.Helper()
	var list struct {
		Requests []gatePeerRequest `json:"requests"`
	}
	if err := gatePeerControl(http.MethodGet, "/control/requests", nil, &list); err != nil {
		t.Fatalf("read gate-peer requests: %v", err)
	}
	return list.Requests
}

// armGatePeerRateLimit makes gate-peer answer the next count requests for path
// 429 with retryAfter.
func armGatePeerRateLimit(t *testing.T, path string, count int, retryAfter string) {
	t.Helper()
	if err := gatePeerControl(http.MethodPost, "/control/rate-limit",
		map[string]any{"path": path, "count": count, "retry_after": retryAfter}, nil); err != nil {
		t.Fatalf("arm gate-peer 429 on %s: %v", path, err)
	}
}

// awaitGatePeerRequest polls gate-peer's request list until match holds for
// one, and returns it with its index; reaching deadline fails the test.
func awaitGatePeerRequest(t *testing.T, desc string, deadline time.Time, match func(gatePeerRequest) bool) (gatePeerRequest, int) {
	t.Helper()
	for {
		requests := gatePeerRequests(t)
		for index, request := range requests {
			if match(request) {
				return request, index
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("gate-peer saw no %s by %s (%d requests in all)", desc, deadline.Format(time.RFC3339Nano), len(requests))
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// gatePeerNodeInfoPath reports whether path is a nodeinfo document: the
// nodeinfo caches and the follower-host probe read only these, and stage one
// does not gate them.
func gatePeerNodeInfoPath(path string) bool {
	return strings.HasPrefix(path, "/.well-known/nodeinfo") || strings.HasPrefix(path, "/nodeinfo/")
}

// stageOneGated reports whether request is one stage one's gate holds back on
// a fetch hold: a signed ap.Client GET (actors, objects, collections, media,
// WebFinger), or an inbox POST signed by the bridge's service actor.
func stageOneGated(request gatePeerRequest, serviceKeyID string) bool {
	if gatePeerNodeInfoPath(request.Path) {
		return false
	}
	switch request.Method {
	case http.MethodGet:
		return request.Signed
	case http.MethodPost:
		return request.KeyID == serviceKeyID
	}
	return false
}

// gatePeerEvent is the queued inbox event's scheduling state.
type gatePeerEvent struct {
	attempts      int
	nextAttemptAt time.Time
	claimedUntil  sql.NullTime
	processedAt   sql.NullTime
	failedAt      sql.NullTime
	lastError     string
}

func (e gatePeerEvent) String() string {
	return fmt.Sprintf("attempts=%d next_attempt_at=%s claimed_until=%v processed_at=%v failed_at=%v error=%q",
		e.attempts, e.nextAttemptAt.UTC().Format(time.RFC3339Nano), e.claimedUntil, e.processedAt, e.failedAt, e.lastError)
}

func readGatePeerEvent(t *testing.T, db *sql.DB, activityID string) gatePeerEvent {
	t.Helper()
	var event gatePeerEvent
	err := db.QueryRowContext(t.Context(), `
		SELECT attempts, next_attempt_at, claimed_until, processed_at, failed_at, COALESCE(error, '')
		FROM inbox_events WHERE activity_id = $1`, activityID).
		Scan(&event.attempts, &event.nextAttemptAt, &event.claimedUntil, &event.processedAt, &event.failedAt, &event.lastError)
	if err != nil {
		t.Fatalf("read inbox event %s: %v", activityID, err)
	}
	return event
}

// readFetchHold reads the instances row's fetch_rate_limited_until for host;
// found is false when the host has no row.
func readFetchHold(t *testing.T, db *sql.DB, host string) (hold sql.NullTime, found bool) {
	t.Helper()
	err := db.QueryRowContext(t.Context(),
		`SELECT fetch_rate_limited_until FROM instances WHERE host = $1`, host).Scan(&hold)
	if err == sql.ErrNoRows {
		return sql.NullTime{}, false
	}
	if err != nil {
		t.Fatalf("read instances row for %s: %v", host, err)
	}
	return hold, true
}

// withinHoldSlack reports whether got is want or at most gatePeerHoldSlack
// after it (a second before is allowed for timestamp rounding).
func withinHoldSlack(got, want time.Time) bool {
	offset := got.Sub(want)
	return offset >= -time.Second && offset <= gatePeerHoldSlack
}

// gatePeerAnnounce has gate-peer sign, as Group group, an Announce of object
// (a bare IRI or an inline activity) and POST it to the bridge's inbox, which
// must accept it; it returns the Announce's id.
func gatePeerAnnounce(t *testing.T, group string, object any) string {
	t.Helper()
	var announced struct {
		ID     string `json:"id"`
		Status int    `json:"status"`
		Body   string `json:"body"`
	}
	if err := gatePeerControl(http.MethodPost, "/control/announce",
		map[string]any{"group": group, "object": object}, &announced); err != nil {
		t.Fatalf("%s's Announce: %v", group, err)
	}
	if announced.Status != http.StatusAccepted {
		t.Fatalf("bridge inbox answered %s's Announce %d (%s), want %d", group, announced.Status, announced.Body, http.StatusAccepted)
	}
	return announced.ID
}

// TestHostGate_FetchHoldParksQueuedEventAcrossRestart is DoD 03 item 40: a
// queued inbox event from a local peer whose processing fetch the peer answers
// 429 Retry-After: 40 at T is parked until T+40s with its attempt handed back,
// the peer's instances row holds fetches until T+40s, and the hold survives a
// restart: inside it an admin subscribe of a Group on the peer fails and the
// peer receives no request stage one gates, and within 60s after it ends the
// parked event is claimed and its fetch reaches the peer.
//
// The event is a Group's Announce of an inline Undo{Delete} by the author of a
// Page the bridge materialized from that Group and then deleted on the
// author's own Delete: the queue processes it in handleUndoDelete, whose
// restore re-fetches the Page from the peer (fetchBoundSameAuthority), the
// fetch the peer answers 429. An Undo is not content, so the queue parks it
// rather than deferring it to backfill as it would an announced Page IRI. A
// bare Like is dropped, a bare Undo of an IRI is skipped, a Like's origin
// check never fails its event, and a 429 on the signature key fetch is an
// inbox 503 before anything is queued, so none of those shapes would reach the
// queue's fetch.
//
// Serial: it restarts the bridge.
func TestHostGate_FetchHoldParksQueuedEventAcrossRestart(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newStackHarness(t)
	db := openTidepoolDB(t)
	serviceKeyID := envOr("BRIDGE_E2E_SCHEME", "http") + "://" + bridgeHostname() + "/actor#main-key"

	alpha := "gatea" + h.suffix
	beta := "gateb" + h.suffix
	alphaIRI := gatePeerOrigin + "/c/" + alpha
	betaIRI := gatePeerOrigin + "/c/" + beta
	// The Page's author is the Person named by the Page's own last path
	// segment (gate-peer's /c/{name}/post/{id}).
	postID := "gateu" + h.suffix
	pagePath := "/c/" + alpha + "/post/" + postID
	pageIRI := gatePeerOrigin + pagePath
	authorIRI := gatePeerOrigin + "/u/" + postID
	t.Cleanup(func() {
		_ = gatePeerControl(http.MethodPost, "/control/rate-limit",
			map[string]any{"path": pagePath, "count": 0}, nil)
		for _, community := range []string{alphaIRI, betaIRI} {
			_ = h.adminDo(http.MethodDelete, "/admin/communities", map[string]any{"community": community}, nil)
		}
	})

	// The bridge follows alpha (gate-peer accepts every Follow) and finishes
	// alpha's backfill, so no request from the subscription is in flight when
	// the 429 lands.
	h.subscribeCommunity(t, alphaIRI)
	backfillDeadline := time.Now().Add(eventTimeout)
	for {
		state, ok := h.findCommunity(t, alphaIRI, alphaIRI)
		if ok && state.LastBackfillAt != "" {
			break
		}
		if time.Now().After(backfillDeadline) {
			t.Fatalf("alpha's backfill did not finish within %s (state %+v)", eventTimeout, state)
		}
		time.Sleep(500 * time.Millisecond)
	}

	// alpha announces the Page (bare IRI) and the bridge materializes it,
	// minting its author; then alpha announces the author's Delete of it and
	// the bridge deletes it.
	gatePeerAnnounce(t, alpha, pageIRI)
	awaitAPObjectATURI(t, db, pageIRI)
	deleteActivity := map[string]any{
		"id":     gatePeerOrigin + "/activities/delete/" + postID,
		"type":   "Delete",
		"actor":  authorIRI,
		"object": pageIRI,
		"to":     []string{"https://www.w3.org/ns/activitystreams#Public"},
		"cc":     []string{alphaIRI},
	}
	deleteAnnounce := gatePeerAnnounce(t, alpha, deleteActivity)
	deletedDeadline := time.Now().Add(eventTimeout)
	for {
		var deletedAt sql.NullTime
		if err := db.QueryRowContext(t.Context(),
			`SELECT deleted_at FROM ap_objects WHERE ap_id = $1`, pageIRI).Scan(&deletedAt); err != nil {
			t.Fatalf("read ap_objects row for %s: %v", pageIRI, err)
		}
		if deletedAt.Valid {
			break
		}
		if time.Now().After(deletedDeadline) {
			t.Fatalf("the author's Delete of %s was not applied within %s (event: %s)",
				pageIRI, eventTimeout, readGatePeerEvent(t, db, deleteAnnounce))
		}
		time.Sleep(500 * time.Millisecond)
	}
	// Nothing the materialization started may still be in flight when the
	// 429 lands: wait for a quiet peer.
	quietDeadline := time.Now().Add(eventTimeout)
	for {
		requests := gatePeerRequests(t)
		if len(requests) > 0 && time.Since(requests[len(requests)-1].At) >= 3*time.Second {
			break
		}
		if time.Now().After(quietDeadline) {
			t.Fatalf("gate-peer kept receiving requests for %s after the Delete", eventTimeout)
		}
		time.Sleep(500 * time.Millisecond)
	}

	// The event: alpha announces the author's Undo of that Delete, inline.
	// Restoring the Page re-fetches it, and the peer answers that fetch 429.
	armGatePeerRateLimit(t, pagePath, 1, gatePeerRetryAfter)
	announcedID := gatePeerAnnounce(t, alpha, map[string]any{
		"id":     gatePeerOrigin + "/activities/undo/" + postID,
		"type":   "Undo",
		"actor":  authorIRI,
		"object": deleteActivity,
		"to":     []string{"https://www.w3.org/ns/activitystreams#Public"},
		"cc":     []string{alphaIRI},
	})

	limited, limitedIndex := awaitGatePeerRequest(t, "429 on "+pagePath, time.Now().Add(eventTimeout),
		func(request gatePeerRequest) bool {
			return request.Path == pagePath && request.Status == http.StatusTooManyRequests
		})
	T := limited.At
	holdEnd := T.Add(gatePeerHold)
	t.Logf("gate-peer answered %s 429 at T=%s", pagePath, T.Format(time.RFC3339Nano))

	// The event parks until T+40s with its attempt handed back, and the
	// peer's row holds fetches until T+40s. Both are read well inside the
	// hold.
	var (
		hold     sql.NullTime
		hasRow   bool
		event    gatePeerEvent
		parked   bool
		checkEnd = T.Add(20 * time.Second)
	)
	for {
		hold, hasRow = readFetchHold(t, db, gatePeerHost)
		event = readGatePeerEvent(t, db, announcedID)
		parked = hold.Valid && withinHoldSlack(hold.Time, holdEnd) &&
			!event.claimedUntil.Valid && !event.processedAt.Valid && !event.failedAt.Valid &&
			withinHoldSlack(event.nextAttemptAt, holdEnd) && event.attempts == 0
		if parked || time.Now().After(checkEnd) {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if !hasRow {
		t.Fatalf("gate-peer has no instances row by T+20s; want fetch_rate_limited_until = T+40s (%s)", holdEnd.Format(time.RFC3339Nano))
	}
	if !hold.Valid {
		t.Fatalf("instances row for %s has fetch_rate_limited_until NULL at T+20s, want T+40s (%s); event: %s",
			gatePeerHost, holdEnd.Format(time.RFC3339Nano), event)
	}
	if !withinHoldSlack(hold.Time, holdEnd) {
		t.Fatalf("instances row for %s has fetch_rate_limited_until %s, want T+40s (%s)",
			gatePeerHost, hold.Time.UTC().Format(time.RFC3339Nano), holdEnd.Format(time.RFC3339Nano))
	}
	if !parked {
		t.Fatalf("inbox event %s is not parked until T+40s (%s) with attempts 0: %s",
			announcedID, holdEnd.Format(time.RFC3339Nano), event)
	}
	storedHold := hold.Time

	// Restart inside the hold: the stored hold is reloaded unchanged.
	h.restartTidepool(t)
	if restarted := time.Now(); !restarted.Before(holdEnd) {
		t.Fatalf("restart finished at %s, not inside the hold (ends %s)", restarted.Format(time.RFC3339Nano), holdEnd.Format(time.RFC3339Nano))
	}
	hold, _ = readFetchHold(t, db, gatePeerHost)
	if !hold.Valid || !hold.Time.Equal(storedHold) {
		t.Fatalf("after the restart, fetch_rate_limited_until for %s reads %v, want %s",
			gatePeerHost, hold, storedHold.UTC().Format(time.RFC3339Nano))
	}

	// A stage-one fetch path during the hold: subscribing a Group on the
	// held peer fails.
	subscribeErr := h.adminDo(http.MethodPost, "/admin/communities", map[string]any{"community": betaIRI}, nil)
	if subscribed := time.Now(); !subscribed.Before(holdEnd) {
		t.Fatalf("subscribe of %s returned at %s, not inside the hold (ends %s)", betaIRI, subscribed.Format(time.RFC3339Nano), holdEnd.Format(time.RFC3339Nano))
	}
	if subscribeErr == nil {
		t.Errorf("subscribe of %s on the held peer succeeded inside the hold; want it to fail", betaIRI)
	}

	// Within 60s after T+40s the parked event is claimed and its fetch
	// reaches the peer.
	released, _ := awaitGatePeerRequest(t, "fetch of "+pagePath+" after the hold", holdEnd.Add(gatePeerReleaseWindow),
		func(request gatePeerRequest) bool {
			return request.Path == pagePath && !request.At.Before(holdEnd)
		})
	t.Logf("parked event's fetch reached gate-peer at %s", released.At.Format(time.RFC3339Nano))
	if event := readGatePeerEvent(t, db, announcedID); event.attempts == 0 && !event.processedAt.Valid {
		t.Errorf("inbox event %s was not claimed after the hold: %s", announcedID, event)
	}

	// From the 429 until T+40s the peer received no request stage one gates.
	var gated, ungated []string
	for index, request := range gatePeerRequests(t) {
		if index == limitedIndex || !request.At.After(T) || !request.At.Before(holdEnd) {
			continue
		}
		if stageOneGated(request, serviceKeyID) {
			gated = append(gated, request.String())
		} else {
			ungated = append(ungated, request.String())
		}
	}
	if len(ungated) > 0 {
		t.Logf("ungated requests inside the hold (not counted):\n  %s", strings.Join(ungated, "\n  "))
	}
	if len(gated) > 0 {
		t.Errorf("gate-peer received %d gated requests between T and T+40s, want 0:\n  %s", len(gated), strings.Join(gated, "\n  "))
	}
}
