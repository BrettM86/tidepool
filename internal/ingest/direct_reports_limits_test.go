package ingest

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Remote Flags filed as reports (chunk 17, batch 3): the per-host Flag limit
// and the reporter mint limits shared with followers.

const (
	directReportDaveID = "https://lemmy.test/u/dave"
	directReportErinID = "https://lemmy.test/u/erin"
	// directReportGraceID reports from a host other than lemmy.test.
	directReportGraceID = "https://kbin.test/u/grace"
)

// limitFlagsPerHost rebuilds the world's user inbox with the per-host Flag
// limit set to perMinute.
func (w *directReportWorld) limitFlagsPerHost(perMinute int) {
	w.rebuildGroupInbox(func(options *InboxOptions) {
		options.FlagsPerHostPerMinute = perMinute
	})
}

// B10 (chunk 17): with FlagsPerHostPerMinute 2, four repo-less lemmy.test
// reporters flag the post within the minute: the first two are minted and
// filed, the last two are refused flag_rate_limited with no identity and no
// PLC post. A reporter on another host is still filed.
func TestDirectFlagsAreLimitedPerSendingHost(t *testing.T) {
	w := newDirectReportWorld(t)
	h := w.h
	w.limitFlagsPerHost(2)
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	carol := lemmyTestUser(h, directReportCarolID, "carol")
	dave := lemmyTestUser(h, directReportDaveID, "dave")
	erin := lemmyTestUser(h, directReportErinID, "erin")
	grace := lemmyTestUser(h, directReportGraceID, "grace")
	before := directRefusals(t, "flag_rate_limited")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(lemmyFlagID("lemmy.test", 1001),
		groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
	h.drain()
	// Each mint takes the next budget token.
	w.mint.clock.Advance(time.Minute)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(carol, lemmyFlag(lemmyFlagID("lemmy.test", 1002),
		directReportCarolID, directPostObjectID, "spam", "Carol reports this post")))
	h.drain()
	w.mint.clock.Advance(time.Minute)
	h.deliverToUserInbox(dave, lemmyFlag(lemmyFlagID("lemmy.test", 1003),
		directReportDaveID, directPostObjectID, "spam", "Dave reports this post"))
	h.deliverToUserInbox(erin, lemmyFlag(lemmyFlagID("lemmy.test", 1004),
		directReportErinID, directPostObjectID, "spam", "Erin reports this post"))
	h.drain()
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(grace, lemmyFlag(lemmyFlagID("kbin.test", 1005),
		directReportGraceID, directPostObjectID, "spam", "Grace reports this post")))
	h.drain()

	assert.Equal(t, int64(2), directRefusals(t, "flag_rate_limited")-before, "dave's and erin's flags are refused")
	assert.Equal(t, 0, bridgedActorRows(t, h.db, directReportDaveID), "dave is not minted")
	assert.Equal(t, 0, bridgedActorRows(t, h.db, directReportErinID), "erin is not minted")
	assert.Len(t, w.mint.plc.recordedPosts(), 3, "PLC posts: the mints of bob, carol and grace only")
	requests := w.coves.received()
	bodies := make([]map[string]any, 0, len(requests))
	issuers := make([]string, 0, len(requests))
	for _, request := range requests {
		bodies = append(bodies, request.Body)
		iss, _ := tokenClaimsOf(t, request.Authorization)
		issuers = append(issuers, iss)
	}
	assert.Equal(t, []map[string]any{
		reportBody("Bob reports this post", reportSubject(directPostATURI, directPostCID)),
		reportBody("Carol reports this post", reportSubject(directPostATURI, directPostCID)),
		reportBody("Grace reports this post", reportSubject(directPostATURI, directPostCID)),
	}, bodies, "bob's, carol's and grace's flags are filed")
	graceDID := bridgedDIDOf(t, h.db, directReportGraceID)
	require.NotEmpty(t, graceDID, "grace, on another host, is minted")
	assert.Equal(t, []string{bridgedDIDOf(t, h.db, groupFollowBobID), bridgedDIDOf(t, h.db, directReportCarolID), graceDID},
		issuers)
}

// B10 row (chunk 17): the per-host Flag limit is charged once per delivery.
// With FlagsPerHostPerMinute 1 and the PLC budget spent, bob's flag is
// admitted and parks on the budget while carol's, the second from
// lemmy.test, is refused; when the budget returns and bob's event is due
// (within the same minute) it is filed, not refused flag_rate_limited.
func TestDirectFlagHostLimitIsChargedOncePerDelivery(t *testing.T) {
	w := newDirectReportWorld(t)
	h := w.h
	ctx := context.Background()
	w.limitFlagsPerHost(1)
	require.NoError(t, w.mint.budget.Wait(ctx), "spend the budget's one free write")
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	carol := lemmyTestUser(h, directReportCarolID, "carol")
	flagID := lemmyFlagID("lemmy.test", 1011)
	before := directRefusals(t, "flag_rate_limited")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(flagID,
		groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
	h.deliverToUserInbox(carol, lemmyFlag(lemmyFlagID("lemmy.test", 1012),
		directReportCarolID, directPostObjectID, "spam", "Carol reports this post"))
	h.drain()

	requireParked(t, h, flagID, "DID mint rate exceeded")
	assert.Empty(t, w.coves.received(), "nothing is filed while bob's flag is parked")

	w.mint.clock.Advance(2 * time.Minute)
	makeInboxEventDue(t, h.db, flagID)
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "flag_rate_limited")-before,
		"only carol's flag is refused; bob's retry is not charged again")
	assert.Equal(t, 0, bridgedActorRows(t, h.db, directReportCarolID), "carol is not minted")
	bobDID := bridgedDIDOf(t, h.db, groupFollowBobID)
	require.NotEmpty(t, bobDID, "bob is minted on the refilled budget")
	requests := w.coves.received()
	require.Len(t, requests, 1, "bob's report is filed once")
	assert.Equal(t, reportBody("Bob reports this post", reportSubject(directPostATURI, directPostCID)), requests[0].Body)
	iss, _ := tokenClaimsOf(t, requests[0].Authorization)
	assert.Equal(t, bobDID, iss)
	assert.NotNil(t, queuedEventOf(t, h, flagID).ProcessedAt, "bob's event is processed")
}

// B11 (chunk 17): a repo-less reporter's mint obeys the follower mint
// limits. Held back by lemmy.test's spent per-host cap, or by an author
// parked on the mint budget, the reporter's Flag parks: no attempt spent,
// no refusal counted, no PLC post, nothing filed. Once the limit lifts and
// the event is due, the reporter is minted and the report filed once (a
// parked reporter never blocks its own later mint).
func TestDirectFlagReporterMintObeysTheFollowerMintLimits(t *testing.T) {
	rows := []struct {
		name string
		// mintsPerHostPerHour is the per-host follower mint cap (0: default).
		mintsPerHostPerHour int
		reporterID          string
		reporterName        string
		// arrange holds the reporter's mint back and returns the reporter's
		// Flag and the subject it names.
		arrange func(t *testing.T, w *directReportWorld, flagID string) (map[string]any, map[string]any)
		// release lifts the limit (the reporter's event is then made due).
		release func(t *testing.T, w *directReportWorld)
		// wantReason is the filed report's reason.
		wantReason string
	}{
		{name: "lemmy.test's per-host mint cap is spent",
			mintsPerHostPerHour: 1, reporterID: groupFollowBobID, reporterName: "bob",
			arrange: func(t *testing.T, w *directReportWorld, flagID string) (map[string]any, map[string]any) {
				h := w.h
				ctx := context.Background()
				require.NoError(t, w.mint.budget.Wait(ctx), "spend the budget's one free write")
				require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, w.follow(groupFollowAliceID)))
				h.drain()
				w.mint.clock.Advance(time.Minute)
				require.NoError(t, w.subs.Sweep(ctx))
				require.NotEmpty(t, bridgedDIDOf(t, h.db, groupFollowAliceID),
					"setup: alice's follower mint spends lemmy.test's cap")
				// A PLC token is free; only the per-host cap holds bob back.
				w.mint.clock.Advance(time.Minute)
				return lemmyFlag(flagID, groupFollowBobID, directPostObjectID, "spam", "Bob reports this post"),
					reportSubject(directPostATURI, directPostCID)
			},
			release: func(t *testing.T, w *directReportWorld) {
				w.mint.clock.Advance(61 * time.Minute)
			},
			wantReason: "Bob reports this post"},
		{name: "an author is parked on the mint budget",
			reporterID: directReportCarolID, reporterName: "carol",
			arrange: func(t *testing.T, w *directReportWorld, flagID string) (map[string]any, map[string]any) {
				h := w.h
				require.NoError(t, w.mint.budget.Wait(context.Background()), "spend the budget's one free write")
				bob := lemmyTestUser(h, groupFollowBobID, "bob")
				require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
					lemmyCreateNote(directBobCreateID, groupFollowBobID, directBobNoteID, directPostObjectID, "hello from bob")))
				h.drain()
				requireParked(t, h, directBobCreateID, "DID mint rate exceeded")
				// A PLC token is free; only bob's parked event holds carol back.
				w.mint.clock.Advance(2 * time.Minute)
				// Carol flags a post of a second Group, so her event does not
				// queue behind bob's.
				require.Equal(t, directOtherGroupActorID, w.addGroup(t, directOtherGroupDID, "other"))
				w.seedAnnouncedPost(t, directOtherGroupDID, directOtherPostATURI, directOtherPostRKey, directPostCID)
				flag := lemmyFlag(flagID, directReportCarolID, directOtherPostObjectID, "spam", "Carol reports this post")
				flag["to"] = []any{directOtherGroupActorID}
				flag["audience"] = directOtherGroupActorID
				return flag, reportSubject(directOtherPostATURI, directPostCID)
			},
			release: func(t *testing.T, w *directReportWorld) {
				h := w.h
				makeInboxEventDue(t, h.db, directBobCreateID)
				h.drain()
				require.NotEmpty(t, bridgedDIDOf(t, h.db, groupFollowBobID), "bob is minted on the free token")
				w.mint.clock.Advance(time.Minute)
			},
			wantReason: "Carol reports this post"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectReportWorldCapped(t, row.mintsPerHostPerHour)
			h := w.h
			flagID := lemmyFlagID("lemmy.test", 1101)
			reporter := lemmyTestUser(h, row.reporterID, row.reporterName)
			flag, subject := row.arrange(t, w, flagID)
			plcPostsBefore := len(w.mint.plc.recordedPosts())
			refusalsBefore := directRefusalSnapshot(t)

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(reporter, flag))
			h.drain()

			requireWaitingUnspent(t, h, flagID)
			assert.Equal(t, 0, bridgedActorRows(t, h.db, row.reporterID), "the reporter is not minted while parked")
			assert.Len(t, w.mint.plc.recordedPosts(), plcPostsBefore, "no PLC post while parked")
			assert.Empty(t, w.coves.received(), "nothing is filed while parked")
			assert.Equal(t, refusalsBefore, directRefusalSnapshot(t), "no refusal counted")

			row.release(t, w)
			makeInboxEventDue(t, h.db, flagID)
			h.drain()

			reporterDID := bridgedDIDOf(t, h.db, row.reporterID)
			require.NotEmpty(t, reporterDID, "the reporter is minted")
			assert.Len(t, w.mint.plc.recordedPosts(), 2, "two PLC posts: the earlier mint and the reporter's")
			requests := w.coves.received()
			require.Len(t, requests, 1, "the report is filed once")
			assert.Equal(t, reportBody(row.wantReason, subject), requests[0].Body)
			iss, _ := tokenClaimsOf(t, requests[0].Authorization)
			assert.Equal(t, reporterDID, iss)
			assert.Equal(t, refusalsBefore, directRefusalSnapshot(t), "no refusal counted")
		})
	}
}
