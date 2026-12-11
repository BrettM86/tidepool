package ingest

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/covesreports"
	"tidepool/internal/store"
)

// Remote Flags filed as reports (chunk 17, batch 2): dedupe, consent,
// parking on the mint budget, and the filer's answers.

const (
	// directReportCarolID is a second lemmy.test reporter.
	directReportCarolID = "https://lemmy.test/u/carol"
	// directReportCommentATURI is the native comment seedCommentChain(t, 1)
	// records under the Group's announced post (its CID is directPostCID).
	directReportCommentATURI = "at://" + directPostAuthorDID + "/social.coves.community.comment/3mchain000000"
)

// reportSubject is the strongRef a createReport body names.
func reportSubject(uri, cid string) map[string]any {
	return map[string]any{"$type": "com.atproto.repo.strongRef", "uri": uri, "cid": cid}
}

// reportBody is a createReport body with reason #reasonOther.
func reportBody(reason string, subject map[string]any) map[string]any {
	return map[string]any{"reasonType": reportReasonOther, "reason": reason, "subject": subject}
}

// queuedEventOf is activityID's inbox event with its queue state.
func queuedEventOf(t *testing.T, h *harness, activityID string) *store.InboxEvent {
	t.Helper()
	event, err := h.events.GetEvent(context.Background(), activityID)
	require.NoError(t, err)
	return event
}

// requireWaitingUnspent requires activityID's inbox event to be waiting
// (neither processed nor failed) with no attempt spent: a queue park.
func requireWaitingUnspent(t *testing.T, h *harness, activityID string) {
	t.Helper()
	event := queuedEventOf(t, h, activityID)
	require.Nilf(t, event.ProcessedAt, "%s waits (error %q)", activityID, event.Error)
	require.Nil(t, event.FailedAt, "%s is not failed", activityID)
	require.Equal(t, 0, event.Attempts, "%s's park spends no attempt", activityID)
}

// B6 (chunk 17): bob's filed flag of the post survives a rebuild of the
// handler and filer over the same database: his repeat flag of the post
// (a new activity id) files nothing, while his summary-only flag of the
// Group's native comment and carol's flag of the post are each filed.
// Exactly 3 reports reach Coves.
func TestDirectFlagDedupeIsDurableAndPerSubjectAndReporter(t *testing.T) {
	w := newDirectReportWorld(t)
	h := w.h
	commentObjectID := w.seedCommentChain(t, 1)
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	carol := lemmyTestUser(h, directReportCarolID, "carol")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(lemmyFlagID("lemmy.test", 601),
		groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
	h.drain()
	require.Len(t, w.coves.received(), 1, "bob's first flag of the post is filed")

	// A restart: a fresh filer and handler over the same database.
	w.wireReports(t, newReportFiler(t, h, w.coves, nil), w.subs, reportQueueOptions)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(lemmyFlagID("lemmy.test", 602),
		groupFollowBobID, directPostObjectID, "spam", "Bob reports this post again")))
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(lemmyFlagID("lemmy.test", 603),
		groupFollowBobID, commentObjectID, "Harassment in this comment", "")))
	h.drain()
	// Carol's mint takes the next budget token.
	w.mint.clock.Advance(time.Minute)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(carol, lemmyFlag(lemmyFlagID("lemmy.test", 604),
		directReportCarolID, directPostObjectID, "spam", "Carol reports this post")))
	h.drain()

	bobDID := bridgedDIDOf(t, h.db, groupFollowBobID)
	carolDID := bridgedDIDOf(t, h.db, directReportCarolID)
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
		reportBody("Harassment in this comment", reportSubject(directReportCommentATURI, directPostCID)),
		reportBody("Carol reports this post", reportSubject(directPostATURI, directPostCID)),
	}, bodies, "exactly 3 reports: bob's repeat flag of the post is not filed again")
	require.NotEmpty(t, carolDID, "carol is minted")
	assert.Equal(t, []string{bobDID, bobDID, carolDID}, issuers)
}

// B7 (chunk 17): a reporter who withholds bridging consent, by a #nobridge
// profile with no repo or by a stored consent of nobridge, is refused
// reporter_consent_withheld: nothing filed, no identity minted or changed.
func TestDirectFlagFromAReporterWithoutConsentIsRefused(t *testing.T) {
	const storedBobDID = "did:plc:nobridgebob2222222222222"
	rows := []struct {
		name string
		// arrange serves bob and returns his stored row (nil when none).
		arrange func(t *testing.T, w *directReportWorld) (*remoteActor, *store.BridgedActor)
	}{
		{name: "repo-less reporter whose profile carries #nobridge",
			arrange: func(t *testing.T, w *directReportWorld) (*remoteActor, *store.BridgedActor) {
				return w.h.newRemoteActor(groupFollowBobID, noBridgePerson(t, groupFollowBobID, "bob")), nil
			}},
		{name: "existing reporter whose stored consent is nobridge",
			arrange: func(t *testing.T, w *directReportWorld) (*remoteActor, *store.BridgedActor) {
				ctx := context.Background()
				actors := store.NewBridgedActors(w.h.db)
				_, err := actors.UpsertActor(ctx, store.BridgedActor{
					APActorID:         groupFollowBobID,
					ActorType:         store.ActorTypePerson,
					DID:               storedBobDID,
					PreferredUsername: "bob",
					ConsentState:      store.ConsentStateNoBridge,
				})
				require.NoError(t, err)
				require.NoError(t, actors.MarkProfileSynced(ctx, groupFollowBobID, time.Now(), "bob"))
				stored, err := actors.GetByAPActorID(ctx, groupFollowBobID)
				require.NoError(t, err)
				require.Equal(t, store.ConsentStateNoBridge, stored.ConsentState, "setup: bob's consent is nobridge")
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), stored
			}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectReportWorld(t)
			h := w.h
			bob, storedBefore := row.arrange(t, w)
			before := directRefusals(t, "reporter_consent_withheld")

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(lemmyFlagID("lemmy.test", 701),
				groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, "reporter_consent_withheld")-before,
				"one reporter_consent_withheld refusal")
			assert.Empty(t, w.coves.received(), "nothing is filed")
			assert.Empty(t, w.mint.plc.recordedPosts(), "no PLC post")
			if storedBefore == nil {
				assert.Equal(t, 0, bridgedActorRows(t, h.db, groupFollowBobID), "bob is not minted")
				return
			}
			storedAfter, err := store.NewBridgedActors(h.db).GetByAPActorID(context.Background(), groupFollowBobID)
			require.NoError(t, err)
			assert.Equal(t, storedBefore, storedAfter, "bob's row is unchanged")
		})
	}
}

// B8 (chunk 17): with the PLC budget spent, a Flag from a reporter who needs
// a mint parks on the budget (no attempt spent, nothing filed); once the
// budget refills and the event is due, the reporter is minted and the
// report filed once.
func TestDirectFlagParksOnTheMintBudgetThenFiles(t *testing.T) {
	w := newDirectReportWorld(t)
	h := w.h
	ctx := context.Background()
	flagID := lemmyFlagID("lemmy.test", 801)
	require.NoError(t, w.mint.budget.Wait(ctx), "spend the budget's one free write")
	bob := lemmyTestUser(h, groupFollowBobID, "bob")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(flagID,
		groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
	h.drain()

	requireParked(t, h, flagID, "DID mint rate exceeded")
	assert.Equal(t, 0, queuedEventOf(t, h, flagID).Attempts, "the park spends no attempt")
	assert.Equal(t, 0, bridgedActorRows(t, h.db, groupFollowBobID), "bob is not minted while parked")
	assert.Empty(t, w.coves.received(), "nothing is filed while parked")

	w.mint.clock.Advance(2 * time.Minute)
	makeInboxEventDue(t, h.db, flagID)
	h.drain()

	bobDID := bridgedDIDOf(t, h.db, groupFollowBobID)
	require.NotEmpty(t, bobDID, "bob is minted on the refilled budget")
	assert.Len(t, w.mint.plc.recordedPosts(), 1, "one PLC post: bob's mint")
	requests := w.coves.received()
	require.Len(t, requests, 1, "the report is filed once")
	assert.Equal(t, reportBody("Bob reports this post", reportSubject(directPostATURI, directPostCID)), requests[0].Body)
	iss, _ := tokenClaimsOf(t, requests[0].Authorization)
	assert.Equal(t, bobDID, iss)
}

// B9 (chunk 17): how Coves's answers to the filer settle bob's Flag. A 503
// is retried and filed; a 400 is refused report_rejected and the event
// processed; a 429 with Retry-After: 2 is waited out at least 2s and filed;
// 429s outlasting the filer's in-process attempts park the event (no
// attempt, nothing counted) until Coves answers 200 and it is due.
func TestDirectFlagFilerAnswers(t *testing.T) {
	filedBody := reportBody("Bob reports this post", reportSubject(directPostATURI, directPostCID))
	rows := []struct {
		name    string
		replies []fakeCovesReply
		// adjust, when not nil, changes the filer's options.
		adjust func(*covesreports.Options)
		// check asserts the outcome after the first drain.
		check func(t *testing.T, w *directReportWorld, flagID string, refusalsBefore map[string]int64)
	}{
		{name: "503 then 200",
			replies: []fakeCovesReply{covesReplyStatus(http.StatusServiceUnavailable, "", ""), covesReportFiled},
			check: func(t *testing.T, w *directReportWorld, flagID string, refusalsBefore map[string]int64) {
				requests := w.coves.received()
				require.Len(t, requests, 2, "the 503 is retried once and the report filed")
				assert.Equal(t, filedBody, requests[1].Body)
				assert.Equal(t, refusalsBefore, directRefusalSnapshot(t), "no refusal counted")
				assert.NotNil(t, queuedEventOf(t, w.h, flagID).ProcessedAt, "the event is processed")
			}},
		{name: "400",
			replies: []fakeCovesReply{covesReplyStatus(http.StatusBadRequest, "", "")},
			check: func(t *testing.T, w *directReportWorld, flagID string, refusalsBefore map[string]int64) {
				assert.Len(t, w.coves.received(), 1, "a 400 is not retried")
				assert.Equal(t, int64(1), directRefusals(t, "report_rejected")-refusalsBefore["report_rejected"],
					"one report_rejected refusal")
				event := queuedEventOf(t, w.h, flagID)
				assert.NotNil(t, event.ProcessedAt, "the event is processed")
				assert.Nil(t, event.FailedAt, "the event is not failed")
			}},
		{name: "429 with Retry-After 2 then 200",
			replies: []fakeCovesReply{covesReplyStatus(http.StatusTooManyRequests, "Retry-After", "2"), covesReportFiled},
			check: func(t *testing.T, w *directReportWorld, flagID string, refusalsBefore map[string]int64) {
				requests := w.coves.received()
				require.Len(t, requests, 2, "the 429 is retried once and the report filed")
				assert.GreaterOrEqual(t, requests[1].At.Sub(requests[0].At), 2*time.Second,
					"the retry waits out Retry-After")
				assert.Equal(t, filedBody, requests[1].Body)
				assert.Equal(t, refusalsBefore, directRefusalSnapshot(t), "no refusal counted")
				assert.NotNil(t, queuedEventOf(t, w.h, flagID).ProcessedAt, "the event is processed")
			}},
		{name: "429 sustained beyond the filer's attempts",
			replies: []fakeCovesReply{covesReplyStatus(http.StatusTooManyRequests, "", "")},
			adjust:  func(options *covesreports.Options) { options.Attempts = 2 },
			check: func(t *testing.T, w *directReportWorld, flagID string, refusalsBefore map[string]int64) {
				h := w.h
				require.NotEmpty(t, w.coves.received(), "the filer reached Coves")
				requireWaitingUnspent(t, h, flagID)
				assert.Equal(t, refusalsBefore, directRefusalSnapshot(t), "no refusal counted")

				throttled := len(w.coves.received())
				w.coves.script(covesReportFiled)
				makeInboxEventDue(t, h.db, flagID)
				h.drain()

				requests := w.coves.received()
				require.Len(t, requests, throttled+1, "once due, the report is filed with one request")
				assert.Equal(t, filedBody, requests[throttled].Body)
				assert.NotNil(t, queuedEventOf(t, h, flagID).ProcessedAt, "the event is processed")
				assert.Equal(t, refusalsBefore, directRefusalSnapshot(t), "no refusal counted")
			}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectReportWorld(t, row.replies...)
			h := w.h
			if row.adjust != nil {
				w.wireReports(t, newReportFiler(t, h, w.coves, row.adjust), w.subs, reportQueueOptions)
			}
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			flagID := lemmyFlagID("lemmy.test", 901)
			refusalsBefore := directRefusalSnapshot(t)

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(flagID,
				groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
			h.drain()

			row.check(t, w, flagID, refusalsBefore)
		})
	}
}

// rejectingFiler refuses every report with ErrRejected that carries no
// *covesreports.RefusedError.
type rejectingFiler struct{}

func (rejectingFiler) File(context.Context, covesreports.Report) error {
	return fmt.Errorf("filer: %w", covesreports.ErrRejected)
}

// A rejection that is not a *covesreports.RefusedError is still refused
// report_rejected, not a panic.
func TestDirectFlagRejectedWithoutRefusalDetailIsRefused(t *testing.T) {
	w := newDirectReportWorld(t)
	h := w.h
	w.wireReports(t, rejectingFiler{}, w.subs, reportQueueOptions)
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	flagID := lemmyFlagID("lemmy.test", 902)
	before := directRefusals(t, "report_rejected")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(flagID,
		groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "report_rejected")-before, "one report_rejected refusal")
	assert.NotNil(t, queuedEventOf(t, h, flagID).ProcessedAt, "the event is processed")
}
