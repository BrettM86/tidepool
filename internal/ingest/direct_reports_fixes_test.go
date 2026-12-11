package ingest

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// Remote Flags filed as reports, fix round 1 (chunk 17): queue isolation,
// the filing claim, permanent refusals and the reporter's consent and type.

// TestDirectFlagParkedOnTheHostCapDoesNotHoldTheGroupsQueue: bob's Flag
// parks on lemmy.test's spent mint cap; a later Like of the same Group's
// post by dave is processed at once, not held behind the parked Flag.
func TestDirectFlagParkedOnTheHostCapDoesNotHoldTheGroupsQueue(t *testing.T) {
	w := newDirectReportWorldCapped(t, 1)
	h := w.h
	ctx := context.Background()
	require.NoError(t, w.mint.budget.Wait(ctx), "spend the budget's one free write")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, w.follow(groupFollowAliceID)))
	h.drain()
	w.mint.clock.Advance(time.Minute)
	require.NoError(t, w.subs.Sweep(ctx))
	require.NotEmpty(t, bridgedDIDOf(t, h.db, groupFollowAliceID), "setup: alice's mint spends lemmy.test's cap")
	w.mint.clock.Advance(time.Minute)
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	dave := lemmyTestUser(h, directDaveID, "dave")
	flagID := lemmyFlagID("lemmy.test", 1201)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(flagID,
		groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
	h.drain()
	requireWaitingUnspent(t, h, flagID)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(dave,
		lemmy019Vote(directDaveDislikeID, "Dislike", directDaveID, directPostObjectID, groupFollowActorID)))
	h.drain()

	vote := queuedEventOf(t, h, directDaveDislikeID)
	assert.NotNilf(t, vote.ProcessedAt, "dave's vote is processed behind no Flag (error %q)", vote.Error)
	requireWaitingUnspent(t, h, flagID)
}

// reportFiling is a remote_report_filings row's filing state.
type reportFiling struct {
	exists, filed bool
}

func reportFilingOf(t *testing.T, h *harness, subjectURI, reporter string) reportFiling {
	t.Helper()
	var filing reportFiling
	err := h.db.QueryRowContext(context.Background(), `
		SELECT true, filed_at IS NOT NULL FROM remote_report_filings
		WHERE subject_uri = $1 AND reporter_ap_id = $2`, subjectURI, reporter).Scan(&filing.exists, &filing.filed)
	if err != nil {
		require.ErrorContains(t, err, "no rows")
	}
	return filing
}

// TestDirectFlagClaimsItsFilingBeforeFiling: while Coves files bob's
// report, its (subject, reporter) row is already claimed and not yet
// filed; once Coves answered 200 it is filed.
func TestDirectFlagClaimsItsFilingBeforeFiling(t *testing.T) {
	var w *directReportWorld
	var during reportFiling
	w = newDirectReportWorld(t, func(rw http.ResponseWriter) {
		during = reportFilingOf(t, w.h, directPostATURI, groupFollowBobID)
		covesReportFiled(rw)
	})
	h := w.h
	bob := lemmyTestUser(h, groupFollowBobID, "bob")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(lemmyFlagID("lemmy.test", 1301),
		groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
	h.drain()

	require.Len(t, w.coves.received(), 1)
	assert.Equal(t, reportFiling{exists: true}, during, "claimed, not filed, while Coves files it")
	assert.Equal(t, reportFiling{exists: true, filed: true}, reportFilingOf(t, h, directPostATURI, groupFollowBobID))
}

// TestDirectFlagFiledButNotRecordedIsNotFiledAgain: Coves files bob's
// report, then recording the filing fails. The event is processed (not
// retried): exactly one report reaches Coves.
func TestDirectFlagFiledButNotRecordedIsNotFiledAgain(t *testing.T) {
	w := newDirectReportWorld(t)
	h := w.h
	ctx := context.Background()
	_, err := h.db.ExecContext(ctx, `
		CREATE OR REPLACE FUNCTION refuse_report_filing() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'filing record refused'; END $$;
		CREATE TRIGGER refuse_report_filing BEFORE UPDATE ON remote_report_filings
		FOR EACH ROW EXECUTE FUNCTION refuse_report_filing();`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := h.db.ExecContext(context.Background(), `
			DROP TRIGGER IF EXISTS refuse_report_filing ON remote_report_filings;
			DROP FUNCTION IF EXISTS refuse_report_filing();`)
		assert.NoError(t, err)
	})
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	flagID := lemmyFlagID("lemmy.test", 1401)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(flagID,
		groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
	h.drain()
	makeInboxEventDue(t, h.db, flagID)
	h.drain()

	assert.Len(t, w.coves.received(), 1, "one report")
	event := queuedEventOf(t, h, flagID)
	assert.NotNil(t, event.ProcessedAt, "the event is processed, not retried")
	assert.Nil(t, event.FailedAt)
}

// TestDirectFlagUnfileableIsRefused: a Coves 401 (one request) and a
// subject with no CID (no request) are refused report_unfileable, the
// event processed, not retried or failed.
func TestDirectFlagUnfileableIsRefused(t *testing.T) {
	rows := []struct {
		name         string
		replies      []fakeCovesReply
		arrange      func(t *testing.T, w *directReportWorld)
		wantRequests int
	}{
		{name: "Coves answers 401",
			replies:      []fakeCovesReply{covesReplyStatus(http.StatusUnauthorized, "", "")},
			wantRequests: 1},
		{name: "the subject has no CID",
			arrange: func(t *testing.T, w *directReportWorld) {
				_, err := w.h.db.ExecContext(context.Background(), `
					UPDATE group_announce_states SET last_announced_cid = '', record_cid = ''
					WHERE subject_uri = $1`, directPostATURI)
				require.NoError(t, err)
			}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectReportWorld(t, row.replies...)
			h := w.h
			if row.arrange != nil {
				row.arrange(t, w)
			}
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			flagID := lemmyFlagID("lemmy.test", 1501)
			before := directRefusals(t, "report_unfileable")

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(flagID,
				groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
			h.drain()

			assert.Len(t, w.coves.received(), row.wantRequests)
			assert.Equal(t, int64(1), directRefusals(t, "report_unfileable")-before, "one report_unfileable refusal")
			event := queuedEventOf(t, h, flagID)
			assert.NotNilf(t, event.ProcessedAt, "the event is processed (error %q)", event.Error)
			assert.Nil(t, event.FailedAt)
			assert.Equal(t, 1, event.Attempts, "processed on its first claim, not retried")
		})
	}
}

// TestDirectFlagRereadsAStoredReportersConsent: bob is minted and files a
// report; his profile then carries #nobridge and is stale. His next Flag
// re-reads it and is refused reporter_consent_withheld: nothing more filed.
func TestDirectFlagRereadsAStoredReportersConsent(t *testing.T) {
	w := newDirectReportWorld(t)
	h := w.h
	commentObjectID := w.seedCommentChain(t, 1)
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(lemmyFlagID("lemmy.test", 1601),
		groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
	h.drain()
	require.Len(t, w.coves.received(), 1, "setup: bob's first report is filed")

	h.serveActorDoc(groupFollowBobID, noBridgePerson(t, groupFollowBobID, "bob"), &bob.key.PublicKey)
	_, err := h.db.ExecContext(context.Background(),
		`UPDATE bridged_actors SET profile_synced_at = NULL WHERE ap_actor_id = $1`, groupFollowBobID)
	require.NoError(t, err, "make bob's profile stale")
	before := directRefusals(t, "reporter_consent_withheld")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(lemmyFlagID("lemmy.test", 1602),
		groupFollowBobID, commentObjectID, "Harassment", "")))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "reporter_consent_withheld")-before)
	assert.Len(t, w.coves.received(), 1, "nothing more is filed")
}

// TestDirectFlagFromANonPersonIsRefused: a Flag signed by an actor whose
// stored identity is a Group is refused reporter_not_person.
func TestDirectFlagFromANonPersonIsRefused(t *testing.T) {
	w := newDirectReportWorld(t)
	h := w.h
	ctx := context.Background()
	const groupReporterID = "https://lemmy.test/c/spamgroup"
	reporter := lemmyTestUser(h, groupReporterID, "spamgroup")
	actors := store.NewBridgedActors(h.db)
	_, err := actors.UpsertActor(ctx, store.BridgedActor{
		APActorID:         groupReporterID,
		ActorType:         store.ActorTypeGroup,
		DID:               "did:plc:spamgroup00000000000000001",
		PreferredUsername: "spamgroup",
		ConsentState:      store.ConsentStateOK,
	})
	require.NoError(t, err)
	require.NoError(t, actors.MarkProfileSynced(ctx, groupReporterID, time.Now(), "spamgroup"))
	before := directRefusals(t, "reporter_not_person")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(reporter, lemmyFlag(lemmyFlagID("lemmy.test", 1701),
		groupReporterID, directPostObjectID, "spam", "A Group reports this post")))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "reporter_not_person")-before)
	assert.Empty(t, w.coves.received(), "nothing is filed")
}

// TestDirectFlagFromAnUnbridgedGroupIsRefusedBeforeAMint: a Flag signed by
// a Group actor the bridge has never seen is refused reporter_not_person
// without minting it: a PLC identity is permanent, and a Group is never a
// reporter.
func TestDirectFlagFromAnUnbridgedGroupIsRefusedBeforeAMint(t *testing.T) {
	w := newDirectReportWorld(t)
	h := w.h
	const groupReporterID = "https://lemmy.test/c/unbridgedgroup"
	doc := person(groupReporterID, "unbridgedgroup", map[string]any{
		"endpoints": map[string]any{"sharedInbox": "https://lemmy.test/inbox"},
	})
	doc["type"] = "Group"
	reporter := h.newRemoteActor(groupReporterID, doc)
	before := directRefusals(t, "reporter_not_person")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(reporter, lemmyFlag(lemmyFlagID("lemmy.test", 1702),
		groupReporterID, directPostObjectID, "spam", "A Group reports this post")))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "reporter_not_person")-before)
	assert.Empty(t, w.coves.received(), "nothing is filed")
	assert.Equal(t, 0, bridgedActorRows(t, h.db, groupReporterID), "the Group is not minted")
}
