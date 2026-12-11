package ingest

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"testing"
	"time"

	"tidepool/internal/fanout"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	siteBanAdminID    = "https://lemmy.test/u/siteadmin"
	siteBanActivityID = "https://lemmy.test/activities/block/0b1a0000-0000-4000-8000-000000000001"
)

// Err on the side of removal: bob's home instance site-bans him with
// removeData. The ban deletes his earlier records, and the hosted Group
// retracts each announced subject of his as an account deletion does: each
// moves to deleted and each follower inbox receives the Group's Announce of
// the service Person's Delete of it, so the outbox stops serving them.
func TestRemoteAuthorSiteBanWithRemoveDataRetractsHostedSubjects(t *testing.T) {
	s := newBobSubjects(t, false)
	h := s.w.h
	admin := lemmyTestUser(h, siteBanAdminID, "siteadmin")

	require.Equal(t, http.StatusAccepted, h.deliver(admin,
		siteBlock(siteBanActivityID, siteBanAdminID, groupFollowBobID, "https://lemmy.test/", nil)))
	h.drain()
	assertProcessed(t, h, siteBanActivityID)
	drainDeliveries(t, context.Background(), s.worker)
	s.assertSiteBanRetracted(t)
}

// N1 (final review r2): the same site ban received while the native
// federation switch is off still deletes bob's records, and first retracts
// his hosted subjects with their Deletes recorded owed (delete_owed), since
// a retry cannot find a deleted record again. Nothing is sent while the
// switch is off; once it is back on the owed retry sends each follower the
// Group's Announce of each subject's Delete.
func TestRemoteAuthorSiteBanWhileTheSwitchIsOffOwesTheDeletes(t *testing.T) {
	s := newBobSubjects(t, false)
	w, h := s.w, s.w.h
	ctx := context.Background()
	admin := lemmyTestUser(h, siteBanAdminID, "siteadmin")
	setNativeFederation(w, false)

	require.Equal(t, http.StatusAccepted, h.deliver(admin,
		siteBlock(siteBanActivityID, siteBanAdminID, groupFollowBobID, "https://lemmy.test/", nil)))
	h.drain()
	assertProcessed(t, h, siteBanActivityID)
	drainDeliveries(t, ctx, s.worker)

	assert.Empty(t, postRecordsOf(t, h, s.bobDID), "the site ban deletes bob's post")
	assert.Empty(t, commentRecordsOf(t, h, s.bobDID), "the site ban deletes bob's comment")
	assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, s.postURI).State,
		"bob's post in G is deleted while the switch is off")
	_, commentState := announceStateOf(t, h.db, s.commentURI)
	assert.Equal(t, "deleted", commentState, "bob's comment in G is deleted while the switch is off")
	assert.Equal(t, "delete_owed", unsentTransitionOf(t, h.db, s.postURI), "the post's Delete is owed")
	assert.Equal(t, "delete_owed", unsentTransitionOf(t, h.db, s.commentURI), "the comment's Delete is owed")
	s.assertServiceDeletes(t, map[string][]receivedActivity{"lemmy.test": {}, "lemmy2.test": {}})

	setNativeFederation(w, true)
	for range 2 {
		require.NoError(t, s.svc.RetryOwed(ctx, fanout.DefaultOwedRetryLimits))
		drainDeliveries(t, ctx, s.worker)
	}
	assert.Empty(t, unsentTransitionOf(t, h.db, s.postURI), "the post's owed Delete is sent")
	assert.Empty(t, unsentTransitionOf(t, h.db, s.commentURI), "the comment's owed Delete is sent")
	s.assertSiteBanRetracted(t)
}

// The operator's ban replay of the same site ban, processed before it
// removed content, retracts bob's hosted subjects the same way.
func TestReplayedRemoteAuthorSiteBanRetractsHostedSubjects(t *testing.T) {
	s := newBobSubjects(t, false)
	h := s.w.h
	admin := lemmyTestUser(h, siteBanAdminID, "siteadmin")
	enqueueProcessed(t, h, admin,
		siteBlock(siteBanActivityID, siteBanAdminID, groupFollowBobID, "https://lemmy.test/", nil), time.Now())

	// The world rebuilt the dispatcher with the direct gate wired, so the
	// replay runs over it rather than the harness Admin's first one.
	report, err := NewBanReplayer(h.handler, h.events).ReplayBans(context.Background(), false)
	require.NoError(t, err)
	require.Len(t, report.Bans, 1, "the replay applies the site ban")
	require.Empty(t, report.Bans[0].Error)
	drainDeliveries(t, context.Background(), s.worker)
	s.assertSiteBanRetracted(t)
}

// Suggestion 7 (final review r2): a hosted subject whose retraction keeps
// failing does not hold back the rest of the site ban. bob's comment fails
// to retract; his post is still retracted and its record deleted, the
// comment's record is kept so the retry finds it again, and the ban reports
// the failure. Once the fault clears, the retry retracts and deletes it.
func TestSiteBanRemovesTheRestWhenOneHostedSubjectFailsToRetract(t *testing.T) {
	s := newBobSubjects(t, false)
	h := s.w.h
	ctx := context.Background()
	admin := lemmyTestUser(h, siteBanAdminID, "siteadmin")
	enqueueProcessed(t, h, admin,
		siteBlock(siteBanActivityID, siteBanAdminID, groupFollowBobID, "https://lemmy.test/", nil), time.Now())
	clearFault := installFaultTrigger(t, h, "site_ban_test_fail_comment", "group_announce_states",
		"INSERT OR UPDATE", fmt.Sprintf("NEW.subject_uri = '%s' AND NEW.state = 'deleted'", s.commentURI),
		"RAISE EXCEPTION 'injected retraction failure'")

	replayer := NewBanReplayer(h.handler, h.events)
	report, err := replayer.ReplayBans(ctx, false)
	require.NoError(t, err)
	require.Len(t, report.Bans, 1)
	assert.NotEmpty(t, report.Bans[0].Error, "the ban reports the subject that failed")
	assert.Empty(t, postRecordsOf(t, h, s.bobDID), "bob's post is still removed")
	assert.Len(t, commentRecordsOf(t, h, s.bobDID), 1, "bob's comment is kept for the retry")
	assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, s.postURI).State,
		"bob's post in G is retracted")
	_, commentState := announceStateOf(t, h.db, s.commentURI)
	assert.Equal(t, "announced", commentState, "bob's comment in G is left for the retry")

	clearFault()
	report, err = replayer.ReplayBans(ctx, false)
	require.NoError(t, err)
	require.Len(t, report.Bans, 1)
	require.Empty(t, report.Bans[0].Error)
	drainDeliveries(t, ctx, s.worker)
	s.assertSiteBanRetracted(t)
}

// assertSiteBanRetracted asserts bob's records are deleted and his post and
// comment in G retracted to each follower inbox.
func (s *bobSubjects) assertSiteBanRetracted(t *testing.T) {
	t.Helper()
	h := s.w.h

	assert.Empty(t, postRecordsOf(t, h, s.bobDID), "the site ban deletes bob's post")
	assert.Empty(t, commentRecordsOf(t, h, s.bobDID), "the site ban deletes bob's comment")
	assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, s.postURI).State,
		"bob's post in G is deleted")
	_, commentState := announceStateOf(t, h.db, s.commentURI)
	assert.Equal(t, "deleted", commentState, "bob's comment in G is deleted")
	gDeletes := []receivedActivity{
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/post/9101"),
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/comment/9001"),
	}
	s.assertServiceDeletes(t, map[string][]receivedActivity{
		"lemmy.test":  gDeletes,
		"lemmy2.test": gDeletes,
	})
	// Peers' public modlogs show the Delete's summary: a site ban is not
	// an account deletion.
	for _, host := range []string{"lemmy.test", "lemmy2.test"} {
		_, bodies := s.receivedSince(host)
		for _, body := range bodies {
			inner, _ := body["object"].(map[string]any)
			assert.Equal(t, fanout.AuthorBannedByInstanceSummary, inner["summary"],
				"%s: the site ban's Delete says why", host)
		}
	}
}
