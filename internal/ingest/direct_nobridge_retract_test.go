package ingest

import (
	"context"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/materialize"
)

// R8-4: a remote author's #nobridge opt-out scrubs their records; their
// posts and comments in hosted Groups are retracted to the Groups'
// followers too, through the service Person's Delete as for an account
// deletion, and their later Delete never leaves a subject announced.

// nobridgeOptOutSummary is the summary of the service Person's Delete of a
// subject whose remote author withdrew bridging consent.
const nobridgeOptOutSummary = "Author withdrew consent to bridging"

// optOutBob serves bob's document with #nobridge in his bio and has m
// refresh it, as his next activity does once the profile TTL passes: the
// opt-out scrubs his records.
func (s *bobSubjects) optOutBob(t *testing.T, m *materialize.Materializer) {
	t.Helper()
	parsed, err := url.Parse(groupFollowBobID)
	require.NoError(t, err)
	s.w.h.serveActorDoc(groupFollowBobID, person(groupFollowBobID, "bob", map[string]any{
		"summary":   "no bridges please #nobridge",
		"endpoints": map[string]any{"sharedInbox": parsed.Scheme + "://" + parsed.Host + "/inbox"},
	}), &s.bob.key.PublicKey)
	_, err = m.RefreshActor(context.Background(), &ap.Object{ID: groupFollowBobID})
	require.True(t, materialize.IsSkip(err), "bob opted out and is skipped, got %v", err)
	assert.Empty(t, postRecordsOf(t, s.w.h, s.bobDID), "setup: the opt-out scrubs bob's post")
	assert.Empty(t, commentRecordsOf(t, s.w.h, s.bobDID), "setup: the opt-out scrubs bob's comment")
}

// innerSummaries is each delivered Announce's inner summary.
func innerSummaries(bodies []map[string]any) []any {
	out := []any{}
	for _, body := range bodies {
		inner, _ := body["object"].(map[string]any)
		out = append(out, inner["summary"])
	}
	return out
}

// bobsDeletesAfterTheScrub delivers bob's own Group-addressed Deletes of his
// post and his comment.
func (s *bobSubjects) bobsDeletesAfterTheScrub(t *testing.T) (postDelete, commentDelete map[string]any) {
	t.Helper()
	h := s.w.h
	postDelete = groupAddressed(publicDelete(remoteDeleteBobPageID, groupFollowBobID, "https://lemmy.test/post/9101"))
	commentDelete = groupAddressed(publicDelete(remoteDeleteBobNoteID, groupFollowBobID, "https://lemmy.test/comment/9001"))
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob, postDelete))
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob, commentDelete))
	h.drain()
	drainDeliveries(t, context.Background(), s.worker)
	return postDelete, commentDelete
}

// bob's opt-out while G federates retracts his post and his comment: each
// moves to deleted and each follower inbox receives the Group's Announce of
// the service Person's Delete of each, saying why. His Deletes sent after
// the scrub find them retracted and send nothing more.
func TestNobridgeOptOutRetractsTheAuthorsHostedSubjects(t *testing.T) {
	s := newBobSubjects(t, false)
	h := s.w.h

	s.optOutBob(t, h.mat)
	drainDeliveries(t, context.Background(), s.worker)

	_, postState := announceStateOf(t, h.db, s.postURI)
	assert.Equal(t, "deleted", postState, "bob's post in G is retracted")
	_, commentState := announceStateOf(t, h.db, s.commentURI)
	assert.Equal(t, "deleted", commentState, "bob's comment in G is retracted")
	gDeletes := []receivedActivity{
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/post/9101"),
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/comment/9001"),
	}
	s.assertServiceDeletes(t, map[string][]receivedActivity{"lemmy.test": gDeletes, "lemmy2.test": gDeletes})
	for _, host := range []string{"lemmy.test", "lemmy2.test"} {
		_, bodies := s.receivedSince(host)
		assert.Equal(t, []any{nobridgeOptOutSummary, nobridgeOptOutSummary}, innerSummaries(bodies),
			"%s: each Delete says the author opted out", host)
	}

	s.bobsDeletesAfterTheScrub(t)

	s.assertServiceDeletes(t, map[string][]receivedActivity{"lemmy.test": gDeletes, "lemmy2.test": gDeletes})
	_, postState = announceStateOf(t, h.db, s.postURI)
	assert.Equal(t, "deleted", postState, "bob's post stays retracted")
	_, commentState = announceStateOf(t, h.db, s.commentURI)
	assert.Equal(t, "deleted", commentState, "bob's comment stays retracted")
}

// bob's opt-out while G does not federate retracts his subjects owed
// (delete_owed), sending nothing; when G resumes each follower inbox
// receives each subject's Delete once, saying why.
func TestNobridgeOptOutWhileTheGroupDoesNotFederateOwesTheRetraction(t *testing.T) {
	s := newBobSubjects(t, false)
	w, h := s.w, s.w.h
	ctx := context.Background()
	frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	require.NoError(t, w.hosted.SetFrozen(ctx, groupFollowDID, &frozenAt))

	s.optOutBob(t, h.mat)
	drainDeliveries(t, ctx, s.worker)

	_, postState := announceStateOf(t, h.db, s.postURI)
	assert.Equal(t, "deleted", postState, "bob's post in G is retracted")
	_, commentState := announceStateOf(t, h.db, s.commentURI)
	assert.Equal(t, "deleted", commentState, "bob's comment in G is retracted")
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
	for _, host := range []string{"lemmy.test", "lemmy2.test"} {
		_, bodies := s.receivedSince(host)
		assert.Equal(t, []any{nobridgeOptOutSummary, nobridgeOptOutSummary}, innerSummaries(bodies),
			"%s: each owed Delete says the author opted out", host)
	}
	assert.Empty(t, unsentTransitionOf(t, h.db, s.postURI), "the post's owed Delete is sent")
	assert.Empty(t, unsentTransitionOf(t, h.db, s.commentURI), "the comment's owed Delete is sent")
}

// Final review r11 S10: the reason of an owed retraction is the one at the
// time it was owed. bob opts out while G does not federate, then restores
// bridging before G resumes: the replayed Deletes still say he withdrew
// consent, not that his instance banned him (the replay-time consent read
// finds his account ok again).
func TestOwedOptOutRetractionKeepsItsReasonAfterAConsentRestore(t *testing.T) {
	s := newBobSubjects(t, false)
	w, h := s.w, s.w.h
	ctx := context.Background()
	frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	require.NoError(t, w.hosted.SetFrozen(ctx, groupFollowDID, &frozenAt))

	s.optOutBob(t, h.mat)
	drainDeliveries(t, ctx, s.worker)
	require.Equal(t, "delete_owed", unsentTransitionOf(t, h.db, s.postURI), "setup: the post's Delete is owed")
	require.Equal(t, "delete_owed", unsentTransitionOf(t, h.db, s.commentURI), "setup: the comment's Delete is owed")
	_, err := h.db.ExecContext(ctx, `UPDATE bridged_actors SET consent_state = 'ok' WHERE did = $1`, s.bobDID)
	require.NoError(t, err, "bob restores bridging before G resumes")

	resumeGroupFollowGroup(t, w, s.svc)
	drainDeliveries(t, ctx, s.worker)

	gDeletes := []receivedActivity{
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/post/9101"),
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/comment/9001"),
	}
	s.assertServiceDeletes(t, map[string][]receivedActivity{"lemmy.test": gDeletes, "lemmy2.test": gDeletes})
	for _, host := range []string{"lemmy.test", "lemmy2.test"} {
		_, bodies := s.receivedSince(host)
		assert.Equal(t, []any{nobridgeOptOutSummary, nobridgeOptOutSummary}, innerSummaries(bodies),
			"%s: each owed Delete says the author opted out", host)
	}
}

// A scrub whose retraction did not run (here a materializer with no
// retraction wired, as when the retraction failed and awaits its retry)
// leaves bob's subjects announced with their records gone. His own Delete
// of each is then applied, not refused: the subject moves to deleted and
// the Group announces his Delete to the follower inbox that is not on his
// own host.
func TestAuthorDeleteAfterAnUnretractedScrubRetractsTheSubject(t *testing.T) {
	s := newBobSubjects(t, false)
	h := s.w.h
	unwired, err := materialize.New(h.materializerOptions)
	require.NoError(t, err)

	s.optOutBob(t, unwired)
	_, postState := announceStateOf(t, h.db, s.postURI)
	require.Equal(t, "announced", postState, "setup: the scrub alone leaves bob's post announced")
	_, commentState := announceStateOf(t, h.db, s.commentURI)
	require.Equal(t, "announced", commentState, "setup: the scrub alone leaves bob's comment announced")

	postDelete, commentDelete := s.bobsDeletesAfterTheScrub(t)

	_, postState = announceStateOf(t, h.db, s.postURI)
	assert.Equal(t, "deleted", postState, "bob's Delete retracts his post")
	_, commentState = announceStateOf(t, h.db, s.commentURI)
	assert.Equal(t, "deleted", commentState, "bob's Delete retracts his comment")
	_, ownHostBodies := s.receivedSince("lemmy.test")
	assert.Empty(t, ownHostBodies, "lemmy.test, bob's own host, receives no Announce of his Deletes")
	verifyErrs, bodies := s.receivedSince("lemmy2.test")
	embedded := []any{}
	for _, body := range bodies {
		embedded = append(embedded, body["object"])
	}
	assert.ElementsMatch(t, []any{jsonRoundTrip(t, postDelete), jsonRoundTrip(t, commentDelete)}, embedded,
		"lemmy2.test: the Group announces each of bob's Deletes as he sent it")
	for i, verifyErr := range verifyErrs {
		assert.NoError(t, verifyErr, "lemmy2.test: delivery %d verifies against the Group's key", i)
	}
}
