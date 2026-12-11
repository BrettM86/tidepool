package fanout

import (
	"context"
	"net/http"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/labels"
	"tidepool/internal/labels/labelstest"
)

// Chunk 16: record, account and community `!takedown` labels join a hosted
// Group subject's removal-source set through the fan-out service's label
// applier.
const (
	fanLabelPostThreeRKey = "3mfanlbl0003"
	fanLabelPostThreeURI  = "at://did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanlbl0003"
	fanLabelPostThreePage = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanlbl0003"

	fanLabelPostFourRKey = "3mfanlbl0004"
	fanLabelPostFourURI  = "at://did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanlbl0004"

	fanLabelPostFiveRKey = "3mfanlbl0005"
	fanLabelPostFiveURI  = "at://did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanlbl0005"
	fanLabelPostFivePage = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanlbl0005"

	// fanGroupActorPath is the Group's actor document on the user origin.
	fanGroupActorPath = "/ap/actor/did:plc:fanoutgroup0000000000001"
)

// newLabeler is a labelWorld (bans_test.go) whose label store runs the
// fan-out service's hosted-Group applier.
func (w *fanoutWorld) newLabeler(t *testing.T, svc *Service) *labelWorld {
	t.Helper()
	return &labelWorld{store: labels.NewPostgresStore(w.db, svc.LabelApplier()), key: labelstest.NewKey(t)}
}

// warmGroupCache serves the Group's actor document through the personas
// service so the Group's cache entry is filled.
func (w *fanoutWorld) warmGroupCache(t *testing.T) {
	t.Helper()
	code, _ := w.getUserOrigin(t, fanGroupActorPath)
	require.Equal(t, http.StatusOK, code)
	_, cached := w.groupCache.Get(fanGroupDID)
	require.True(t, cached, "precondition: the Group's cache entry is warm")
}

// groupCached reports whether the Group's cache entry is present.
func (w *fanoutWorld) groupCached() bool {
	_, cached := w.groupCache.Get(fanGroupDID)
	return cached
}

// labelRemoved reads the Group's hosted_communities.label_removed.
func labelRemoved(t *testing.T, w *fanoutWorld) bool {
	t.Helper()
	var removed bool
	require.NoError(t, w.db.QueryRowContext(context.Background(),
		`SELECT label_removed FROM hosted_communities WHERE did = $1`, fanGroupDID).Scan(&removed))
	return removed
}

// moderationRows lists the Group's Delete and Undo{Delete} Announces, oldest
// first, as "<inner type> <inner actor> <subject>": a Delete's object, an
// Undo's embedded Delete's object.
func moderationRows(t *testing.T, w *fanoutWorld) []string {
	t.Helper()
	out := []string{}
	for _, row := range groupAnnounces(t, w.db) {
		inner, _ := row.Payload["object"].(map[string]any)
		if line, ok := moderationLine(inner); ok {
			out = append(out, line)
		}
	}
	return out
}

// moderationLine describes a Delete or Undo{Delete} inner activity.
func moderationLine(inner map[string]any) (string, bool) {
	kind, _ := inner["type"].(string)
	actor := referenceID(inner["actor"])
	switch kind {
	case "Delete":
		return kind + " " + actor + " " + referenceID(inner["object"]), true
	case "Undo":
		deleted, _ := inner["object"].(map[string]any)
		return kind + " " + actor + " " + referenceID(deleted["object"]), true
	}
	return "", false
}

// receivedModeration lists, sorted, the Delete and Undo{Delete} POSTs among
// posts as "<path> <moderationLine>".
func receivedModeration(posts []receivedPost) []string {
	out := []string{}
	for _, p := range posts {
		inner, _ := p.body["object"].(map[string]any)
		if line, ok := moderationLine(inner); ok {
			out = append(out, p.path+" "+line)
		}
	}
	sort.Strings(out)
	return out
}

// B1 (acceptance, DoD 3): a community `!takedown` on a federating Group
// announces one Delete for its announced post that no other source removes,
// as the service Person, and that Delete reaches the follower inboxes while
// the Group is removed; the pending Create of a third post is cancelled at
// claim; no Delete{Group}; label_removed is set, new acceptances fan out
// nothing and the Group's cache entry is dropped. The negation announces one
// Undo{Delete} for that post and none for the moderator-removed one, clears
// label_removed, and fan-out resumes.
func TestFanoutLabels_CommunityTakedownRemovesTheGroupsSubjects(t *testing.T) {
	w := newCachedFanoutWorld(t)
	w.mintServicePerson(t)
	w.seedRemovalModerator(t)
	svc := w.newService(t)
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	labeler := w.newLabeler(t, svc)

	// P2 (fanPostURI): announced, then removed by the roster moderator.
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "removed by its moderator")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	// P1 (fanSecondPostURI): announced, no other source.
	authorPost(t, svc, "create", fanSecondPostRKey, fanCIDB, "plain post")
	accept(t, svc, "create", fanSecondPostURI, fanCIDB)
	accept(t, svc, "delete", fanPostURI, "")
	removal(t, svc, "create", fanPostURI, fanRosterModeratorDID)
	runWorkerUntilIdle(t, worker)
	require.Equal(t, []string{"Create", "Create", "Delete"}, innerTypes(t, groupAnnounces(t, w.db)),
		"setup: two posts announced, P2's moderator removal announced")

	// P3: its Announce{Create} is pending, unclaimed.
	authorPost(t, svc, "create", fanLabelPostThreeRKey, fanCIDA, "pending post")
	accept(t, svc, "create", fanLabelPostThreeURI, fanCIDA)
	rows := groupAnnounces(t, w.db)
	require.Equal(t, []string{"Create", "Create", "Delete", "Create"}, innerTypes(t, rows),
		"setup: P3's Create is enqueued")
	require.Equal(t, fanLabelPostThreePage, innerObjectID(rows[3].Payload))
	pendingCreate := rows[3].ActivityID

	sentBefore := len(inbox.received())
	w.warmGroupCache(t)
	labeler.takedown(t, fanGroupDID, "", false)
	assert.False(t, w.groupCached(), "the community !takedown drops the Group's cache entry on commit")
	runWorkerUntilIdle(t, worker)

	assert.Equal(t, []string{
		"a.test/inbox Delete https://coves.social/ap/actor/did:tidepool:moderation https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0002",
		"b.test/inbox Delete https://coves.social/ap/actor/did:tidepool:moderation https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0002",
	}, receivedModeration(inbox.received()[sentBefore:]),
		"exactly one Announce{Delete} of P1, by the service Person, reaches each follower inbox")
	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "cancelled", LastErrorClass: "group_not_federating"},
		{Inbox: "https://b.test/inbox", State: "cancelled", LastErrorClass: "group_not_federating"},
	}, deliveriesOf(t, w.db, pendingCreate), "P3's pending Create is cancelled at claim")
	assert.Equal(t, []string{
		"Delete https://coves.social/ap/actor/did:plc:fanoutrostermod000000001 https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
		"Delete https://coves.social/ap/actor/did:tidepool:moderation https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0002",
	}, moderationRows(t, w), "one Delete for P1, none for P2 again, and no Delete{Group}")
	assert.True(t, labelRemoved(t, w), "label_removed is set")

	rowsBefore := len(groupAnnounces(t, w.db))
	authorPost(t, svc, "create", fanLabelPostFourRKey, fanCIDA, "posted while removed")
	accept(t, svc, "create", fanLabelPostFourURI, fanCIDA)
	assert.Equal(t, rowsBefore, len(groupAnnounces(t, w.db)), "an acceptance while removed enqueues no Group row")

	// Negation.
	sentBefore = len(inbox.received())
	labeler.takedown(t, fanGroupDID, "", true)
	runWorkerUntilIdle(t, worker)

	undos := []string{}
	for _, line := range receivedModeration(inbox.received()[sentBefore:]) {
		if strings.Contains(line, " Undo ") {
			undos = append(undos, line)
		}
	}
	assert.Equal(t, []string{
		"a.test/inbox Undo https://coves.social/ap/actor/did:tidepool:moderation https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0002",
		"b.test/inbox Undo https://coves.social/ap/actor/did:tidepool:moderation https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0002",
	}, undos, "exactly one Announce{Undo{Delete}} of P1 reaches each inbox, none for P2")
	assert.False(t, labelRemoved(t, w), "label_removed is cleared")

	authorPost(t, svc, "create", fanLabelPostFiveRKey, fanCIDA, "posted after the negation")
	accept(t, svc, "create", fanLabelPostFiveURI, fanCIDA)
	creates := 0
	for _, row := range groupAnnounces(t, w.db) {
		if innerObjectID(row.Payload) == fanLabelPostFivePage && innerActivity(t, row)["type"] == "Create" {
			creates++
		}
	}
	assert.Equal(t, 1, creates, "fan-out resumes: the new acceptance enqueues one Announce{Create}")
}

// B1b: every change of label_removed drops the Group's cache entry on
// commit, before any worker runs, whether or not the Group has subjects
// whose transitions would invalidate it anyway.
func TestFanoutLabels_CommunityTakedownInvalidatesTheGroupCache(t *testing.T) {
	for _, tc := range []struct {
		name     string
		subjects bool
	}{
		{"Group with an announced post", true},
		{"Group with no subjects", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newCachedFanoutWorld(t)
			w.mintServicePerson(t)
			svc := w.newService(t)
			labeler := w.newLabeler(t, svc)
			if tc.subjects {
				authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
				accept(t, svc, "create", fanPostURI, fanCIDA)
			}

			w.warmGroupCache(t)
			labeler.takedown(t, fanGroupDID, "", false)
			assert.False(t, w.groupCached(), "the !takedown drops the cache entry")

			w.warmGroupCache(t)
			labeler.takedown(t, fanGroupDID, "", true)
			assert.False(t, w.groupCached(), "the negation drops the cache entry")
		})
	}
}

// B2 (DoD 1): an admin removal is two sources, the community removal record
// and the record `!takedown`; one Delete goes out while either stands, and
// one Undo{Delete} once both are gone. A community `!takedown` is a third
// source of the same set.
func TestFanoutLabels_RemovalSourcesAnnounceOnceAcrossKinds(t *testing.T) {
	const (
		deleted = "Delete https://coves.social/ap/actor/did:tidepool:moderation https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
		undone  = "Undo https://coves.social/ap/actor/did:tidepool:moderation https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
	)
	type step struct {
		name string
		do   func(t *testing.T, svc *Service, labeler *labelWorld)
		want []string
	}
	removalCreate := func(t *testing.T, svc *Service, _ *labelWorld) { removal(t, svc, "create", fanPostURI, "") }
	removalDelete := func(t *testing.T, svc *Service, _ *labelWorld) { removal(t, svc, "delete", fanPostURI, "") }
	recordLabel := func(t *testing.T, _ *Service, l *labelWorld) { l.takedown(t, fanPostURI, "", false) }
	recordNegate := func(t *testing.T, _ *Service, l *labelWorld) { l.takedown(t, fanPostURI, "", true) }
	communityLabel := func(t *testing.T, _ *Service, l *labelWorld) { l.takedown(t, fanGroupDID, "", false) }
	communityNegate := func(t *testing.T, _ *Service, l *labelWorld) { l.takedown(t, fanGroupDID, "", true) }

	for _, tc := range []struct {
		name  string
		steps []step
	}{
		{
			name: "removal record then record label; label negated; removal record deleted",
			steps: []step{
				{"removal record", removalCreate, []string{deleted}},
				{"record !takedown", recordLabel, []string{deleted}},
				{"label negated", recordNegate, []string{deleted}},
				{"removal record deleted", removalDelete, []string{deleted, undone}},
			},
		},
		{
			name: "record label alone; negated",
			steps: []step{
				{"record !takedown", recordLabel, []string{deleted}},
				{"label negated", recordNegate, []string{deleted, undone}},
			},
		},
		{
			name: "removal record and record label; removal record deleted; label negated",
			steps: []step{
				{"removal record", removalCreate, []string{deleted}},
				{"record !takedown", recordLabel, []string{deleted}},
				{"removal record deleted while the label stands", removalDelete, []string{deleted}},
				{"label negated", recordNegate, []string{deleted, undone}},
			},
		},
		{
			name: "community label and removal record; removal record deleted; community label negated",
			steps: []step{
				{"community !takedown", communityLabel, []string{deleted}},
				{"removal record", removalCreate, []string{deleted}},
				{"removal record deleted while the community label stands", removalDelete, []string{deleted}},
				{"community label negated", communityNegate, []string{deleted, undone}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			svc := w.newService(t)
			labeler := w.newLabeler(t, svc)
			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			require.Equal(t, []string{"Create"}, innerTypes(t, groupAnnounces(t, w.db)), "setup: the post is announced")
			// Deliver the Create, so peers hold the post: a Group removed by
			// the community label announces a Delete only for such a subject
			// (B1's pending P3 gets none).
			_, client := w.serveFollowerInbox(t)
			runWorkerUntilIdle(t, w.worker(t, client))

			for _, s := range tc.steps {
				s.do(t, svc, labeler)
				assert.Equal(t, s.want, moderationRows(t, w), "after %s", s.name)
			}
		})
	}
}

// B7 (DoD 7): a record `!takedown` stored before its native post is accepted
// keeps the post from being announced when the acceptance arrives.
func TestFanoutLabels_StoredRecordTakedownBeforeAcceptanceIsHonored(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	labeler := w.newLabeler(t, svc)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	labeler.takedown(t, fanPostURI, "", false)

	accept(t, svc, "create", fanPostURI, fanCIDA)

	assert.Equal(t, []string{}, innerTypes(t, groupAnnounces(t, w.db)), "nothing is announced, no Announce{Create}")
	if state := announceState(t, w.db, fanPostURI); state != nil {
		assert.NotEqual(t, "announced", state.State, "the subject is not recorded as announced")
	}
}

// B1c: a community `!takedown` puts every announced subject of the Group
// under a community_label source, so an edit of one is not owed (it is
// removed); a vote Undo is. A voter's Undo of a delivered Group Like while
// the label stands is recorded owed and nothing is enqueued; the negation
// replays it once, in the label's transaction, and it reaches each follower
// inbox.
func TestFanoutLabels_CommunityTakedownNegationReplaysOwedWork(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t, atClock(fanNow))
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	labeler := w.newLabeler(t, svc)
	announcePost(t, svc, fanPostRKey, fanPostURI)
	vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
	runWorkerUntilIdle(t, worker)
	likes := announcesBy(groupAnnounces(t, w.db), fanVoterDID)
	require.Len(t, likes, 1)
	likeID := innerID(t, likes[0])

	labeler.takedown(t, fanGroupDID, "", false)
	runWorkerUntilIdle(t, worker)
	before := groupAnnounces(t, w.db)
	vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
	assert.Empty(t, announcesSince(before, groupAnnounces(t, w.db)), "no Announce is enqueued while the label stands")
	row := voteRow(t, w, fanVoteURI)
	require.NotNil(t, row, "the vote row keeps the owed Undo")
	require.Equal(t, "undo_owed", row.UnsentTransition, "the Undo is recorded owed")

	received := len(inbox.received())
	labeler.takedown(t, fanGroupDID, "", true)
	undos := announcesBy(announcesSince(before, groupAnnounces(t, w.db)), fanVoterDID)
	require.Len(t, undos, 1, "the negation enqueues exactly one Announce of the voter's Undo")
	requireUndoOf(t, undos[0], "Like", likeID,
		"https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001")
	if row := voteRow(t, w, fanVoteURI); row != nil {
		assert.NotEqual(t, "undo_owed", row.UnsentTransition, "nothing is owed any more")
	}

	runWorkerUntilIdle(t, worker)
	got := []string{}
	for _, line := range receivedInner(inbox.received()[received:]) {
		if strings.Contains(line, " Undo "+likeID) {
			got = append(got, line)
		}
	}
	assert.ElementsMatch(t, []string{"a.test/inbox Undo " + likeID, "b.test/inbox Undo " + likeID}, got,
		"the owed Undo reaches each follower inbox once")
}
