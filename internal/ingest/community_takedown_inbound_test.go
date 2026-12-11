package ingest

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// bob's Create{Page} sent while the Group's community `!takedown` stands; it
// has its own ids so the inbox does not drop the later admitted one as a
// duplicate.
const (
	takedownBobPageCreateID = "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000016b8"
	takedownBobPageID       = "https://lemmy.test/post/9168"
)

// Chunk 16 B8 (inbound half of DoD 3): a `!takedown` on the hosted Group's
// community DID, committed through the fan-out service's label applier, stops
// inbound: bob's direct Create{Page} is refused group_not_federating and his
// Follow is not accepted. After the negation the same kind of delivery is
// admitted and a new Follow is accepted.
func TestCommunityTakedownLabelStopsAndResumesInboundToTheGroup(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	labeler := newLabelCommitterWith(t, h, newPostFanout(t, w).LabelApplier())

	labeler.commit(t, "did:plc:gfollowtech00000000000001", "!takedown", false)

	refusedBefore := directRefusals(t, "group_not_federating")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyCreatePage(takedownBobPageCreateID, groupFollowBobID, takedownBobPageID, "A post during the takedown", "refused")))
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, w.follow(groupFollowBobID)))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "group_not_federating")-refusedBefore,
		"bob's Create{Page} is refused group_not_federating while the community takedown stands")
	assert.Empty(t, postRecordsOf(t, h, bridgedDIDOf(t, h.db, groupFollowBobID)), "no post is written")
	assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/bob"),
		"bob's Follow is not accepted")
	assert.Equal(t, 0, outboundActivityRows(t, h.db, "did:plc:gfollowtech00000000000001"), "no Accept is enqueued")

	labeler.commit(t, "did:plc:gfollowtech00000000000001", "!takedown", true)

	refusedBefore = directRefusals(t, "group_not_federating")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyCreatePage(directBobPageCreateID, groupFollowBobID, directBobPageID, "A post from bob", "hello from bob")))
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, w.follow(groupFollowBobID)))
	h.drain()

	assert.Equal(t, int64(0), directRefusals(t, "group_not_federating")-refusedBefore,
		"nothing is refused group_not_federating after the negation")
	assert.Len(t, postRecordsOf(t, h, bridgedDIDOf(t, h.db, groupFollowBobID)), 1, "bob's post is written")
	assert.Equal(t, 1, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/bob"),
		"bob's Follow is accepted")
	assert.Equal(t, 1, outboundActivityRows(t, h.db, "did:plc:gfollowtech00000000000001"),
		"one Accept is enqueued")
}
