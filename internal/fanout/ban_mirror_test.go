package fanout

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Chunk 07 B9 (DoD3): a community ban mirrored from the firehose (through the
// consume dispatcher) and one mirrored by the reconcile (from the Group
// repo's listRecords) each stop the banned user's comments and votes; once
// the ban record is deleted, or no longer listed, their next comment and vote
// are announced.

const (
	fanBannedSecondVoteRKey = "3mfanbanv0002"
	fanBannedSecondNoteID   = "https://coves.social/ap/object/did:plc:fanoutbanned000000000001/social.coves.community.comment/3mfanbanc0002"

	fanReconCommentRKey       = "3mfanrbnc0001"
	fanReconSecondCommentRKey = "3mfanrbnc0002"
	fanReconSecondNoteID      = "https://coves.social/ap/object/did:plc:fanoutreconban0000000001/social.coves.community.comment/3mfanrbnc0002"
	fanReconVoteRKey          = "3mfanrbnv0001"
	fanReconSecondVoteRKey    = "3mfanrbnv0002"
)

// covesServer is the Coves AppView and the Group repo's PDS in one httptest
// server: community.list lists nothing (the Group is reconciled as minted),
// community.get answers the Group as public and hosted here, getModerators
// answers an empty roster, and com.atproto.repo.listRecords answers the
// Group repo's ban records (one page).
type covesServer struct {
	server *httptest.Server

	mu   sync.Mutex
	bans []map[string]any // listRecords#record entries
}

func newCovesServer(t *testing.T) *covesServer {
	t.Helper()
	c := &covesServer{}
	c.server = httptest.NewServer(http.HandlerFunc(c.serve))
	t.Cleanup(c.server.Close)
	return c
}

// PDSEndpoint resolves every DID to this server.
func (c *covesServer) PDSEndpoint(_ context.Context, _ string) (string, error) {
	return c.server.URL, nil
}

// listBans sets the ban records listRecords answers: each is subject's ban at
// rkey with cid, permanent.
func (c *covesServer) listBans(bans ...struct{ subject, rkey, cid string }) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bans = nil
	for _, b := range bans {
		c.bans = append(c.bans, map[string]any{
			"uri": "at://" + fanGroupDID + "/social.coves.moderation.ban/" + b.rkey,
			"cid": b.cid,
			"value": map[string]any{
				"$type":     "social.coves.moderation.ban",
				"subject":   b.subject,
				"moderator": fanModeratorDID,
				"createdAt": "2026-11-20T09:00:00.000Z",
			},
		})
	}
}

func (c *covesServer) serve(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	query := r.URL.Query()
	var out any
	switch r.URL.Path {
	case "/xrpc/social.coves.community.list":
		out = map[string]any{"communities": []any{}}
	case "/xrpc/social.coves.community.get":
		if query.Get("community") != fanGroupDID {
			http.Error(w, `{"error":"NotFound"}`, http.StatusNotFound)
			return
		}
		out = map[string]any{
			"did":             fanGroupDID,
			"handle":          "c-" + fanGroupName + ".coves.social",
			"name":            fanGroupName,
			"hostedBy":        "did:web:coves.social",
			"visibility":      "public",
			"subscriberCount": 3,
			"createdAt":       "2026-11-01T00:00:00Z",
		}
	case "/xrpc/social.coves.community.getModerators":
		out = map[string]any{"community": fanGroupDID, "moderators": []any{}}
	case "/xrpc/com.atproto.repo.listRecords":
		if query.Get("repo") != fanGroupDID || query.Get("collection") != "social.coves.moderation.ban" {
			http.Error(w, `{"error":"InvalidRequest"}`, http.StatusBadRequest)
			return
		}
		records := []map[string]any{}
		records = append(records, c.bans...)
		out = map[string]any{"records": records}
	default:
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// banCommitEvent is a social.coves.moderation.ban commit in the Group's repo
// as the firehose delivers it. A delete carries no CID and no record.
func banCommitEvent(rev, operation, rkey, cid string, record map[string]any) *consume.JetstreamEvent {
	return &consume.JetstreamEvent{
		DID:    fanGroupDID,
		Kind:   "commit",
		TimeUS: 7100,
		Commit: &consume.CommitEvent{
			Rev:        rev,
			Operation:  operation,
			Collection: "social.coves.moderation.ban",
			RKey:       rkey,
			CID:        cid,
			Record:     record,
		},
	}
}

// TestFanout_MirroredCommunityBansRefuseUntilLifted (B9).
func TestFanout_MirroredCommunityBansRefuseUntilLifted(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	testutil.TruncateIfExists(t, w.db, "jetstream_record_revs", "jetstream_dead_letters", "repo_state")
	svc := w.newService(t, atClock(fanNow))
	coves := newCovesServer(t)
	reconciler := banReconciler(t, w, func(o *hostedcommunities.Options) {
		o.AppViewURL = coves.server.URL
		o.PDS = coves
	})
	dispatcher, err := consume.NewDispatcher(consume.Options{
		DB:            w.db,
		Actors:        w.personas,
		Enqueuer:      w.enqueuer,
		Resolver:      handleResolver{handles: map[string]string{}},
		UserOrigin:    fanUserOrigin,
		HostedPosts:   svc,
		CommunityBans: reconciler,
	})
	require.NoError(t, err)
	announcePost(t, svc, fanPostRKey, fanPostURI)

	// M's ban is in the Group repo when the reconcile lists it; N's arrives
	// afterwards on the firehose.
	coves.listBans(struct{ subject, rkey, cid string }{fanReconBannedDID, fanReconBannedBanRKey, fanBanCIDB})
	require.NoError(t, reconciler.Reconcile(ctx))
	require.NoError(t, dispatcher.HandleEvent(ctx, banCommitEvent("3mfanbanrev01", "create", fanBannedBanRKey, fanBanCIDA,
		banRecord(fanBannedDID, "2026-12-31T00:00:00.000Z"))))

	refusals := banRefusalsDelta(store.BanReasonCommunityBan)
	comment(t, svc, fanBannedDID, "create", fanBannedCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "while banned by the firehose record"))
	vote(t, svc, fanBannedDID, "create", fanBannedVoteRKey, fanCIDA, fanPostURI, "up")
	comment(t, svc, fanReconBannedDID, "create", fanReconCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "while banned by the listed record"))
	vote(t, svc, fanReconBannedDID, "create", fanReconVoteRKey, fanCIDA, fanPostURI, "up")

	rows := groupAnnounces(t, w.db)
	assert.Empty(t, announcesBy(rows, fanBannedDID), "N's comment and vote announce nothing")
	assert.Empty(t, announcesBy(rows, fanReconBannedDID), "M's comment and vote announce nothing")
	assert.Equal(t, int64(4), refusals(), "two comments and two votes are counted as community_ban refusals")

	// N's ban record is deleted on the firehose; M's is gone from the next
	// reconcile's listing.
	require.NoError(t, dispatcher.HandleEvent(ctx, banCommitEvent("3mfanbanrev02", "delete", fanBannedBanRKey, "", nil)))
	coves.listBans()
	require.NoError(t, reconciler.Reconcile(ctx))

	comment(t, svc, fanBannedDID, "create", fanBannedSecondCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "after the firehose ban is lifted"))
	vote(t, svc, fanBannedDID, "create", fanBannedSecondVoteRKey, fanCIDA, fanPostURI, "up")
	comment(t, svc, fanReconBannedDID, "create", fanReconSecondCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "after the listed ban is gone"))
	vote(t, svc, fanReconBannedDID, "create", fanReconSecondVoteRKey, fanCIDA, fanPostURI, "up")

	rows = groupAnnounces(t, w.db)
	byN := announcesBy(rows, fanBannedDID)
	require.Equal(t, []string{"Create", "Like"}, innerKinds(byN), "N's next comment and vote are announced")
	assert.Equal(t, fanBannedSecondNoteID, innerObjectID(byN[0].Payload))
	assert.Equal(t, fanPageID, innerObjectID(byN[1].Payload))
	byM := announcesBy(rows, fanReconBannedDID)
	require.Equal(t, []string{"Create", "Like"}, innerKinds(byM), "M's next comment and vote are announced")
	assert.Equal(t, fanReconSecondNoteID, innerObjectID(byM[0].Payload))
	assert.Equal(t, fanPageID, innerObjectID(byM[1].Payload))
}
