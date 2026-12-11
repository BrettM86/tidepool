package fanout

import (
	"context"
	"database/sql"
	"expvar"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
)

// Chunk 06 batch 2: a native post accepted into a hosted Group is announced
// by the Group to every follower shared inbox, driven by the stored announce
// state so the outcome does not depend on how the community repo's and the
// author repo's events interleave.

// B5: an accepted native post is one Announce{Create{Page}} row signed by the
// Group with one delivery per distinct follower shared inbox, and a delivery
// reaches the follower inbox signed with the Group's key.
func TestFanout_AcceptedNativePostIsAnnouncedToEachFollowerInbox(t *testing.T) {
	w := newFanoutWorld(t)
	require.Zero(t, actorRows(t, w.db, fanAuthorDID), "the author is unseen, so the mint is the fan-out's")
	svc := w.newService(t)

	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)

	rows := groupAnnounces(t, w.db)
	require.Len(t, rows, 1, "one activity row for the accepted post")
	row := rows[0]
	assert.Regexp(t, fanActivityIDPattern, row.ActivityID)
	assert.Equal(t, "did:plc:fanoutgroup0000000000001", row.ActorDID, "the Group signs the row")
	assert.Equal(t, "Announce", row.Kind)
	assert.Equal(t, sql.NullString{String: "did:plc:fanoutauthor000000000001", Valid: true}, row.InnerAuthorDID)
	assert.Equal(t, sql.NullString{String: "Create", Valid: true}, row.InnerKind)
	assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, row.Inboxes,
		"one delivery per distinct shared inbox: alice and carol share a.test's")

	assert.Equal(t, "Announce", row.Payload["type"])
	assert.Equal(t, row.ActivityID, row.Payload["id"])
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001", row.Payload["actor"])
	inner := objectAt(t, row.Payload, "object")
	assert.Equal(t, "Create", inner["type"])
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutauthor000000000001", inner["actor"])
	page := objectAt(t, row.Payload, "object", "object")
	assert.Equal(t, "Page", page["type"])
	assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001", page["id"])
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutauthor000000000001", page["attributedTo"])
	assert.Equal(t, "first title", page["name"])

	assert.Equal(t, 1, actorRows(t, w.db, fanAuthorDID), "the author persona is minted lazily, once")

	state := announceState(t, w.db, fanPostURI)
	require.NotNil(t, state, "the post has an announce state")
	assert.Equal(t, "post", state.SubjectKind)
	assert.Equal(t, "announced", state.State)
	assert.Equal(t, "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4", state.LastAnnouncedCID)
	assert.Equal(t, "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4", state.AcceptedCID)

	// The worker leg: one delivery is claimed and POSTed, signed by the Group.
	inbox, client := w.serveFollowerInbox(t)
	worked, err := w.worker(t, client).DeliverNext(context.Background())
	require.NoError(t, err)
	require.True(t, worked, "a delivery was claimed")

	posts := inbox.received()
	require.Len(t, posts, 1, "one delivery reached a follower inbox")
	got := posts[0]
	assert.Contains(t, []string{"a.test/inbox", "b.test/inbox"}, got.path)
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001#main-key", got.keyID,
		"the Group's key signs the delivery")
	assert.NoError(t, got.verifyErr, "the signature verifies against the Group's published key")
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001", got.verifiedActor)
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001", got.body["actor"])
	assert.Equal(t, "Announce", got.body["type"])
	assert.Equal(t, row.ActivityID, got.body["id"])
}

// B6: the edit reaches the followers as one Announce{Update}, and the
// author's delete as one Announce{Delete} whichever of the post delete and
// the acceptance delete is consumed first. A post deleted before its
// acceptance is consumed is never announced.
func TestFanout_EditAndDeleteAreAnnouncedOnceInEitherOrder(t *testing.T) {
	announceAndEdit := func(t *testing.T, svc *Service) {
		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
		accept(t, svc, "create", fanPostURI, fanCIDA)
		authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited title")
		accept(t, svc, "update", fanPostURI, fanCIDB)
	}
	for _, tc := range []struct {
		name           string
		steps          func(t *testing.T, svc *Service)
		wantInnerKinds []string
	}{
		{
			name: "acceptance delete consumed before the post delete",
			steps: func(t *testing.T, svc *Service) {
				announceAndEdit(t, svc)
				accept(t, svc, "delete", fanPostURI, "")
				authorPost(t, svc, "delete", fanPostRKey, "", "")
			},
			wantInnerKinds: []string{"Create", "Update", "Delete"},
		},
		{
			name: "acceptance delete consumed after the post delete",
			steps: func(t *testing.T, svc *Service) {
				announceAndEdit(t, svc)
				authorPost(t, svc, "delete", fanPostRKey, "", "")
				accept(t, svc, "delete", fanPostURI, "")
			},
			wantInnerKinds: []string{"Create", "Update", "Delete"},
		},
		{
			name: "post deleted before its acceptance is consumed",
			steps: func(t *testing.T, svc *Service) {
				authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
				authorPost(t, svc, "delete", fanPostRKey, "", "")
				accept(t, svc, "create", fanPostURI, fanCIDA)
			},
			wantInnerKinds: []string{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t)

			tc.steps(t, svc)

			rows := groupAnnounces(t, w.db)
			assert.Equal(t, tc.wantInnerKinds, innerKinds(rows))
			for _, row := range rows {
				assert.Equal(t, "Announce", row.Kind)
				assert.Equal(t, "did:plc:fanoutgroup0000000000001", row.ActorDID)
				assert.Equal(t, sql.NullString{String: "did:plc:fanoutauthor000000000001", Valid: true}, row.InnerAuthorDID)
				assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, row.Inboxes)
				inner := objectAt(t, row.Payload, "object")
				assert.Equal(t, row.InnerKind.String, inner["type"])
				assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutauthor000000000001", inner["actor"])
				if row.InnerKind.String == "Update" {
					assert.Equal(t, "edited title", objectAt(t, row.Payload, "object", "object")["name"],
						"the Update carries the edited Page")
				}
			}

			state := announceState(t, w.db, fanPostURI)
			require.NotNil(t, state, "the post has an announce state")
			assert.Equal(t, "deleted", state.State)
		})
	}
}

// B7: a removal (acceptance delete with no author delete) and the restore
// (acceptance create at the post's new CID) announce nothing; the subject is
// announced again with the new accepted CID.
func TestFanout_RemovalAndRestoreAnnounceNothing(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t)

	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	require.Equal(t, []string{"Create"}, innerKinds(groupAnnounces(t, w.db)))

	heldBefore := heldSubjects(t, "acceptance_deleted")
	accept(t, svc, "delete", fanPostURI, "")
	assert.Equal(t, []string{"Create"}, innerKinds(groupAnnounces(t, w.db)), "a removal announces nothing")
	held := announceState(t, w.db, fanPostURI)
	require.NotNil(t, held)
	assert.Equal(t, "held", held.State)
	assert.Equal(t, heldBefore+1, heldSubjects(t, "acceptance_deleted"),
		"the hold is counted under acceptance_deleted")

	authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited while held")
	accept(t, svc, "create", fanPostURI, fanCIDB)
	assert.Equal(t, []string{"Create"}, innerKinds(groupAnnounces(t, w.db)), "a restore announces nothing")

	restored := announceState(t, w.db, fanPostURI)
	require.NotNil(t, restored)
	assert.Equal(t, "announced", restored.State)
	assert.Equal(t, "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqrsqxi3jgxte", restored.AcceptedCID)
	assert.Equal(t, "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4", restored.LastAnnouncedCID)
}

// heldSubjects reads one reason's count from the tidepool_fanout_held_subjects
// expvar map; a reason not yet counted reads as zero.
func heldSubjects(t *testing.T, reason string) int64 {
	t.Helper()
	held, ok := expvar.Get("tidepool_fanout_held_subjects").(*expvar.Map)
	require.True(t, ok, "tidepool_fanout_held_subjects must be a published expvar map")
	count := held.Get(reason)
	if count == nil {
		return 0
	}
	counter, ok := count.(*expvar.Int)
	require.True(t, ok, "%s must be an expvar Int", reason)
	return counter.Value()
}

// B9: with the native federation switch off, or the Group frozen when the
// acceptance arrives, nothing is enqueued. Each row first announces another
// post while the Group federates, so the empty outcome is not vacuous.
func TestFanout_NothingIsAnnouncedWhenTheGroupDoesNotFederate(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop func(t *testing.T, w *fanoutWorld) *Service
	}{
		{name: "native federation switch off", stop: func(t *testing.T, w *fanoutWorld) *Service {
			return w.newService(t, func(o *Options) { o.NativeCommunityFederation = false })
		}},
		{name: "group frozen at acceptance time", stop: func(t *testing.T, w *fanoutWorld) *Service {
			frozenAt := time.Now()
			require.NoError(t, w.hosted.SetFrozen(context.Background(), fanGroupDID, &frozenAt))
			return w.newService(t)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			federating := w.newService(t)
			authorPost(t, federating, "create", fanPostRKey, fanCIDA, "first title")
			accept(t, federating, "create", fanPostURI, fanCIDA)
			require.Equal(t, []string{"Create"}, innerKinds(groupAnnounces(t, w.db)),
				"the Group announces while it federates")

			svc := tc.stop(t, w)
			if err := svc.HandleAuthorPost(context.Background(), fanAuthorDID, fanSecondPostRKey, "create", fanCIDB,
				postRecord("second title")); err != nil {
				require.ErrorIs(t, err, consume.ErrSkipUnclaimed)
			}
			if err := acceptCommit(svc, "create", fanSecondPostURI, fanCIDB); err != nil {
				require.ErrorIs(t, err, consume.ErrSkipUnclaimed)
			}

			rows := groupAnnounces(t, w.db)
			require.Len(t, rows, 1, "nothing is enqueued for the second post")
			assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
				objectAt(t, rows[0].Payload, "object", "object")["id"])
		})
	}
}

// ---------------------------------------------------------------------------
// PDS double
// ---------------------------------------------------------------------------

// pdsResolver answers a fixed PDS endpoint per DID.
type pdsResolver struct{ endpoints map[string]string }

func (r pdsResolver) PDSEndpoint(_ context.Context, did string) (string, error) {
	endpoint, ok := r.endpoints[did]
	if !ok {
		return "", &url.Error{Op: "resolve", URL: did, Err: http.ErrNoLocation}
	}
	return endpoint, nil
}
