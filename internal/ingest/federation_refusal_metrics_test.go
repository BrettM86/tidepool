package ingest

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/federationmetrics"
)

// refusalDelta is the per-reason refusal counts of the default federation
// metrics in after less those in before, zero differences left out.
func refusalDelta(before, after federationmetrics.Snapshot) map[string]int64 {
	delta := map[string]int64{}
	for reason, n := range after.Refusals {
		if d := n - before.Refusals[reason]; d != 0 {
			delta[reason] = d
		}
	}
	return delta
}

func federationSnapshot(t *testing.T) federationmetrics.Snapshot {
	t.Helper()
	return federationmetrics.DefaultSnapshot()
}

// Chunk 19 B10: each refused inbound delivery counts once, under its reason,
// on the default federation metrics: a Follow from a blocked host refused at
// the door, a direct delivery from a blocked host (once, not once per check),
// and a direct delivery the worker-side gate refuses.
func TestFederationMetricsCountRefusals(t *testing.T) {
	rows := []struct {
		name    string
		arrange func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any)
		want    map[string]int64
	}{
		{name: "Follow from a blocked host",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any) {
				signer := lemmyTestUser(w.h, directBadID, "x")
				blockHost(t, w.h, "bad.example")
				return signer, w.follow(signer.id)
			},
			want: map[string]int64{"host_blocked": 1}},
		{name: "direct Like from a blocked host",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any) {
				signer := lemmyTestUser(w.h, directBadID, "x")
				blockHost(t, w.h, "bad.example")
				return signer, lemmy019Vote(directLikeID("bad.example", 1), "Like", directBadID, directPostObjectID, groupFollowActorID)
			},
			want: map[string]int64{"host_blocked": 1}},
		{name: "direct Like of a post of this Group no longer announced",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any) {
				w.seedPostState(t, groupFollowDID, directGonePostATURI, directGonePostRKey, directPostCID, "announced")
				w.seedPostState(t, groupFollowDID, directGonePostATURI, directGonePostRKey, "", "deleted")
				return lemmyTestUser(w.h, groupFollowBobID, "bob"),
					lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directGonePostObjectID, groupFollowActorID)
			},
			want: map[string]int64{"subject_not_in_group": 1}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newDirectVoteWorld(t, true)
			signer, activity := row.arrange(t, w)

			before := federationSnapshot(t)
			status := w.h.deliverToUserInbox(signer, activity)
			w.h.drain()
			after := federationSnapshot(t)

			if row.want["host_blocked"] != 0 {
				require.Equal(t, http.StatusForbidden, status, "setup: refused at the door")
			}
			assert.Equal(t, row.want, refusalDelta(before, after))
		})
	}
}
