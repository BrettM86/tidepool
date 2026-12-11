package outbound

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// gmAnnounceID is the Group's Announce{Create{Page}} in the media gate tests.
const gmAnnounceID = "https://coves.social/ap/activity/6d656469616761746561616e6e6f756e636500000000000000000000000000aa"

// groupMediaAnnouncePayload is a stored Announce{Create{Page}} whose Page
// carries one image under base in its HTML content and another as an
// attachment: the shape the fan-out's Translator.GroupAnnounce writes.
func groupMediaAnnouncePayload(base string) []byte {
	return []byte(fmt.Sprintf(`{"@context":"https://www.w3.org/ns/activitystreams","id":%q,"type":"Announce","actor":%q,`+
		`"to":[%[2]q,"https://www.w3.org/ns/activitystreams#Public"],"object":{"id":"https://coves.social/ap/activity/inner",`+
		`"type":"Create","actor":%[3]q,"object":{"id":"https://coves.social/ap/object/x","type":"Page","name":"pictures",`+
		`"content":"<p><img src=\"%[4]s%[5]s\" alt=\"one\"></p>\n","mediaType":"text/html",`+
		`"attachment":[{"type":"Image","url":"%[4]s%[6]s"}]}}}`,
		gmAnnounceID, gdGroupOneActorID, wActorID, base, mediaPath0, mediaPath1))
}

// enqueueGroupMediaAnnounce queues the Announce through the production
// EnqueueGroupAnnounce to Group one's follower on a.test.
func (h *groupDeliveryHarness) enqueueGroupMediaAnnounce(t *testing.T, base string) {
	t.Helper()
	ctx := context.Background()
	tx, err := h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, h.enqueuer.EnqueueGroupAnnounce(ctx, tx, gdGroupOneDID, gdGroupOneActorID, wActorDID,
		&TranslatedActivity{
			ActivityID: gmAnnounceID,
			Kind:       "Announce",
			InnerKind:  "Create",
			Payload:    groupMediaAnnouncePayload(base),
		}, []string{gdAliceInbox}))
	require.NoError(t, tx.Commit())
}

// A hosted Group's Announce{Create{Page}} goes through the same image
// readiness gate as a bridged Create: an image the proxy does not serve yet
// parks the delivery (attempt-neutral, media_pending, nothing POSTed), and
// once every image is served it is delivered and the activity marked ready.
func TestGroupDelivery_AnnounceCreateWaitsForItsImages(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		check  func(t *testing.T, conn *sql.DB, sender *fakeSender, proxy *mediaProxy)
	}{
		{"unserved image parks", http.StatusNotFound, func(t *testing.T, conn *sql.DB, sender *fakeSender, proxy *mediaProxy) {
			got, err := store.NewOutboundDeliveries(conn).Get(context.Background(), gmAnnounceID, gdAliceInbox)
			require.NoError(t, err)
			assert.Equal(t, store.DeliveryStatePending, got.State, "an unserved image holds the Announce")
			assert.Equal(t, "media_pending", got.LastErrorClass)
			assert.Equal(t, 0, got.Attempts, "the media hold gives back its claim's attempt")
			assert.Zero(t, sender.count(), "nothing is POSTed while an image is unserved")
			assert.Nil(t, getActivity(t, store.NewOutboundActivities(conn), gmAnnounceID).MediaReadyAt)
			assert.Equal(t, 1, proxy.totalHeads(), "the probe stops at the first unserved image")
		}},
		{"served images deliver", http.StatusOK, func(t *testing.T, conn *sql.DB, sender *fakeSender, proxy *mediaProxy) {
			got, err := store.NewOutboundDeliveries(conn).Get(context.Background(), gmAnnounceID, gdAliceInbox)
			require.NoError(t, err)
			assert.Equal(t, store.DeliveryStateDelivered, got.State)
			assert.Equal(t, 1, sender.count(), "the Announce is POSTed")
			assert.NotNil(t, getActivity(t, store.NewOutboundActivities(conn), gmAnnounceID).MediaReadyAt,
				"all images served marks the Announce media-ready")
			assert.Equal(t, map[string]int{mediaPath0: 1, mediaPath1: 1}, proxy.headCounts(),
				"the Page's content image and attachment are both probed")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newGroupDeliveryHarness(t)
			seedWorkerActor(t, h.conn, true, false)
			h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
			proxy := newMediaProxy(t, answerStatus(tc.status))
			h.enqueueGroupMediaAnnounce(t, proxy.server.URL)

			sender := &fakeSender{}
			w := h.worker(t, sender, withMediaGate(proxy.server.URL, 2*time.Second, time.Hour))
			worked, err := w.DeliverNext(context.Background())
			require.NoError(t, err)
			require.True(t, worked)
			tc.check(t, h.conn, sender, proxy)
		})
	}
}
