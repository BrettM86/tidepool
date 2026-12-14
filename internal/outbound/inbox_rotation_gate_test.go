package outbound

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/hostgate"
	"tidepool/internal/store"
)

// TestInboxRotation_SenderClientGateDoesNotRefuseTheRotatedPost pins that
// the sender's own gate takes no part in a delivery POST: SendActivityAs is
// one POST that takes no turn of its own. A legacy delivery whose stored
// inbox answers 404 re-resolves to an inbox on a host the SENDER CLIENT's
// gate holds (a fetch 429 hold and a delivery 429 hold), and the second
// POST is still sent and delivers the row. The worker here has no Gate set,
// so it takes its turns from a gate of its own that holds nothing; a hold
// on the worker's gate does refuse the rotated POST and parks the row
// (TestGateDelivery_RotatedInboxOnHeldHostParksTheRow, DoD 13).
func TestInboxRotation_SenderClientGateDoesNotRefuseTheRotatedPost(t *testing.T) {
	const heldHost = "held.example"
	rotated := "https://" + heldHost + "/c/tech/inbox-v2"

	var mu sync.Mutex
	posts := map[string]int{}
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		mu.Lock()
		posts[r.Host+r.URL.Path]++
		mu.Unlock()
		if r.Host == heldHost && r.URL.Path == "/c/tech/inbox-v2" {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(peer.Close)

	holdNow := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	gate, err := hostgate.New(context.Background(), hostgate.Options{
		HoldNow: func() time.Time { return holdNow },
		Store: hostgate.NewMemoryStore(hostgate.HostState{
			Host:              heldHost,
			FetchHoldUntil:    holdNow.Add(10 * time.Minute),
			DeliveryHoldUntil: holdNow.Add(10 * time.Minute),
		}),
	})
	require.NoError(t, err)
	client := ap.NewClient(ap.ClientOptions{
		HTTPClient: &http.Client{Transport: hostRewrite{routes: map[string]string{
			"lemmy.world": peer.Listener.Addr().String(),
			heldHost:      peer.Listener.Addr().String(),
		}}},
		AllowPrivateAddresses: true,
		MaxAttempts:           1,
		Gate:                  gate,
	})

	conn := workerTestDB(t)
	seedWorkerActor(t, conn, true, false)
	id := seedDelivery(t, conn, "Create", "", createPayload("x"))
	resolver := &rotatingResolver{normal: wInbox, fresh: rotated}
	w := newWorker(t, conn, client, func(o *WorkerOptions) { o.Inboxes = resolver })

	worked, err := w.DeliverNext(context.Background())
	require.NoError(t, err)
	assert.True(t, worked)

	assert.Equal(t, 1, resolver.freshCalls, "the stored inbox's 404 re-resolves once")
	mu.Lock()
	assert.Equal(t, map[string]int{"lemmy.world/c/tech/inbox": 1, heldHost + "/c/tech/inbox-v2": 1}, posts,
		"the first POST and the rotated POST to the held host were both sent")
	mu.Unlock()
	assert.Equal(t, store.DeliveryStateDelivered, deliveryState(t, conn, id),
		"the rotated inbox's 202 delivers the activity")
}
