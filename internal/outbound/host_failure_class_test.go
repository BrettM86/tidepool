package outbound

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// Final-delivery-spec definitions: only a failure the host is to blame for
// starts its delivery outage clock (delivery_failing_since): no
// connection, no such host, a timeout to the host, a 5xx, or a 4xx other
// than 429. A 429 (the host is alive and pacing us), a cancel (shutdown)
// and a local error (signing, payload, the egress guard) leave the clock
// alone.
func TestHostShedding_OnlyHostAttributableFailuresStartTheClock(t *testing.T) {
	const (
		host       = "classed.example"
		activityID = "https://coves.social/ap/activity/shed-classed"
	)
	inboxURL := "https://" + host + "/inbox/1"
	transport := func(err error) error { return &url.Error{Op: "Post", URL: inboxURL, Err: err} }
	for _, tc := range []struct {
		name      string
		err       error
		wantClock bool
	}{
		{name: "connection refused", err: transport(&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}), wantClock: true},
		{name: "no such host", err: transport(&net.OpError{Op: "dial", Net: "tcp",
			Err: &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}}), wantClock: true},
		{name: "timeout to the host", err: transport(os.ErrDeadlineExceeded), wantClock: true},
		{name: "answered 500", err: httpErr(http.StatusInternalServerError, ""), wantClock: true},
		{name: "answered 503", err: httpErr(http.StatusServiceUnavailable, ""), wantClock: true},
		{name: "answered 403", err: httpErr(http.StatusForbidden, ""), wantClock: true},
		{name: "answered 429", err: httpErr(http.StatusTooManyRequests, "")},
		{name: "cancelled at shutdown", err: transport(context.Canceled)},
		{name: "egress guard refusal", err: transport(errors.NewValidationError("url", "blocked address"))},
		{name: "payload encode", err: fmt.Errorf("ap: encode activity: %w", errors.NewValidationError("payload", "bad"))},
		{name: "signing", err: fmt.Errorf("ap: sign request: %w", syscall.EINVAL)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := newGroupDeliveryHarness(t)
			contacts := store.NewHostContacts(h.conn)
			inbox := followInboxes(t, h, host, 1)[0]
			require.Equal(t, inboxURL, inbox)
			h.seedPending(t, activityID, inbox, 0)
			w := h.worker(t, &fakeSender{respond: func(int, string) error { return tc.err }},
				func(o *WorkerOptions) { o.HostContacts = contacts })
			worked, err := w.DeliverNext(ctx)
			require.NoError(t, err)
			require.True(t, worked)

			contact, _, err := contacts.Get(ctx, host)
			require.NoError(t, err)
			assert.Equal(t, tc.wantClock, contact.FirstFailureAt != nil, "the outage clock is started")
			if tc.wantClock {
				assert.WithinDuration(t, time.Now(), *contact.FirstFailureAt, time.Minute)
			}
		})
	}
}
