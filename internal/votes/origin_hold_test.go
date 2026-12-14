package votes

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/hostgate"
)

// A host gate 429 hold that refuses a fetch before it is sent (a
// *hostgate.RetryAtError with no HTTPError inside) says nothing about the
// origin, as our own limiter's refusal says nothing: the claim is deferred,
// no verdict is returned, and the verifier adds no host backoff of its own on
// top of the gate's hold, so once the hold lifts the next Verify fetches at
// once. Both the Like fetch and the community-vouch voter actor fetch are
// covered.
func TestOriginVerifierDefersAHostGateHoldRefusal(t *testing.T) {
	held := fmt.Errorf("fetch object: %w", &hostgate.RetryAtError{
		Host: "piefed.test", At: time.Now().Add(10 * time.Minute), Reason: hostgate.ReasonRateLimited,
	})
	claim := VoteClaim{
		ActivityID: "https://piefed.test/activities/like/Hold1Cd2Ef3Gh4Ij5",
		Actor:      "https://piefed.test/u/bob",
		Object:     "https://piefed.test/post/42",
		Type:       ap.TypeLike,
		Announcer:  "https://piefed.test/c/tidetest",
	}
	tests := []struct {
		name string
		// like and voter answer the claim's activity id and actor.
		like, voter originAnswer
		// refusedIRI is the fetch the hold refuses; it is fetched again on
		// the second Verify.
		refusedIRI string
	}{
		{
			name:       "like fetch",
			like:       originAnswer{err: held},
			voter:      originAnswer{object: &ap.Object{ID: claim.Actor, Type: ap.TypePerson}},
			refusedIRI: claim.ActivityID,
		},
		{
			name:       "community vouch voter fetch",
			like:       originAnswer{err: errors.NewNotFoundError("activity", claim.ActivityID)},
			voter:      originAnswer{err: held},
			refusedIRI: claim.Actor,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			origin, clock := newFakeOrigin(), newFakeClock()
			origin.answer(claim.ActivityID, tc.like)
			origin.answer(claim.Actor, tc.voter)
			verifier := newTestVerifierOn(t, origin, softwareByHost{names: map[string]string{"piefed.test": "piefed"}}, clock, 1, 5)

			verdict, deferred := verifier.Verify(ctx, claim)
			assert.True(t, deferred, "a hold refusing the fetch before sending defers the claim")
			assert.Equal(t, OriginVerdict(""), verdict, "no verdict is stored for a request never sent")
			require.Equal(t, 1, origin.fetches(tc.refusedIRI))

			// A second later the host's bucket has a token again; a verifier
			// backoff (30s) would hold the host off on top of the gate.
			clock.Advance(time.Second)
			verdict, deferred = verifier.Verify(ctx, claim)
			assert.True(t, deferred, "the hold still refuses: deferred again")
			assert.Equal(t, OriginVerdict(""), verdict)
			assert.Equal(t, 2, origin.fetches(tc.refusedIRI), "the host is not backed off: the claim is fetched again")
		})
	}
}

// Guard: a fetch the origin answered 429 was sent, so it keeps its treatment
// (an error matching both HTTPError 429 and the hold it set, as *ap.Client
// returns it): unavailable, and the host backs off.
func TestOriginVerifierAnswered429IsUnavailableAndBacksOff(t *testing.T) {
	ctx := context.Background()
	origin, clock := newFakeOrigin(), newFakeClock()
	verifier := newTestVerifier(t, origin, clock, 1, 5)
	limited, next := claimOn("lemmy.ml", 1), claimOn("lemmy.ml", 2)
	answered := fmt.Errorf("fetch object: %w", fmt.Errorf("%w: %w",
		ap.HTTPError{URL: limited.ActivityID, StatusCode: 429},
		&hostgate.RetryAtError{Host: "lemmy.ml", At: time.Now().Add(time.Second), Reason: hostgate.ReasonRateLimited}))
	origin.fail(limited, answered)
	origin.serve(next)

	verdict, deferred := verifier.Verify(ctx, limited)
	require.False(t, deferred)
	assert.Equal(t, OriginUnavailable, verdict, "an answered 429 is unavailable")

	clock.Advance(time.Second)
	verdict, deferred = verifier.Verify(ctx, next)
	assert.True(t, deferred, "the host is in the verifier's backoff")
	assert.Equal(t, OriginVerdict(""), verdict)
	assert.Equal(t, 0, origin.fetches(next.ActivityID), "no fetch while in backoff")
}
