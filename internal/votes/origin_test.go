package votes

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
)

// Origin verification (design-verify.md): a vote becomes a record only after
// its activity is fetched from the voter's origin and matches the claim. These
// are unit tests over a fake fetcher and a fake clock.

// fakeClock is the one clock a test drives: the verifier's Now and the
// writer's Sleep both read and advance it.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 11, 7, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// Sleep is the writer's sleep seam on this clock: it advances instead of
// waiting.
func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.Advance(d)
	return nil
}

// originAnswer is what the fake origin returns for one IRI. blockUntilDone
// waits for the fetch context to end (a hung origin), answering not_found
// after 5s; blockUntilCancel waits for the context only (a tarpit). release,
// when set, holds the fetch until it is closed (whatever the context), after
// signalling started.
type originAnswer struct {
	object           *ap.Object
	err              error
	blockUntilDone   bool
	blockUntilCancel bool
	started          chan<- struct{}
	release          <-chan struct{}
}

// fakeOrigin is an in-process OriginFetcher: IRIs it was told to serve answer
// as configured, any other IRI is a 404. It counts fetches per IRI. onFetch,
// when set, runs at the start of every fetch (a slow origin advances the
// test's clock). It refuses redirects unless followsRedirects is set.
type fakeOrigin struct {
	mu               sync.Mutex
	answers          map[string]originAnswer
	hits             map[string]int
	onFetch          func()
	followsRedirects bool
}

func (o *fakeOrigin) RefusesRedirects() bool { return !o.followsRedirects }

func newFakeOrigin() *fakeOrigin {
	return &fakeOrigin{answers: map[string]originAnswer{}, hits: map[string]int{}}
}

func (o *fakeOrigin) answer(iri string, a originAnswer) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.answers[iri] = a
}

// serve answers the claim's activity id with the matching activity.
func (o *fakeOrigin) serve(claim VoteClaim) {
	o.answer(claim.ActivityID, originAnswer{object: matchingActivity(claim)})
}

// serveForged answers the claim's activity id with an activity whose object is
// another subject: the origin's voter never cast the claimed vote.
func (o *fakeOrigin) serveForged(claim VoteClaim) {
	forged := matchingActivity(claim)
	forged.Object = &ap.Object{ID: claim.Object + "-elsewhere"}
	o.answer(claim.ActivityID, originAnswer{object: forged})
}

// fail answers the claim's activity id with err.
func (o *fakeOrigin) fail(claim VoteClaim, err error) {
	o.answer(claim.ActivityID, originAnswer{err: err})
}

func (o *fakeOrigin) fetches(iri string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.hits[iri]
}

func (o *fakeOrigin) totalFetches() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for _, hits := range o.hits {
		n += hits
	}
	return n
}

func (o *fakeOrigin) FetchObjectSameAuthority(ctx context.Context, iri string) (*ap.Object, error) {
	o.mu.Lock()
	o.hits[iri]++
	a, ok := o.answers[iri]
	onFetch := o.onFetch
	o.mu.Unlock()
	if onFetch != nil {
		onFetch()
	}
	if a.release != nil {
		if a.started != nil {
			a.started <- struct{}{}
		}
		<-a.release
	}
	if !ok {
		return nil, errors.NewNotFoundError("activity", iri)
	}
	if a.blockUntilCancel {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if a.blockUntilDone {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
			// The verifier applied no timeout: answer something that is NOT
			// unavailable so the assertion fails instead of passing late.
			return nil, errors.NewNotFoundError("activity", iri)
		}
	}
	if a.object != nil {
		copied := *a.object
		return &copied, nil
	}
	return nil, a.err
}

// matchingActivity is the activity the voter's origin serves for an honest
// claim.
func matchingActivity(claim VoteClaim) *ap.Object {
	return &ap.Object{
		ID:     claim.ActivityID,
		Type:   claim.Type,
		Actor:  &ap.Object{ID: claim.Actor},
		Object: &ap.Object{ID: claim.Object},
	}
}

// claimOn is a Like by a voter on host, with an activity id on that host.
func claimOn(host string, n int) VoteClaim {
	return VoteClaim{
		ActivityID: fmt.Sprintf("https://%s/activities/like/origin-%d", host, n),
		Actor:      "https://" + host + "/u/voter",
		Object:     "https://lemmy.zip/post/5",
		Type:       ap.TypeLike,
	}
}

func newTestVerifier(t *testing.T, origin OriginFetcher, clock *fakeClock, hostRPS, globalRPS float64) OriginVerifier {
	t.Helper()
	return newTestVerifierOn(t, origin, softwareByHost{}, clock, hostRPS, globalRPS)
}

// newTestVerifierOn is newTestVerifier with each host's nodeinfo software
// answered by software.
func newTestVerifierOn(t *testing.T, origin OriginFetcher, software SoftwareLookup, clock *fakeClock, hostRPS, globalRPS float64) OriginVerifier {
	t.Helper()
	verifier, err := NewOriginVerifier(origin, software, OriginVerifierOptions{
		HostRPS: hostRPS, GlobalRPS: globalRPS, Timeout: 20 * time.Millisecond, Now: clock.Now,
	}, slog.Default())
	require.NoError(t, err)
	require.NotNil(t, verifier)
	return verifier
}

// O1: one claim, one verdict.
func TestOriginVerifierVerdicts(t *testing.T) {
	honest := claimOn("lemmy.world", 1)
	tests := []struct {
		name  string
		claim VoteClaim
		// origin configures the fake origin for the claim.
		origin      func(o *fakeOrigin, claim VoteClaim)
		want        OriginVerdict
		wantFetches int
	}{
		{name: "matching activity", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) { o.serve(c) },
			want:   OriginVerified, wantFetches: 1},
		{name: "matching Dislike", claim: VoteClaim{ActivityID: honest.ActivityID, Actor: honest.Actor, Object: honest.Object, Type: ap.TypeDislike},
			origin: func(o *fakeOrigin, c VoteClaim) { o.serve(c) },
			want:   OriginVerified, wantFetches: 1},
		{name: "matching activity served without an id", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) {
				a := matchingActivity(c)
				a.ID = ""
				o.answer(c.ActivityID, originAnswer{object: a})
			},
			want: OriginMismatch, wantFetches: 1},
		{name: "activities path in upper case",
			claim:  VoteClaim{ActivityID: "https://lemmy.world/Activities/Like/1", Actor: honest.Actor, Object: honest.Object, Type: ap.TypeLike},
			origin: func(o *fakeOrigin, c VoteClaim) { o.serve(c) },
			want:   OriginVerified, wantFetches: 1},
		{name: "activity id with dot segments",
			claim:  VoteClaim{ActivityID: "https://lemmy.world/activities/like/../../files/payload.json", Actor: honest.Actor, Object: honest.Object, Type: ap.TypeLike},
			origin: func(o *fakeOrigin, c VoteClaim) { o.serve(c) },
			want:   OriginMismatch, wantFetches: 0},
		{name: "activity id with percent-encoded dot segments",
			claim:  VoteClaim{ActivityID: "https://lemmy.world/activities/like/%2e%2e/files/x", Actor: honest.Actor, Object: honest.Object, Type: ap.TypeLike},
			origin: func(o *fakeOrigin, c VoteClaim) { o.serve(c) },
			want:   OriginMismatch, wantFetches: 0},
		{name: "activity id with an extra path segment",
			claim:  VoteClaim{ActivityID: "https://lemmy.world/activities/like/abc/extra", Actor: honest.Actor, Object: honest.Object, Type: ap.TypeLike},
			origin: func(o *fakeOrigin, c VoteClaim) { o.serve(c) },
			want:   OriginMismatch, wantFetches: 0},
		{name: "activity id with an empty final segment",
			claim:  VoteClaim{ActivityID: "https://lemmy.world/activities/like/", Actor: honest.Actor, Object: honest.Object, Type: ap.TypeLike},
			origin: func(o *fakeOrigin, c VoteClaim) { o.serve(c) },
			want:   OriginMismatch, wantFetches: 0},
		{name: "activity id with a query",
			claim:  VoteClaim{ActivityID: honest.ActivityID + "?q=1", Actor: honest.Actor, Object: honest.Object, Type: ap.TypeLike},
			origin: func(o *fakeOrigin, c VoteClaim) { o.serve(c) },
			want:   OriginMismatch, wantFetches: 0},
		{name: "activity id with a fragment",
			claim:  VoteClaim{ActivityID: honest.ActivityID + "#main", Actor: honest.Actor, Object: honest.Object, Type: ap.TypeLike},
			origin: func(o *fakeOrigin, c VoteClaim) { o.serve(c) },
			want:   OriginMismatch, wantFetches: 0},
		{name: "activity id outside the activities path",
			claim:  VoteClaim{ActivityID: "https://lemmy.world/files/abc", Actor: honest.Actor, Object: honest.Object, Type: ap.TypeLike},
			origin: func(o *fakeOrigin, c VoteClaim) { o.serve(c) },
			want:   OriginMismatch, wantFetches: 0},
		{name: "activity id host differs from the actor host",
			claim:  VoteClaim{ActivityID: "https://evil.example/activities/like/1", Actor: honest.Actor, Object: honest.Object, Type: ap.TypeLike},
			origin: func(o *fakeOrigin, c VoteClaim) { o.serve(c) },
			want:   OriginMismatch, wantFetches: 0},
		{name: "fetched type differs", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) {
				a := matchingActivity(c)
				a.Type = ap.TypeDislike
				o.answer(c.ActivityID, originAnswer{object: a})
			},
			want: OriginMismatch, wantFetches: 1},
		{name: "fetched actor differs", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) {
				a := matchingActivity(c)
				a.Actor = &ap.Object{ID: "https://lemmy.world/u/mallory"}
				o.answer(c.ActivityID, originAnswer{object: a})
			},
			want: OriginMismatch, wantFetches: 1},
		{name: "fetched object differs", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) { o.serveForged(c) },
			want:   OriginMismatch, wantFetches: 1},
		{name: "fetched id differs", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) {
				a := matchingActivity(c)
				a.ID = "https://lemmy.world/activities/like/other"
				o.answer(c.ActivityID, originAnswer{object: a})
			},
			want: OriginMismatch, wantFetches: 1},
		{name: "off-host redirect", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) {
				o.fail(c, errors.NewValidationError("redirect", "redirected to another authority"))
			},
			want: OriginMismatch, wantFetches: 1},
		{name: "egress guard refuses the address", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) {
				o.fail(c, errors.NewValidationError("address", "resolves to a private address"))
			},
			want: OriginUnavailable, wantFetches: 1},
		{name: "not found", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) { o.fail(c, errors.NewNotFoundError("activity", c.ActivityID)) },
			want:   OriginNotFound, wantFetches: 1},
		{name: "tombstoned", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) { o.fail(c, errors.NewTombstonedError("activity", c.ActivityID)) },
			want:   OriginNotFound, wantFetches: 1},
		{name: "400, Lemmy's missing activity", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) { o.fail(c, ap.HTTPError{URL: c.ActivityID, StatusCode: 400}) },
			want:   OriginNotFound, wantFetches: 1},
		{name: "403", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) { o.fail(c, ap.HTTPError{URL: c.ActivityID, StatusCode: 403}) },
			want:   OriginNotFound, wantFetches: 1},
		{name: "503", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) { o.fail(c, ap.HTTPError{URL: c.ActivityID, StatusCode: 503}) },
			want:   OriginUnavailable, wantFetches: 1},
		{name: "429", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) { o.fail(c, ap.HTTPError{URL: c.ActivityID, StatusCode: 429}) },
			want:   OriginUnavailable, wantFetches: 1},
		{name: "origin hangs past the timeout", claim: honest,
			origin: func(o *fakeOrigin, c VoteClaim) { o.answer(c.ActivityID, originAnswer{blockUntilDone: true}) },
			want:   OriginUnavailable, wantFetches: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			origin := newFakeOrigin()
			tc.origin(origin, tc.claim)
			verifier := newTestVerifier(t, origin, newFakeClock(), 1, 5)

			verdict, deferred := verifier.Verify(context.Background(), tc.claim)

			assert.False(t, deferred, "a fresh verifier has a token")
			assert.Equal(t, tc.want, verdict)
			assert.Equal(t, tc.wantFetches, origin.totalFetches(), "fetches")
		})
	}
}

// O1: an unavailable host is backed off; other hosts are not.
func TestOriginVerifierBacksOffAnUnavailableHost(t *testing.T) {
	tests := []struct {
		name string
		fail func(o *fakeOrigin, claim VoteClaim)
	}{
		{name: "503", fail: func(o *fakeOrigin, c VoteClaim) {
			o.fail(c, ap.HTTPError{URL: c.ActivityID, StatusCode: 503})
		}},
		{name: "timeout", fail: func(o *fakeOrigin, c VoteClaim) {
			o.answer(c.ActivityID, originAnswer{blockUntilDone: true})
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			origin, clock := newFakeOrigin(), newFakeClock()
			verifier := newTestVerifier(t, origin, clock, 1, 5)
			down1, down2 := claimOn("lemmy.ml", 1), claimOn("lemmy.ml", 2)
			healthy := claimOn("lemmy.world", 1)
			tc.fail(origin, down1)
			origin.serve(down2)
			origin.serve(healthy)

			verdict, deferred := verifier.Verify(ctx, down1)
			require.False(t, deferred)
			require.Equal(t, OriginUnavailable, verdict)

			// A second later the host's bucket has a token again, but the host
			// is in backoff: no fetch.
			clock.Advance(time.Second)
			verdict, deferred = verifier.Verify(ctx, down2)
			assert.True(t, deferred, "a host in backoff is deferred")
			assert.Equal(t, OriginVerdict(""), verdict)
			assert.Equal(t, 0, origin.fetches(down2.ActivityID), "no fetch while in backoff")

			verdict, deferred = verifier.Verify(ctx, healthy)
			assert.False(t, deferred, "another host is admitted")
			assert.Equal(t, OriginVerified, verdict)

			// The first backoff is 30s.
			clock.Advance(31 * time.Second)
			verdict, deferred = verifier.Verify(ctx, down2)
			assert.False(t, deferred, "the backoff has passed")
			assert.Equal(t, OriginVerified, verdict)
		})
	}
}

// Our own per-host rate limiter refusing a fetch's wait (ap.ErrRateLimitWait)
// says nothing about the origin: the claim is deferred, no verdict is
// returned, and the host is not backed off, so the next Verify for the host
// is admitted and fetches again. Both the Like fetch and the community-vouch
// voter actor fetch are covered.
func TestOriginVerifierDefersOurOwnRateLimitRefusal(t *testing.T) {
	refused := fmt.Errorf("fetch object: %w", fmt.Errorf("ap: rate limit wait for piefed.test: %w", ap.ErrRateLimitWait))
	claim := VoteClaim{
		ActivityID: "https://piefed.test/activities/like/Ab1Cd2Ef3Gh4Ij5",
		Actor:      "https://piefed.test/u/bob",
		Object:     "https://piefed.test/post/42",
		Type:       ap.TypeLike,
		Announcer:  "https://piefed.test/c/tidetest",
	}
	tests := []struct {
		name string
		// like and voter answer the claim's activity id and actor.
		like, voter originAnswer
		// refusedIRI is the fetch our limiter refuses; it is fetched again
		// on the second Verify.
		refusedIRI string
	}{
		{
			name:       "like fetch",
			like:       originAnswer{err: refused},
			voter:      originAnswer{object: &ap.Object{ID: claim.Actor, Type: ap.TypePerson}},
			refusedIRI: claim.ActivityID,
		},
		{
			name:       "community vouch voter fetch",
			like:       originAnswer{err: errors.NewNotFoundError("activity", claim.ActivityID)},
			voter:      originAnswer{err: refused},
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
			assert.True(t, deferred, "our own limiter's refusal defers the claim")
			assert.Equal(t, OriginVerdict(""), verdict, "no verdict is stored for our own refusal")
			require.Equal(t, 1, origin.fetches(tc.refusedIRI))

			// A second later the host's bucket has a token again; a backoff
			// (30s) would hold the host off.
			clock.Advance(time.Second)
			verdict, deferred = verifier.Verify(ctx, claim)
			assert.True(t, deferred, "the limiter still refuses: deferred again")
			assert.Equal(t, OriginVerdict(""), verdict)
			assert.Equal(t, 2, origin.fetches(tc.refusedIRI), "the host is not backed off: the claim is fetched again")
		})
	}
}

// O1: admission is one paired check of the voter host's bucket and the global
// bucket; a refusal consumes neither.
func TestOriginVerifierAdmission(t *testing.T) {
	type step struct {
		advance      time.Duration
		claim        VoteClaim
		wantDeferred bool
	}
	hostA1, hostA2 := claimOn("lemmy.world", 1), claimOn("lemmy.world", 2)
	tests := []struct {
		name               string
		hostRPS, globalRPS float64
		steps              []step
	}{
		{
			name:    "host bucket refills after a second",
			hostRPS: 1, globalRPS: 5,
			steps: []step{
				{claim: hostA1},
				{claim: hostA2, wantDeferred: true},
				{advance: time.Second, claim: hostA2},
			},
		},
		{
			// Five refusals on host A at t0+0.5s must not drain the global
			// bucket (2/s): host B is admitted right after them.
			name:    "a host refusal does not consume the global token",
			hostRPS: 1, globalRPS: 2,
			steps: []step{
				{claim: hostA1},
				{advance: 500 * time.Millisecond, claim: hostA2, wantDeferred: true},
				{claim: claimOn("lemmy.world", 3), wantDeferred: true},
				{claim: claimOn("lemmy.world", 4), wantDeferred: true},
				{claim: claimOn("lemmy.world", 5), wantDeferred: true},
				{claim: claimOn("lemmy.world", 6), wantDeferred: true},
				{claim: claimOn("lemmy.zip", 1)},
			},
		},
		{
			name:    "global bucket exhausted defers every host",
			hostRPS: 10, globalRPS: 1,
			steps: []step{
				{claim: hostA1},
				{claim: claimOn("lemmy.zip", 1), wantDeferred: true},
				{claim: claimOn("sh.itjust.works", 1), wantDeferred: true},
				{claim: hostA2, wantDeferred: true},
				{advance: time.Second, claim: claimOn("lemmy.zip", 1)},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			origin, clock := newFakeOrigin(), newFakeClock()
			verifier := newTestVerifier(t, origin, clock, tc.hostRPS, tc.globalRPS)
			for i, s := range tc.steps {
				origin.serve(s.claim)
				clock.Advance(s.advance)
				before := origin.fetches(s.claim.ActivityID)

				verdict, deferred := verifier.Verify(context.Background(), s.claim)

				assert.Equal(t, s.wantDeferred, deferred, "step %d (%s)", i, s.claim.ActivityID)
				if s.wantDeferred {
					assert.Equal(t, OriginVerdict(""), verdict, "step %d", i)
					assert.Equal(t, before, origin.fetches(s.claim.ActivityID), "step %d: a deferred claim is not fetched", i)
				} else {
					assert.Equal(t, OriginVerified, verdict, "step %d", i)
				}
			}
		})
	}
}

// O1: the host backoff doubles per further failure and resets after any
// definitive answer.
func TestOriginVerifierBackoffDoublesAndResets(t *testing.T) {
	ctx := context.Background()
	origin, clock := newFakeOrigin(), newFakeClock()
	verifier := newTestVerifier(t, origin, clock, 1, 5)
	down := func(c VoteClaim) { origin.fail(c, ap.HTTPError{URL: c.ActivityID, StatusCode: 503}) }
	type step struct {
		advance      time.Duration
		claim        VoteClaim
		down         bool
		wantDeferred bool
		want         OriginVerdict
	}
	steps := []step{
		{claim: claimOn("lemmy.ml", 1), down: true, want: OriginUnavailable},
		// The first backoff (30s) has passed: a second failure.
		{advance: 31 * time.Second, claim: claimOn("lemmy.ml", 2), down: true, want: OriginUnavailable},
		// The second backoff is 60s.
		{advance: 31 * time.Second, claim: claimOn("lemmy.ml", 3), wantDeferred: true},
		{advance: 30 * time.Second, claim: claimOn("lemmy.ml", 3), want: OriginVerified},
		// The verified answer reset the backoff: the next failure backs off 30s.
		{advance: time.Second, claim: claimOn("lemmy.ml", 4), down: true, want: OriginUnavailable},
		{advance: 31 * time.Second, claim: claimOn("lemmy.ml", 5), want: OriginVerified},
	}
	for i, s := range steps {
		if s.down {
			down(s.claim)
		} else {
			origin.serve(s.claim)
		}
		clock.Advance(s.advance)

		verdict, deferred := verifier.Verify(ctx, s.claim)

		assert.Equal(t, s.wantDeferred, deferred, "step %d", i)
		assert.Equal(t, s.want, verdict, "step %d", i)
	}
}

// The production fetcher is an OriginFetcher.
var _ OriginFetcher = (*ap.Client)(nil)

// H5: the verifier refuses a fetcher that follows redirects: an open redirect
// on the voter's host could otherwise serve any document as the activity.
func TestNewOriginVerifierRefusesAFetcherThatFollowsRedirects(t *testing.T) {
	tests := []struct {
		name             string
		followsRedirects bool
		wantErr          bool
	}{
		{name: "fetcher refuses redirects", followsRedirects: false, wantErr: false},
		{name: "fetcher follows redirects", followsRedirects: true, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			origin := newFakeOrigin()
			origin.followsRedirects = tc.followsRedirects

			verifier, err := NewOriginVerifier(origin, softwareByHost{}, OriginVerifierOptions{}, slog.Default())

			if tc.wantErr {
				require.Error(t, err)
				assert.True(t, errors.IsValidation(err), "got %v", err)
				assert.Nil(t, verifier)
				return
			}
			require.NoError(t, err)
			assert.NotNil(t, verifier)
		})
	}
}

// softwareByHost is a SoftwareLookup answering a nodeinfo software name per
// host ("" for an unknown host). during, when set, runs instead and answers
// for every host (a lookup the caller's context ends inside).
type softwareByHost struct {
	names  map[string]string
	during func(ctx context.Context) string
}

func (s softwareByHost) Software(ctx context.Context, _, host string) string {
	if s.during != nil {
		return s.during(ctx)
	}
	return s.names[host]
}

// PieFed and PyLova federate a vote in their own local community only inside
// the community's Announce; the inner Like id answers 404 (or 410) at origin.
// Such a vote is community_vouched only when the Like is missing, the
// Announcer shares the voter's host, that host runs PieFed, and the voter
// resolves to an actor document with the claimed id. Every negative row
// satisfies all the other conditions (the voter serves its Person document)
// so the one varied predicate decides.
func TestOriginVerifierCommunityVouched(t *testing.T) {
	piefed := VoteClaim{
		ActivityID: "https://piefed.test/activities/like/Ab1Cd2Ef3Gh4Ij5",
		Actor:      "https://piefed.test/u/bob",
		Object:     "https://piefed.test/post/42",
		Type:       ap.TypeLike,
		Announcer:  "https://piefed.test/c/tidetest",
	}
	pylova := VoteClaim{
		ActivityID: "https://pylova.test/activities/like/Zy9Xw8Vu7Ts6Rq5",
		Actor:      "https://pylova.test/u/alice",
		Object:     "https://pylova.test/post/7",
		Type:       ap.TypeLike,
		Announcer:  "https://pylova.test/c/tidetest",
	}
	// in_announce_like_page_pylova_voter.json: a PyLova voter's Like
	// announced by a PieFed community.
	pylovaVoterOnPiefed := VoteClaim{
		ActivityID: "https://pylova.test/activities/like/Pl1aB2cD3eF4gH5",
		Actor:      "https://pylova.test/u/alice",
		Object:     "https://piefed.test/post/42",
		Type:       ap.TypeLike,
		Announcer:  "https://piefed.test/c/tidetest",
	}
	with := func(c VoteClaim, edit func(*VoteClaim)) VoteClaim {
		edit(&c)
		return c
	}
	piefedHosts := map[string]string{"piefed.test": "piefed", "pylova.test": "piefed", "lemmy.test": "lemmy"}
	softwareIs := func(name string) map[string]string {
		return map[string]string{"piefed.test": name, "pylova.test": name}
	}
	notFound := func(iri string) originAnswer { return originAnswer{err: errors.NewNotFoundError("activity", iri)} }

	tests := []struct {
		name     string
		claim    VoteClaim
		software map[string]string
		// like answers the claim's activity id.
		like originAnswer
		// voter answers the claim's actor; nil serves a Person document
		// whose id is the claimed actor.
		voter *originAnswer
		want  OriginVerdict
	}{
		{name: "piefed like 404", claim: piefed, software: piefedHosts,
			like: notFound(piefed.ActivityID), want: OriginCommunityVouched},
		{name: "piefed like 410", claim: piefed, software: piefedHosts,
			like: originAnswer{err: ap.GoneError{URL: piefed.ActivityID}}, want: OriginCommunityVouched},
		{name: "piefed like HTTPError 404", claim: piefed, software: piefedHosts,
			like: originAnswer{err: ap.HTTPError{URL: piefed.ActivityID, StatusCode: 404}}, want: OriginCommunityVouched},
		{name: "piefed like HTTPError 410", claim: piefed, software: piefedHosts,
			like: originAnswer{err: ap.HTTPError{URL: piefed.ActivityID, StatusCode: 410}}, want: OriginCommunityVouched},
		{name: "pylova reports piefed", claim: pylova, software: piefedHosts,
			like: notFound(pylova.ActivityID), want: OriginCommunityVouched},

		{name: "software lemmy", claim: piefed, software: softwareIs("lemmy"),
			like: notFound(piefed.ActivityID), want: "not_found"},
		{name: "software mbin", claim: piefed, software: softwareIs("mbin"),
			like: notFound(piefed.ActivityID), want: "not_found"},
		{name: "software unknown", claim: piefed, software: softwareIs(""),
			like: notFound(piefed.ActivityID), want: "unavailable"},
		{name: "software pylova", claim: pylova, software: softwareIs("pylova"),
			like: notFound(pylova.ActivityID), want: "not_found"},
		{name: "no announcer", claim: with(piefed, func(c *VoteClaim) { c.Announcer = "" }), software: piefedHosts,
			like: notFound(piefed.ActivityID), want: "not_found"},
		{name: "announcer on another host", claim: with(piefed, func(c *VoteClaim) { c.Announcer = "https://lemmy.test/c/tech" }),
			software: piefedHosts, like: notFound(piefed.ActivityID), want: "not_found"},
		{name: "pylova voter in a piefed community", claim: pylovaVoterOnPiefed, software: piefedHosts,
			like: notFound(pylovaVoterOnPiefed.ActivityID), want: "not_found"},
		{name: "like 401", claim: piefed, software: piefedHosts,
			like: originAnswer{err: ap.AccessRefusedError{URL: piefed.ActivityID, StatusCode: 401}}, want: "not_found"},
		{name: "like 403", claim: piefed, software: piefedHosts,
			like: originAnswer{err: ap.AccessRefusedError{URL: piefed.ActivityID, StatusCode: 403}}, want: "not_found"},
		{name: "like 400", claim: piefed, software: piefedHosts,
			like: originAnswer{err: ap.HTTPError{URL: piefed.ActivityID, StatusCode: 400}}, want: "not_found"},
		{name: "like 200 Tombstone", claim: piefed, software: piefedHosts,
			like: originAnswer{err: errors.NewTombstonedError("ap_object", piefed.ActivityID)}, want: "not_found"},
		{name: "like 500", claim: piefed, software: piefedHosts,
			like: originAnswer{err: ap.HTTPError{URL: piefed.ActivityID, StatusCode: 500}}, want: "unavailable"},
		{name: "like 200 with another activity", claim: piefed, software: piefedHosts,
			like: originAnswer{object: &ap.Object{
				ID: "https://piefed.test/activities/like/Other0000000000", Type: ap.TypeLike,
				Actor: &ap.Object{ID: piefed.Actor}, Object: &ap.Object{ID: piefed.Object},
			}}, want: "mismatch"},
		{name: "like id on another host than the voter",
			claim:    with(piefed, func(c *VoteClaim) { c.ActivityID = "https://lemmy.test/activities/like/Ab1Cd2Ef3Gh4Ij5" }),
			software: piefedHosts, like: notFound("https://lemmy.test/activities/like/Ab1Cd2Ef3Gh4Ij5"), want: "mismatch"},
		{name: "voter 404", claim: piefed, software: piefedHosts, like: notFound(piefed.ActivityID),
			voter: &originAnswer{err: errors.NewNotFoundError("ap_object", piefed.Actor)}, want: "not_found"},
		{name: "voter 410", claim: piefed, software: piefedHosts, like: notFound(piefed.ActivityID),
			voter: &originAnswer{err: ap.GoneError{URL: piefed.Actor}}, want: "not_found"},
		{name: "voter document id differs", claim: piefed, software: piefedHosts, like: notFound(piefed.ActivityID),
			voter: &originAnswer{object: &ap.Object{ID: "https://piefed.test/u/mallory", Type: ap.TypePerson}}, want: "not_found"},
		{name: "voter document is a Note", claim: piefed, software: piefedHosts, like: notFound(piefed.ActivityID),
			voter: &originAnswer{object: &ap.Object{ID: piefed.Actor, Type: ap.TypeNote}}, want: "not_found"},
		{name: "voter 503", claim: piefed, software: piefedHosts, like: notFound(piefed.ActivityID),
			voter: &originAnswer{err: ap.HTTPError{URL: piefed.Actor, StatusCode: 503}}, want: "unavailable"},
		{name: "voter refused redirect", claim: piefed, software: piefedHosts, like: notFound(piefed.ActivityID),
			voter: &originAnswer{err: errors.NewValidationError("redirect", "redirected to another authority")}, want: "mismatch"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			origin := newFakeOrigin()
			origin.answer(tc.claim.ActivityID, tc.like)
			voter := originAnswer{object: &ap.Object{ID: tc.claim.Actor, Type: ap.TypePerson}}
			if tc.voter != nil {
				voter = *tc.voter
			}
			origin.answer(tc.claim.Actor, voter)
			verifier, err := NewOriginVerifier(origin, softwareByHost{names: tc.software}, OriginVerifierOptions{
				HostRPS: 1, GlobalRPS: 5, Timeout: time.Second, Now: newFakeClock().Now,
			}, slog.Default())
			require.NoError(t, err)

			verdict, deferred := verifier.Verify(context.Background(), tc.claim)

			assert.False(t, deferred, "a fresh verifier has a token")
			assert.Equal(t, tc.want, verdict)
		})
	}
}

// An unknown software name ("" from a failed instance read or a slow
// nodeinfo discovery) is transient: the vote is unavailable, and a retry once
// the host backoff passes and the name reads "piefed" vouches for it.
func TestOriginVerifierCommunityVouchedAfterUnknownSoftwareRetry(t *testing.T) {
	claim := VoteClaim{
		ActivityID: "https://piefed.test/activities/like/Ab1Cd2Ef3Gh4Ij5",
		Actor:      "https://piefed.test/u/bob",
		Object:     "https://piefed.test/post/42",
		Type:       ap.TypeLike,
		Announcer:  "https://piefed.test/c/tidetest",
	}
	origin := newFakeOrigin()
	origin.answer(claim.ActivityID, originAnswer{err: errors.NewNotFoundError("activity", claim.ActivityID)})
	origin.answer(claim.Actor, originAnswer{object: &ap.Object{ID: claim.Actor, Type: ap.TypePerson}})
	names := map[string]string{"piefed.test": ""}
	clock := newFakeClock()
	verifier := newTestVerifierOn(t, origin, softwareByHost{names: names}, clock, 1, 5)

	verdict, deferred := verifier.Verify(context.Background(), claim)
	require.False(t, deferred)
	assert.Equal(t, OriginUnavailable, verdict)

	names["piefed.test"] = "piefed"
	clock.Advance(originFirstBackoff + time.Second)
	verdict, deferred = verifier.Verify(context.Background(), claim)

	require.False(t, deferred, "the host backoff has passed")
	assert.Equal(t, OriginCommunityVouched, verdict)
}

// The caller's context ending while the software lookup runs defers the
// check: nothing is stored.
func TestOriginVerifierCommunityVouchedDefersWhenTheLookupOutlivesTheCaller(t *testing.T) {
	claim := VoteClaim{
		ActivityID: "https://piefed.test/activities/like/Ab1Cd2Ef3Gh4Ij5",
		Actor:      "https://piefed.test/u/bob",
		Object:     "https://piefed.test/post/42",
		Type:       ap.TypeLike,
		Announcer:  "https://piefed.test/c/tidetest",
	}
	origin := newFakeOrigin()
	origin.answer(claim.ActivityID, originAnswer{err: errors.NewNotFoundError("activity", claim.ActivityID)})
	origin.answer(claim.Actor, originAnswer{object: &ap.Object{ID: claim.Actor, Type: ap.TypePerson}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	software := softwareByHost{during: func(lookupCtx context.Context) string {
		cancel()
		select {
		case <-lookupCtx.Done():
		case <-time.After(5 * time.Second):
			// The lookup was not given the caller's context.
		}
		return ""
	}}
	verifier, err := NewOriginVerifier(origin, software, OriginVerifierOptions{
		HostRPS: 1, GlobalRPS: 5, Timeout: time.Second, Now: newFakeClock().Now,
	}, slog.Default())
	require.NoError(t, err)

	verdict, deferred := verifier.Verify(ctx, claim)

	assert.True(t, deferred)
	assert.Equal(t, OriginVerdict(""), verdict)
}

// The verifier needs the software lookup that gates community_vouched.
func TestNewOriginVerifierRequiresASoftwareLookup(t *testing.T) {
	verifier, err := NewOriginVerifier(newFakeOrigin(), nil, OriginVerifierOptions{}, slog.Default())

	require.Error(t, err)
	assert.True(t, errors.IsValidation(err), "got %v", err)
	assert.Nil(t, verifier)
}
