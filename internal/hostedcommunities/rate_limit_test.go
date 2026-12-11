package hostedcommunities_test

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostedcommunities"
)

// The rate-limit tests read the process-global AppViewRateLimited counter, so
// none of them runs in parallel.

const (
	pathCommunityList = "/xrpc/social.coves.community.list"
	pathCommunityGet  = "/xrpc/social.coves.community.get"
	// pathCommunityModerators is read only by a reconcile or a mint, never
	// by the subscriber refresh.
	pathCommunityModerators = "/xrpc/social.coves.community.getModerators"

	communityRateA = "did:plc:ratelimitedalpha"
	communityRateB = "did:plc:ratelimitedbravo"
)

// twoPublicCommunities is an AppView listing two public, hosted-here, live
// communities, A then B, both owned by alice.
func twoPublicCommunities() [][]*fakeCommunity {
	community := func(did, name string) *fakeCommunity {
		return &fakeCommunity{
			DID: did, Handle: "c-" + name + ".coves.social", Name: name,
			HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{{Subject: alice, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
		}
	}
	return [][]*fakeCommunity{{community(communityRateA, "alpha"), community(communityRateB, "bravo")}}
}

// limitFirst answers 429 (with retryAfter, "" for none) to the first request
// for each of paths, and lets every other request through.
func limitFirst(retryAfter string, paths ...string) func(*http.Request) (bool, string) {
	seen := map[string]bool{}
	return func(r *http.Request) (bool, string) {
		for _, path := range paths {
			if r.URL.Path == path && !seen[path] {
				seen[path] = true
				return true, retryAfter
			}
		}
		return false, ""
	}
}

// fixedWindow is a fixed-window rate limiter like Coves's: budget requests
// per window, counted from the window's first request; every request past
// the budget answers 429 with Retry-After: 1.
func fixedWindow(budget int, window time.Duration) func(*http.Request) (bool, string) {
	var start time.Time
	count := 0
	return func(*http.Request) (bool, string) {
		now := time.Now()
		if start.IsZero() || now.Sub(start) >= window {
			start, count = now, 0
		}
		count++
		if count > budget {
			return true, "1"
		}
		return false, ""
	}
}

// runInBackground starts reconciler.Run and stops it (waiting for it to
// return) when the test ends.
func runInBackground(t *testing.T, reconciler *hostedcommunities.Reconciler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		reconciler.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// TestReconcile_RateLimitedThenRecovers (B1): the AppView answers 429 to the
// first community.list and the first community.get, with Retry-After: 1 or
// in Coves's real shape (no Retry-After, text/plain body); the start
// reconcile waits, retries inside the bound, mints every listed public
// community and counts both 429s.
func TestReconcile_RateLimitedThenRecovers(t *testing.T) {
	for _, row := range []struct {
		name       string
		retryAfter string
	}{
		{name: "Retry-After 1", retryAfter: "1"},
		{name: "Coves shape without Retry-After", retryAfter: ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			database := hostedTestDB(t)
			svc, _ := newPersonasService(t, database)
			appView := newFakeAppView(t, twoPublicCommunities())
			appView.setLimit(limitFirst(row.retryAfter, pathCommunityList, pathCommunityGet))
			reconciler := newReconciler(t, hostedcommunities.Options{
				DB:         database,
				AppViewURL: appView.URL(),
				Personas:   svc,
				Resolver:   fakeResolver{alice: "alice.coves.social"},
			})
			baseline := hostedcommunities.AppViewRateLimited()

			err := reconciler.Reconcile(t.Context())

			assert.NoError(t, err, "429s inside the retry bound are retried, not failures")
			assert.Equal(t, 1, groupRowCount(t, database, communityRateA), "A's Group is minted")
			assert.Equal(t, 1, groupRowCount(t, database, communityRateB), "B's Group is minted")
			assert.Equal(t, 2, appView.rateLimitedCount(), "the fake answered exactly two 429s")
			assert.Equal(t, baseline+2, hostedcommunities.AppViewRateLimited(), "both 429s are counted")
		})
	}
}

// TestReconcile_RateLimitPastBoundRetriedByRun (B2): an AppView outage of
// 429s longer than the retry bound fails the start reconcile soon after the
// bound, counting the terminal 429; the running process (Run) keeps retrying
// what was missed while the outage lasts and mints it once the AppView
// recovers, with no further Reconcile call.
func TestReconcile_RateLimitPastBoundRetriedByRun(t *testing.T) {
	for _, row := range []struct {
		name string
		// limited is the outage: which requests answer 429 (Retry-After: 1).
		limited func(*http.Request) bool
		// mintedAtStart and missedAtStart are the communities with and
		// without a Group after the failed start reconcile.
		mintedAtStart []string
		missedAtStart []string
	}{
		{
			name:          "every AppView request",
			limited:       func(*http.Request) bool { return true },
			missedAtStart: []string{communityRateA, communityRateB},
		},
		{
			name: "community.get of B",
			limited: func(r *http.Request) bool {
				return r.URL.Path == pathCommunityGet && r.URL.Query().Get("community") == communityRateB
			},
			mintedAtStart: []string{communityRateA},
			missedAtStart: []string{communityRateB},
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			database := hostedTestDB(t)
			svc, _ := newPersonasService(t, database)
			appView := newFakeAppView(t, twoPublicCommunities())
			outage := func(r *http.Request) (bool, string) {
				if row.limited(r) {
					return true, "1"
				}
				return false, ""
			}
			appView.setLimit(outage)
			reconciler := newReconciler(t, hostedcommunities.Options{
				DB:                database,
				AppViewURL:        appView.URL(),
				Personas:          svc,
				Resolver:          fakeResolver{alice: "alice.coves.social"},
				RefreshInterval:   100 * time.Millisecond,
				AppViewRetryBound: 1500 * time.Millisecond,
				// A fast pace, so the default one-a-second pace after the
				// outage's retries spent the burst cannot hide a retry
				// that never stops.
				AppViewRequestInterval: 10 * time.Millisecond,
			})
			baseline := hostedcommunities.AppViewRateLimited()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			began := time.Now()
			err := reconciler.Reconcile(ctx)
			elapsed := time.Since(began)

			require.Error(t, err, "a 429 outage past the retry bound fails the reconcile")
			assert.Less(t, elapsed, 6*time.Second, "the reconcile gives up once the retry bound is spent")
			assert.Equal(t, baseline+2, hostedcommunities.AppViewRateLimited(),
				"the retried 429 and the terminal 429 are both counted")
			for _, did := range row.mintedAtStart {
				assert.Equal(t, 1, groupRowCount(t, database, did), "%s is minted by the start reconcile", did)
			}
			for _, did := range row.missedAtStart {
				assert.Equal(t, 0, groupRowCount(t, database, did), "%s is not minted during the outage", did)
			}

			seenBeforeRun := appView.rateLimitedCount()
			runInBackground(t, reconciler)
			require.Eventually(t, func() bool { return appView.rateLimitedCount() > seenBeforeRun },
				10*time.Second, 20*time.Millisecond,
				"the running process retries the missed reconcile while the outage lasts")
			appView.setLimit(nil)

			require.Eventually(t, func() bool {
				for _, did := range row.missedAtStart {
					if groupRowCount(t, database, did) != 1 {
						return false
					}
				}
				return true
			}, 15*time.Second, 50*time.Millisecond, "the running process mints what the start reconcile missed")

			// Once recovered, the retry stops: no further community.list
			// (a full reconcile still pending) and no further getModerators
			// (a recovered community still recorded as missed). The
			// subscriber refresh keeps reading community.get, never these.
			stopRetrying := func() (list int, moderators int) {
				list = appView.requestsFor(pathCommunityList, "")
				for _, did := range []string{communityRateA, communityRateB} {
					moderators += appView.requestsFor(pathCommunityModerators, did)
				}
				return list, moderators
			}
			time.Sleep(300 * time.Millisecond)
			listBefore, moderatorsBefore := stopRetrying()
			time.Sleep(600 * time.Millisecond)
			listAfter, moderatorsAfter := stopRetrying()
			assert.Equal(t, listBefore, listAfter, "no full reconcile runs once one has succeeded")
			assert.Equal(t, moderatorsBefore, moderatorsAfter, "no recovered community is reconciled again")
		})
	}
}

// TestReconcile_PacedUnderFixedWindowLimit (B3): 150 listed communities on
// two list pages behind an AppView enforcing 50 requests per one-second
// window; the reconciler, paced at one request per 25ms with a burst of 5 (at
// most 45 in any window), mints all 150 and draws no more than three 429s.
func TestReconcile_PacedUnderFixedWindowLimit(t *testing.T) {
	database := hostedTestDB(t)
	svc, _ := newPersonasService(t, database)
	var first, second []*fakeCommunity
	var dids []string
	for i := range 150 {
		did := fmt.Sprintf("did:plc:pacedcommunity%03d", i)
		dids = append(dids, did)
		community := &fakeCommunity{
			DID: did, Handle: fmt.Sprintf("c-paced%03d.coves.social", i), Name: fmt.Sprintf("paced%03d", i),
			HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{{Subject: alice, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
		}
		if i < 100 {
			first = append(first, community)
		} else {
			second = append(second, community)
		}
	}
	appView := newFakeAppView(t, [][]*fakeCommunity{first, second})
	appView.setLimit(fixedWindow(50, time.Second))
	reconciler := newReconciler(t, hostedcommunities.Options{
		DB:                     database,
		AppViewURL:             appView.URL(),
		Personas:               svc,
		Resolver:               fakeResolver{alice: "alice.coves.social"},
		AppViewRequestInterval: 25 * time.Millisecond,
		AppViewRequestBurst:    5,
	})

	err := reconciler.Reconcile(t.Context())
	t.Logf("the fake AppView answered %d requests, %d of them 429", appView.requestCount(), appView.rateLimitedCount())

	assert.NoError(t, err)
	minted := 0
	for _, did := range dids {
		minted += groupRowCount(t, database, did)
	}
	assert.Equal(t, 150, minted, "every listed community is minted")
	assert.LessOrEqual(t, appView.rateLimitedCount(), 3, "a paced reconcile stays (nearly) under the AppView's limit")
}

// TestRun_OwedRetryCannotStallTheOtherRetries (chunk 14a fix round 3): an
// owed-transition retry that does not return on its own (a PDS that never
// answers) is cut off at the tick, so later ticks still retry the missed
// reconcile.
func TestRun_OwedRetryCannotStallTheOtherRetries(t *testing.T) {
	database := hostedTestDB(t)
	svc, _ := newPersonasService(t, database)
	appView := newFakeAppView(t, twoPublicCommunities())
	appView.setLimit(func(r *http.Request) (bool, string) {
		if r.URL.Path == pathCommunityGet && r.URL.Query().Get("community") == communityRateB {
			return true, "1"
		}
		return false, ""
	})
	var mu sync.Mutex
	calls := 0
	reconciler := newReconciler(t, hostedcommunities.Options{
		DB:                     database,
		AppViewURL:             appView.URL(),
		Personas:               svc,
		Resolver:               fakeResolver{alice: "alice.coves.social"},
		RefreshInterval:        100 * time.Millisecond,
		AppViewRetryBound:      500 * time.Millisecond,
		AppViewRequestInterval: 10 * time.Millisecond,
		OwedRetry: func(ctx context.Context) error {
			mu.Lock()
			calls++
			mu.Unlock()
			<-ctx.Done()
			return ctx.Err()
		},
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.Error(t, reconciler.Reconcile(ctx), "community.get of B is rate limited")
	require.Equal(t, 0, groupRowCount(t, database, communityRateB))

	runInBackground(t, reconciler)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return calls >= 1
	}, 10*time.Second, 10*time.Millisecond, "a tick runs the owed retry")
	appView.setLimit(nil)

	require.Eventually(t, func() bool { return groupRowCount(t, database, communityRateB) == 1 },
		15*time.Second, 50*time.Millisecond, "a later tick still retries the missed reconcile")
	mu.Lock()
	defer mu.Unlock()
	assert.GreaterOrEqual(t, calls, 2, "the owed retry runs again on later ticks")
}
