package hostedcommunities_test

import (
	"bytes"
	"context"
	"database/sql"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/personas"
)

// oneHostedCommunity is an AppView listing one public, hosted-here, live
// community (communityRateA) owned by alice.
func oneHostedCommunity() [][]*fakeCommunity {
	return [][]*fakeCommunity{twoPublicCommunities()[0][:1]}
}

// limitFirstWith answers 429 to the first request for path, with the
// Retry-After header retryAfter() returns then ("" for none).
func limitFirstWith(path string, retryAfter func() string) func(*http.Request) (bool, string) {
	seen := false
	return func(r *http.Request) (bool, string) {
		if r.URL.Path == path && !seen {
			seen = true
			return true, retryAfter()
		}
		return false, ""
	}
}

// TestReconcile_ReadsOnlyCommunitiesUnderTheInstanceDomain (C1): community.list
// also lists the communities Coves bridges from other platforms, whose handles
// are not under the instance's domain; the reconcile reads community.get only
// for listed communities whose handle is under it (the hosting rule's handle
// check), so a start does not spend one paced read on every bridged community.
func TestReconcile_ReadsOnlyCommunitiesUnderTheInstanceDomain(t *testing.T) {
	const (
		bridged     = "did:plc:c1bridgedlemmy"
		bridgedSub  = "did:plc:c1bridgedsubdomain"
		hostedHere  = "did:plc:c1hostedhere"
		hostedOwner = "did:plc:c1hostedowner"
	)
	database := hostedTestDB(t)
	svc, _ := newPersonasService(t, database)
	appView := newFakeAppView(t, [][]*fakeCommunity{{
		{DID: bridged, Handle: "technology.lemmy.world.tdpl.io", Name: "technology",
			HostedBy: "did:web:tdpl.io", ListVisibility: "public", GetVisibility: "public", SubscriberCount: 9},
		{DID: bridgedSub, Handle: "c-news.coves.social.evil.example", Name: "news",
			HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 9},
		{DID: hostedHere, Handle: "c-c1here.coves.social", Name: "c1here",
			HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{{Subject: hostedOwner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	}})
	reconciler := newReconciler(t, hostedcommunities.Options{
		DB:         database,
		AppViewURL: appView.URL(),
		Personas:   svc,
		Resolver:   fakeResolver{hostedOwner: "c1owner.coves.social"},
	})

	require.NoError(t, reconciler.Reconcile(t.Context()))

	assert.Equal(t, 1, groupRowCount(t, database, hostedHere), "the community hosted here is minted")
	assert.Equal(t, 1, appView.requestsFor(pathCommunityGet, hostedHere))
	assert.Zero(t, appView.requestsFor(pathCommunityGet, bridged), "a bridged community is never read")
	assert.Zero(t, appView.requestsFor(pathCommunityGet, bridgedSub), "a handle outside the instance domain is never read")
	assert.Zero(t, groupRowCount(t, database, bridged))
	assert.Zero(t, groupRowCount(t, database, bridgedSub))
}

// TestReconcile_RetryAfterHonouredAndClamped (I4, I5): a 429's Retry-After is
// honoured as delta-seconds or an HTTP-date; one past the retry bound (huge
// values included, which must not overflow) fails the read at once; zero,
// negative, past or unparseable values fall back to the backoff, never less
// than one second.
func TestReconcile_RetryAfterHonouredAndClamped(t *testing.T) {
	for _, row := range []struct {
		name       string
		retryAfter func() string
		bound      time.Duration
		wantErr    bool
		atLeast    time.Duration
		atMost     time.Duration
	}{
		{name: "delta-seconds above the backoff are waited", retryAfter: func() string { return "2" },
			bound: 10 * time.Second, atLeast: 1900 * time.Millisecond, atMost: 5 * time.Second},
		{name: "an HTTP-date is waited", bound: 10 * time.Second, atLeast: 1500 * time.Millisecond, atMost: 6 * time.Second,
			retryAfter: func() string { return time.Now().Add(3 * time.Second).UTC().Format(http.TimeFormat) }},
		{name: "past the bound fails at once", retryAfter: func() string { return "5" },
			bound: 1500 * time.Millisecond, wantErr: true, atMost: 800 * time.Millisecond},
		{name: "huge fails at once without overflow", retryAfter: func() string { return "99999999999999999" },
			bound: 1500 * time.Millisecond, wantErr: true, atMost: 800 * time.Millisecond},
		{name: "zero backs off", retryAfter: func() string { return "0" },
			bound: 10 * time.Second, atLeast: 900 * time.Millisecond, atMost: 5 * time.Second},
		{name: "negative backs off", retryAfter: func() string { return "-3" },
			bound: 10 * time.Second, atLeast: 900 * time.Millisecond, atMost: 5 * time.Second},
	} {
		t.Run(row.name, func(t *testing.T) {
			database := hostedTestDB(t)
			svc, _ := newPersonasService(t, database)
			appView := newFakeAppView(t, oneHostedCommunity())
			appView.setLimit(limitFirstWith(pathCommunityGet, row.retryAfter))
			reconciler := newReconciler(t, hostedcommunities.Options{
				DB:                database,
				AppViewURL:        appView.URL(),
				Personas:          svc,
				Resolver:          fakeResolver{alice: "alice.coves.social"},
				AppViewRetryBound: row.bound,
			})

			began := time.Now()
			err := reconciler.Reconcile(t.Context())
			elapsed := time.Since(began)

			if row.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "retry bound", "the error says the read gave up on the bound")
				assert.Zero(t, groupRowCount(t, database, communityRateA))
			} else {
				require.NoError(t, err)
				assert.Equal(t, 1, groupRowCount(t, database, communityRateA))
			}
			assert.Equal(t, 1, appView.rateLimitedCount())
			assert.GreaterOrEqual(t, elapsed, row.atLeast)
			assert.Less(t, elapsed, row.atMost)
		})
	}
}

// TestReconcile_RetryBoundIncludesThePaceWait: the retry bound covers the
// pacing limiter's wait too, so a retry the limiter would hold past the bound
// is not made.
func TestReconcile_RetryBoundIncludesThePaceWait(t *testing.T) {
	database := hostedTestDB(t)
	svc, _ := newPersonasService(t, database)
	appView := newFakeAppView(t, oneHostedCommunity())
	appView.setLimit(func(*http.Request) (bool, string) { return true, "" })
	reconciler := newReconciler(t, hostedcommunities.Options{
		DB:                     database,
		AppViewURL:             appView.URL(),
		Personas:               svc,
		Resolver:               fakeResolver{alice: "alice.coves.social"},
		AppViewRetryBound:      1500 * time.Millisecond,
		AppViewRequestInterval: 2 * time.Second,
		AppViewRequestBurst:    1,
	})

	began := time.Now()
	err := reconciler.Reconcile(t.Context())
	elapsed := time.Since(began)

	require.Error(t, err)
	assert.Equal(t, 1, appView.rateLimitedCount(), "the second attempt would start past the bound, so it is not made")
	assert.Less(t, elapsed, 1600*time.Millisecond)
}

// TestHandleCommunityRecord_RateLimitedMintFailsFast (I2): a firehose profile
// create whose community.get answers 429 fails at once, counted, so the
// consumer's own retry and dead letter handle it instead of the event holding
// the stream for the 70s retry bound.
func TestHandleCommunityRecord_RateLimitedMintFailsFast(t *testing.T) {
	f := newRecordsFixture(t, fakeResolver{communityRateA: "c-alpha.coves.social", alice: "alice.coves.social"},
		oneHostedCommunity()[0]...)
	f.appView.setLimit(func(*http.Request) (bool, string) { return true, "1" })
	baseline := hostedcommunities.AppViewRateLimited()

	began := time.Now()
	err := f.reconciler.HandleCommunityRecord(t.Context(), communityRateA, collectionProfile, "self", "create",
		profileRecord("alpha", "", "", instanceDID, "public"))
	elapsed := time.Since(began)

	require.Error(t, err)
	assert.Less(t, elapsed, 900*time.Millisecond, "the 429 is not retried in the call")
	assert.Equal(t, 1, f.appView.rateLimitedCount())
	assert.Equal(t, baseline+1, hostedcommunities.AppViewRateLimited(), "the 429 is counted")
	assert.Zero(t, groupRowCount(t, f.db, communityRateA))
}

// TestRetryFailedReconciles_DropsWhatNoRetryChanges (I3): a listed
// community's failure that no retry changes (community.get NotFound for an
// unminted community, a name that makes no Group name, a DID that is already
// a Person), a missed community that a later full reconcile no longer lists,
// and a community whose only failure was its ban load (RetryFailedBanLoads
// retries that) are not reconciled again by RetryFailedReconciles.
func TestRetryFailedReconciles_DropsWhatNoRetryChanges(t *testing.T) {
	const community = "did:plc:i3droppedcommunity"
	listed := func() *fakeCommunity {
		return &fakeCommunity{
			DID: community, Handle: "c-i3dropped.coves.social", Name: "i3dropped",
			HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{{Subject: alice, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
		}
	}
	for _, row := range []struct {
		name string
		// arrange edits the community before the first reconcile and may
		// return the PDS the reconciler reads bans from.
		arrange func(t *testing.T, svc *personas.Service, c *fakeCommunity) *fakePDS
		// between runs between the first reconcile and the retry.
		between func(t *testing.T, appView *fakeAppView, reconciler *hostedcommunities.Reconciler)
	}{
		{name: "community.get NotFound for an unminted community", arrange: func(_ *testing.T, _ *personas.Service, c *fakeCommunity) *fakePDS {
			c.GetFault = getNotFound
			return nil
		}},
		{name: "a name that makes no Group name", arrange: func(_ *testing.T, _ *personas.Service, c *fakeCommunity) *fakePDS {
			c.Name = "Bad Name!"
			return nil
		}},
		{name: "a DID that is already a Person", arrange: func(t *testing.T, svc *personas.Service, _ *fakeCommunity) *fakePDS {
			_, err := svc.CreateActorForDID(t.Context(), community, "c-i3dropped.coves.social")
			require.NoError(t, err)
			return nil
		}},
		{
			name: "a missed community no longer listed",
			arrange: func(_ *testing.T, _ *personas.Service, c *fakeCommunity) *fakePDS {
				c.GetFault = getServerError
				return nil
			},
			between: func(t *testing.T, appView *fakeAppView, reconciler *hostedcommunities.Reconciler) {
				appView.unlist(community)
				require.NoError(t, reconciler.Reconcile(t.Context()), "the full reconcile no longer lists it")
			},
		},
		{name: "only the ban load failed", arrange: func(t *testing.T, _ *personas.Service, _ *fakeCommunity) *fakePDS {
			pds := newFakePDS(t, community)
			pds.setPages(0)
			return pds
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			database := hostedTestDB(t)
			svc, _ := newPersonasService(t, database)
			c := listed()
			pds := row.arrange(t, svc, c)
			appView := newFakeAppView(t, [][]*fakeCommunity{{c}})
			opts := hostedcommunities.Options{
				DB:         database,
				AppViewURL: appView.URL(),
				Personas:   svc,
				Resolver:   fakeResolver{alice: "alice.coves.social"},
			}
			if pds != nil {
				opts.PDS = pds
			}
			reconciler := newReconciler(t, opts)
			_ = reconciler.Reconcile(t.Context())
			if row.between != nil {
				row.between(t, appView, reconciler)
			}
			reads := appView.requestsFor(pathCommunityGet, community)

			assert.NoError(t, reconciler.RetryFailedReconciles(t.Context()))
			assert.Equal(t, reads, appView.requestsFor(pathCommunityGet, community), "the community is not read again")
			if pds != nil {
				assert.Error(t, reconciler.RetryFailedBanLoads(t.Context()), "the ban load stays queued for its own retry")
			}
		})
	}
}

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestReconcile_StopsWhenCancelled: a reconcile whose context ends (a
// shutdown during the start reconcile) stops at the next community instead
// of failing, and logging, every community still to come.
func TestReconcile_StopsWhenCancelled(t *testing.T) {
	database := hostedTestDB(t)
	svc, _ := newPersonasService(t, database)
	var page []*fakeCommunity
	for _, name := range []string{"cancela", "cancelb", "cancelc", "canceld", "cancele"} {
		page = append(page, &fakeCommunity{
			DID: "did:plc:" + name, Handle: "c-" + name + ".coves.social", Name: name,
			HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{{Subject: alice, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
		})
	}
	appView := newFakeAppView(t, [][]*fakeCommunity{page})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	appView.setLimit(func(r *http.Request) (bool, string) {
		if r.URL.Path == pathCommunityGet {
			cancel()
		}
		return false, ""
	})
	logs := &syncBuffer{}
	reconciler := newReconciler(t, hostedcommunities.Options{
		DB:         database,
		AppViewURL: appView.URL(),
		Personas:   svc,
		Resolver:   fakeResolver{alice: "alice.coves.social"},
		Logger:     slog.New(slog.NewTextHandler(logs, nil)),
	})

	err := reconciler.Reconcile(ctx)

	require.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, strings.Count(logs.String(), "hosted community reconcile failed"),
		"a cancelled reconcile logs no per-community failures; logs:\n%s", logs.String())
}

// reconcileHeldInModeratorsRetry starts f's Reconcile with its first
// getModerators read answered 429 with Retry-After 2, and returns once the
// reconcile is waiting out that Retry-After (the reads Reconcile holds a
// community for under sustained 429s), with the channel its result arrives
// on.
func reconcileHeldInModeratorsRetry(t *testing.T, f *recordsFixture) <-chan error {
	t.Helper()
	f.appView.setLimit(limitFirstWith(pathCommunityModerators, func() string { return "2" }))
	reconciled := make(chan error, 1)
	go func() { reconciled <- f.reconciler.Reconcile(context.Background()) }()
	require.Eventually(t, func() bool { return f.appView.rateLimitedCount() == 1 },
		5*time.Second, 5*time.Millisecond, "the reconcile reaches its getModerators read")
	return reconciled
}

// TestReconcile_ProfileDeleteDuringReconcileReadsWins (N1): the start
// reconcile runs beside the consumer. A community.profile delete consumed
// while the reconcile waits out a 429 on that community's AppView reads is
// handled at once, not held behind the reconcile, and still wins: the
// reconcile mints no Group for the deleted community, and records no retry
// that would mint it from a lagging AppView later.
func TestReconcile_ProfileDeleteDuringReconcileReadsWins(t *testing.T) {
	f := newRecordsFixture(t, fakeResolver{communityRateA: "c-alpha.coves.social", alice: "alice.coves.social"},
		oneHostedCommunity()[0]...)
	reconciled := reconcileHeldInModeratorsRetry(t, f)

	began := time.Now()
	err := f.reconciler.HandleCommunityRecord(context.Background(), communityRateA, collectionProfile, "self", "delete", nil)
	elapsed := time.Since(began)

	assert.Less(t, elapsed, time.Second, "the delete does not wait for the reconcile's AppView reads")
	if err != nil {
		require.ErrorIs(t, err, consume.ErrSkipUnclaimed, "the delete of a community with no Group yet claims no row")
	}
	require.NoError(t, <-reconciled)
	assert.Zero(t, groupRowCount(t, f.db, communityRateA), "the reconcile mints no Group for the deleted community")

	gets := f.appView.requestsFor(pathCommunityGet, communityRateA)
	require.NoError(t, f.reconciler.RetryFailedReconciles(t.Context()))
	assert.Equal(t, gets, f.appView.requestsFor(pathCommunityGet, communityRateA), "no retry of the deleted community")
	assert.Zero(t, groupRowCount(t, f.db, communityRateA))
}

// TestReconcile_ProfileRecordDuringReconcileReadsIsNotOverwritten (N1): a
// community.profile create consumed while the reconcile waits out a 429 on
// that community's AppView reads mints the Group at once from the fresher
// view. The reconcile then does not write the view it read before the
// record (which would undo the newer display name); it records the
// community for RetryFailedReconciles instead.
func TestReconcile_ProfileRecordDuringReconcileReadsIsNotOverwritten(t *testing.T) {
	f := newRecordsFixture(t, fakeResolver{communityRateA: "c-alpha.coves.social", alice: "alice.coves.social"},
		oneHostedCommunity()[0]...)
	reconciled := reconcileHeldInModeratorsRetry(t, f)
	f.appView.setDisplayName(communityRateA, "Newer Alpha")

	began := time.Now()
	err := f.reconciler.HandleCommunityRecord(context.Background(), communityRateA, collectionProfile, "self", "create",
		profileRecord("alpha", "Newer Alpha", "", instanceDID, "public"))
	elapsed := time.Since(began)

	require.NoError(t, err)
	assert.Less(t, elapsed, time.Second, "the profile record does not wait for the reconcile's AppView reads")
	require.Equal(t, 1, groupRowCount(t, f.db, communityRateA), "the consumer minted the Group")
	require.NoError(t, <-reconciled)
	assert.Equal(t, "Newer Alpha", storedDisplayName(t, f.db, communityRateA),
		"the reconcile does not write the view it read before the record")

	gets := f.appView.requestsFor(pathCommunityGet, communityRateA)
	require.NoError(t, f.reconciler.RetryFailedReconciles(t.Context()))
	assert.Equal(t, gets+1, f.appView.requestsFor(pathCommunityGet, communityRateA),
		"the community is reconciled again on the next retry")
	assert.Equal(t, "Newer Alpha", storedDisplayName(t, f.db, communityRateA))
}

// storedDisplayName is the display name hosted_communities stores for did.
func storedDisplayName(t *testing.T, database *sql.DB, did string) string {
	t.Helper()
	var name sql.NullString
	require.NoError(t, database.QueryRowContext(t.Context(),
		`SELECT display_name FROM hosted_communities WHERE did = $1`, did).Scan(&name))
	return name.String
}

// blockingResolver is resolver, except that while armed its resolution of
// block signals entered and waits for release.
type blockingResolver struct {
	resolver fakeResolver
	block    string
	armed    chan struct{}
	entered  chan struct{}
	release  chan struct{}
}

func (r *blockingResolver) ResolveDIDHandle(ctx context.Context, did string) (string, error) {
	if did == r.block {
		select {
		case <-r.armed:
			r.entered <- struct{}{}
			<-r.release
		default:
		}
	}
	return r.resolver.ResolveDIDHandle(ctx, did)
}

// TestReconcile_RecordInProgressWhenReconcileReadsIsNotOverwritten (R3-1): a
// community.profile update that makes a minted Group private is still being
// handled (its handler resolves the community's handle under the lock) when
// a reconcile reaches that community and reads the AppView's older, public
// view. The handler then freezes the Group; the reconcile, which read before
// the record was applied, writes nothing over it and retries later.
func TestReconcile_RecordInProgressWhenReconcileReadsIsNotOverwritten(t *testing.T) {
	database := hostedTestDB(t)
	svc, _ := newPersonasService(t, database)
	appView := newFakeAppView(t, oneHostedCommunity())
	resolver := &blockingResolver{
		resolver: fakeResolver{communityRateA: "c-alpha.coves.social", alice: "alice.coves.social"},
		block:    communityRateA,
		armed:    make(chan struct{}),
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	reconciler := newReconciler(t, hostedcommunities.Options{
		DB:         database,
		AppViewURL: appView.URL(),
		Personas:   svc,
		Resolver:   resolver,
	})
	require.NoError(t, reconciler.Reconcile(t.Context()))
	require.Equal(t, 1, groupRowCount(t, database, communityRateA))
	require.False(t, frozenAt(t, database, communityRateA).Valid)

	close(resolver.armed)
	handled := make(chan error, 1)
	go func() {
		handled <- reconciler.HandleCommunityRecord(context.Background(), communityRateA, collectionProfile, "self", "update",
			profileRecord("alpha", "", "", instanceDID, "private"))
	}()
	<-resolver.entered

	moderatorReads := appView.requestsFor(pathCommunityModerators, communityRateA)
	reconciled := make(chan error, 1)
	go func() { reconciled <- reconciler.Reconcile(context.Background()) }()
	require.Eventually(t, func() bool {
		return appView.requestsFor(pathCommunityModerators, communityRateA) > moderatorReads
	}, 5*time.Second, 5*time.Millisecond, "the reconcile reads the community while the record is in progress")
	close(resolver.release)

	require.NoError(t, <-handled)
	require.NoError(t, <-reconciled)
	assert.Equal(t, "private", visibilityOf(t, database, communityRateA))
	assert.True(t, frozenAt(t, database, communityRateA).Valid,
		"the reconcile does not unfreeze the Group with the view it read before the record was applied")
}
