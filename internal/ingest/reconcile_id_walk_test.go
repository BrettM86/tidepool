package ingest

import (
	"context"
	"database/sql"
	stderrors "errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// The gap host holds 10,250 communities, ids 1 to 10250 in creation order. The
// sort=Old pass ends at id 5000 and the sort=New pass at id 5251, so ids 5001 to
// 5250 lie between the two ends: 250 ids, three sweeps at 100 a sweep. Id 5001
// is NSFW-flagged. Every community either end returns is already tracked, so
// only a released walk can add anything.
const (
	gapHost          = lemmyFixtureHost
	gapCommunities   = 10250
	gapFirstID       = 5001
	gapLastID        = 5250
	gapNSFWOrdinal   = 5001
	reachedLimitText = "community listing reached its limit"
)

// storedIDWalk is a host's stored walk in literal form: its ids, completion,
// the actor ids it found and those of them stored NSFW, each by actor id.
type storedIDWalk struct {
	nextID    int64
	endID     int64
	completed bool
	found     []string
	nsfw      []string
}

// gapWalk is the gap host's stored walk with next as its next id: it found
// every id before next.
func gapWalk(next int64, completed bool) *storedIDWalk {
	lastFound := min(int(next)-1, gapLastID)
	return &storedIDWalk{
		nextID: next, endID: gapLastID, completed: completed,
		found: lemmyActorIDs(gapHost, gapFirstID, lastFound),
		nsfw:  []string{lemmyActorID(gapHost, gapNSFWOrdinal)},
	}
}

// idRange lists first to last.
func idRange(first, last int64) []int64 {
	ids := []int64{}
	for id := first; id <= last; id++ {
		ids = append(ids, id)
	}
	return ids
}

// sortPages lists pages 1 to last of host in sort.
func sortPages(host, sort string, last int) []listedPage {
	pages := make([]listedPage, 0, last)
	for page := 1; page <= last; page++ {
		pages = append(pages, listedPage{host, sort, page})
	}
	return pages
}

// gapRigOptions shapes a gap rig. hosts is the follow list's host order, nil
// for the gap host then lemmy.ml. held leaves that many of the gap host's
// newest communities untracked, each with a served Group, so the first sort=New
// pass cannot add them all and holds the host. idWalkWait is the lister's
// IDWalkWait.
type gapRigOptions struct {
	hosts      []string
	held       int
	idWalkWait func(ctx context.Context, d time.Duration) error
}

// newGapRigWith is an instance rig listing the gap host and a small lemmy.ml
// host whose listing never reaches the limit, shaped by options. Both hosts'
// listed communities are tracked.
func newGapRigWith(t *testing.T, options gapRigOptions) *instanceRig {
	t.Helper()
	hosts := options.hosts
	if hosts == nil {
		hosts = []string{gapHost, lemmyMLHost}
	}
	h := newHarness(t)
	rig := newInstanceRig(t, h, instanceFollowList(hosts...), instanceRigOptions{idWalkWait: options.idWalkWait})
	rig.fixture.addCommunities(gapHost, gapNSFWOrdinal-1)
	rig.fixture.add(gapHost, lemmyCommunity{nsfw: true})
	rig.fixture.addCommunities(gapHost, gapCommunities-gapNSFWOrdinal)
	rig.fixture.addCommunities(lemmyMLHost, 3)
	tracked := lemmyActorIDs(gapHost, 1, gapFirstID-1)
	tracked = append(tracked, lemmyActorIDs(gapHost, gapLastID+1, gapCommunities-options.held)...)
	tracked = append(tracked, lemmyActorIDs(lemmyMLHost, 1, 3)...)
	rig.track(store.FollowStateAccepted, true, tracked...)
	for _, id := range lemmyActorIDs(gapHost, gapCommunities-options.held+1, gapCommunities) {
		rig.serveGroup(id, nil)
	}
	return rig
}

// storedIDWalk reads host's walk straight from its tables, or nil when it has
// none.
func (r *instanceRig) storedIDWalk(host string) *storedIDWalk {
	r.h.t.Helper()
	ctx := context.Background()
	walk := storedIDWalk{found: []string{}, nsfw: []string{}}
	err := r.h.db.QueryRowContext(ctx,
		`SELECT next_id, end_id, completed_at IS NOT NULL FROM instance_id_walks WHERE host = $1`, host).
		Scan(&walk.nextID, &walk.endID, &walk.completed)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil
	}
	require.NoError(r.h.t, err)
	rows, err := r.h.db.QueryContext(ctx,
		`SELECT actor_id, nsfw FROM instance_id_walk_communities WHERE host = $1 ORDER BY actor_id`, host)
	require.NoError(r.h.t, err)
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var actorID string
		var nsfw bool
		require.NoError(r.h.t, rows.Scan(&actorID, &nsfw))
		walk.found = append(walk.found, actorID)
		if nsfw {
			walk.nsfw = append(walk.nsfw, actorID)
		}
	}
	require.NoError(r.h.t, rows.Err())
	return &walk
}

// idsSince lists the ids read by id on host after the first mark of them.
func (r *instanceRig) idsSince(mark int, host string) []int64 {
	return append([]int64{}, r.fixture.idsRequested(host)[mark:]...)
}

// hostPagesSince lists the pages of host asked for after mark, in order.
func (r *instanceRig) hostPagesSince(mark int, host string) []listedPage {
	pages := []listedPage{}
	for _, page := range r.pagesSince(mark) {
		if page.host == host {
			pages = append(pages, page)
		}
	}
	return pages
}

// idWalkSweep is one sweep of an id walk case and what it must leave.
type idWalkSweep struct {
	name   string
	before func(rig *instanceRig)
	// restart builds a new reconciler, after before and ahead of the sweep.
	restart bool
	// wantPages are the gap host's listing pages the sweep asks for.
	wantPages []listedPage
	// wantIDs are the ids the sweep reads by id on the gap host.
	wantIDs []int64
	// wantWalk is the gap host's stored walk after the sweep; nil means none.
	wantWalk *storedIDWalk
	// wantSubscribed is the sweep's Subscribed; nil means none.
	wantSubscribed []string
	// wantNSFWSkipped is the sweep's NSFWSkipped; nil means none.
	wantNSFWSkipped map[string]int
	// noLimitWarning asserts the sweep logs no reached-limit WARN, and
	// wantLimitWarning that it logs one. With neither, the WARN is not checked.
	noLimitWarning   bool
	wantLimitWarning bool
}

// releasedFollowList releases the gap host's walk, on a skip_nsfw entry that
// excludes ordinal 5002.
const releasedFollowList = `communities: []
instances:
  - host: lemmy.world
    skip_nsfw: true
    release_id_walk: true
    exclude:
      - "!community-05002@lemmy.world"
  - host: lemmy.ml
`

// TestSweep_IDWalkAcrossTheListingGap is the acceptance test for the id walk:
// a host whose listing reaches the limit is walked by id across the gap, at most
// 100 ids a sweep, with its progress stored so a restart resumes it and a
// completed walk is never read again. A failed id keeps the progress before it;
// a sweep whose listing of the host failed reads no ids. Found communities are
// held until the host's entry releases the walk; then they join the listed adds,
// twenty a sweep, without holding the listing position, with a stored-NSFW one
// left out on a skip_nsfw host and an excluded one left out. The reached-limit
// WARN stops once the host has a walk. In every sweep of every case the small
// lemmy.ml host, whose listing never reaches the limit, gets no walk and no id
// requests.
func TestSweep_IDWalkAcrossTheListingGap(t *testing.T) {
	oldPass := sortPages(gapHost, "Old", 100)
	newPass := sortPages(gapHost, "New", 100)
	listOnly := idWalkSweep{name: "the sort=Old pass reads no ids and starts no walk", wantPages: oldPass, wantIDs: []int64{}}
	firstBatch := idWalkSweep{
		name:      "the sort=New pass reaching the limit starts the walk and reads its first 100 ids",
		wantPages: newPass, wantIDs: idRange(5001, 5100), wantWalk: gapWalk(5101, false),
		wantLimitWarning: true,
	}
	walkToTheEnd := []idWalkSweep{
		listOnly,
		firstBatch,
		{
			name:      "the next sweep reads the next 100 ids",
			wantPages: oldPass, wantIDs: idRange(5101, 5200), wantWalk: gapWalk(5201, false),
		},
		{
			name:      "the last 50 ids complete the walk",
			wantPages: newPass, wantIDs: idRange(5201, 5250), wantWalk: gapWalk(5251, true),
		},
	}

	for _, tc := range []struct {
		name string
		// held is the gap rig's held option.
		held   int
		sweeps []idWalkSweep
	}{
		{
			name: "the walk advances 100 ids a sweep, completes, and is never read again",
			sweeps: append(slices.Clone(walkToTheEnd),
				idWalkSweep{
					name:      "a completed walk reads no ids",
					wantPages: oldPass, wantIDs: []int64{}, wantWalk: gapWalk(5251, true),
				},
				idWalkSweep{
					name:      "a completed walk reads no ids on the sort=New pass, with no warning",
					wantPages: newPass, wantIDs: []int64{}, wantWalk: gapWalk(5251, true), noLimitWarning: true,
				},
				idWalkSweep{
					name: "after a restart a completed walk reads no ids", restart: true,
					wantPages: oldPass, wantIDs: []int64{}, wantWalk: gapWalk(5251, true),
				},
				idWalkSweep{
					name:      "after a restart the sort=New pass starts no new walk",
					wantPages: newPass, wantIDs: []int64{}, wantWalk: gapWalk(5251, true), noLimitWarning: true,
				},
			),
		},
		{
			name: "a failed id keeps the progress before it, and a restart resumes there",
			sweeps: []idWalkSweep{
				listOnly,
				{
					name:      "id 5050 fails: the walk stops there and keeps 5001 to 5049",
					before:    func(rig *instanceRig) { rig.fixture.failID(gapHost, 5050, 500) },
					wantPages: newPass, wantIDs: idRange(5001, 5050), wantWalk: gapWalk(5050, false),
				},
				{
					name:      "a new reconciler's first id request is 5050",
					before:    func(rig *instanceRig) { rig.fixture.clearInjections() },
					restart:   true,
					wantPages: oldPass, wantIDs: idRange(5050, 5149), wantWalk: gapWalk(5150, false),
				},
				{
					name:      "a sort=New pass while the walk is still open logs the reached-limit warning again",
					wantPages: newPass, wantIDs: idRange(5150, 5249), wantWalk: gapWalk(5250, false),
					wantLimitWarning: true,
				},
			},
		},
		{
			name: "a sweep whose listing of the walking host failed reads no ids",
			sweeps: []idWalkSweep{
				listOnly,
				firstBatch,
				{
					name:      "the listing's first page fails: no id is read",
					before:    func(rig *instanceRig) { rig.fixture.failPage(gapHost, "Old", 1, 500) },
					wantPages: []listedPage{{gapHost, "Old", 1}}, wantIDs: []int64{}, wantWalk: gapWalk(5101, false),
				},
				{
					name:      "the next good listing resumes the walk",
					before:    func(rig *instanceRig) { rig.fixture.clearInjections() },
					wantPages: oldPass, wantIDs: idRange(5101, 5200), wantWalk: gapWalk(5201, false),
				},
			},
		},
		{
			name: "released communities are added twenty a sweep, leaving out NSFW and excluded ones",
			sweeps: append(slices.Clone(walkToTheEnd),
				idWalkSweep{
					name: "the release adds the lowest twenty eligible",
					before: func(rig *instanceRig) {
						rig.writeFollowList(releasedFollowList)
						for ordinal := gapFirstID; ordinal <= gapLastID; ordinal++ {
							rig.serveGroup(lemmyActorID(gapHost, ordinal), nil)
						}
					},
					wantPages: oldPass, wantIDs: []int64{}, wantWalk: gapWalk(5251, true),
					wantSubscribed:  lemmyActorIDs(gapHost, 5003, 5022),
					wantNSFWSkipped: map[string]int{gapHost: 1},
				},
				idWalkSweep{
					name:      "leftovers are added on the next sweep while the listing moves on",
					wantPages: newPass, wantIDs: []int64{}, wantWalk: gapWalk(5251, true),
					wantSubscribed:  lemmyActorIDs(gapHost, 5023, 5042),
					wantNSFWSkipped: map[string]int{gapHost: 1},
					noLimitWarning:  true,
				},
			),
		},
		{
			name: "release_id_walk on an open walk releases nothing until the walk completes",
			sweeps: []idWalkSweep{
				{
					name: "the release is set before the walk starts",
					before: func(rig *instanceRig) {
						rig.writeFollowList(releasedFollowList)
						for ordinal := gapFirstID; ordinal <= gapLastID; ordinal++ {
							rig.serveGroup(lemmyActorID(gapHost, ordinal), nil)
						}
					},
					wantPages: oldPass, wantIDs: []int64{},
				},
				firstBatch,
				{
					name:      "the open walk's first 100 finds are not added",
					wantPages: oldPass, wantIDs: idRange(5101, 5200), wantWalk: gapWalk(5201, false),
				},
				{
					name:      "the sweep that completes the walk adds nothing, since the release was read before the walk",
					wantPages: newPass, wantIDs: idRange(5201, 5250), wantWalk: gapWalk(5251, true),
				},
				{
					name:      "once completed the release adds the lowest twenty eligible",
					wantPages: oldPass, wantIDs: []int64{}, wantWalk: gapWalk(5251, true),
					wantSubscribed:  lemmyActorIDs(gapHost, 5003, 5022),
					wantNSFWSkipped: map[string]int{gapHost: 1},
				},
			},
		},
		{
			name: "a host held by leftovers starts its walk on the pass that reached the limit",
			held: 25,
			sweeps: []idWalkSweep{
				listOnly,
				{
					name:      "the held sort=New pass adds twenty, starts the walk and reads its first 100 ids, with no warning yet",
					wantPages: newPass, wantIDs: idRange(5001, 5100), wantWalk: gapWalk(5101, false),
					wantSubscribed: lemmyActorIDs(gapHost, 10226, 10245),
					noLimitWarning: true,
				},
				{
					name:      "the same pages again add the last five; the host moves, the walk goes on and the warning is logged",
					wantPages: newPass, wantIDs: idRange(5101, 5200), wantWalk: gapWalk(5201, false),
					wantSubscribed:   lemmyActorIDs(gapHost, 10246, 10250),
					wantLimitWarning: true,
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newGapRigWith(t, gapRigOptions{held: tc.held})
			for _, step := range tc.sweeps {
				if step.before != nil {
					step.before(rig)
				}
				if step.restart {
					rig.restart()
				}
				logs := rig.captureReconcilerLogs()
				pageMark := rig.requestCount()
				idMark := len(rig.fixture.idsRequested(gapHost))

				result := rig.sweep()

				requireConverged(t, result)
				require.Equal(t, step.wantPages, rig.hostPagesSince(pageMark, gapHost), "%s: listing pages", step.name)
				assert.Equal(t, step.wantIDs, rig.idsSince(idMark, gapHost), "%s: ids read", step.name)
				assert.Equal(t, step.wantWalk, rig.storedIDWalk(gapHost), "%s: stored walk", step.name)
				wantSubscribed := step.wantSubscribed
				if wantSubscribed == nil {
					wantSubscribed = []string{}
				}
				assert.Equal(t, wantSubscribed, result.Subscribed, "%s: subscribed", step.name)
				wantNSFWSkipped := step.wantNSFWSkipped
				if wantNSFWSkipped == nil {
					wantNSFWSkipped = map[string]int{}
				}
				assert.Equal(t, wantNSFWSkipped, result.NSFWSkipped, "%s: NSFW skipped", step.name)
				if step.noLimitWarning {
					assert.False(t, listingLogMentions(t, logs, "WARN", reachedLimitText),
						"%s: no reached-limit warning", step.name)
				}
				if step.wantLimitWarning {
					assert.True(t, listingLogMentions(t, logs, "WARN", reachedLimitText),
						"%s: a reached-limit warning", step.name)
				}
				assert.Empty(t, rig.fixture.idsRequested(lemmyMLHost), "%s: lemmy.ml never reached the limit", step.name)
				assert.Nil(t, rig.storedIDWalk(lemmyMLHost), "%s: lemmy.ml never reached the limit", step.name)
			}
		})
	}
}

// TestSweep_ReleasedNSFWFlagHoldsAcrossTheListing: on a skip_nsfw host, a
// community the completed walk stored NSFW is left out even when the listing
// also returns it unflagged, and is counted once.
func TestSweep_ReleasedNSFWFlagHoldsAcrossTheListing(t *testing.T) {
	const host = lemmyFixtureHost
	h := newHarness(t)
	rig := newInstanceRig(t, h, `communities: []
instances:
  - host: lemmy.world
    skip_nsfw: true
    release_id_walk: true
`, instanceRigOptions{})
	rig.fixture.addCommunities(host, 3)
	for _, id := range lemmyActorIDs(host, 1, 3) {
		rig.serveGroup(id, nil)
	}
	ctx := context.Background()
	walks := store.NewInstanceIDWalks(h.db)
	require.NoError(t, walks.Start(ctx, host, 10, 20))
	require.NoError(t, walks.Advance(ctx, host, 21, []store.IDWalkCommunity{
		{ActorID: lemmyActorID(host, 2), Name: lemmyCommunityName(2), Title: lemmyCommunityName(2), NSFW: true},
	}, true))

	result := rig.sweep()

	requireConverged(t, result)
	assert.Equal(t, []string{lemmyActorID(host, 1), lemmyActorID(host, 3)}, result.Subscribed,
		"the community the walk stored NSFW is not added")
	assert.Equal(t, map[string]int{host: 1}, result.NSFWSkipped)
}

// TestSweep_IDWalkCanceledMidRead: a sweep canceled while the walk reads ids
// stores the progress up to the id it reached, returns the context's error even
// when the walking host is the last one, and retries no backfill.
func TestSweep_IDWalkCanceledMidRead(t *testing.T) {
	for _, tc := range []struct {
		name  string
		hosts []string
	}{
		{"the walking host is the first host", []string{gapHost, lemmyMLHost}},
		{"the walking host is the last host", []string{lemmyMLHost, gapHost}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cancel context.CancelFunc
			waits, cancelAtWait := 0, 0
			rig := newGapRigWith(t, gapRigOptions{
				hosts: tc.hosts,
				idWalkWait: func(ctx context.Context, _ time.Duration) error {
					waits++
					if waits == cancelAtWait {
						cancel()
					}
					return ctx.Err()
				},
			})
			// An unfinished backfill a finished sweep would retry.
			unfinished := rig.addCommunity(lemmyMLHost, "unfinished")
			rig.track(store.FollowStateAccepted, false, unfinished)

			requireConverged(t, rig.sweep())
			require.Nil(t, rig.storedIDWalk(gapHost), "the sort=Old pass starts no walk")
			h := rig.h
			h.backfills.mu.Lock()
			retriedBefore := len(h.backfills.retried)
			h.backfills.mu.Unlock()
			require.Equal(t, 1, retriedBefore, "a finished sweep retries the unfinished backfill")

			ctx, cancelSweep := context.WithCancel(context.Background())
			defer cancelSweep()
			cancel = cancelSweep
			// The 50th spacing wait is the one before id 5050.
			cancelAtWait = waits + 50
			_, err := rig.reconciler.Sweep(ctx)

			assert.ErrorIs(t, err, context.Canceled, "a canceled sweep says so")
			assert.Equal(t, gapWalk(5050, false), rig.storedIDWalk(gapHost),
				"the progress up to the canceled id is stored")
			h.backfills.mu.Lock()
			defer h.backfills.mu.Unlock()
			assert.Len(t, h.backfills.retried, 1, "a canceled sweep retries no backfill")
		})
	}
}

// recordingIDReader records each range asked for and reads nothing.
type recordingIDReader struct {
	reads [][2]int64
}

func (r *recordingIDReader) ReadCommunityIDs(_ context.Context, _ string, from, end int64, _ int) CommunityIDWalk {
	r.reads = append(r.reads, [2]int64{from, end})
	return CommunityIDWalk{Next: from}
}

// TestSweep_IDWalkRefusesAnImplausibleGap: the gap comes from ids the host
// sends, so a walk starts only over a range ending above 0 and at most
// 1,000,000 ids long.
func TestSweep_IDWalkRefusesAnImplausibleGap(t *testing.T) {
	const host = lemmyFixtureHost
	for _, tc := range []struct {
		name       string
		start, end int64
		wantWalk   *store.IDWalk
		wantReads  [][2]int64
	}{
		{name: "an end id of 0", start: 1, end: 0, wantReads: [][2]int64{}},
		{name: "a negative end id", start: -9, end: -2, wantReads: [][2]int64{}},
		{name: "a span of 1,000,001 ids", start: 1, end: 1000001, wantReads: [][2]int64{}},
		{
			name: "a span of exactly 1,000,000 ids", start: 1, end: 1000000,
			wantWalk:  &store.IDWalk{Host: host, NextID: 1, EndID: 1000000},
			wantReads: [][2]int64{{1, 1000000}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			reader := &recordingIDReader{reads: [][2]int64{}}
			walks := store.NewInstanceIDWalks(h.db)
			reconciler, err := NewFollowReconciler(FollowReconcilerOptions{
				Admin: h.admin, Path: writeFollowList(t, instanceFollowList(host)), Backfill: h.backfills,
				Lister: scriptedLister{map[string]CommunityListing{host: {
					Next: firstListingPosition, ReachedLimit: true, GapStartID: tc.start, GapEndID: tc.end,
				}}},
				Posts: noPostsReader{}, Budget: unlimitedBudget(t), IDWalks: walks, IDReader: reader,
				OriginStats: noOriginStats{},
			})
			require.NoError(t, err)

			_, err = reconciler.Sweep(context.Background())
			require.NoError(t, err)

			walk, err := walks.Get(context.Background(), host)
			if tc.wantWalk == nil {
				assert.Nil(t, walk, "no walk is started")
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.wantWalk, walk)
			}
			assert.Equal(t, tc.wantReads, reader.reads, "ids read")
		})
	}
}
