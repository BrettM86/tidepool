package ingest

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/identity"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

const gamingGroupID = "https://lemmy.world/c/gaming"

// writeFollowList writes a follow-list YAML into a temp dir and returns its
// path.
func writeFollowList(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "communities.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	return path
}

func (h *harness) newReconciler(path string) *FollowReconciler {
	h.t.Helper()
	return h.newSwitchedReconciler(path, nil)
}

// newSwitchedReconciler is newReconciler with an outbound switch setter.
func (h *harness) newSwitchedReconciler(path string, switches OutboundSwitchSetter) *FollowReconciler {
	h.t.Helper()
	rec, err := NewFollowReconciler(FollowReconcilerOptions{
		Admin: h.admin, Path: path, Switches: switches, Backfill: h.backfills,
		Lister: noCommunitiesLister{}, Posts: noPostsReader{}, Budget: unlimitedBudget(h.t),
		IDWalks: noIDWalks{}, IDReader: noIDReader{}, OriginStats: noOriginStats{},
	})
	require.NoError(h.t, err)
	return rec
}

// noCommunitiesLister is a CommunityLister for a follow list with no
// `instances`.
type noCommunitiesLister struct{}

func (noCommunitiesLister) ListCommunities(context.Context, string, ListingPosition) CommunityListing {
	return CommunityListing{Next: ListingPosition{Sort: "Old", Page: 1}}
}

// noPostsReader is a RecentPostReader for a follow list with no `instances`.
type noPostsReader struct{}

func (noPostsReader) RecentPostCommunities(context.Context, string, PostMark) PostWalk {
	return PostWalk{}
}

// noIDWalks is an InstanceIDWalks for a reconciler whose hosts never reach the
// listing limit: it holds no walk.
type noIDWalks struct{}

func (noIDWalks) Get(_ context.Context, host string) (*store.IDWalk, error) {
	return nil, errors.NewNotFoundError("instance_id_walk", host)
}

func (noIDWalks) Start(context.Context, string, int64, int64) error { return nil }

func (noIDWalks) Advance(context.Context, string, int64, []store.IDWalkCommunity, bool) error {
	return nil
}

func (noIDWalks) Found(context.Context, string) ([]store.IDWalkCommunity, error) { return nil, nil }

// noOriginStats is a CommunityOriginStats that keeps nothing, for a
// reconciler whose test does not read the observations.
type noOriginStats struct{ store.CommunityOriginStats }

func (noOriginStats) UpsertObservations(context.Context, time.Time, map[string]store.OriginCounts) error {
	return nil
}

// noIDReader is a CommunityIDReader that finds nothing and reports every walk
// done.
type noIDReader struct{}

func (noIDReader) ReadCommunityIDs(_ context.Context, _ string, _, end int64, _ int) CommunityIDWalk {
	return CommunityIDWalk{Next: end + 1, Done: true}
}

// unlimitedBudget is a real budget for tests that do not care about pacing:
// one write every 100 microseconds on the real clock.
func unlimitedBudget(t *testing.T) *identity.PLCWriteBudget {
	t.Helper()
	budget, err := identity.NewPLCWriteBudget(identity.PLCWriteBudgetOptions{
		WritesPerMinute: 600000, Logger: slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	return budget
}

// A reconciler built without retries would leave failed backfills unfinished
// for good, one without a lister, post reader or budget could not serve
// `instances`, and
// nothing tests main, so a missing dependency fails at boot.
func TestNewFollowReconciler_RejectsNilBackfill(t *testing.T) {
	_, err := NewFollowReconciler(FollowReconcilerOptions{
		Admin: &Admin{}, Path: "communities.yaml", Lister: noCommunitiesLister{}, Posts: noPostsReader{},
		Budget: unlimitedBudget(t), IDWalks: noIDWalks{}, IDReader: noIDReader{}, OriginStats: noOriginStats{},
	})
	require.Error(t, err)
	assert.True(t, errors.IsValidation(err), "got %v", err)
	assert.ErrorContains(t, err, "backfill")
}

func TestNewFollowReconciler_RejectsNilListerAndBudget(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options FollowReconcilerOptions
		want    string
	}{
		{"nil lister", FollowReconcilerOptions{Posts: noPostsReader{}, Budget: unlimitedBudget(t), IDWalks: noIDWalks{}, IDReader: noIDReader{}, OriginStats: noOriginStats{}}, "lister"},
		{"nil posts", FollowReconcilerOptions{Lister: noCommunitiesLister{}, Budget: unlimitedBudget(t), IDWalks: noIDWalks{}, IDReader: noIDReader{}, OriginStats: noOriginStats{}}, "posts"},
		{"nil budget", FollowReconcilerOptions{Lister: noCommunitiesLister{}, Posts: noPostsReader{}, IDWalks: noIDWalks{}, IDReader: noIDReader{}, OriginStats: noOriginStats{}}, "budget"},
		{"nil id walks", FollowReconcilerOptions{Lister: noCommunitiesLister{}, Posts: noPostsReader{}, Budget: unlimitedBudget(t), IDReader: noIDReader{}, OriginStats: noOriginStats{}}, "id_walks"},
		{"nil id reader", FollowReconcilerOptions{Lister: noCommunitiesLister{}, Posts: noPostsReader{}, Budget: unlimitedBudget(t), IDWalks: noIDWalks{}, OriginStats: noOriginStats{}}, "id_reader"},
		{"nil origin stats", FollowReconcilerOptions{Lister: noCommunitiesLister{}, Posts: noPostsReader{}, Budget: unlimitedBudget(t), IDWalks: noIDWalks{}, IDReader: noIDReader{}}, "origin_stats"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.options.Admin = &Admin{}
			tc.options.Path = "communities.yaml"
			tc.options.Backfill = &recordingBackfill{}
			_, err := NewFollowReconciler(tc.options)
			require.Error(t, err)
			assert.True(t, errors.IsValidation(err), "got %v", err)
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

// gamingGroup serves a second lemmy.world community (the technology fixture
// re-badged), reachable by URL so tests with two communities don't collide
// on the single webfinger fixture path.
func (h *harness) gamingGroup(extra map[string]any) *remoteActor {
	h.t.Helper()
	doc := loadFixture(h.t, "group_lemmy_world.json")
	doc["id"] = gamingGroupID
	doc["preferredUsername"] = "gaming"
	doc["name"] = "Gaming"
	for k, v := range extra {
		doc[k] = v
	}
	return h.newRemoteActor(gamingGroupID, doc)
}

// serveTechnologyWebfinger registers the webfinger fixture that resolves
// !technology@lemmy.world.
func (h *harness) serveTechnologyWebfinger() {
	h.t.Helper()
	webfinger, err := os.ReadFile(filepath.Join("..", "ap", "testdata", "webfinger_group.json"))
	require.NoError(h.t, err)
	h.serveJSON("/.well-known/webfinger", webfinger)
}

// TestReconcileConverges: an empty table converges to the file (one handle
// entry, one URL entry — both spellings subscribe), and a second sweep over
// the converged state is a complete no-op that never touches the network.
func TestReconcileConverges(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.technologyGroup()
	h.serveTechnologyWebfinger()
	h.gamingGroup(nil)

	rec := h.newReconciler(writeFollowList(t, `
communities:
  - "!technology@lemmy.world"
  - "https://lemmy.world/c/gaming"
`))

	result, err := rec.Sweep(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"!technology@lemmy.world", "https://lemmy.world/c/gaming"}, result.Subscribed)
	assert.Empty(t, result.Unsubscribed)
	assert.Empty(t, result.Failed)

	h.mu.Lock()
	follows := len(h.inboxLog)
	h.mu.Unlock()
	assert.Equal(t, 2, follows, "one Follow per subscribed community")
	for _, id := range []string{groupID, gamingGroupID} {
		community, err := h.communities.GetByAPGroupID(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, store.FollowStatePending, community.FollowState, id)
	}

	// The second sweep matches both rows offline: no writes, no deliveries,
	// and — the mass-unfollow fail-safe — no handle re-resolution.
	webfingerHits := h.hitCount("/.well-known/webfinger")
	result, err = rec.Sweep(ctx)
	require.NoError(t, err)
	assert.Empty(t, result.Subscribed)
	assert.Empty(t, result.Unsubscribed)
	assert.Empty(t, result.Failed)
	h.mu.Lock()
	assert.Equal(t, follows, len(h.inboxLog), "a converged sweep must deliver nothing")
	h.mu.Unlock()
	assert.Equal(t, webfingerHits, h.hitCount("/.well-known/webfinger"),
		"matched entries must never re-resolve (offline diff)")
}

// TestReconcileUnsubscribesExtra: a community the file no longer names is
// unfollowed (Undo delivered, state none) while its row, DID, and records
// survive; a new entry in the same sweep is subscribed.
func TestReconcileUnsubscribesExtra(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.subscribeTechnology() // accepted, via the admin API
	h.gamingGroup(nil)

	before, err := h.communities.GetByAPGroupID(ctx, groupID)
	require.NoError(t, err)
	require.NotEmpty(t, before.DID)

	rec := h.newReconciler(writeFollowList(t, `
communities:
  - "https://lemmy.world/c/gaming"
`))
	deliveriesBefore := len(h.inboxLog)

	result, err := rec.Sweep(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{groupID}, result.Unsubscribed)
	assert.Equal(t, []string{gamingGroupID}, result.Subscribed)
	assert.Empty(t, result.Failed)

	// Unsubscribes go out before subscribes: Undo{Follow(technology)}, then
	// Follow(gaming).
	h.mu.Lock()
	require.Equal(t, deliveriesBefore+2, len(h.inboxLog))
	undoRaw := h.inboxLog[len(h.inboxLog)-2]
	followRaw := h.inboxLog[len(h.inboxLog)-1]
	h.mu.Unlock()
	undo, err := ap.ParseObject(undoRaw)
	require.NoError(t, err)
	assert.Equal(t, ap.TypeUndo, undo.Type)
	require.NotNil(t, undo.Object)
	assert.Equal(t, groupID, undo.Object.Object.ID)
	follow, err := ap.ParseObject(followRaw)
	require.NoError(t, err)
	assert.Equal(t, ap.TypeFollow, follow.Type)
	assert.Equal(t, gamingGroupID, follow.Object.ID)

	after, err := h.communities.GetByAPGroupID(ctx, groupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateNone, after.FollowState)
	assert.Equal(t, before.DID, after.DID, "unfollowing must not touch the community's DID")
}

// TestReconcileEmptyListUnfollowsAll: an explicit `communities: []` is
// honored — every subscription is unfollowed.
func TestReconcileEmptyListUnfollowsAll(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.subscribeTechnology()

	rec := h.newReconciler(writeFollowList(t, "communities: []\n"))
	result, err := rec.Sweep(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{groupID}, result.Unsubscribed)

	community, err := h.communities.GetByAPGroupID(ctx, groupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateNone, community.FollowState)
}

// TestReconcileBrokenFileKeepsState: a file that breaks after startup makes
// the sweep fail with NO state changes — a parse error must never read as
// "unfollow everything".
func TestReconcileBrokenFileKeepsState(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.subscribeTechnology()

	path := writeFollowList(t, `
communities:
  - "!technology@lemmy.world"
`)
	rec := h.newReconciler(path)

	deliveriesBefore := len(h.inboxLog)
	for _, broken := range []string{
		"communities:\n  - \"technology@lemmy.world\"\n", // missing the leading '!'
		"communites:\n  - \"!technology@lemmy.world\"\n", //nolint:misspell // deliberately typo'd key (KnownFields)
		"",               // truncated to empty ≠ empty list
		"{}\n",           // no communities key ≠ empty list
		"communities:\n", // present-but-null key ≠ empty list
	} {
		require.NoError(t, os.WriteFile(path, []byte(broken), 0o644))
		_, err := rec.Sweep(ctx)
		require.Error(t, err)
	}

	h.mu.Lock()
	assert.Equal(t, deliveriesBefore, len(h.inboxLog), "failed sweeps must deliver nothing")
	h.mu.Unlock()
	community, err := h.communities.GetByAPGroupID(ctx, groupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateAccepted, community.FollowState)
}

// TestReconcileConcurrentSweeps: overlapping sweeps (ticker vs the admin
// trigger) are serialized — the loser runs against the converged state, so
// a community absent in both snapshots is subscribed exactly once (a
// duplicate EnsureCommunity race could orphan a permanent DID).
func TestReconcileConcurrentSweeps(t *testing.T) {
	h := newHarness(t)
	h.technologyGroup()
	h.serveTechnologyWebfinger()

	rec := h.newReconciler(writeFollowList(t, `
communities:
  - "!technology@lemmy.world"
`))

	const sweeps = 4
	results := make([]SweepResult, sweeps)
	var wg sync.WaitGroup
	for i := range sweeps {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := rec.Sweep(context.Background())
			require.NoError(t, err)
			results[i] = result
		}()
	}
	wg.Wait()

	subscribed := 0
	for _, result := range results {
		subscribed += len(result.Subscribed)
	}
	assert.Equal(t, 1, subscribed, "exactly one sweep must win the subscribe")
	h.mu.Lock()
	assert.Equal(t, 1, len(h.inboxLog), "concurrent sweeps must deliver exactly one Follow")
	h.mu.Unlock()
}

// gatedSweeps runs sweeps on their own goroutines around a gate the test holds
// shut. Build it after newHarness: the cleanup it registers then runs before the
// harness's, so a failed assertion still releases the gate and awaits every
// sweep instead of hanging fixture-server teardown on a held request.
type gatedSweeps struct {
	rec     *FollowReconciler
	gate    chan struct{}
	release func()
	running sync.WaitGroup
}

func (h *harness) newGatedSweeps(rec *FollowReconciler) *gatedSweeps {
	sweeps := &gatedSweeps{rec: rec, gate: make(chan struct{})}
	sweeps.release = sync.OnceFunc(func() { close(sweeps.gate) })
	h.t.Cleanup(func() {
		sweeps.release()
		sweeps.running.Wait()
	})
	return sweeps
}

// sweepRun is one sweep in flight. result and err are valid once done closes.
type sweepRun struct {
	done   chan struct{}
	result SweepResult
	err    error
}

func (s *gatedSweeps) start() *sweepRun {
	run := &sweepRun{done: make(chan struct{})}
	s.running.Go(func() {
		defer close(run.done)
		run.result, run.err = s.rec.Sweep(context.Background())
	})
	return run
}

func isClosed(signal <-chan struct{}) bool {
	select {
	case <-signal:
		return true
	default:
		return false
	}
}

// requireClosed polls signal with a deadline, so a sweep stuck behind the wrong
// lock fails the test rather than hanging it.
func requireClosed(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	require.Eventually(t, func() bool { return isClosed(signal) }, 5*time.Second, 5*time.Millisecond, what)
}

// TestReconcileBrokenFileKeepsLastGoodSwitches: after startup a file that no
// longer parses changes nothing, and the blocks it last set stay on. The host
// block and the community block are checked in scopes that do not overlap, so
// neither can hold on the other's behalf. A later valid file with no switch keys
// lifts both.
func TestReconcileBrokenFileKeepsLastGoodSwitches(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.subscribeTechnology()

	hostScope := outbound.DeliveryScope{InboxHost: "blocked.example", CommunityAPID: "https://open.example/c/tech"}
	communityScope := outbound.DeliveryScope{InboxHost: "open.example", CommunityAPID: "https://blocked.example/c/tech"}

	switches := &outbound.ConfigSwitches{}
	path := writeFollowList(t, `
communities:
  - "!technology@lemmy.world"
outbound_disabled_hosts:
  - "blocked.example"
outbound_disabled_communities:
  - "https://blocked.example/c/tech"
`)
	rec := h.newSwitchedReconciler(path, switches)
	_, err := rec.Sweep(ctx)
	require.NoError(t, err)
	require.False(t, switches.OutboundAllowed(hostScope), "the first sweep applies the host block")
	require.False(t, switches.OutboundAllowed(communityScope), "the first sweep applies the community block")

	h.mu.Lock()
	deliveriesBefore := len(h.inboxLog)
	h.mu.Unlock()

	// Each broken file also empties the follow list, so a parse that wrongly
	// succeeded would show up as an Undo.
	for _, tc := range []struct {
		name    string
		content string
	}{
		{"bad switch entry", "communities: []\noutbound_disabled_hosts:\n  - \"https://blocked.example\"\n"},
		{"malformed yaml", "communities: [unclosed\n"},
		{"instances key", "communities: []\ninstances:\n  - \"lemmy.world\"\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(path, []byte(tc.content), 0o644))
			_, err := rec.Sweep(ctx)
			require.ErrorContains(t, err, path)

			assert.False(t, switches.OutboundAllowed(hostScope), "the host block must survive a broken file")
			assert.False(t, switches.OutboundAllowed(communityScope), "the community block must survive a broken file")
			h.mu.Lock()
			assert.Equal(t, deliveriesBefore, len(h.inboxLog), "a failed sweep must deliver no Follow or Undo")
			h.mu.Unlock()
			community, err := h.communities.GetByAPGroupID(ctx, groupID)
			require.NoError(t, err)
			assert.Equal(t, store.FollowStateAccepted, community.FollowState)
		})
	}

	require.NoError(t, os.WriteFile(path, []byte("communities:\n  - \"!technology@lemmy.world\"\n"), 0o644))
	_, err = rec.Sweep(ctx)
	require.NoError(t, err)
	assert.True(t, switches.OutboundAllowed(hostScope), "a valid file with no switch keys lifts the host block")
	assert.True(t, switches.OutboundAllowed(communityScope), "a valid file with no switch keys lifts the community block")
}

// TestReconcileSwapDoesNotWaitBehindSlowSweep: a second sweep applies its switch
// sets while the first still holds r.mu in a blocked subscribe, and once it gets
// r.mu it converges to the file as it stands then, not to the parse it made on
// the way in.
func TestReconcileSwapDoesNotWaitBehindSlowSweep(t *testing.T) {
	h := newHarness(t)
	h.gamingGroup(nil)

	const host = "late.example"
	switches := &outbound.ConfigSwitches{}
	path := writeFollowList(t, "communities:\n  - \"https://lemmy.world/c/gaming\"\n")
	rec := h.newSwitchedReconciler(path, switches)
	sweeps := h.newGatedSweeps(rec)

	// Sweep 2's arrival at r.mu cannot be observed. Its first parse, the one that
	// sees host, can.
	hostParsed := make(chan struct{})
	signalHostParsed := sync.OnceFunc(func() { close(hostParsed) })
	rec.parse = func(path string) (*FollowList, error) {
		list, err := ParseFollowList(path)
		if list != nil {
			if _, named := list.OutboundDisabledHosts[host]; named {
				signalHostParsed()
			}
		}
		return list, err
	}

	fetchReached := make(chan struct{})
	signalFetchReached := sync.OnceFunc(func() { close(fetchReached) })
	h.mu.Lock()
	h.onFetch[urlPath(t, gamingGroupID)] = func() {
		signalFetchReached()
		<-sweeps.gate
	}
	h.mu.Unlock()

	first := sweeps.start()
	requireClosed(t, fetchReached, "sweep 1 must reach the Group fetch")

	require.NoError(t, os.WriteFile(path, []byte(`
communities:
  - "https://lemmy.world/c/gaming"
outbound_disabled_hosts:
  - "late.example"
`), 0o644))
	second := sweeps.start()

	require.Eventually(t, func() bool {
		return !switches.OutboundAllowed(outbound.DeliveryScope{InboxHost: host})
	}, 5*time.Second, 5*time.Millisecond, "the new host must be refused while sweep 1 is still blocked")
	require.False(t, isClosed(first.done), "sweep 1 must still be blocked when the swap lands")
	requireClosed(t, hostParsed, "sweep 2's first parse must have completed")

	// The community sweep 1 is subscribing leaves the file while sweep 2 waits.
	require.NoError(t, os.WriteFile(path, []byte(`
communities: []
outbound_disabled_hosts:
  - "late.example"
`), 0o644))
	sweeps.release()
	requireClosed(t, first.done, "sweep 1 must finish once released")
	requireClosed(t, second.done, "sweep 2 must finish once sweep 1 has")

	require.NoError(t, first.err)
	require.NoError(t, second.err)
	assert.Equal(t, []string{gamingGroupID}, first.result.Subscribed)
	assert.Equal(t, []string{gamingGroupID}, second.result.Unsubscribed,
		"sweep 2 must converge to the file as it stood when it held r.mu")
	community, err := h.communities.GetByAPGroupID(context.Background(), gamingGroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateNone, community.FollowState)
}

// switchSets is one call to an OutboundSwitchSetter.
type switchSets struct {
	hosts       map[string]struct{}
	communities map[string]struct{}
}

// recordingSwitchSetter records every call and signals the first on called.
type recordingSwitchSetter struct {
	mu     sync.Mutex
	calls  []switchSets
	called chan struct{}
}

func (s *recordingSwitchSetter) SetDisabledSets(hosts, communities map[string]struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, switchSets{hosts: hosts, communities: communities})
	select {
	case s.called <- struct{}{}:
	default:
	}
}

func (s *recordingSwitchSetter) snapshot() []switchSets {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]switchSets(nil), s.calls...)
}

// recordingHostRates records every SetOverrides call.
type recordingHostRates struct {
	mu    sync.Mutex
	calls []map[string]float64
}

func (s *recordingHostRates) SetOverrides(requestsPerSecond map[string]float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, requestsPerSecond)
}

func (s *recordingHostRates) snapshot() []map[string]float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]map[string]float64(nil), s.calls...)
}

// noBackfillRetries is a BackfillRetrier with no backfills to retry.
type noBackfillRetries struct{}

func (noBackfillRetries) RetryUnfinished(*store.Community) {}

func (noBackfillRetries) UnfinishedBacklog([]*store.Community) int { return 0 }

// TestReconcilePushesHostRatesFromEachGoodParse: each successful parse pushes
// host -> requests_per_second for the instances entries that set it, and only
// those; a failed parse pushes nothing, so the last good set stays the last
// call; dropping the field drops the host. The parses are scripted, so this
// does not depend on the YAML spelling (TestParseFollowList_Instances owns it).
func TestReconcilePushesHostRatesFromEachGoodParse(t *testing.T) {
	rates := &recordingHostRates{}
	rec, err := NewFollowReconciler(FollowReconcilerOptions{
		Admin: &Admin{}, Path: "communities.yaml", HostRates: rates, Backfill: noBackfillRetries{},
		Lister: noCommunitiesLister{}, Posts: noPostsReader{}, Budget: unlimitedBudget(t),
		IDWalks: noIDWalks{}, IDReader: noIDReader{}, OriginStats: noOriginStats{},
	})
	require.NoError(t, err)

	both := &FollowList{Instances: []InstanceEntry{
		{Host: "lemmy.world"},
		{Host: "reddthat.com", SkipNSFW: true, RequestsPerSecond: 1},
		{Host: "slow.example", RequestsPerSecond: 0.5},
	}}
	reddthatDropped := &FollowList{Instances: []InstanceEntry{
		{Host: "lemmy.world"},
		{Host: "reddthat.com", SkipNSFW: true},
		{Host: "slow.example", RequestsPerSecond: 0.5},
	}}
	none := &FollowList{Instances: []InstanceEntry{{Host: "lemmy.world"}, {Host: "reddthat.com"}}}
	broken := stderrors.New("yaml: line 2: did not find expected node content")

	var next *FollowList
	var nextErr error
	rec.parse = func(string) (*FollowList, error) { return next, nextErr }

	next, nextErr = both, nil
	require.NoError(t, rec.parseAndSwap())
	require.Equal(t, []map[string]float64{{"reddthat.com": 1, "slow.example": 0.5}}, rates.snapshot(),
		"the entries that set requests_per_second, and not lemmy.world")

	next, nextErr = nil, broken
	require.ErrorIs(t, rec.parseAndSwap(), broken)
	require.Equal(t, []map[string]float64{{"reddthat.com": 1, "slow.example": 0.5}}, rates.snapshot(),
		"a broken file pushes nothing, so the last good set stays")

	next, nextErr = reddthatDropped, nil
	require.NoError(t, rec.parseAndSwap())
	calls := rates.snapshot()
	require.Len(t, calls, 2)
	assert.Equal(t, map[string]float64{"slow.example": 0.5}, calls[1], "removing the field drops the host")

	next = none
	require.NoError(t, rec.parseAndSwap())
	calls = rates.snapshot()
	require.Len(t, calls, 3, "a file with no overrides still pushes, so the last override is lifted")
	assert.Empty(t, calls[2])
}

// TestReconcileOlderParseCannotOverwriteNewer: parse and swap are one critical
// section. Sweep 1 sits inside its parse holding the old sets while the file
// moves on and sweep 2 starts. Sweep 2 must not reach the setter ahead of it,
// because sweep 1 would then overwrite the newer sets with the older ones.
func TestReconcileOlderParseCannotOverwriteNewer(t *testing.T) {
	h := newHarness(t)

	setter := &recordingSwitchSetter{called: make(chan struct{}, 1)}
	path := writeFollowList(t, `
communities: []
outbound_disabled_hosts:
  - "old.example"
outbound_disabled_communities:
  - "https://old.example/c/tech"
`)
	rec := h.newSwitchedReconciler(path, setter)
	sweeps := h.newGatedSweeps(rec)

	inParse := make(chan struct{})
	var parses atomic.Int32
	rec.parse = func(path string) (*FollowList, error) {
		list, err := ParseFollowList(path)
		if parses.Add(1) == 1 {
			close(inParse)
			<-sweeps.gate
		}
		return list, err
	}

	first := sweeps.start()
	requireClosed(t, inParse, "sweep 1 must enter its parse")

	require.NoError(t, os.WriteFile(path, []byte(`
communities: []
outbound_disabled_hosts:
  - "new.example"
outbound_disabled_communities:
  - "https://new.example/c/tech"
`), 0o644))
	second := sweeps.start()

	// A negative wait: correct code never fires the first case, so this timer
	// cannot fail it.
	select {
	case <-setter.called:
		t.Fatal("the setter ran while sweep 1 was inside its parse: parse and swap must share one lock")
	case <-time.After(200 * time.Millisecond):
	}

	sweeps.release()
	requireClosed(t, first.done, "sweep 1 must finish once released")
	requireClosed(t, second.done, "sweep 2 must finish once released")
	assert.NoError(t, first.err)
	assert.NoError(t, second.err)

	calls := setter.snapshot()
	require.NotEmpty(t, calls, "both sweeps parsed, so the setter must have run")
	last := calls[len(calls)-1]
	assert.Equal(t, map[string]struct{}{"new.example": {}}, last.hosts)
	assert.Equal(t, map[string]struct{}{"https://new.example/c/tech": {}}, last.communities)
}

// hostListingProbe is a CommunityLister that records, when the sweep lists a
// host, the host-rate overrides and disabled hosts last pushed, so a test can
// see what pace the listing went out under.
type hostListingProbe struct {
	rates    *recordingHostRates
	switches *recordingSwitchSetter

	mu             sync.Mutex
	ratesAtList    map[string]float64
	disabledAtList map[string]struct{}
	listed         bool
}

func (p *hostListingProbe) ListCommunities(context.Context, string, ListingPosition) CommunityListing {
	rateCalls := p.rates.snapshot()
	switchCalls := p.switches.snapshot()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.listed = true
	if len(rateCalls) > 0 {
		p.ratesAtList = rateCalls[len(rateCalls)-1]
	}
	if len(switchCalls) > 0 {
		p.disabledAtList = switchCalls[len(switchCalls)-1].hosts
	}
	return CommunityListing{Next: ListingPosition{Sort: "Old", Page: 1}}
}

// TestReconcileSweepReparsePushesHostRatesAndSwitches: Sweep parses twice, once
// to swap before r.mu and again under r.mu, because it may have waited behind a
// slow sweep while the file moved on. The second parse is the one the sweep
// converges on, so its overrides and outbound sets must be pushed before the
// sweep lists a host: otherwise a newly added instance with requests_per_second
// is listed at the default rate. The parses are scripted: the first lacks the
// override and the disabled host, every later one has both.
func TestReconcileSweepReparsePushesHostRatesAndSwitches(t *testing.T) {
	h := newHarness(t)
	const host = "slow.example"

	rates := &recordingHostRates{}
	switches := &recordingSwitchSetter{called: make(chan struct{}, 1)}
	probe := &hostListingProbe{rates: rates, switches: switches}
	rec, err := NewFollowReconciler(FollowReconcilerOptions{
		Admin: h.admin, Path: "communities.yaml", Switches: switches, HostRates: rates, Backfill: h.backfills,
		Lister: probe, Posts: noPostsReader{}, Budget: unlimitedBudget(t),
		IDWalks: noIDWalks{}, IDReader: noIDReader{}, OriginStats: noOriginStats{},
	})
	require.NoError(t, err)

	before := &FollowList{Instances: []InstanceEntry{{Host: host}}}
	after := &FollowList{
		Instances:             []InstanceEntry{{Host: host, RequestsPerSecond: 0.5}},
		OutboundDisabledHosts: map[string]struct{}{"blocked.example": {}},
	}
	var parses atomic.Int32
	rec.parse = func(string) (*FollowList, error) {
		if parses.Add(1) == 1 {
			return before, nil
		}
		return after, nil
	}

	_, err = rec.Sweep(context.Background())
	require.NoError(t, err)
	require.Equal(t, int32(2), parses.Load(), "Sweep parses once before r.mu and once under it")

	probe.mu.Lock()
	defer probe.mu.Unlock()
	require.True(t, probe.listed, "the sweep lists the instance")
	assert.Equal(t, map[string]float64{host: 0.5}, probe.ratesAtList,
		"the re-parse's override must be pushed before the host is listed")
	assert.Equal(t, map[string]struct{}{"blocked.example": {}}, probe.disabledAtList,
		"the re-parse's outbound sets must be pushed before the host is listed")

	rateCalls := rates.snapshot()
	require.NotEmpty(t, rateCalls)
	assert.Equal(t, map[string]float64{host: 0.5}, rateCalls[len(rateCalls)-1], "the last push is the re-parse's")
}

// TestReconcileConsentRefusal: a community advertising #nobridge stays
// refused no matter what the file says; the sweep records the failure and
// keeps going.
func TestReconcileConsentRefusal(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.gamingGroup(map[string]any{"summary": "<p>#nobridge</p>"})

	rec := h.newReconciler(writeFollowList(t, `
communities:
  - "https://lemmy.world/c/gaming"
`))
	result, err := rec.Sweep(ctx)
	require.NoError(t, err, "a consent refusal is a per-entry failure, not a sweep failure")
	assert.Equal(t, []string{gamingGroupID}, result.Failed)
	assert.Empty(t, result.Subscribed)

	_, err = h.communities.GetByAPGroupID(ctx, gamingGroupID)
	assert.True(t, errors.IsNotFound(err), "a refused community must not be bridged")
}

// TestAdminReconcileEndpoint: 501 without a configured follow list, a
// synchronous sweep with one, 500 (and no state changes) on a broken file.
func TestAdminReconcileEndpoint(t *testing.T) {
	h := newHarness(t)
	h.technologyGroup()
	h.serveTechnologyWebfinger()

	rec := h.adminRequest(http.MethodPost, "/admin/communities/reconcile", nil)
	assert.Equal(t, http.StatusNotImplemented, rec.Code)

	path := writeFollowList(t, `
communities:
  - "!technology@lemmy.world"
`)
	h.admin.SetFollowReconciler(h.newReconciler(path))

	rec = h.adminRequest(http.MethodPost, "/admin/communities/reconcile", nil)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var result SweepResult
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
	assert.Equal(t, []string{"!technology@lemmy.world"}, result.Subscribed)

	require.NoError(t, os.WriteFile(path, []byte("not: [valid"), 0o644))
	rec = h.adminRequest(http.MethodPost, "/admin/communities/reconcile", nil)
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
}

// TestParseFollowList covers entry validation, dedupe, and the guard rails
// around empty/malformed files.
func TestParseFollowList(t *testing.T) {
	parse := func(t *testing.T, content string) (*FollowList, error) {
		t.Helper()
		return ParseFollowList(writeFollowList(t, content))
	}

	t.Run("valid entries pass, case-insensitive dupes collapse", func(t *testing.T) {
		list, err := parse(t, `
communities:
  - "!technology@lemmy.world"
  - "https://lemmy.ml/c/linux"
  - "!Technology@Lemmy.World"
`)
		require.NoError(t, err)
		assert.Equal(t, []string{"!technology@lemmy.world", "https://lemmy.ml/c/linux"}, list.Communities)
	})

	t.Run("explicit empty list is valid", func(t *testing.T) {
		list, err := parse(t, "communities: []\n")
		require.NoError(t, err)
		assert.Empty(t, list.Communities)
	})

	t.Run("missing file", func(t *testing.T) {
		list, err := ParseFollowList(filepath.Join(t.TempDir(), "absent.yaml"))
		require.Error(t, err)
		assert.Nil(t, list)
	})

	for name, content := range map[string]string{
		"empty file is not an empty list": "",
		"missing communities key":         "{}\n",
		"null communities key":            "communities:\n",
		"explicitly null communities key": "communities: null\n",
		"handle without leading bang":     "communities:\n  - \"technology@lemmy.world\"\n",
		"handle with two ats":             "communities:\n  - \"!a@b@c\"\n",
		"handle without host":             "communities:\n  - \"!technology@\"\n",
		"URL without host":                "communities:\n  - \"https://\"\n",
		"entry with whitespace":           "communities:\n  - \"!tech @lemmy.world\"\n",
		"blank entry":                     "communities:\n  - \"\"\n",
		"unknown key":                     "communites:\n  - \"!technology@lemmy.world\"\n", //nolint:misspell // deliberate typo fixture
		"malformed yaml":                  "communities: [unclosed\n",
	} {
		t.Run(name, func(t *testing.T) {
			list, err := parse(t, content)
			require.Error(t, err)
			assert.Nil(t, list)
		})
	}
}

// TestParseFollowList_OutboundSwitchKeys: the two optional switch keys reach
// the struct. Community URLs match exactly, so they keep their case; hosts are
// lowercased because a delivery's inbox host is.
func TestParseFollowList_OutboundSwitchKeys(t *testing.T) {
	t.Run("both keys are carried", func(t *testing.T) {
		list, err := ParseFollowList(writeFollowList(t, `
communities:
  - "!technology@lemmy.world"
outbound_disabled_hosts:
  - "Lemmy.World"
  - "lemmy"
outbound_disabled_communities:
  - "https://Lemmy.World/c/TechNews"
  - "http://lemmy:8536/c/local"
`))
		require.NoError(t, err)
		assert.Equal(t, []string{"!technology@lemmy.world"}, list.Communities)
		assert.Equal(t, map[string]struct{}{"lemmy.world": {}, "lemmy": {}}, list.OutboundDisabledHosts)
		assert.Equal(t, map[string]struct{}{
			"https://Lemmy.World/c/TechNews": {},
			"http://lemmy:8536/c/local":      {},
		}, list.OutboundDisabledCommunities)
	})

	t.Run("communities alone leaves both sets empty", func(t *testing.T) {
		list, err := ParseFollowList(writeFollowList(t, "communities:\n  - \"!technology@lemmy.world\"\n"))
		require.NoError(t, err)
		assert.Empty(t, list.OutboundDisabledHosts)
		assert.Empty(t, list.OutboundDisabledCommunities)
	})
}

// TestParseFollowList_RepoFile is the only test that parses the shipped
// communities.yaml, so an edit to its comments that breaks the YAML or changes
// the followed set fails here.
func TestParseFollowList_RepoFile(t *testing.T) {
	list, err := ParseFollowList("../../communities.yaml")
	require.NoError(t, err)
	assert.Len(t, list.Communities, 13)
	assert.Equal(t, []InstanceEntry{
		{Host: "lemmy.zip"},
		{Host: "programming.dev"},
		{Host: "sh.itjust.works", Exclude: []string{"!boysjerking@sh.itjust.works", "!combatvideos@sh.itjust.works"}},
		{Host: "lemmy.world", SkipNSFW: true, Exclude: []string{
			"!pornvids@lemmy.world", "!pornhub@lemmy.world", "!celebritypornnsfw@lemmy.world",
			"!anal@lemmy.world", "!floppycocks@lemmy.world", "!dicksisters@lemmy.world",
			"!normalnudes@lemmy.world", "!rule34dle@lemmy.world", "!camgirls@lemmy.world",
			"!slimthick@lemmy.world", "!girlsgonewild@lemmy.world", "!NaturalBeautyGW@lemmy.world",
			"!NaturalgirlsGW@lemmy.world", "!PetiteGW@lemmy.world", "!MixedBeautiesGW@lemmy.world",
			"!MediGore@lemmy.world",
		}},
		{Host: "piefed.social", SkipNSFW: true},
		{Host: "lemmy.ca", SkipNSFW: true},
		{Host: "sopuli.xyz", SkipNSFW: true},
		{Host: "reddthat.com", SkipNSFW: true, RequestsPerSecond: 0.5},
		{Host: "feddit.online", SkipNSFW: true, RequestsPerSecond: 1},
		{Host: "quokk.au", SkipNSFW: true, RequestsPerSecond: 1},
		{Host: "lemmy.dbzer0.com", SkipNSFW: true, RequestsPerSecond: 1},
		{Host: "feddit.org", SkipNSFW: true, RequestsPerSecond: 1},
		{Host: "startrek.website", SkipNSFW: true, RequestsPerSecond: 1},
		{Host: "feddit.uk", SkipNSFW: true, RequestsPerSecond: 1},
		{Host: "slrpnk.net", SkipNSFW: true, RequestsPerSecond: 1},
		{Host: "ttrpg.network", SkipNSFW: true, RequestsPerSecond: 1},
		{Host: "r1b.it", SkipNSFW: true, RequestsPerSecond: 1},
	}, list.Instances)
	assert.False(t, list.Desires("https://sh.itjust.works/c/boysjerking", "sh.itjust.works", "", false))
	assert.False(t, list.Desires("https://sh.itjust.works/c/combatvideos", "sh.itjust.works", "", false))
	assert.True(t, list.Desires("https://sh.itjust.works/c/opensim", "sh.itjust.works", "", false))
	// lemmy.world: an excluded community and a sensitive one stay out, an
	// ordinary one is followed, and a community named under `communities` is
	// followed even when the host flags it sensitive.
	assert.False(t, list.Desires("https://lemmy.world/c/pornvids", "lemmy.world", "", false))
	assert.False(t, list.Desires("https://lemmy.world/c/somensfw", "lemmy.world", "", true))
	assert.True(t, list.Desires("https://lemmy.world/c/technology", "lemmy.world", "", false))
	assert.True(t, list.Desires("https://lemmy.world/c/selfhosted", "lemmy.world", "", true))
	assert.True(t, list.Desires("https://piefed.social/c/fediverse", "piefed.social", "", false))
	assert.False(t, list.Desires("https://piefed.social/c/somensfw", "piefed.social", "", true))
	assert.True(t, list.Desires("https://lemmy.ca/c/canada", "lemmy.ca", "", false))
	assert.False(t, list.Desires("https://lemmy.ca/c/somensfw", "lemmy.ca", "", true))
	assert.True(t, list.Desires("https://sopuli.xyz/c/general", "sopuli.xyz", "", false))
	assert.False(t, list.Desires("https://sopuli.xyz/c/somensfw", "sopuli.xyz", "", true))
	assert.True(t, list.Desires("https://reddthat.com/c/general", "reddthat.com", "", false))
	assert.False(t, list.Desires("https://reddthat.com/c/somensfw", "reddthat.com", "", true))
	assert.True(t, list.Desires("https://feddit.online/c/general", "feddit.online", "", false))
	assert.False(t, list.Desires("https://feddit.online/c/somensfw", "feddit.online", "", true))
	assert.True(t, list.Desires("https://quokk.au/c/general", "quokk.au", "", false))
	assert.False(t, list.Desires("https://quokk.au/c/somensfw", "quokk.au", "", true))
	assert.True(t, list.Desires("https://lemmy.dbzer0.com/c/privacy", "lemmy.dbzer0.com", "", false))
	assert.True(t, list.Desires("https://lemmy.dbzer0.com/c/piracy", "lemmy.dbzer0.com", "", false))
	assert.False(t, list.Desires("https://lemmy.dbzer0.com/c/somensfw", "lemmy.dbzer0.com", "", true))
	assert.True(t, list.Desires("https://feddit.org/c/dach", "feddit.org", "", false))
	assert.False(t, list.Desires("https://feddit.org/c/Ageplay", "feddit.org", "", true))
	assert.True(t, list.Desires("https://startrek.website/c/risa", "startrek.website", "", false))
	assert.False(t, list.Desires("https://startrek.website/c/somensfw", "startrek.website", "", true))
	assert.True(t, list.Desires("https://feddit.uk/c/casualuk", "feddit.uk", "", false))
	assert.False(t, list.Desires("https://feddit.uk/c/somensfw", "feddit.uk", "", true))
	assert.True(t, list.Desires("https://slrpnk.net/c/solarpunk", "slrpnk.net", "", false))
	assert.False(t, list.Desires("https://slrpnk.net/c/somensfw", "slrpnk.net", "", true))
	assert.True(t, list.Desires("https://ttrpg.network/c/rpg", "ttrpg.network", "", false))
	assert.False(t, list.Desires("https://ttrpg.network/c/random", "ttrpg.network", "", true))
	assert.True(t, list.Desires("https://r1b.it/c/marine", "r1b.it", "", false))
	assert.False(t, list.Desires("https://r1b.it/c/somensfw", "r1b.it", "", true))
	assert.Empty(t, list.OutboundDisabledHosts)
	assert.Empty(t, list.OutboundDisabledCommunities)
}

// assertFollowListRejected checks the file-boundary error contract: no struct,
// and an error naming the file and what is wrong with it. want is matched with
// the path removed, because the temp path carries both the test name and
// "communities.yaml" and would otherwise satisfy the match by itself.
func assertFollowListRejected(t *testing.T, path string, list *FollowList, err error, want string) {
	t.Helper()
	require.Error(t, err)
	assert.Nil(t, list)
	assert.Contains(t, err.Error(), path)
	assert.Contains(t, strings.ReplaceAll(err.Error(), path, ""), want)
}

// TestParseFollowList_RejectedSwitchEntries: a bad switch entry or a null list
// item stops the parse.
func TestParseFollowList_RejectedSwitchEntries(t *testing.T) {
	communitySwitch := func(entry string) string {
		return "communities: []\noutbound_disabled_communities:\n  - \"" + entry + "\"\n"
	}
	hostSwitch := func(entry string) string {
		return "communities: []\noutbound_disabled_hosts:\n  - \"" + entry + "\"\n"
	}
	for _, tc := range []struct {
		name    string
		content string
		want    string
	}{
		{"community with a non-http scheme", communitySwitch("ftp://lemmy.world/c/tech"), "ftp://lemmy.world/c/tech"},
		{"community that is not a URL", communitySwitch("not-a-url"), "not-a-url"},
		{"community written as a handle", communitySwitch("!tech@lemmy.world"), "!tech@lemmy.world"},
		{"community URL without a host", communitySwitch("https://"), "https://"},
		{"host with a scheme", hostSwitch("https://lemmy.world"), "https://lemmy.world"},
		{"host with a port", hostSwitch("lemmy.world:8536"), "lemmy.world:8536"},
		{"host with a path", hostSwitch("lemmy.world/path"), "lemmy.world/path"},
		{"host with an invalid character", hostSwitch("exa$mple.com"), "exa$mple.com"},
		{"community with a space in the path", communitySwitch("https://lemmy.world/c/te ch"), "https://lemmy.world/c/te ch"},
		{"community with an uppercase scheme", communitySwitch("HTTPS://lemmy.world/c/tech"), "HTTPS://lemmy.world/c/tech"},
		{"host with a trailing dot", hostSwitch("lemmy.world."), "lemmy.world."},
		{"host with a non-ASCII letter", hostSwitch("bücher.example"), "bücher.example"},
		{
			"empty host after a valid one",
			"communities: []\noutbound_disabled_hosts:\n  - \"lemmy.world\"\n  - \"\"\n",
			"entry 2",
		},
		{"bare dash under hosts", "communities: []\noutbound_disabled_hosts:\n  -\n", "outbound_disabled_hosts entry 1"},
		{"tilde under hosts", "communities: []\noutbound_disabled_hosts:\n  - ~\n", "outbound_disabled_hosts entry 1"},
		{"commented-out item under hosts", "communities: []\noutbound_disabled_hosts:\n  - # \"lemmy.world\"\n", "outbound_disabled_hosts entry 1"},
		{"null after a valid host", "communities: []\noutbound_disabled_hosts:\n  - \"lemmy.world\"\n  -\n", "outbound_disabled_hosts entry 2"},
		{"bare dash under communities switch", "communities: []\noutbound_disabled_communities:\n  -\n", "outbound_disabled_communities entry 1"},
		{"tilde under communities switch", "communities: []\noutbound_disabled_communities:\n  - ~\n", "outbound_disabled_communities entry 1"},
		{"commented-out item under communities switch", "communities: []\noutbound_disabled_communities:\n  - # \"https://lemmy.world/c/tech\"\n", "outbound_disabled_communities entry 1"},
		{"null after a valid community switch", "communities: []\noutbound_disabled_communities:\n  - \"https://lemmy.world/c/tech\"\n  -\n", "outbound_disabled_communities entry 2"},
		{"bare dash under communities", "communities:\n  -\n", "entry 1:"},
		{"commented-out item under communities", "communities:\n  - # \"!tech@lemmy.world\"\n", "entry 1:"},
		{"null after a valid community", "communities:\n  - \"!tech@lemmy.world\"\n  -\n", "entry 2:"},
		{
			"switch keys do not stand in for the follow key",
			"outbound_disabled_hosts:\n  - \"lemmy.world\"\n",
			"communities",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeFollowList(t, tc.content)
			list, err := ParseFollowList(path)
			assertFollowListRejected(t, path, list, err, tc.want)
		})
	}
}

// TestParseFollowList_Guard pins what the switch keys must not loosen. These
// pass before and after the change.
func TestParseFollowList_Guard(t *testing.T) {
	for _, tc := range []struct {
		name    string
		content string
		want    string
	}{
		{"guard missing communities key", "{}\n", "communities"},
		{"guard null communities key", "communities:\n", "communities"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeFollowList(t, tc.content)
			list, err := ParseFollowList(path)
			assertFollowListRejected(t, path, list, err, tc.want)
		})
	}
}

// scriptedLister answers each host's listing from listings; an unscripted host
// lists nothing.
type scriptedLister struct{ listings map[string]CommunityListing }

func (s scriptedLister) ListCommunities(_ context.Context, host string, _ ListingPosition) CommunityListing {
	return s.listings[host]
}

// scriptedPostReader answers each host's post walk from walks; an unscripted
// host walks nothing.
type scriptedPostReader struct{ walks map[string]PostWalk }

func (s scriptedPostReader) RecentPostCommunities(_ context.Context, host string, _ PostMark) PostWalk {
	return s.walks[host]
}

// TestListedCandidates_SkipNSFW: on a host whose entry sets skip_nsfw, a
// community the listing or a post walk flags NSFW is no candidate, is counted
// once for its host, and leaves discovered. An explicit communities entry is
// the explicit add's, never a candidate and never counted. A host without the
// switch keeps its flagged communities as candidates.
func TestListedCandidates_SkipNSFW(t *testing.T) {
	const (
		host     = "lemmy.world"
		flagged  = "https://lemmy.world/c/flagged"
		plain    = "https://lemmy.world/c/plain"
		otherID  = "https://lemmy.ml/c/other-flagged"
		ml       = "lemmy.ml"
		explicit = "https://lemmy.world/c/flagged"
	)
	skipping := []InstanceEntry{{Host: host, SkipNSFW: true}}
	for _, tc := range []struct {
		name          string
		list          *FollowList
		listings      map[string]CommunityListing
		walks         map[string]PostWalk
		want          []listedCandidate
		wantCounts    map[string]int
		wantDiscovers []string
	}{
		{
			name: "flagged only in the listing",
			list: &FollowList{Instances: skipping},
			listings: map[string]CommunityListing{
				host: {ActorIDs: []string{flagged, plain}, NSFW: map[string]bool{flagged: true}},
			},
			want:       []listedCandidate{{actorID: plain, host: host, skipNSFW: true}},
			wantCounts: map[string]int{host: 1},
		},
		{
			name:     "flagged only in the post walk",
			list:     &FollowList{Instances: skipping},
			listings: map[string]CommunityListing{host: {ActorIDs: []string{plain}}},
			walks: map[string]PostWalk{
				host: {ActorIDs: []string{flagged}, NSFW: map[string]bool{flagged: true}},
			},
			want:       []listedCandidate{{actorID: plain, host: host, skipNSFW: true}},
			wantCounts: map[string]int{host: 1},
		},
		{
			name: "flagged in both counts once",
			list: &FollowList{Instances: skipping},
			listings: map[string]CommunityListing{
				host: {ActorIDs: []string{flagged, plain}, NSFW: map[string]bool{flagged: true}},
			},
			walks: map[string]PostWalk{
				host: {ActorIDs: []string{flagged}, NSFW: map[string]bool{flagged: true}},
			},
			want:       []listedCandidate{{actorID: plain, host: host, skipNSFW: true}},
			wantCounts: map[string]int{host: 1},
		},
		{
			name: "listing says plain but the walk says flagged",
			list: &FollowList{Instances: skipping},
			listings: map[string]CommunityListing{
				host: {ActorIDs: []string{flagged, plain}, NSFW: map[string]bool{flagged: false}},
			},
			walks: map[string]PostWalk{
				host: {ActorIDs: []string{flagged}, NSFW: map[string]bool{flagged: true}},
			},
			want:       []listedCandidate{{actorID: plain, host: host, skipNSFW: true}},
			wantCounts: map[string]int{host: 1},
		},
		{
			name: "named under communities is neither a candidate nor counted",
			list: &FollowList{Communities: []string{explicit}, Instances: skipping},
			listings: map[string]CommunityListing{
				host: {ActorIDs: []string{flagged, plain}, NSFW: map[string]bool{flagged: true}},
			},
			walks: map[string]PostWalk{
				host: {ActorIDs: []string{flagged}, NSFW: map[string]bool{flagged: true}},
			},
			want:       []listedCandidate{{actorID: plain, host: host, skipNSFW: true}},
			wantCounts: map[string]int{},
		},
		{
			name: "host without skip_nsfw keeps the flagged community",
			list: &FollowList{Instances: []InstanceEntry{{Host: host}}},
			listings: map[string]CommunityListing{
				host: {ActorIDs: []string{flagged, plain}, NSFW: map[string]bool{flagged: true}},
			},
			walks: map[string]PostWalk{
				host: {ActorIDs: []string{flagged}, NSFW: map[string]bool{flagged: true}},
			},
			want: []listedCandidate{
				{actorID: flagged, host: host, discovered: true},
				{actorID: plain, host: host},
			},
			wantCounts:    map[string]int{},
			wantDiscovers: []string{flagged},
		},
		{
			name: "only the host with the switch skips",
			list: &FollowList{Instances: []InstanceEntry{{Host: host, SkipNSFW: true}, {Host: ml}}},
			listings: map[string]CommunityListing{
				host: {ActorIDs: []string{flagged, plain}, NSFW: map[string]bool{flagged: true}},
				ml:   {ActorIDs: []string{otherID}, NSFW: map[string]bool{otherID: true}},
			},
			walks: map[string]PostWalk{
				ml: {ActorIDs: []string{otherID}, NSFW: map[string]bool{otherID: true}},
			},
			want: []listedCandidate{
				{actorID: otherID, host: ml, discovered: true},
				{actorID: plain, host: host, skipNSFW: true},
			},
			wantCounts:    map[string]int{host: 1},
			wantDiscovers: []string{otherID},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reconciler, err := NewFollowReconciler(FollowReconcilerOptions{
				Admin: &Admin{}, Path: "communities.yaml", Backfill: &recordingBackfill{},
				Lister: scriptedLister{tc.listings}, Posts: scriptedPostReader{tc.walks}, Budget: unlimitedBudget(t),
				IDWalks: noIDWalks{}, IDReader: noIDReader{}, OriginStats: noOriginStats{},
			})
			require.NoError(t, err)
			ctx := context.Background()
			listings, err := reconciler.listInstances(ctx, tc.list.Instances)
			require.NoError(t, err)
			require.NoError(t, reconciler.walkPosts(ctx, tc.list.Instances))

			candidates, counts := reconciler.listedCandidates(tc.list, listings, map[string]struct{}{})

			assert.Equal(t, tc.want, candidates, "candidates")
			for countedHost, want := range tc.wantCounts {
				assert.Equal(t, want, counts[countedHost], "NSFW-skipped count of %s", countedHost)
			}
			for _, listed := range tc.list.Instances {
				if _, counted := tc.wantCounts[listed.Host]; !counted {
					assert.Zero(t, counts[listed.Host], "no NSFW-skipped count for %s", listed.Host)
				}
			}
			discovered := slices.Collect(maps.Keys(reconciler.discovered))
			assert.ElementsMatch(t, tc.wantDiscovers, discovered, "what stays in discovered")
		})
	}
}

// TestSweepResult_NSFWSkippedJSON: the admin reconcile response always carries
// nsfw_skipped as an object, {} when nothing was skipped, never null or absent.
// The empty row is the result a sweep starts from: one that stops at a broken
// file returns it untouched, with no database behind the reconciler.
func TestSweepResult_NSFWSkippedJSON(t *testing.T) {
	reconciler, err := NewFollowReconciler(FollowReconcilerOptions{
		Admin: &Admin{}, Path: writeFollowList(t, "communities: [\n"), Backfill: &recordingBackfill{},
		Lister: noCommunitiesLister{}, Posts: noPostsReader{}, Budget: unlimitedBudget(t),
		IDWalks: noIDWalks{}, IDReader: noIDReader{}, OriginStats: noOriginStats{},
	})
	require.NoError(t, err)
	started, err := reconciler.Sweep(context.Background())
	require.Error(t, err, "the broken file stops the sweep before any store read")

	for _, tc := range []struct {
		name   string
		result SweepResult
		want   string
	}{
		{"populated", SweepResult{NSFWSkipped: map[string]int{"a.example": 2}}, `{"a.example":2}`},
		{"empty", started, `{}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := json.Marshal(tc.result)
			require.NoError(t, err)
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(encoded, &fields))
			require.Contains(t, fields, "nsfw_skipped", "in %s", encoded)
			assert.JSONEq(t, tc.want, string(fields["nsfw_skipped"]))
		})
	}
}
