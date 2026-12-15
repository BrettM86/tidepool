package materialize

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/repo"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// errStatsClear is the injected failure of the scrub's first written_* clear.
var errStatsClear = stderrors.New("written stats clear unavailable")

// clearProbe is what the database held at the first ClearWritten or
// ClearWrittenTx call, read on the harness database outside the call's tx.
type clearProbe struct {
	profileDeletedAt sql.NullTime
	consentState     string
}

// probedOriginStats wraps the harness's CommunityOriginStats: at the first
// ClearWritten/ClearWrittenTx call it records the community's profile mapping
// deleted_at and consent_state, and fails that call when failFirst is set.
// Later calls pass through.
type probedOriginStats struct {
	store.CommunityOriginStats
	database  *sql.DB
	failFirst bool
	// beforeRecordWritten, when set, runs inside RecordWrittenTx: the stats
	// writer's commit has passed its eligibility check and holds the commit
	// lock, and has not committed.
	beforeRecordWritten func(ctx context.Context)

	mu     sync.Mutex
	calls  int
	probed *clearProbe
}

func (p *probedOriginStats) firstCall(ctx context.Context, communityDID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	if p.calls != 1 {
		return nil
	}
	probe := &clearProbe{}
	if err := p.database.QueryRowContext(ctx, `
		SELECT deleted_at FROM ap_objects
		WHERE did = $1 AND collection = 'social.coves.community.profile' AND rkey = 'self'`,
		communityDID).Scan(&probe.profileDeletedAt); err != nil {
		return err
	}
	if err := p.database.QueryRowContext(ctx,
		`SELECT consent_state FROM bridged_actors WHERE did = $1`, communityDID).Scan(&probe.consentState); err != nil {
		return err
	}
	p.probed = probe
	if p.failFirst {
		return errStatsClear
	}
	return nil
}

func (p *probedOriginStats) ClearWrittenTx(ctx context.Context, tx *sql.Tx, communityDID string) error {
	if err := p.firstCall(ctx, communityDID); err != nil {
		return err
	}
	return p.CommunityOriginStats.ClearWrittenTx(ctx, tx, communityDID)
}

func (p *probedOriginStats) ClearWritten(ctx context.Context, communityDID string) error {
	if err := p.firstCall(ctx, communityDID); err != nil {
		return err
	}
	return p.CommunityOriginStats.ClearWritten(ctx, communityDID)
}

func (p *probedOriginStats) RecordWrittenTx(ctx context.Context, tx *sql.Tx, communityDID string, counts store.OriginCounts, writtenAt time.Time) error {
	if p.beforeRecordWritten != nil {
		p.beforeRecordWritten(ctx)
	}
	return p.CommunityOriginStats.RecordWrittenTx(ctx, tx, communityDID, counts, writtenAt)
}

func (p *probedOriginStats) probe() *clearProbe {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.probed
}

// statsScrubFixture is a materialized fixture community with an observation
// row, served from a Group document the test can change.
type statsScrubFixture struct {
	h     *harness
	stats *probedOriginStats
	did   string

	mu      sync.Mutex
	summary string
	name    string
}

func (f *statsScrubFixture) serve(summary, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.summary, f.name = summary, name
}

// newStatsScrubFixture builds a harness whose OriginStats is a probe (failing
// its first clear when failFirstClear), materializes the fixture community
// and stores one observation of it.
func newStatsScrubFixture(t *testing.T, failFirstClear bool) *statsScrubFixture {
	t.Helper()
	ctx := context.Background()
	database := testutil.DB(t)
	f := &statsScrubFixture{name: "statsfixture"}
	f.stats = &probedOriginStats{database: database, failFirst: failFirstClear}
	f.h = newHarness(t, func(options *Options) {
		f.stats.CommunityOriginStats = options.OriginStats
		options.OriginStats = f.stats
	})
	testutil.TruncateIfExists(t, database, "community_origin_stats")
	f.h.mux.HandleFunc("GET /c/statsfixture", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		extra := map[string]any{"summary": f.summary, "name": f.name}
		f.mu.Unlock()
		w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
		body, _ := json.Marshal(group(communityStatsGroupIRI, "statsfixture", extra))
		_, _ = w.Write(body)
	})
	community, err := f.h.m.EnsureCommunity(ctx, &ap.Object{ID: communityStatsGroupIRI})
	require.NoError(t, err)
	f.did = community.DID
	require.NoError(t, store.NewCommunityOriginStats(database).UpsertObservations(ctx, communityStatsObservedAt,
		map[string]store.OriginCounts{communityStatsGroupIRI: {Subscribers: 40}}))
	return f
}

// putStatsRecord writes a bridgedStats/self record into the community repo
// directly (not through the writer) and returns its CID.
func (f *statsScrubFixture) putStatsRecord(t *testing.T) string {
	t.Helper()
	result, err := f.h.manager.PutRecord(context.Background(), f.did, CollectionCommunityBridgedStats, "self", map[string]any{
		"$type":       CollectionCommunityBridgedStats,
		"subscribers": int64(40),
		"asOf":        "2026-12-10T08:30:00Z",
	})
	require.NoError(t, err)
	return result.RecordCID
}

// seedWritten sets every written_* column of the community's row.
func (f *statsScrubFixture) seedWritten(t *testing.T) {
	t.Helper()
	_, err := testutil.DB(t).Exec(`
		UPDATE community_origin_stats SET written_subscribers = 40, written_posts = 5,
			written_comments = 6, written_active_users_month = 7, written_at = '2026-12-10T09:00:00Z'
		WHERE community_did = $1`, f.did)
	require.NoError(t, err)
}

func (f *statsScrubFixture) consentState(t *testing.T) string {
	t.Helper()
	var consent string
	require.NoError(t, testutil.DB(t).QueryRow(
		`SELECT consent_state FROM bridged_actors WHERE did = $1`, f.did).Scan(&consent))
	return consent
}

func (f *statsScrubFixture) requireStatsRecordAbsent(t *testing.T) {
	t.Helper()
	_, _, err := f.h.manager.GetRecord(context.Background(), f.did, CollectionCommunityBridgedStats, "self")
	assert.True(t, errors.IsNotFound(err), "bridgedStats/self is deleted from the community repo, got %v", err)
}

// Every path that scrubs a community deletes its bridgedStats record and
// clears written_*. The delete runs after the profile mapping is no longer
// live and before the terminal consent state.
func TestCommunityScrub_DeletesTheStatsRecord(t *testing.T) {
	for _, tc := range []struct {
		name string
		// scrub runs the scrub path under test.
		scrub func(t *testing.T, f *statsScrubFixture) error
		// consentAtClear is consent_state at the first written_* clear.
		consentAtClear string
		wantConsent    string
	}{
		{
			name: "SuppressActor",
			scrub: func(t *testing.T, f *statsScrubFixture) error {
				return f.h.m.SuppressActor(context.Background(), communityStatsGroupIRI)
			},
			consentAtClear: string(store.ConsentStateOK),
			wantConsent:    string(store.ConsentStateNoBridge),
		},
		{
			name: "DeleteActor",
			scrub: func(t *testing.T, f *statsScrubFixture) error {
				return f.h.m.DeleteActor(context.Background(), communityStatsGroupIRI)
			},
			consentAtClear: string(store.ConsentStateOK),
			wantConsent:    string(store.ConsentStateDeleted),
		},
		{
			// An opt-out whose scrub left the profile and stats record behind
			// after the nobridge flip committed: the next touch of the Group
			// takes the NoBridge branch, which scrubs the listed records.
			name: "NoBridge retry",
			scrub: func(t *testing.T, f *statsScrubFixture) error {
				_, err := testutil.DB(t).Exec(
					`UPDATE bridged_actors SET consent_state = 'nobridge' WHERE did = $1`, f.did)
				require.NoError(t, err)
				f.serve("please #nobridge", "statsfixture")
				_, err = f.h.m.RefreshCommunity(context.Background(), &ap.Object{ID: communityStatsGroupIRI})
				require.True(t, IsSkip(err), "the opted-out Group is skipped, got %v", err)
				return nil
			},
			consentAtClear: string(store.ConsentStateNoBridge),
			wantConsent:    string(store.ConsentStateNoBridge),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newStatsScrubFixture(t, false)
			f.putStatsRecord(t)
			f.seedWritten(t)

			require.NoError(t, tc.scrub(t, f))

			f.requireStatsRecordAbsent(t)
			assert.Equal(t, writtenStats{}, readWrittenStats(t, f.did), "every written_* column is NULL")
			assert.Equal(t, tc.wantConsent, f.consentState(t))
			probe := f.stats.probe()
			require.NotNil(t, probe, "the scrub clears written_* through OriginStats")
			assert.True(t, probe.profileDeletedAt.Valid,
				"the stats delete runs after the profile mapping is no longer live")
			assert.Equal(t, tc.consentAtClear, probe.consentState,
				"the stats delete runs before the terminal consent state is committed")
		})
	}
}

// A failed stats delete fails the scrub before the consent flip, so the
// scrub stays retryable; the retry deletes the record.
func TestCommunityScrub_AFailedStatsDeleteIsRetried(t *testing.T) {
	f := newStatsScrubFixture(t, true)
	recordCID := f.putStatsRecord(t)
	f.seedWritten(t)
	ctx := context.Background()

	err := f.h.m.SuppressActor(ctx, communityStatsGroupIRI)
	require.ErrorIs(t, err, errStatsClear, "the first scrub fails on its stats delete")
	assert.Equal(t, string(store.ConsentStateOK), f.consentState(t), "consent is not flipped by a failed scrub")
	_, gotCID, err := f.h.manager.GetRecord(ctx, f.did, CollectionCommunityBridgedStats, "self")
	require.NoError(t, err, "the record survives the failed delete")
	assert.Equal(t, recordCID, gotCID)

	require.NoError(t, f.h.m.SuppressActor(ctx, communityStatsGroupIRI), "the retry completes")
	f.requireStatsRecordAbsent(t)
	assert.Equal(t, writtenStats{}, readWrittenStats(t, f.did), "every written_* column is NULL")
	assert.Equal(t, string(store.ConsentStateNoBridge), f.consentState(t))
}

// With no stats record in the repo the scrub makes no bridgedStats commit
// and still clears written_*.
func TestCommunityScrub_NoStatsRecordStillClearsWritten(t *testing.T) {
	f := newStatsScrubFixture(t, false)
	f.seedWritten(t)
	eventsBefore := statsEventCount(f.h, f.did)

	require.NoError(t, f.h.m.SuppressActor(context.Background(), communityStatsGroupIRI))

	assert.Equal(t, eventsBefore, statsEventCount(f.h, f.did), "no bridgedStats op on the firehose")
	assert.Equal(t, writtenStats{}, readWrittenStats(t, f.did), "every written_* column is NULL")
}

// The stats delete runs under the commit lock, so it cannot miss a first
// stats write that passed its eligibility check before the scrub and commits
// after the scrub could have read an empty repo: the delete waits for that
// commit, then deletes the record it put and clears written_*.
func TestCommunityScrub_DeletesAStatsRecordWrittenDuringTheScrub(t *testing.T) {
	ctx := context.Background()
	f := newStatsScrubFixture(t, false)
	writerPaused := make(chan struct{})
	releaseWriter := make(chan struct{})
	f.stats.beforeRecordWritten = func(context.Context) {
		close(writerPaused)
		<-releaseWriter
	}
	due := store.DueOriginStats{CommunityDID: f.did, Counts: store.OriginCounts{Subscribers: 41}, ObservedAt: communityStatsObservedAt}
	type writeOutcome struct {
		result *repo.CommitResult
		err    error
	}
	written := make(chan writeOutcome, 1)
	go func() {
		result, err := f.h.m.WriteCommunityStats(ctx, due)
		written <- writeOutcome{result, err}
	}()
	select {
	case <-writerPaused:
	case <-time.After(10 * time.Second):
		t.Fatal("the stats write never reached RecordWrittenTx")
	}

	scrubbed := make(chan error, 1)
	go func() { scrubbed <- f.h.m.deleteCommunityStats(ctx, f.did) }()
	// A scrub that does not wait for the commit lock returns here; one that
	// waits is still blocked when the writer is released.
	var scrubErr error
	scrubDone := false
	select {
	case scrubErr = <-scrubbed:
		scrubDone = true
	case <-time.After(500 * time.Millisecond):
	}
	close(releaseWriter)
	outcome := <-written
	require.NoError(t, outcome.err)
	require.NotNil(t, outcome.result)
	require.False(t, outcome.result.NoOp, "the stats write committed a record")
	if !scrubDone {
		scrubErr = <-scrubbed
	}
	require.NoError(t, scrubErr)

	var ops []repo.OpAction
	for _, event := range f.h.firehoseEvents() {
		if event.DID != f.did {
			continue
		}
		for _, op := range event.Ops {
			if strings.HasPrefix(op.Path, CollectionCommunityBridgedStats+"/") {
				ops = append(ops, op.Action)
			}
		}
	}
	assert.Equal(t, []repo.OpAction{repo.OpActionCreate, repo.OpActionDelete}, ops, "the write's record existed and the scrub deleted it")
	f.requireStatsRecordAbsent(t)
	assert.Equal(t, writtenStats{}, readWrittenStats(t, f.did), "every written_* column is NULL")
}

// Deleting the stats record when the repo has none makes no repo commit:
// the head and rev are unchanged and nothing reaches the firehose; written_*
// are still cleared.
func TestDeleteCommunityStats_NoRecordMakesNoCommit(t *testing.T) {
	ctx := context.Background()
	f := newStatsScrubFixture(t, false)
	f.seedWritten(t)
	headBefore, revBefore, err := f.h.manager.Head(ctx, f.did)
	require.NoError(t, err)
	eventsBefore := len(f.h.firehoseEvents())

	require.NoError(t, f.h.m.deleteCommunityStats(ctx, f.did))

	headAfter, revAfter, err := f.h.manager.Head(ctx, f.did)
	require.NoError(t, err)
	assert.Equal(t, headBefore, headAfter, "no new commit")
	assert.Equal(t, revBefore, revAfter, "no new rev")
	assert.Equal(t, eventsBefore, len(f.h.firehoseEvents()), "nothing on the firehose")
	assert.Equal(t, writtenStats{}, readWrittenStats(t, f.did), "every written_* column is NULL")
}

// Rebuilding the profile from a changed Group document leaves the stats
// record and written_* alone.
func TestCommunityProfileRebuild_LeavesTheStatsRecord(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		rebuild func(t *testing.T, f *statsScrubFixture) error
	}{
		{name: "RefreshCommunity", rebuild: func(t *testing.T, f *statsScrubFixture) error {
			_, err := f.h.m.RefreshCommunity(ctx, &ap.Object{ID: communityStatsGroupIRI})
			return err
		}},
		{name: "EnsureCommunityWithDocument on a stale profile", rebuild: func(t *testing.T, f *statsScrubFixture) error {
			_, err := testutil.DB(t).Exec(`UPDATE bridged_actors SET profile_synced_at = NULL WHERE did = $1`, f.did)
			require.NoError(t, err)
			doc := mustObject(t, group(communityStatsGroupIRI, "statsfixture",
				map[string]any{"summary": "a new summary", "name": "Renamed"}))
			_, err = f.h.m.EnsureCommunityWithDocument(ctx, communityStatsGroupIRI, doc)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newStatsScrubFixture(t, false)
			recordCID := f.putStatsRecord(t)
			f.seedWritten(t)
			writtenBefore := readWrittenStats(t, f.did)
			_, profileCIDBefore, err := f.h.manager.GetRecord(ctx, f.did, CollectionCommunityProfile, ProfileRKey)
			require.NoError(t, err)

			f.serve("a new summary", "Renamed")
			require.NoError(t, tc.rebuild(t, f))

			_, profileCIDAfter, err := f.h.manager.GetRecord(ctx, f.did, CollectionCommunityProfile, ProfileRKey)
			require.NoError(t, err)
			require.NotEqual(t, profileCIDBefore, profileCIDAfter, "the profile was rebuilt from the changed Group")
			_, gotCID, err := f.h.manager.GetRecord(ctx, f.did, CollectionCommunityBridgedStats, "self")
			require.NoError(t, err, "the stats record survives the profile rebuild")
			assert.Equal(t, recordCID, gotCID, "the stats record is unchanged")
			assert.Equal(t, writtenBefore, readWrittenStats(t, f.did), "written_* are unchanged")
		})
	}
}
