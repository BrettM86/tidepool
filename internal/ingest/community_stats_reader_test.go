package ingest

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/hostgate"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// The tests below pin the daily single-community reader
// (docs/PRD_COMMUNITY_STATS.md, "Reading the counts", "A bridged community
// is not always in a listing"): each pass reads every eligible community once
// through the host gate; a read that was sent and failed is stored as
// an attempt and retried the next day; a gate refusal is not an attempt.

// statsReaderStart is the first pass's time in the reader tests.
var statsReaderStart = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

// statsReaderCID is the profile mapping's CID the reader tests seed.
const statsReaderCID = "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqrsqxi3jgxte"

// readerClock is the reader's (and the gate's hold) clock, set by the test.
type readerClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *readerClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *readerClock) Set(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = now
}

// readerRig is the real observation store over the test database with the
// bridged Groups a test seeds.
type readerRig struct {
	db    *sql.DB
	stats store.CommunityOriginStats
	clock *readerClock
	logs  *syncBuffer
}

func newReaderRig(t *testing.T) *readerRig {
	t.Helper()
	database := testutil.DB(t)
	testutil.Truncate(t, database, "community_origin_stats", "communities", "ap_objects", "bridged_actors")
	return &readerRig{
		db:    database,
		stats: store.NewCommunityOriginStats(database),
		clock: &readerClock{now: statsReaderStart},
		logs:  &syncBuffer{},
	}
}

// seedEligible makes actorID an eligible bridged Group under did: consent ok
// and a live profile mapping, with no follow and no observation.
func (r *readerRig) seedEligible(t *testing.T, actorID, did string) {
	t.Helper()
	ctx := context.Background()
	_, err := store.NewBridgedActors(r.db).UpsertActor(ctx, store.BridgedActor{
		APActorID: actorID, ActorType: store.ActorTypeGroup, DID: did,
		ConsentState: store.ConsentStateOK, SigningKeyEncrypted: []byte("fixture-key"),
	})
	require.NoError(t, err)
	_, err = r.db.ExecContext(ctx, `
		INSERT INTO ap_objects (ap_id, ap_type, origin_instance, did, collection, rkey, at_uri, cid)
		VALUES ($1, 'Group', $2, $3, 'social.coves.community.profile', 'self', $4, $5)`,
		actorID, strings.Split(strings.TrimPrefix(actorID, "https://"), "/")[0], did,
		"at://"+did+"/social.coves.community.profile/self", statsReaderCID)
	require.NoError(t, err)
}

// newReader is a fresh reader over the rig's store and clock with reader
// and a one-minute interval; its log lines go to the rig's buffer.
func (r *readerRig) newReader(t *testing.T, reader CommunityReader) *CommunityStatsReader {
	t.Helper()
	statsReader, err := NewCommunityStatsReader(CommunityStatsReaderOptions{
		Stats: r.stats, Reader: reader, Interval: time.Minute, Now: r.clock.Now,
		Logger: slog.New(slog.NewJSONHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	require.NoError(t, err)
	return statsReader
}

// pass runs one pass of reader at now.
func (r *readerRig) pass(t *testing.T, reader *CommunityStatsReader, now time.Time) {
	t.Helper()
	r.clock.Set(now)
	require.NoError(t, reader.Pass(context.Background()))
}

// readStatsRow is one community_origin_stats row with its attempt column.
type readStatsRow struct {
	exists        bool
	subscribers   sql.NullInt64
	posts         sql.NullInt64
	observedAt    sql.NullTime
	readAttempted sql.NullTime
}

func (r *readerRig) row(t *testing.T, did string) readStatsRow {
	t.Helper()
	var row readStatsRow
	err := r.db.QueryRowContext(context.Background(), `
		SELECT subscribers, posts, observed_at, read_attempted_at
		FROM community_origin_stats WHERE community_did = $1`, did).
		Scan(&row.subscribers, &row.posts, &row.observedAt, &row.readAttempted)
	if stderrors.Is(err, sql.ErrNoRows) {
		return row
	}
	require.NoError(t, err, "the row of %s", did)
	row.exists = true
	return row
}

// requireObserved checks that did's row holds subscribers observed at, with
// no attempt.
func (r *readerRig) requireObserved(t *testing.T, did string, subscribers int64, at time.Time) {
	t.Helper()
	row := r.row(t, did)
	require.True(t, row.exists, "%s has an observation row", did)
	assert.Equal(t, sql.NullInt64{Int64: subscribers, Valid: true}, row.subscribers, "%s subscribers", did)
	assert.True(t, row.observedAt.Valid && row.observedAt.Time.Equal(at), "%s observed_at %v, want %v", did, row.observedAt, at)
	assert.False(t, row.readAttempted.Valid, "%s read_attempted_at %v, want NULL", did, row.readAttempted)
}

// readOutcome is one scripted read's answer.
type readOutcome struct {
	counts store.OriginCounts
	err    error
}

// scriptedCommunityReader answers each read from its script by actor id, or
// by host when the actor id has no entry, and records the actor ids it was
// asked for since the last take.
type scriptedCommunityReader struct {
	mu     sync.Mutex
	byID   map[string]readOutcome
	byHost map[string]readOutcome
	reads  []string
}

func (s *scriptedCommunityReader) ReadCommunity(_ context.Context, community store.StatsReadCommunity) (store.OriginCounts, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads = append(s.reads, community.ActorID)
	outcome, ok := s.byID[community.ActorID]
	if !ok {
		outcome, ok = s.byHost[community.Host]
	}
	if !ok {
		return store.OriginCounts{}, fmt.Errorf("no scripted read for %s", community.ActorID)
	}
	return outcome.counts, outcome.err
}

// script sets the answers of the next passes.
func (s *scriptedCommunityReader) script(byID map[string]readOutcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byID = byID
}

// take returns the actor ids read since the last take.
func (s *scriptedCommunityReader) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	reads := s.reads
	s.reads = nil
	return reads
}

// A read that reached the host and failed stores only its attempt time and
// is retried no sooner than a day later, across a restart; a successful read
// stores the counts and is read again once its observation is a day old.
func TestCommunityStatsReader_FailedReadIsRetriedTheNextDay(t *testing.T) {
	const (
		xID  = "https://lemmy.test/c/x-fails"
		xDID = "did:plc:reader00000000000000000x"
		yID  = "https://lemmy.test/c/y-reads"
		yDID = "did:plc:reader00000000000000000y"
	)
	rig := newReaderRig(t)
	rig.seedEligible(t, xID, xDID)
	rig.seedEligible(t, yID, yDID)
	reads := &scriptedCommunityReader{}
	reader := rig.newReader(t, reads)
	failing := readOutcome{err: stderrors.New("answered 502")}

	// T: X fails, Y is observed.
	reads.script(map[string]readOutcome{xID: failing, yID: {counts: store.OriginCounts{Subscribers: 30, Posts: countOf(4)}}})
	rig.pass(t, reader, statsReaderStart)
	require.ElementsMatch(t, []string{xID, yID}, reads.take(), "the first pass reads both")
	rig.requireObserved(t, yDID, 30, statsReaderStart)
	assert.Equal(t, sql.NullInt64{Int64: 4, Valid: true}, rig.row(t, yDID).posts, "Y posts")
	x := rig.row(t, xDID)
	require.True(t, x.exists, "X's attempt is stored")
	assert.True(t, x.readAttempted.Valid && x.readAttempted.Time.Equal(statsReaderStart),
		"X read_attempted_at %v, want %v", x.readAttempted, statsReaderStart)
	assert.False(t, x.subscribers.Valid, "X has no subscribers")
	assert.False(t, x.observedAt.Valid, "X has no observed_at")
	assert.True(t, strings.Contains(rig.logs.String(), xID) || strings.Contains(rig.logs.String(), xDID),
		"the failed read is logged naming X: %s", rig.logs.String())

	// T+1m, and T+23h59m after a restart: nothing is read.
	rig.pass(t, reader, statsReaderStart.Add(time.Minute))
	assert.Empty(t, reads.take(), "a pass a minute later reads neither")
	restarted := rig.newReader(t, reads)
	rig.pass(t, restarted, statsReaderStart.Add(23*time.Hour+59*time.Minute))
	assert.Empty(t, reads.take(), "a restarted reader at T+23h59m reads neither")

	// T+24h: both are read again; X fails again.
	reads.script(map[string]readOutcome{xID: failing, yID: {counts: store.OriginCounts{Subscribers: 31}}})
	rig.pass(t, restarted, statsReaderStart.Add(24*time.Hour))
	require.ElementsMatch(t, []string{xID, yID}, reads.take(), "at T+24h both are read")
	rig.requireObserved(t, yDID, 31, statsReaderStart.Add(24*time.Hour))
	x = rig.row(t, xDID)
	assert.True(t, x.readAttempted.Valid && x.readAttempted.Time.Equal(statsReaderStart.Add(24*time.Hour)),
		"X read_attempted_at %v, want %v", x.readAttempted, statsReaderStart.Add(24*time.Hour))

	// T+47h59m: nothing; T+48h: X is read and observed.
	rig.pass(t, restarted, statsReaderStart.Add(47*time.Hour+59*time.Minute))
	assert.Empty(t, reads.take(), "X's retry is not before T+48h")
	reads.script(map[string]readOutcome{
		xID: {counts: store.OriginCounts{Subscribers: 12}},
		yID: {counts: store.OriginCounts{Subscribers: 32}},
	})
	rig.pass(t, restarted, statsReaderStart.Add(48*time.Hour))
	require.ElementsMatch(t, []string{xID, yID}, reads.take(), "at T+48h both are read")
	rig.requireObserved(t, xDID, 12, statsReaderStart.Add(48*time.Hour))
}

// A gate refusal is not an attempt: the refused community stays eligible
// with no row, the pass reads no other community on that host, and other
// hosts are still read.
func TestCommunityStatsReader_GateRefusalSkipsTheHostWithoutAnAttempt(t *testing.T) {
	const (
		a1ID  = "https://a.test/c/one"
		a1DID = "did:plc:reader0000000000000000a1"
		a2ID  = "https://a.test/c/two"
		a2DID = "did:plc:reader0000000000000000a2"
		b1ID  = "https://b.test/c/one"
		b1DID = "did:plc:reader0000000000000000b1"
	)
	rig := newReaderRig(t)
	rig.seedEligible(t, a1ID, a1DID)
	rig.seedEligible(t, a2ID, a2DID)
	rig.seedEligible(t, b1ID, b1DID)
	reads := &scriptedCommunityReader{
		byID: map[string]readOutcome{b1ID: {counts: store.OriginCounts{Subscribers: 21}}},
		byHost: map[string]readOutcome{"a.test": {err: fmt.Errorf("wait on the host limiter: %w",
			&hostgate.RetryAtError{Host: "a.test", At: statsReaderStart.Add(time.Hour), Reason: hostgate.ReasonRateLimited})}},
	}

	rig.pass(t, rig.newReader(t, reads), statsReaderStart)

	var aReads, bReads int
	for _, actorID := range reads.take() {
		switch actorID {
		case a1ID, a2ID:
			aReads++
		case b1ID:
			bReads++
		}
	}
	assert.Equal(t, 1, aReads, "after the refusal no other a.test community is read")
	assert.Equal(t, 1, bReads, "b.test is still read")
	rig.requireObserved(t, b1DID, 21, statsReaderStart)
	assert.False(t, rig.row(t, a1DID).exists, "a refused community has no attempt row")
	assert.False(t, rig.row(t, a2DID).exists, "an unread a.test community has no row")
}

// A host that answers 429 is not asked again this pass: the community that
// got the 429 is stored as an attempt (the read reached the host), the rest
// of that host's communities stay owed with no row, and other hosts are
// still read.
func TestCommunityStatsReader_TooManyRequestsSkipsTheHost(t *testing.T) {
	const (
		a1ID  = "https://a.test/c/one"
		a1DID = "did:plc:reader0000000000000000a1"
		a2ID  = "https://a.test/c/two"
		a2DID = "did:plc:reader0000000000000000a2"
		b1ID  = "https://b.test/c/one"
		b1DID = "did:plc:reader0000000000000000b1"
	)
	rig := newReaderRig(t)
	rig.seedEligible(t, a1ID, a1DID)
	rig.seedEligible(t, a2ID, a2DID)
	rig.seedEligible(t, b1ID, b1DID)
	reads := &scriptedCommunityReader{
		byID: map[string]readOutcome{b1ID: {counts: store.OriginCounts{Subscribers: 21}}},
		byHost: map[string]readOutcome{"a.test": {err: fmt.Errorf("ingest: read community: %w",
			statusError(http.StatusTooManyRequests, []byte(`{"error":"rate_limit_error"}`)))}},
	}

	rig.pass(t, rig.newReader(t, reads), statsReaderStart)

	var aReads []string
	for _, actorID := range reads.take() {
		if actorID == a1ID || actorID == a2ID {
			aReads = append(aReads, actorID)
		}
	}
	require.Len(t, aReads, 1, "after a 429 no other a.test community is read")
	rig.requireObserved(t, b1DID, 21, statsReaderStart)
	readDID, unreadDID := a1DID, a2DID
	if aReads[0] == a2ID {
		readDID, unreadDID = a2DID, a1DID
	}
	read := rig.row(t, readDID)
	assert.True(t, read.readAttempted.Valid && read.readAttempted.Time.Equal(statsReaderStart),
		"the community that got the 429 has its attempt stored: %+v", read)
	assert.False(t, rig.row(t, unreadDID).exists, "the unread a.test community has no row")
}

// The pass skips a refused host under every spelling of it: a community
// whose actor id names the host with a trailing dot and the default port is
// not read after its host refused, whether by the gate or by a 429.
func TestCommunityStatsReader_RefusedHostIsSkippedUnderEverySpelling(t *testing.T) {
	const (
		a1ID  = "https://a.test/c/one"
		a1DID = "did:plc:reader0000000000000000a1"
		a2ID  = "https://a.test.:443/c/two"
		a2DID = "did:plc:reader0000000000000000a2"
	)
	for _, tc := range []struct {
		name    string
		refusal error
	}{
		{"gate refusal", fmt.Errorf("wait on the host limiter: %w",
			&hostgate.RetryAtError{Host: "a.test", At: statsReaderStart.Add(time.Hour), Reason: hostgate.ReasonRateLimited})},
		{"429", fmt.Errorf("ingest: read community: %w",
			statusError(http.StatusTooManyRequests, []byte(`{"error":"rate_limit_error"}`)))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newReaderRig(t)
			rig.seedEligible(t, a1ID, a1DID)
			rig.seedEligible(t, a2ID, a2DID)
			reads := &scriptedCommunityReader{byID: map[string]readOutcome{
				a1ID: {err: tc.refusal},
				a2ID: {counts: store.OriginCounts{Subscribers: 5}},
			}}

			rig.pass(t, rig.newReader(t, reads), statsReaderStart)

			assert.Equal(t, []string{a1ID}, reads.take(), "a.test.:443 is a.test, refused this pass")
			assert.False(t, rig.row(t, a2DID).exists, "the unread community has no row")
		})
	}
}

// listingDuringPassReader answers every read and, on the first, stores an
// observation of other as the follow-list listing would mid-pass.
type listingDuringPassReader struct {
	scriptedCommunityReader
	stats store.CommunityOriginStats
	at    time.Time
	other string
	once  sync.Once
}

func (l *listingDuringPassReader) ReadCommunity(ctx context.Context, community store.StatsReadCommunity) (store.OriginCounts, error) {
	var err error
	l.once.Do(func() {
		err = l.stats.UpsertObservations(ctx, l.at, map[string]store.OriginCounts{l.other: {Subscribers: 77}})
	})
	if err != nil {
		return store.OriginCounts{}, err
	}
	return l.scriptedCommunityReader.ReadCommunity(ctx, community)
}

// A community observed after the pass selected it (here by the listing,
// while the pass read an earlier community) is not read: the pass rechecks
// each community just before reading it.
func TestCommunityStatsReader_RechecksEachCommunityBeforeReading(t *testing.T) {
	const (
		firstID  = "https://lemmy.test/c/first"
		firstDID = "did:plc:reader000000000000000aa1"
		laterID  = "https://lemmy.test/c/listed"
		laterDID = "did:plc:reader000000000000000bb2"
	)
	rig := newReaderRig(t)
	rig.seedEligible(t, firstID, firstDID)
	rig.seedEligible(t, laterID, laterDID)
	reads := &listingDuringPassReader{
		scriptedCommunityReader: scriptedCommunityReader{byHost: map[string]readOutcome{
			"lemmy.test": {counts: store.OriginCounts{Subscribers: 5}},
		}},
		stats: rig.stats, at: statsReaderStart, other: laterID,
	}

	rig.pass(t, rig.newReader(t, reads), statsReaderStart)

	assert.Equal(t, []string{firstID}, reads.take(), "the community the listing observed mid-pass is not read")
	rig.requireObserved(t, firstDID, 5, statsReaderStart)
	rig.requireObserved(t, laterDID, 77, statsReaderStart)
}

// Run's first pass waits one interval after start, so a deploy does not
// read every community before the follow-list listing has observed them.
func TestCommunityStatsReader_RunWaitsAnIntervalBeforeTheFirstPass(t *testing.T) {
	const interval = 300 * time.Millisecond
	blocking := &blockingCommunityReader{started: make(chan struct{}, 4), release: make(chan struct{})}
	reader, err := NewCommunityStatsReader(CommunityStatsReaderOptions{
		Stats: oneEligibleStats{}, Reader: blocking, Interval: interval, Now: time.Now,
		Logger: slog.New(slog.NewTextHandler(&syncBuffer{}, nil)),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	started := time.Now()
	go func() {
		reader.Run(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()

	select {
	case <-blocking.started:
		assert.GreaterOrEqual(t, time.Since(started), interval, "the first read started before one interval had passed")
	case <-time.After(5 * time.Second):
		t.Fatal("the first read never started")
	}
}

// oneEligibleStats is an observation store with one eligible community that
// stays eligible; it stores nothing.
type oneEligibleStats struct{ store.CommunityOriginStats }

func (oneEligibleStats) SelectReadEligible(context.Context, time.Time) ([]store.StatsReadCommunity, error) {
	return []store.StatsReadCommunity{{
		CommunityDID: "did:plc:reader000000000000blocked", ActorID: "https://lemmy.test/c/blocked",
		Host: "lemmy.test", Name: "blocked",
	}}, nil
}

func (oneEligibleStats) UpsertObservations(context.Context, time.Time, map[string]store.OriginCounts) error {
	return nil
}

func (oneEligibleStats) RecordReadAttempt(context.Context, string, time.Time) error { return nil }

func (oneEligibleStats) ReadOwed(context.Context, string, time.Time) (bool, error) { return true, nil }

// blockingCommunityReader blocks every read until released or cancelled and
// notes whether two reads were ever open at once.
type blockingCommunityReader struct {
	started chan struct{}
	release chan struct{}

	mu      sync.Mutex
	open    int
	overlap bool
}

func (b *blockingCommunityReader) ReadCommunity(ctx context.Context, _ store.StatsReadCommunity) (store.OriginCounts, error) {
	b.mu.Lock()
	b.open++
	if b.open > 1 {
		b.overlap = true
	}
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.open--
		b.mu.Unlock()
	}()
	b.started <- struct{}{}
	select {
	case <-b.release:
		return store.OriginCounts{Subscribers: 1}, nil
	case <-ctx.Done():
		return store.OriginCounts{}, ctx.Err()
	}
}

// Run's passes never overlap, however short the interval, and ctx's end
// stops it.
func TestCommunityStatsReader_RunPassesNeverOverlapAndStopOnCancel(t *testing.T) {
	blocking := &blockingCommunityReader{started: make(chan struct{}, 4), release: make(chan struct{})}
	reader, err := NewCommunityStatsReader(CommunityStatsReaderOptions{
		Stats: oneEligibleStats{}, Reader: blocking, Interval: time.Millisecond, Now: time.Now,
		Logger: slog.New(slog.NewTextHandler(&syncBuffer{}, nil)),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		reader.Run(ctx)
		close(done)
	}()

	select {
	case <-blocking.started:
	case <-done:
		t.Fatal("Run returned before its first read")
	case <-time.After(5 * time.Second):
		t.Fatal("the first read never started")
	}
	select {
	case <-blocking.started:
		t.Fatal("a second read started while the first was open")
	case <-time.After(100 * time.Millisecond):
	}
	blocking.release <- struct{}{}
	select {
	case <-blocking.started:
	case <-time.After(5 * time.Second):
		t.Fatal("no later pass read after the first finished")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after ctx was cancelled")
	}
	blocking.mu.Lock()
	defer blocking.mu.Unlock()
	assert.False(t, blocking.overlap, "two reads were open at once")
}

// A community on a host the gate holds is not read while the hold lasts: no
// request reaches the host and nothing is stored. Once the hold has ended the
// next pass reads it once and stores the served counts.
func TestCommunityStatsReader_GateHoldDefersTheRead(t *testing.T) {
	const (
		host    = "lemmy.test"
		actorID = "https://lemmy.test/c/statsread"
		did     = "did:plc:reader000000000000000held"
	)
	rig := newReaderRig(t)
	rig.seedEligible(t, actorID, did)
	holdEnd := statsReaderStart.Add(time.Hour)
	gate, err := hostgate.New(context.Background(), hostgate.Options{
		HoldNow: rig.clock.Now,
		Store:   hostgate.NewMemoryStore(hostgate.HostState{Host: host, FetchHoldUntil: holdEnd}),
	})
	require.NoError(t, err)
	body := strings.ReplaceAll(peerAPIFixture(t, "lemmy-0.19.20", "api_v3_community.json"), "http://lemmy/", "https://"+host+"/")
	peer := singleReadPeer(t, lemmyV3SingleRead, "statsread", http.StatusOK, body)
	limiter := ap.NewClient(ap.ClientOptions{
		HTTPClient: peer.client(), AllowPrivateAddresses: true,
		PerHostRPS: 100000, PerHostBurst: 100000, MaxAttempts: 1, Gate: gate,
	})
	lister, _ := newListerOverClient(t, peer.client(), LemmyListerOptions{Software: lemmy019Software, Limiter: limiter})
	reader := rig.newReader(t, lister)

	rig.pass(t, reader, statsReaderStart)

	assert.Empty(t, peer.recorded(), "no request reaches a held host")
	assert.False(t, rig.row(t, did).exists, "a held read stores nothing")

	afterHold := holdEnd.Add(time.Minute)
	rig.pass(t, reader, afterHold)

	requireOneSingleRead(t, peer, lemmyV3SingleRead, "https", host, "statsread")
	rig.requireObserved(t, did, 2, afterHold)
	row := rig.row(t, did)
	assert.Equal(t, sql.NullInt64{Int64: 3, Valid: true}, row.posts, "the served posts")
}

// hostOutcomeTransport answers each request by its host: a 5xx host answers
// 500, a refusing host's connection is refused, a timing-out host's request
// times out, and any other host serves name's Lemmy 0.19 single-community
// read. It counts the requests sent to each host.
type hostOutcomeTransport struct {
	mu       sync.Mutex
	requests map[string]int
}

// timeoutError is a transport timeout, as net/http reports one.
type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func (h *hostOutcomeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	h.mu.Lock()
	if h.requests == nil {
		h.requests = make(map[string]int)
	}
	h.requests[r.URL.Host]++
	h.mu.Unlock()
	answer := func(status int, body string) (*http.Response, error) {
		return &http.Response{
			StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}},
			Body: io.NopCloser(strings.NewReader(body)), Request: r,
		}, nil
	}
	switch r.URL.Host {
	case "fivexx.test":
		return answer(http.StatusInternalServerError, `{"error":"internal"}`)
	case "refused.test":
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	case "timeout.test":
		return nil, &net.OpError{Op: "read", Net: "tcp", Err: timeoutError{}}
	}
	name := r.URL.Query().Get("name")
	actorID := "https://" + r.URL.Host + "/c/" + name
	return answer(http.StatusOK, lemmyV3SingleRead.body(name, actorID, lemmyV3SingleRead.counts("8", "2", "3", "1")))
}

func (h *hostOutcomeTransport) count(host string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.requests[host]
}

// A host whose answer is a 5xx, or that cannot be reached (connection
// refused, timeout), gets one request per pass: the community that was tried
// is stored as an attempt, so the next pass starts with another one, and the
// host's other communities stay owed with no row. Other hosts are still read.
func TestCommunityStatsReader_UnreachableOrFailingHostGetsOneRequestPerPass(t *testing.T) {
	const okID, okDID = "https://ok.test/c/one", "did:plc:reader00000000000000ok1"
	failing := []string{"fivexx.test", "refused.test", "timeout.test"}
	rig := newReaderRig(t)
	rig.seedEligible(t, okID, okDID)
	dids := make(map[string][2]string)
	for index, host := range failing {
		first := fmt.Sprintf("did:plc:reader000000000000000%c1", 'a'+index)
		second := fmt.Sprintf("did:plc:reader000000000000000%c2", 'a'+index)
		rig.seedEligible(t, "https://"+host+"/c/one", first)
		rig.seedEligible(t, "https://"+host+"/c/two", second)
		dids[host] = [2]string{first, second}
	}
	transport := &hostOutcomeTransport{}
	lister, _ := newListerOverClient(t, &http.Client{Transport: transport}, LemmyListerOptions{Software: lemmy019Software})

	rig.pass(t, rig.newReader(t, lister), statsReaderStart)

	rig.requireObserved(t, okDID, 8, statsReaderStart)
	for _, host := range failing {
		assert.Equal(t, 1, transport.count(host), "%s gets one request this pass", host)
		first, second := rig.row(t, dids[host][0]), rig.row(t, dids[host][1])
		attempted, unread := first, second
		if second.exists {
			attempted, unread = second, first
		}
		assert.True(t, attempted.readAttempted.Valid && attempted.readAttempted.Time.Equal(statsReaderStart),
			"%s: the community that was tried has its attempt stored: %+v", host, attempted)
		assert.False(t, unread.exists, "%s: the other community stays owed with no row", host)
	}
}
