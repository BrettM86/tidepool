package fanout

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/acceptrec"
	"tidepool/internal/store"
)

// Chunk 14a fix round 2: a transition left owed for a recoverable reason (a
// record or persona that must be fetched or minted outside the replay's
// transaction, a connection failure) is retried while the Group keeps
// federating, not only at its next unfreeze.

// scriptedFetcher answers each fetch with the next scripted outcome, then
// with the last one.
type scriptedFetcher struct {
	mu      sync.Mutex
	answers []func(uri, cid string) (map[string]any, error)
	calls   int
}

func (f *scriptedFetcher) FetchRecord(_ context.Context, uri, cid string) (map[string]any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	answer := f.answers[min(f.calls, len(f.answers)-1)]
	f.calls++
	return answer(uri, cid)
}

// connectionReset is the error a pool read returns when the server drops
// the connection: not a *pq.Error.
func connectionReset() error {
	return fmt.Errorf("read persona: %w", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET})
}

// failingPersonaReads fails the next failures GetByDID reads with a
// connection reset, then reads through.
type failingPersonaReads struct {
	store.APActors
	mu       sync.Mutex
	failures int
}

func (a *failingPersonaReads) GetByDID(ctx context.Context, did string) (*store.APActor, error) {
	a.mu.Lock()
	failing := a.failures > 0
	if failing {
		a.failures--
	}
	a.mu.Unlock()
	if failing {
		return nil, connectionReset()
	}
	return a.APActors.GetByDID(ctx, did)
}

// A Group that stays federating gets its owed Update on a later retry pass:
// the accepted version was never stored, so the unfreeze's replay could not
// send it; the first pass's fetch fails on the network, the second fetches
// the record and sends it, and a third sends nothing.
func TestFanoutResume_RetrySendsAnOwedUpdateOfAGroupThatStaysFederating(t *testing.T) {
	w := newFanoutWorld(t)
	fetcher := &scriptedFetcher{answers: []func(uri, cid string) (map[string]any, error){
		func(uri, cid string) (map[string]any, error) { return nil, connectionReset() },
		func(uri, cid string) (map[string]any, error) {
			if uri != fanPostURI || cid != fanCIDB {
				return nil, fmt.Errorf("unexpected fetch of %s@%s", uri, cid)
			}
			return postRecord("accepted while frozen"), nil
		},
	}}
	clock := fanNow
	svc := w.newService(t, func(o *Options) {
		o.Fetcher = fetcher
		o.Now = func() time.Time { return clock }
	})
	announcePost(t, svc, fanPostRKey, fanPostURI)
	freezeGroup(t, w)
	// Coves accepts version B while the Group is frozen; the author's record
	// at B was never consumed, so only a fetch can provide it.
	accept(t, svc, "update", fanPostURI, fanCIDB)
	require.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanPostURI).UnsentTransition)
	resumeGroupWith(t, w, svc)
	require.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanPostURI).UnsentTransition,
		"the unfreeze's replay cannot fetch inside its transaction")
	before := groupAnnounces(t, w.db)
	ctx := context.Background()

	_ = svc.RetryOwed(ctx, DefaultOwedRetryLimits)
	assert.Empty(t, announcesSince(before, groupAnnounces(t, w.db)), "the fetch failed: nothing is sent")
	require.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanPostURI).UnsentTransition,
		"a failed fetch leaves the Update owed")
	require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	assert.Empty(t, announcesSince(before, groupAnnounces(t, w.db)), "the failed fetch backs off")
	clock = clock.Add(time.Hour)

	require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	replayed := announcesSince(before, groupAnnounces(t, w.db))
	require.Equal(t, []string{"Update"}, innerKinds(replayed), "the owed Update is sent once")
	page := announceOf(t, replayed, "Update", fanPageID)
	assert.Equal(t, "accepted while frozen", objectAt(t, page.Payload, "object", "object")["name"])
	state := announceState(t, w.db, fanPostURI)
	assert.Empty(t, state.UnsentTransition)
	assert.Equal(t, fanCIDB, state.LastAnnouncedCID)

	settled := groupAnnounces(t, w.db)
	require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	assert.Empty(t, announcesSince(settled, groupAnnounces(t, w.db)), "nothing is owed any more")
}

// A connection error from a pool-backed read inside the replay is transient:
// it fails the whole replay, so the unfreeze rolls back for its caller to
// retry, or the retry pass leaves the Group for its next pass; it is not
// counted as a failed subject, and a later attempt sends the Update.
func TestFanoutResume_ANetworkErrorRollsBackAndIsRetried(t *testing.T) {
	setupOwedComment := func(t *testing.T) (*fanoutWorld, *Service, *failingPersonaReads) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "first words"))
		freezeGroup(t, w)
		comment(t, svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
			commentRecord(fanPostURI, fanPostURI, "comment edited while frozen"))
		require.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanCommentURI).UnsentTransition)
		reads := &failingPersonaReads{APActors: svc.apActors, failures: 1}
		svc.apActors = reads
		return w, svc, reads
	}
	requireSentOnce := func(t *testing.T, w *fanoutWorld, before []announceRow) {
		t.Helper()
		replayed := announcesSince(before, groupAnnounces(t, w.db))
		require.Equal(t, []string{"Update"}, innerKinds(replayed))
		assert.Equal(t, fanNoteID, innerObjectID(replayed[0].Payload))
		assert.Empty(t, announceState(t, w.db, fanCommentURI).UnsentTransition)
	}

	t.Run("the unfreeze rolls back and its retry sends", func(t *testing.T) {
		w, svc, reads := setupOwedComment(t)
		ctx := context.Background()
		failures := owedReplayFailures.Value()
		before := groupAnnounces(t, w.db)
		hosted := store.NewHostedCommunitiesWithResume(w.db, svc.ReplayOwedTx)

		err := hosted.SetFrozen(ctx, fanGroupDID, nil)
		require.Error(t, err, "a connection error fails the unfreeze")
		var netErr net.Error
		assert.True(t, stderrors.As(err, &netErr), "the connection error is returned: %v", err)
		state, err := w.hosted.GetFederationState(ctx, fanGroupDID)
		require.NoError(t, err)
		assert.NotNil(t, state.Community.FrozenAt, "the unfreeze rolled back")
		assert.Empty(t, announcesSince(before, groupAnnounces(t, w.db)))
		assert.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanCommentURI).UnsentTransition)
		assert.Equal(t, failures, owedReplayFailures.Value(), "a transient error is not a failed subject")
		assert.Zero(t, reads.failures)

		require.NoError(t, hosted.SetFrozen(ctx, fanGroupDID, nil))
		requireSentOnce(t, w, before)
	})

	t.Run("the retry pass leaves it owed and its next pass sends", func(t *testing.T) {
		w, svc, _ := setupOwedComment(t)
		ctx := context.Background()
		// Unfrozen without the replay: the Group federates with an owed Update.
		resumeGroup(t, w)
		failures := owedReplayFailures.Value()
		before := groupAnnounces(t, w.db)

		err := svc.RetryOwed(ctx, DefaultOwedRetryLimits)
		require.Error(t, err, "the pass reports the Group it could not replay")
		assert.Empty(t, announcesSince(before, groupAnnounces(t, w.db)))
		assert.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanCommentURI).UnsentTransition)
		assert.Equal(t, failures, owedReplayFailures.Value(), "a transient error is not a failed subject")

		require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
		requireSentOnce(t, w, before)
	})
}

// transientStoreError treats a dropped or timed-out connection as transient
// as well as the retryable SQLSTATE classes; any other error is not.
func TestTransientStoreErrorClassifiesConnectionErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"net.Error", connectionReset(), true},
		{"bad connection", fmt.Errorf("query: %w", driver.ErrBadConn), true},
		{"deadline on I/O", fmt.Errorf("query: %w", context.DeadlineExceeded), true},
		{"other error", stderrors.New("refused for the test"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, transientStoreError(tc.err))
		})
	}
}

// One retry pass replays at most its bound of Groups, skips a Group that
// does not federate, and the next pass continues with the Groups after the
// last one it replayed.
func TestFanoutResume_RetryPassIsBounded(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	ctx := context.Background()
	// Mints the author's persona.
	announcePost(t, svc, fanPostRKey, fanPostURI)

	owedGroup := func(n int, frozen bool) string {
		did := fmt.Sprintf("did:plc:fanoutretrygroup00000%d", n)
		name := fmt.Sprintf("retry%d", n)
		group, err := w.personas.CreateGroupForCommunity(ctx, did, name)
		require.NoError(t, err)
		require.NoError(t, w.hosted.Upsert(ctx, store.HostedCommunity{
			DID: did, ActorID: group.ActorID, Name: name,
			Handle: "c-" + name + ".coves.social", Visibility: "public",
		}))
		require.NoError(t, w.followers.Upsert(ctx, store.GroupFollower{
			GroupDID: did, FollowerActorID: fanBobID, FollowerInbox: fanInboxB, State: store.GroupFollowerAccepted,
		}))
		subject := fmt.Sprintf("at://%s/social.coves.community.postv2/3mretrypost%02d", fanAuthorDID, n)
		record := postRecord(fmt.Sprintf("edit %d", n))
		record["community"] = did
		body, err := json.Marshal(record)
		require.NoError(t, err)
		announcedAt := fanNow
		tx, err := w.db.BeginTx(ctx, nil)
		require.NoError(t, err)
		require.NoError(t, store.NewAnnounceStates(w.db).UpsertTx(ctx, tx, store.AnnounceState{
			GroupDID: did, SubjectURI: subject, SubjectKind: store.AnnounceSubjectPost,
			AuthorDID: fanAuthorDID, AcceptanceRKey: acceptrec.SubjectRKey(subject),
			State: string(StateAnnounced), LastAnnouncedCID: fanCIDA, AcceptedCID: fanCIDB,
			RecordCID: fanCIDB, Record: body, AnnounceSeq: 1, AnnouncedAt: &announcedAt,
			UnsentTransition: store.UnsentUpdateOwed,
		}))
		require.NoError(t, tx.Commit())
		if frozen {
			frozenAt := time.Now()
			require.NoError(t, w.hosted.SetFrozen(ctx, did, &frozenAt))
		}
		return did
	}
	unsent := func(groupDID string) string {
		var transition sql.NullString
		require.NoError(t, w.db.QueryRowContext(ctx,
			`SELECT unsent_transition FROM group_announce_states WHERE group_did = $1`, groupDID).Scan(&transition))
		return transition.String
	}
	federating := []string{owedGroup(1, false), owedGroup(2, true), owedGroup(3, false), owedGroup(4, false)}
	frozen := federating[1]
	federating = append(federating[:1], federating[2:]...)
	stillOwed := func() int {
		owed := 0
		for _, group := range federating {
			if unsent(group) == store.UnsentUpdateOwed {
				owed++
			}
		}
		return owed
	}

	require.NoError(t, svc.RetryOwed(ctx, OwedRetryLimits{Groups: 2, Prepares: 20, Budget: time.Minute}))
	assert.Equal(t, 1, stillOwed(), "one pass replays at most two Groups")
	assert.Equal(t, store.UnsentUpdateOwed, unsent(frozen),
		"a frozen Group is not replayed")

	require.NoError(t, svc.RetryOwed(ctx, OwedRetryLimits{Groups: 2, Prepares: 20, Budget: time.Minute}))
	assert.Zero(t, stillOwed(), "the next pass replays the Group the first one left")
	assert.Equal(t, store.UnsentUpdateOwed, unsent(frozen))
}

// slowPDS answers each fetch after delay (or when ctx ends) with answer,
// counting the fetches; host names the PDS host a record's fetch goes to.
type slowPDS struct {
	mu     sync.Mutex
	calls  int
	delay  time.Duration
	host   func(uri string) string
	answer error
}

func (p *slowPDS) RecordHost(_ context.Context, uri string) (string, error) {
	return p.host(uri), nil
}

func (p *slowPDS) FetchRecord(ctx context.Context, uri, cid string) (map[string]any, error) {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	select {
	case <-time.After(p.delay):
	case <-ctx.Done():
		return nil, fmt.Errorf("fetch %s: %w", uri, ctx.Err())
	}
	return nil, p.answer
}

func (p *slowPDS) fetches() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// seedOwedUnstoredPosts stores n announced posts in the Group whose owed
// accepted version (fanCIDB) was never stored, so only a fetch provides it.
func seedOwedUnstoredPosts(t *testing.T, w *fanoutWorld, n int) []string {
	t.Helper()
	return seedOwedUnstoredPostsIn(t, w, fanGroupDID, "3mowedpost", n)
}

// seedOwedUnstoredPostsIn is seedOwedUnstoredPosts in groupDID, with record
// keys rkeyPrefix followed by a three-digit index.
func seedOwedUnstoredPostsIn(t *testing.T, w *fanoutWorld, groupDID, rkeyPrefix string, n int) []string {
	t.Helper()
	ctx := context.Background()
	record := postRecord("as announced")
	record["community"] = groupDID
	body, err := json.Marshal(record)
	require.NoError(t, err)
	announcedAt := fanNow
	tx, err := w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	subjects := make([]string, 0, n)
	for i := range n {
		subject := fmt.Sprintf("at://%s/social.coves.community.postv2/%s%03d", fanAuthorDID, rkeyPrefix, i)
		require.NoError(t, store.NewAnnounceStates(w.db).UpsertTx(ctx, tx, store.AnnounceState{
			GroupDID: groupDID, SubjectURI: subject, SubjectKind: store.AnnounceSubjectPost,
			AuthorDID: fanAuthorDID, AcceptanceRKey: acceptrec.SubjectRKey(subject),
			State: string(StateAnnounced), LastAnnouncedCID: fanCIDA, AcceptedCID: fanCIDB,
			RecordCID: fanCIDA, Record: body, AnnounceSeq: 1, AnnouncedAt: &announcedAt,
			UnsentTransition: store.UnsentUpdateOwed,
		}))
		subjects = append(subjects, subject)
	}
	require.NoError(t, tx.Commit())
	return subjects
}

// One retry pass bounds its PDS work: an unreachable PDS is tried once and
// its other subjects wait for the next pass; at most Prepares fetches are
// made; and the pass stops at its time budget, cutting off a fetch in
// flight. Everything not fetched stays owed.
func TestFanoutResume_RetryPassBoundsItsPDSWork(t *testing.T) {
	const owed = 25
	for _, tc := range []struct {
		name        string
		pds         *slowPDS
		limits      OwedRetryLimits
		wantFetches int
		within      time.Duration
	}{
		{
			name: "an unreachable PDS is tried once",
			pds: &slowPDS{delay: 200 * time.Millisecond, answer: connectionReset(),
				host: func(string) string { return "pds.down.test" }},
			limits:      OwedRetryLimits{Groups: 20, Prepares: 20, Budget: 10 * time.Second},
			wantFetches: 1,
			within:      2 * time.Second,
		},
		{
			name: "at most Prepares fetches",
			pds: &slowPDS{answer: ErrRecordSuperseded,
				host: func(string) string { return "pds.up.test" }},
			limits:      OwedRetryLimits{Groups: 20, Prepares: 5, Budget: 10 * time.Second},
			wantFetches: 5,
			within:      5 * time.Second,
		},
		{
			name: "the pass stops at its budget",
			pds: &slowPDS{delay: time.Hour, answer: connectionReset(),
				host: func(uri string) string { return uri }},
			limits:      OwedRetryLimits{Groups: 20, Prepares: 20, Budget: 300 * time.Millisecond},
			wantFetches: 1,
			within:      3 * time.Second,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow), func(o *Options) { o.Fetcher = tc.pds })
			// Mints the author's persona, so only fetches are needed.
			announcePost(t, svc, fanPostRKey, fanPostURI)
			subjects := seedOwedUnstoredPosts(t, w, owed)

			began := time.Now()
			_ = svc.RetryOwed(context.Background(), tc.limits)
			assert.Less(t, time.Since(began), tc.within, "the pass stays within its bound")
			assert.Equal(t, tc.wantFetches, tc.pds.fetches())
			for _, subject := range subjects {
				assert.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, subject).UnsentTransition,
					"%s stays owed for a later pass", subject)
			}
		})
	}
}

// stuckPDS answers ErrRecordSuperseded for every record but the resolvable
// ones, which it serves (in their own community), counting fetches.
type stuckPDS struct {
	mu         sync.Mutex
	fetched    map[string]int
	resolvable map[string]string // uri -> community
}

func (p *stuckPDS) FetchRecord(_ context.Context, uri, _ string) (map[string]any, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fetched[uri]++
	community, ok := p.resolvable[uri]
	if !ok {
		return nil, ErrRecordSuperseded
	}
	record := postRecord("fetched at last")
	record["community"] = community
	return record, nil
}

func (p *stuckPDS) fetchesOf(uri string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fetched[uri]
}

// Needs that never resolve (the PDS holds a newer version) ahead of a
// resolvable one cannot spend every pass's prepares: tried needs back off
// and the next pass starts after the last need tried, within a Group and
// across Groups, so the resolvable one is fetched and sent within a few
// passes.
func TestFanoutResume_StuckNeedsDoNotStarveTheRest(t *testing.T) {
	const otherGroupDID = "did:plc:fanoutzzlategroup000001"
	limits := OwedRetryLimits{Groups: 20, Prepares: 20, Budget: 10 * time.Second}
	for _, tc := range []struct {
		name string
		// seed stores the stuck subjects and returns the resolvable one
		// and its Group.
		seed func(t *testing.T, w *fanoutWorld) (subject, groupDID string)
	}{
		{
			name: "later in the same Group",
			seed: func(t *testing.T, w *fanoutWorld) (string, string) {
				seedOwedUnstoredPostsIn(t, w, fanGroupDID, "3mowedpost", 25)
				return seedOwedUnstoredPostsIn(t, w, fanGroupDID, "3mzzlastpost", 1)[0], fanGroupDID
			},
		},
		{
			name: "in a later Group",
			seed: func(t *testing.T, w *fanoutWorld) (string, string) {
				ctx := context.Background()
				group, err := w.personas.CreateGroupForCommunity(ctx, otherGroupDID, "latecomer")
				require.NoError(t, err)
				require.NoError(t, w.hosted.Upsert(ctx, store.HostedCommunity{
					DID: otherGroupDID, ActorID: group.ActorID, Name: "latecomer",
					Handle: "c-latecomer.coves.social", Visibility: "public",
				}))
				require.NoError(t, w.followers.Upsert(ctx, store.GroupFollower{
					GroupDID: otherGroupDID, FollowerActorID: fanBobID, FollowerInbox: fanInboxB,
					State: store.GroupFollowerAccepted,
				}))
				seedOwedUnstoredPostsIn(t, w, fanGroupDID, "3mowedpost", 25)
				return seedOwedUnstoredPostsIn(t, w, otherGroupDID, "3mlatepost", 1)[0], otherGroupDID
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			pds := &stuckPDS{fetched: map[string]int{}, resolvable: map[string]string{}}
			svc := w.newService(t, atClock(fanNow), func(o *Options) { o.Fetcher = pds })
			announcePost(t, svc, fanPostRKey, fanPostURI)
			subject, groupDID := tc.seed(t, w)
			pds.resolvable[subject] = groupDID
			unsent := func() string {
				var transition sql.NullString
				require.NoError(t, w.db.QueryRowContext(context.Background(),
					`SELECT unsent_transition FROM group_announce_states WHERE subject_uri = $1`, subject).Scan(&transition))
				return transition.String
			}

			for range 3 {
				_ = svc.RetryOwed(context.Background(), limits)
				if unsent() == "" {
					break
				}
			}
			assert.Equal(t, 1, pds.fetchesOf(subject), "the resolvable need is fetched once")
			assert.Empty(t, unsent(), "its owed Update is sent within three passes")
		})
	}
}
