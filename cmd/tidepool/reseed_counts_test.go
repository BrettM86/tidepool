package main

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/echo"
	tidepoolerrors "tidepool/internal/errors"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
	"tidepool/internal/votes"
)

// Hosts are matched on the lowercased host[:port] of the community's
// ap_group_id: production hosts carry no port (--host quokk.au), the fake
// hosts here are httptest servers named 127.0.0.1:PORT.

const (
	reseedCID            = "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqrsqxi3jgxte"
	reseedPostV2         = "social.coves.community.postv2"
	reseedLegacyPost     = "social.coves.community.post"
	reseedComment        = "social.coves.community.comment"
	reseedAuthorDID      = "did:plc:44ybard66vv44zksje25o7dz"
	reseedCommunityDID   = "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
	reseedOtherCommunity = "did:plc:yk4dd2qkboz2yv6tpubpc6co"
	reseedUnnamedHost    = "unnamed.test"
)

func TestParseReseedCountsArgs(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		want    reseedCountsOptions
		wantErr string
	}{
		{
			name: "defaults",
			args: []string{"--host", "quokk.au"},
			want: reseedCountsOptions{Hosts: []string{"quokk.au"}, RPS: 1, AfterID: 0, DryRun: false},
		},
		{
			name: "repeated hosts are lowercased and every flag is read",
			args: []string{"--host", "Quokk.AU", "--host", "PieFed.Social", "--rps", "2.5", "--after-id", "4200", "--dry-run"},
			want: reseedCountsOptions{Hosts: []string{"quokk.au", "piefed.social"}, RPS: 2.5, AfterID: 4200, DryRun: true},
		},
		{name: "missing host", args: []string{"--rps", "1"}, wantErr: "--host"},
		{name: "zero rps", args: []string{"--host", "quokk.au", "--rps", "0"}, wantErr: "--rps"},
		{name: "negative rps", args: []string{"--host", "quokk.au", "--rps", "-1"}, wantErr: "--rps"},
		{name: "negative after-id", args: []string{"--host", "quokk.au", "--after-id", "-1"}, wantErr: "--after-id"},
		{name: "unknown flag", args: []string{"--host", "quokk.au", "--comments"}, wantErr: "comments"},
		{
			name: "a trailing dot is trimmed",
			args: []string{"--host", "Quokk.AU."},
			want: reseedCountsOptions{Hosts: []string{"quokk.au"}, RPS: 1},
		},
		{name: "repeated host, any case", args: []string{"--host", "quokk.au", "--host", "QUOKK.AU"}, wantErr: "-host"},
		{name: "repeated host once its trailing dot is trimmed", args: []string{"--host", "quokk.au", "--host", "quokk.au."}, wantErr: "-host"},
		{name: "host with a path", args: []string{"--host", "quokk.au/c/tech"}, wantErr: "-host"},
		{name: "host with a query", args: []string{"--host", "quokk.au?x=1"}, wantErr: "-host"},
		{name: "host with a fragment", args: []string{"--host", "quokk.au#top"}, wantErr: "-host"},
		{name: "host with userinfo", args: []string{"--host", "admin@quokk.au"}, wantErr: "-host"},
		{name: "host with inner whitespace", args: []string{"--host", "quokk .au"}, wantErr: "-host"},
		{name: "host with a scheme", args: []string{"--host", "https://quokk.au"}, wantErr: "-host"},
		{name: "host empty once its trailing dot is trimmed", args: []string{"--host", "."}, wantErr: "-host"},
		{name: "infinite rps", args: []string{"--host", "quokk.au", "--rps", "+Inf"}, wantErr: "--rps"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := parseReseedCountsArgs(test.args)
			if test.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), test.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestReseedAllowsPrivateAddresses(t *testing.T) {
	for _, tc := range []struct {
		environment string
		want        bool
	}{
		{"development", true},
		{"", false},
		{"production", false},
		{"prod", false},
	} {
		t.Run(fmt.Sprintf("%q", tc.environment), func(t *testing.T) {
			assert.Equal(t, tc.want, reseedAllowsPrivateAddresses(tc.environment))
		})
	}
}

func TestDispatchReseedCountsWithoutHostReturnsTheFlagError(t *testing.T) {
	err := dispatch(testLogger(), []string{"reseed-counts"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--host")
	assert.NotContains(t, err.Error(), "usage: tidepool")
}

func TestReseedCountsSelectsLiveBridgedPostsOnNamedHosts(t *testing.T) {
	database := reseedTestDB(t)
	host := newFakeCountsHost(t, nil)
	named := host.groupIRI("tech")
	addReseedCommunity(t, database, named, reseedCommunityDID)
	unnamedGroup := "https://" + reseedUnnamedHost + "/c/news"
	addReseedCommunity(t, database, unnamedGroup, reseedOtherCommunity)

	// Inserted out of AP-id order so the walk's id order is distinguishable.
	selectedV2 := "https://author.test/post/300"
	selectedLegacy := "https://author.test/post/100"
	// Authored on a host nobody named, in a community on a named host.
	selectedForeignAuthor := "https://" + reseedUnnamedHost + "/post/200"
	addReseedPost(t, database, reseedPost{apID: selectedV2, rkey: "3jzfcijpj2z2a", collection: reseedPostV2, communityDID: reseedCommunityDID})
	addReseedPost(t, database, reseedPost{apID: selectedLegacy, rkey: "3jzfcijpj2z2b", collection: reseedLegacyPost, communityDID: reseedCommunityDID})
	addReseedPost(t, database, reseedPost{apID: selectedForeignAuthor, rkey: "3jzfcijpj2z2c", collection: reseedPostV2, communityDID: reseedCommunityDID})

	comment := "https://author.test/comment/400"
	deleted := "https://author.test/post/500"
	bridgeOrigin := "https://author.test/post/600"
	// Authored on the named host, in a community on an unnamed host.
	unnamedCommunityPost := "http://" + host.host() + "/post/700"
	addReseedPost(t, database, reseedPost{apID: comment, rkey: "3jzfcijpj2z2d", collection: reseedComment, communityDID: reseedCommunityDID})
	deletedID := addReseedPost(t, database, reseedPost{apID: deleted, rkey: "3jzfcijpj2z2e", collection: reseedPostV2, communityDID: reseedCommunityDID})
	_, err := database.Exec(`UPDATE ap_objects SET deleted_at = CURRENT_TIMESTAMP WHERE id = $1`, deletedID)
	require.NoError(t, err)
	addReseedPost(t, database, reseedPost{apID: bridgeOrigin, rkey: "3jzfcijpj2z2f", collection: reseedPostV2, communityDID: reseedCommunityDID, origin: store.OriginBridge})
	addReseedPost(t, database, reseedPost{apID: unnamedCommunityPost, rkey: "3jzfcijpj2z2g", collection: reseedPostV2, communityDID: reseedOtherCommunity})

	for _, apID := range []string{comment, deleted, bridgeOrigin, unnamedCommunityPost} {
		host.answerCounts(apID, 90, 9)
	}
	host.answerCounts(selectedV2, 7, 2)
	host.answerCounts(selectedLegacy, 12, 0)
	host.answerCounts(selectedForeignAuthor, 3, 1)

	_, err = runReseedCounts(context.Background(), reseedDeps(t, database, &bytes.Buffer{}),
		reseedCountsOptions{Hosts: []string{host.host()}, RPS: 1000})
	require.NoError(t, err)

	assert.Equal(t, []string{selectedV2, selectedLegacy, selectedForeignAuthor}, host.requestedIDs())
	assertServedCounts(t, database, selectedV2, 7, 2)
	assertServedCounts(t, database, selectedLegacy, 12, 0)
	assertServedCounts(t, database, selectedForeignAuthor, 3, 1)
	for _, apID := range []string{comment, deleted, bridgeOrigin, unnamedCommunityPost} {
		assertNoAggregate(t, database, apID)
	}
}

func TestReseedCountsAfterIDSkipsEarlierPosts(t *testing.T) {
	database := reseedTestDB(t)
	host := newFakeCountsHost(t, nil)
	addReseedCommunity(t, database, host.groupIRI("tech"), reseedCommunityDID)
	first := "https://author.test/post/1"
	second := "https://author.test/post/2"
	third := "https://author.test/post/3"
	firstID := addReseedPost(t, database, reseedPost{apID: first, rkey: "3jzfcijpj2z2a", collection: reseedPostV2, communityDID: reseedCommunityDID})
	addReseedPost(t, database, reseedPost{apID: second, rkey: "3jzfcijpj2z2b", collection: reseedPostV2, communityDID: reseedCommunityDID})
	addReseedPost(t, database, reseedPost{apID: third, rkey: "3jzfcijpj2z2c", collection: reseedPostV2, communityDID: reseedCommunityDID})
	host.answerCounts(first, 1, 1)
	host.answerCounts(second, 4, 0)
	host.answerCounts(third, 6, 3)

	_, err := runReseedCounts(context.Background(), reseedDeps(t, database, &bytes.Buffer{}),
		reseedCountsOptions{Hosts: []string{host.host()}, RPS: 1000, AfterID: firstID})
	require.NoError(t, err)

	assert.Equal(t, []string{second, third}, host.requestedIDs())
	assertNoAggregate(t, database, first)
	assertServedCounts(t, database, second, 4, 0)
	assertServedCounts(t, database, third, 6, 3)
}

func TestReseedCountsDryRunPrintsCountsAndWritesNothing(t *testing.T) {
	database := reseedTestDB(t)
	host := newFakeCountsHost(t, nil)
	addReseedCommunity(t, database, host.groupIRI("tech"), reseedCommunityDID)
	alreadySeeded := "https://author.test/post/1"
	unseeded := "https://author.test/post/2"
	seededID := addReseedPost(t, database, reseedPost{apID: alreadySeeded, rkey: "3jzfcijpj2z2a", collection: reseedPostV2, communityDID: reseedCommunityDID})
	unseededID := addReseedPost(t, database, reseedPost{apID: unseeded, rkey: "3jzfcijpj2z2b", collection: reseedPostV2, communityDID: reseedCommunityDID})
	aggregator := newReseedAggregator(t, database)
	require.NoError(t, aggregator.SeedAggregates(context.Background(), alreadySeeded, 10, 1))
	host.answerCounts(alreadySeeded, 25, 4)
	host.answerCounts(unseeded, 8, 0)

	var out bytes.Buffer
	_, err := runReseedCounts(context.Background(), reseedDeps(t, database, &out),
		reseedCountsOptions{Hosts: []string{host.host()}, RPS: 1000, DryRun: true})
	require.NoError(t, err)

	assert.Equal(t, []string{alreadySeeded, unseeded}, host.requestedIDs())
	assert.Contains(t, out.String(), fmt.Sprintf("%d %s up=25 down=4\n", seededID, alreadySeeded))
	assert.Contains(t, out.String(), fmt.Sprintf("%d %s up=8 down=0\n", unseededID, unseeded))
	assertServedCounts(t, database, alreadySeeded, 10, 1)
	assertNoAggregate(t, database, unseeded)
}

func TestReseedCountsSummaryCountsSeededMissedFailed(t *testing.T) {
	database := reseedTestDB(t)
	host := newFakeCountsHost(t, nil)
	addReseedCommunity(t, database, host.groupIRI("tech"), reseedCommunityDID)
	missed := "https://author.test/post/1"
	failed := "https://author.test/post/2"
	seeded := "https://author.test/post/3"
	missedID := addReseedPost(t, database, reseedPost{apID: missed, rkey: "3jzfcijpj2z2a", collection: reseedPostV2, communityDID: reseedCommunityDID})
	addReseedPost(t, database, reseedPost{apID: failed, rkey: "3jzfcijpj2z2b", collection: reseedPostV2, communityDID: reseedCommunityDID})
	addReseedPost(t, database, reseedPost{apID: seeded, rkey: "3jzfcijpj2z2c", collection: reseedPostV2, communityDID: reseedCommunityDID})
	host.answer(missed, http.StatusBadRequest, `{"code":400,"message":"No object found.","status":"Bad Request"}`)
	host.answer(failed, http.StatusInternalServerError, `{"code":500,"message":"Internal Server Error"}`)
	host.answerCounts(seeded, 5, 1)

	// The walk carries on past a failure and counts it, and the run reports
	// it as an error. LastID stops below the failed post, so --after-id
	// LastID retries it.
	summary, err := runReseedCounts(context.Background(), reseedDeps(t, database, &bytes.Buffer{}),
		reseedCountsOptions{Hosts: []string{host.host()}, RPS: 1000})

	assert.Error(t, err, "a run with a failed post is an error")
	assert.Equal(t, reseedCountsSummary{Seeded: 1, Missed: 1, Failed: 1, LastID: missedID}, summary)
	assertServedCounts(t, database, seeded, 5, 1)
	assertNoAggregate(t, database, missed)
	assertNoAggregate(t, database, failed)
}

func TestReseedCountsReplacesAnOldBaselineAndIsIdempotent(t *testing.T) {
	database := reseedTestDB(t)
	host := newFakeCountsHost(t, nil)
	groupIRI := host.groupIRI("tech")
	addReseedCommunity(t, database, groupIRI, reseedCommunityDID)
	post := "https://author.test/post/1"
	addReseedPost(t, database, reseedPost{apID: post, rkey: "3jzfcijpj2z2a", collection: reseedPostV2, communityDID: reseedCommunityDID})
	aggregator := newReseedAggregator(t, database)
	ctx := context.Background()
	require.NoError(t, aggregator.SeedAggregates(ctx, post, 10, 0))
	require.NoError(t, aggregator.ApplyVote(ctx, &ap.Object{
		ID:     "https://lemmy.world/activities/like/reseed-1",
		Type:   ap.TypeLike,
		Actor:  &ap.Object{ID: "https://lemmy.world/u/alice"},
		Object: &ap.Object{ID: post},
	}, groupIRI))
	assertServedCounts(t, database, post, 11, 0)
	updatedBefore := aggregateUpdatedAt(t, database, post)

	// The host's totals already include Alice's live vote.
	host.answerCounts(post, 15, 2)
	options := reseedCountsOptions{Hosts: []string{host.host()}, RPS: 1000}

	_, err := runReseedCounts(ctx, reseedDeps(t, database, &bytes.Buffer{}), options)
	require.NoError(t, err)
	assertServedCounts(t, database, post, 15, 2)
	assert.True(t, aggregateUpdatedAt(t, database, post).After(updatedBefore),
		"the re-seed must rewrite the aggregate row")

	_, err = runReseedCounts(ctx, reseedDeps(t, database, &bytes.Buffer{}), options)
	require.NoError(t, err)
	assertServedCounts(t, database, post, 15, 2)
}

func TestReseedCountsPacesEachHostAndRunsHostsInParallel(t *testing.T) {
	database := reseedTestDB(t)
	arrivals := &arrivalLog{}
	hostA := newFakeCountsHost(t, arrivals)
	hostB := newFakeCountsHost(t, arrivals)
	addReseedCommunity(t, database, hostA.groupIRI("tech"), reseedCommunityDID)
	addReseedCommunity(t, database, hostB.groupIRI("news"), reseedOtherCommunity)
	postsA := []string{"https://author.test/post/1", "https://author.test/post/2", "https://author.test/post/3"}
	postB := "https://author.test/post/4"
	for i, apID := range postsA {
		addReseedPost(t, database, reseedPost{apID: apID, rkey: fmt.Sprintf("3jzfcijpj2z2%c", 'a'+i), collection: reseedPostV2, communityDID: reseedCommunityDID})
		hostA.answerCounts(apID, 1, 0)
	}
	// Highest id: a walk that served hosts one after another would reach it last.
	addReseedPost(t, database, reseedPost{apID: postB, rkey: "3jzfcijpj2z2d", collection: reseedPostV2, communityDID: reseedOtherCommunity})
	hostB.answerCounts(postB, 1, 0)

	_, err := runReseedCounts(context.Background(), reseedDeps(t, database, &bytes.Buffer{}),
		reseedCountsOptions{Hosts: []string{hostA.host(), hostB.host()}, RPS: 2})
	require.NoError(t, err)

	// Both fake hosts are 127.0.0.1 on different ports: the limiter keys on
	// host[:port], as --host does, so they do not share pacing.
	got := arrivals.snapshot()
	require.Len(t, got, 4)
	at := map[string]time.Time{}
	for _, arrival := range got {
		at[arrival.apID] = arrival.at
	}
	firstA, thirdA := at[postsA[0]], at[postsA[2]]
	gap := at[postB].Sub(firstA)
	if gap < 0 {
		gap = -gap
	}
	assert.Less(t, gap, 250*time.Millisecond,
		"host B's first request must not wait behind host A's pacing")
	assert.GreaterOrEqual(t, thirdA.Sub(firstA), 900*time.Millisecond,
		"three requests to one host at 2 per second must be paced")
}

func TestReseedCountsCancelledMidPostDoesNotCountItFailed(t *testing.T) {
	database := reseedTestDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	host := newFakeCountsHost(t, nil)
	// The operator interrupts the run while the second post's request is in
	// flight; the request is held until the client gives up on it.
	host.onRequest = func(count int, r *http.Request) {
		if count == 2 {
			cancel()
			select {
			case <-r.Context().Done():
			case <-time.After(10 * time.Second):
			}
		}
	}
	addReseedCommunity(t, database, host.groupIRI("tech"), reseedCommunityDID)
	first := "https://author.test/post/1"
	second := "https://author.test/post/2"
	third := "https://author.test/post/3"
	firstID := addReseedPost(t, database, reseedPost{apID: first, rkey: "3jzfcijpj2z2a", collection: reseedPostV2, communityDID: reseedCommunityDID})
	addReseedPost(t, database, reseedPost{apID: second, rkey: "3jzfcijpj2z2b", collection: reseedPostV2, communityDID: reseedCommunityDID})
	addReseedPost(t, database, reseedPost{apID: third, rkey: "3jzfcijpj2z2c", collection: reseedPostV2, communityDID: reseedCommunityDID})
	host.answerCounts(first, 4, 1)
	host.answerCounts(second, 6, 0)
	host.answerCounts(third, 8, 2)

	summary, err := runReseedCounts(ctx, reseedDeps(t, database, &bytes.Buffer{}),
		reseedCountsOptions{Hosts: []string{host.host()}, RPS: 1000})

	assert.Error(t, err, "an interrupted run is an error")
	assert.Equal(t, reseedCountsSummary{Seeded: 1, LastID: firstID}, summary,
		"the interrupted post is neither failed nor finished, so --after-id LastID retries it")
	assertServedCounts(t, database, first, 4, 1)
	assertNoAggregate(t, database, second)
	assertNoAggregate(t, database, third)
}

func TestReseedCountsRefusesANamedHostOfUnsupportedSoftware(t *testing.T) {
	for _, tc := range []struct {
		name     string
		software string
	}{
		{"known other software", "mbin"},
		{"unknown software", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := reseedTestDB(t)
			pieFed := newFakeCountsHost(t, nil)
			refused := newFakeCountsHost(t, nil)
			addReseedCommunity(t, database, pieFed.groupIRI("tech"), reseedCommunityDID)
			addReseedCommunity(t, database, refused.groupIRI("news"), reseedOtherCommunity)
			seeded := "https://author.test/post/1"
			skipped := "https://author.test/post/2"
			addReseedPost(t, database, reseedPost{apID: seeded, rkey: "3jzfcijpj2z2a", collection: reseedPostV2, communityDID: reseedCommunityDID})
			addReseedPost(t, database, reseedPost{apID: skipped, rkey: "3jzfcijpj2z2b", collection: reseedPostV2, communityDID: reseedOtherCommunity})
			pieFed.answerCounts(seeded, 5, 1)
			refused.answerCounts(skipped, 9, 9)
			deps := reseedDeps(t, database, &bytes.Buffer{})
			deps.Software = reseedSoftwareByHost{
				pieFed.host():  "PieFed",
				refused.host(): tc.software,
			}

			summary, err := runReseedCounts(context.Background(), deps,
				reseedCountsOptions{Hosts: []string{pieFed.host(), refused.host()}, RPS: 1000})

			assert.ErrorContains(t, err, refused.host(), "the error names the refused host")
			assert.Empty(t, refused.requestedIDs(), "the refused host is sent no request")
			assert.Zero(t, summary.Missed, "the refused host's posts are not counted as missed")
			assert.Equal(t, 1, summary.Seeded)
			assert.Equal(t, []string{seeded}, pieFed.requestedIDs())
			assertServedCounts(t, database, seeded, 5, 1)
			assertNoAggregate(t, database, skipped)
		})
	}
}

// TestReseedCountsWalksPastOnePage guards the walk's pagination: 501 posts
// span two pages of 500, and every one is requested in ascending id order.
func TestReseedCountsWalksPastOnePage(t *testing.T) {
	database := reseedTestDB(t)
	host := newFakeCountsHost(t, nil)
	addReseedCommunity(t, database, host.groupIRI("tech"), reseedCommunityDID)
	const posts = 501
	want := make([]string, 0, posts)
	for i := 1; i <= posts; i++ {
		apID := fmt.Sprintf("https://author.test/post/%d", i)
		addReseedPost(t, database, reseedPost{apID: apID, rkey: fmt.Sprintf("3jzfcijpj%04d", i), collection: reseedPostV2, communityDID: reseedCommunityDID})
		host.answerCounts(apID, i, 0)
		want = append(want, apID)
	}

	_, err := runReseedCounts(context.Background(), reseedDeps(t, database, &bytes.Buffer{}),
		reseedCountsOptions{Hosts: []string{host.host()}, RPS: 10000})
	require.NoError(t, err)

	assert.Equal(t, want, host.requestedIDs())
	assertServedCounts(t, database, "https://author.test/post/501", 501, 0)
}

// reseedSoftwareByHost answers a software name per host[:port] ("" for a
// host it does not list).
type reseedSoftwareByHost map[string]string

func (s reseedSoftwareByHost) Software(_ context.Context, _, host string) string { return s[host] }

// reseedPost is one ap_objects mapping fixture.
type reseedPost struct {
	apID         string
	rkey         string
	collection   string
	communityDID string
	origin       store.Origin
}

func reseedTestDB(t *testing.T) *sql.DB {
	t.Helper()
	database := testutil.DB(t)
	testutil.Truncate(t, database, "ap_objects", "communities", "vote_aggregates", "vote_events", "outbound_votes")
	return database
}

func addReseedCommunity(t *testing.T, database *sql.DB, groupIRI, did string) {
	t.Helper()
	instance := strings.SplitN(strings.SplitN(groupIRI, "://", 2)[1], "/", 2)[0]
	_, err := store.NewCommunities(database).UpsertCommunity(context.Background(), store.Community{
		APGroupID:         groupIRI,
		DID:               did,
		PreferredUsername: "reseed-" + did[len(did)-4:],
		Instance:          instance,
	})
	require.NoError(t, err)
}

// addReseedPost stores the mapping in the author's repo (DID differs from
// the community's) and returns its ap_objects id.
func addReseedPost(t *testing.T, database *sql.DB, post reseedPost) int64 {
	t.Helper()
	origin := post.origin
	if origin == "" {
		origin = store.OriginFediverse
	}
	publishedAt := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	mapping, err := store.NewAPObjects(database).PutMapping(context.Background(), store.APObjectMapping{
		APID:           post.apID,
		APType:         "Page",
		OriginInstance: "author.test",
		Origin:         origin,
		DID:            reseedAuthorDID,
		AuthorDID:      reseedAuthorDID,
		CommunityDID:   post.communityDID,
		Collection:     post.collection,
		RKey:           post.rkey,
		CID:            reseedCID,
		PublishedAt:    &publishedAt,
	})
	require.NoError(t, err)
	require.NotZero(t, mapping.ID)
	return mapping.ID
}

// noRecords is a RecordReader with no records: the reseed fixtures are all
// posts, whose community binding is read off the mapping.
type noRecords struct{}

func (noRecords) GetRecord(_ context.Context, did, collection, rkey string) (map[string]any, string, error) {
	return nil, "", tidepoolerrors.NewNotFoundError("record", did+"/"+collection+"/"+rkey)
}

func newReseedAggregator(t *testing.T, database *sql.DB) *votes.Aggregator {
	t.Helper()
	objects := store.NewAPObjects(database)
	probe, err := echo.New(echo.Options{
		Objects:         objects,
		OutboundObjects: store.NewOutboundObjects(database),
		Activities:      store.NewOutboundActivities(database),
		Actors:          store.NewAPActors(database),
	})
	require.NoError(t, err)
	aggregator, err := votes.NewAggregator(database, objects, store.NewCommunities(database), noRecords{}, probe, testLogger())
	require.NoError(t, err)
	return aggregator
}

// fixedSoftware answers one software name for every host.
type fixedSoftware string

func (f fixedSoftware) Software(context.Context, string, string) string { return string(f) }

func reseedDeps(t *testing.T, database *sql.DB, out *bytes.Buffer) reseedCountsDeps {
	t.Helper()
	return reseedCountsDeps{
		DB:       database,
		Store:    newReseedAggregator(t, database),
		Client:   &http.Client{Timeout: 10 * time.Second},
		Software: fixedSoftware("piefed"),
		Out:      out,
		Logger:   testLogger(),
	}
}

func assertServedCounts(t *testing.T, database *sql.DB, subject string, wantUp, wantDown int) {
	t.Helper()
	var up, down int
	err := database.QueryRow(`SELECT upvotes, downvotes FROM vote_aggregates WHERE subject_ap_id = $1`, subject).Scan(&up, &down)
	require.NoError(t, err, "aggregate for %s", subject)
	assert.Equal(t, [2]int{wantUp, wantDown}, [2]int{up, down}, "served up/down for %s", subject)
}

func assertNoAggregate(t *testing.T, database *sql.DB, subject string) {
	t.Helper()
	var rows int
	require.NoError(t, database.QueryRow(`SELECT COUNT(*) FROM vote_aggregates WHERE subject_ap_id = $1`, subject).Scan(&rows))
	assert.Zero(t, rows, "no aggregate expected for %s", subject)
}

func aggregateUpdatedAt(t *testing.T, database *sql.DB, subject string) time.Time {
	t.Helper()
	var updatedAt time.Time
	require.NoError(t, database.QueryRow(`SELECT updated_at FROM vote_aggregates WHERE subject_ap_id = $1`, subject).Scan(&updatedAt))
	return updatedAt
}

// arrivalLog orders requests across several fake hosts.
type arrivalLog struct {
	mu       sync.Mutex
	arrivals []arrival
}

type arrival struct {
	apID string
	at   time.Time
}

func (l *arrivalLog) add(apID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.arrivals = append(l.arrivals, arrival{apID: apID, at: time.Now()})
}

func (l *arrivalLog) snapshot() []arrival {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]arrival(nil), l.arrivals...)
}

// fakeCountsHost is a PieFed community host answering
// /api/alpha/resolve_object?q=<post AP id>. Unknown posts get PieFed's miss.
type fakeCountsHost struct {
	server   *httptest.Server
	arrivals *arrivalLog
	// onRequest, when set, runs on each counts request with its 1-based
	// count, before the answer is written.
	onRequest func(count int, r *http.Request)

	mu        sync.Mutex
	answers   map[string]fakeAnswer
	requested []string
}

type fakeAnswer struct {
	status int
	body   string
}

func newFakeCountsHost(t *testing.T, arrivals *arrivalLog) *fakeCountsHost {
	t.Helper()
	host := &fakeCountsHost{arrivals: arrivals, answers: map[string]fakeAnswer{}}
	host.server = httptest.NewServer(http.HandlerFunc(host.serve))
	t.Cleanup(host.server.Close)
	return host
}

func (h *fakeCountsHost) serve(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query().Get("q")
	h.mu.Lock()
	if r.URL.Path != "/api/alpha/resolve_object" {
		h.requested = append(h.requested, "unexpected "+r.URL.String())
		h.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	h.requested = append(h.requested, query)
	count := len(h.requested)
	answer, ok := h.answers[query]
	h.mu.Unlock()
	if h.arrivals != nil {
		h.arrivals.add(query)
	}
	if h.onRequest != nil {
		h.onRequest(count, r)
	}
	if !ok {
		answer = fakeAnswer{status: http.StatusBadRequest, body: `{"code":400,"message":"No object found.","status":"Bad Request"}`}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(answer.status)
	_, _ = w.Write([]byte(answer.body))
}

func (h *fakeCountsHost) answer(apID string, status int, body string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.answers[apID] = fakeAnswer{status: status, body: body}
}

func (h *fakeCountsHost) answerCounts(apID string, upvotes, downvotes int) {
	h.answer(apID, http.StatusOK, fmt.Sprintf(`{"post":{"counts":{"upvotes":%d,"downvotes":%d}}}`, upvotes, downvotes))
}

func (h *fakeCountsHost) requestedIDs() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.requested...)
}

// host is the server's host:port, the form --host names it by.
func (h *fakeCountsHost) host() string { return strings.TrimPrefix(h.server.URL, "http://") }

func (h *fakeCountsHost) groupIRI(name string) string { return h.server.URL + "/c/" + name }
