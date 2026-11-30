//go:build e2e

package e2e

// The recent-post walk against the lane's peer: the lister's requests are ones
// the real peer accepts, over the API the peer's own nodeinfo selects, and its
// filters (hidden communities, NSFW, featured posts) and paging are the ones
// the internal/ingest fixtures assume.

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ingest"
	"tidepool/internal/nodeinfo"
)

// lemmyExchange is one request the walk made and the status Lemmy answered.
type lemmyExchange struct {
	url    string
	status int
}

// recordingLemmyTransport sends requests for the host in Lemmy's actor ids to
// the published Lemmy port and records every response. Any other host is
// refused, so the walk cannot leave the local stack.
type recordingLemmyTransport struct {
	lemmyHost string
	base      http.RoundTripper

	mu        sync.Mutex
	exchanges []lemmyExchange
}

// peerOrigin is a peer the suite reaches over HTTP from the host: every
// lemmyPeer, and Mbin (*mbinClient).
type peerOrigin interface {
	URL() string
	Host(t *testing.T) string
}

// laneOrigin returns the lane's peer as a peerOrigin; a peer with no host-side
// origin fails the scenario.
func laneOrigin(t *testing.T, h *harness) peerOrigin {
	t.Helper()
	origin, ok := h.peer.(peerOrigin)
	if !ok {
		t.Fatalf("peer %s has no host-side origin", h.peer.Name())
	}
	return origin
}

func newRecordingLemmyTransport(t *testing.T, lemmy peerOrigin) *recordingLemmyTransport {
	t.Helper()
	return &recordingLemmyTransport{lemmyHost: lemmy.Host(t), base: newPeerTransport(t, lemmy)}
}

// newPeerTransport dials every connection for the peer's host at the peer's
// published port and refuses any other host, so a client using it cannot
// leave the local stack.
func newPeerTransport(t *testing.T, peer peerOrigin) *http.Transport {
	t.Helper()
	published, err := url.Parse(peer.URL())
	require.NoError(t, err, "parse the published peer URL")
	publishedAddress := published.Host
	if published.Port() == "" {
		port := "80"
		if published.Scheme == "https" {
			port = "443"
		}
		publishedAddress = net.JoinHostPort(published.Hostname(), port)
	}
	peerHost := peer.Host(t)
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	return &http.Transport{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			if host != peerHost {
				return nil, fmt.Errorf("refusing to dial %s: only %s is the local peer", address, peerHost)
			}
			return dialer.DialContext(ctx, network, publishedAddress)
		},
		// An https peer (piefed.test) is served by handle-tls under its
		// local CA; the request's host is the TLS server name.
		TLSClientConfig: &tls.Config{RootCAs: handleTLSRootCAs(t), MinVersion: tls.VersionTLS12},
	}
}

// laneSoftware is the software lookup a direct lister uses: the name and
// version the lane's peer reported through nodeinfo, for its host only.
type laneSoftware struct {
	host, name, version string
}

func (software laneSoftware) SoftwareVersion(_ context.Context, _, host string) (name, version string) {
	if host != software.host {
		return "", ""
	}
	return software.name, software.version
}

// laneScheme is the scheme of the lane peer's ActivityPub ids: the Lemmys
// serve plain http, and PieFed, PyLova and Mbin sit behind handle-tls.
func laneScheme(t *testing.T, h *harness) string {
	t.Helper()
	switch h.peer.Name() {
	case "lemmy019", "lemmy10":
		return "http"
	case "piefed", "pylova", mbinLane.name:
		return "https"
	}
	t.Fatalf("peer %s has no listing scheme", h.peer.Name())
	return ""
}

// laneBridgeScheme is the scheme the lane runs the bridge on
// (BRIDGE_E2E_SCHEME, Makefile): https on mbin, http on every other lane.
func laneBridgeScheme() string { return envOr("BRIDGE_E2E_SCHEME", "http") }

// bridgeListsLaneScheme reports whether the running bridge reads the lane
// peer's listings over the scheme of the peer's own actor ids. The bridge
// passes its own scheme (BRIDGE_SCHEME) to its lister, so an http bridge reads
// an https peer over http and keeps no actor id from it (see
// pinHTTPBridgeInstanceListing).
func bridgeListsLaneScheme(t *testing.T, h *harness) bool {
	t.Helper()
	return laneBridgeScheme() == laneScheme(t, h)
}

// discoverLaneSoftware runs Tidepool's nodeinfo discovery against the lane's
// peer, as the running bridge's nodeinfo cache does, and requires the software
// the lane runs: Lemmy 0.19.20 and Lemmy 1.0.0-beta.3 both report "lemmy" and
// differ in version, PyLova reports PieFed's name.
func discoverLaneSoftware(t *testing.T, h *harness) laneSoftware {
	t.Helper()
	origin := laneOrigin(t, h)
	host := origin.Host(t)
	fetcher, err := nodeinfo.NewFetcher(
		&http.Client{Transport: newPeerTransport(t, origin), Timeout: 30 * time.Second}, "tidepool-e2e nodeinfo")
	require.NoError(t, err, "build the nodeinfo fetcher")
	discovery, err := fetcher.Discover(t.Context(), laneScheme(t, h), host)
	require.NoError(t, err, "discover the software of %s", host)
	var wantName, wantVersionPrefix string
	switch h.peer.Name() {
	case "lemmy019":
		wantName, wantVersionPrefix = "lemmy", "0.19."
	case "lemmy10":
		wantName, wantVersionPrefix = "lemmy", "1."
	case "piefed", "pylova":
		wantName = "piefed"
	case mbinLane.name:
		wantName = "mbin"
	default:
		t.Fatalf("peer %s has no expected nodeinfo software", h.peer.Name())
	}
	require.Equal(t, wantName, discovery.SoftwareName, "nodeinfo software.name of %s", host)
	require.True(t, strings.HasPrefix(discovery.SoftwareVersion, wantVersionPrefix),
		"nodeinfo software.version of %s is %q, want it to start with %q", host, discovery.SoftwareVersion, wantVersionPrefix)
	return laneSoftware{host: host, name: discovery.SoftwareName, version: discovery.SoftwareVersion}
}

// laneListerOptions are the options of a direct lister of the lane's peer:
// requests go through transport, and the software is what the peer's nodeinfo
// reports, and by-id requests are not paced. The caller adds page caps, page
// size and logger.
func laneListerOptions(t *testing.T, h *harness, transport *recordingLemmyTransport, userAgent string) ingest.LemmyListerOptions {
	t.Helper()
	return ingest.LemmyListerOptions{
		Client:    &http.Client{Transport: transport, Timeout: 30 * time.Second},
		Scheme:    laneScheme(t, h),
		UserAgent: userAgent,
		Software:  discoverLaneSoftware(t, h),
		Limiter:   unpacedHosts{},
	}
}

// laneListingPaths are the community list and post list paths a lister reads
// on the lane's peer.
func laneListingPaths(t *testing.T, h *harness) (communityList, postList string) {
	t.Helper()
	switch h.peer.Name() {
	case "lemmy019":
		return "/api/v3/community/list", "/api/v3/post/list"
	case "lemmy10":
		return "/api/v4/community/list", "/api/v4/post/list"
	case "piefed", "pylova":
		return "/api/alpha/community/list", "/api/alpha/post/list"
	case mbinLane.name:
		return "/api/magazines", "/api/entries"
	}
	t.Fatalf("peer %s has no listing paths", h.peer.Name())
	return "", ""
}

// requireExchangesOn requires at least one exchange, every one for path and
// answered 200, and returns their parsed URLs.
func requireExchangesOn(t *testing.T, walk string, exchanges []lemmyExchange, path string) []*url.URL {
	t.Helper()
	require.NotEmpty(t, exchanges, "%s made no request", walk)
	urls := make([]*url.URL, len(exchanges))
	for index, exchange := range exchanges {
		parsed, err := url.Parse(exchange.url)
		require.NoError(t, err, "%s: parse %s", walk, exchange.url)
		require.Equal(t, path, parsed.Path, "%s: request %d (%s)", walk, index+1, exchange.url)
		require.Equal(t, http.StatusOK, exchange.status, "%s: request %d (%s)", walk, index+1, exchange.url)
		urls[index] = parsed
	}
	return urls
}

func (transport *recordingLemmyTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Hostname() != transport.lemmyHost {
		return nil, fmt.Errorf("refusing a request to %s: only %s is the local Lemmy", request.URL, transport.lemmyHost)
	}
	response, err := transport.base.RoundTrip(request)
	if err != nil {
		return nil, err
	}
	transport.mu.Lock()
	transport.exchanges = append(transport.exchanges, lemmyExchange{url: request.URL.String(), status: response.StatusCode})
	transport.mu.Unlock()
	return response, nil
}

// recorded returns the exchanges so far and forgets them.
func (transport *recordingLemmyTransport) recorded() []lemmyExchange {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	exchanges := transport.exchanges
	transport.exchanges = nil
	return exchanges
}

// TestPostWalk_FindsCommunitiesOfLocalPosts: a LemmyLister walking the lane
// peer's local posts with a page size of 2, over the API the peer's nodeinfo
// selects, makes only requests the peer accepts, follows its paging past page
// 1, returns plain and NSFW communities, and from a mark finds the posts after
// it. On every lane but mbin the plain community's older post is featured
// before the walk from the mark:
//   - lemmy019 (/api/v3): the hidden community is not returned, and the
//     featured post, which Lemmy 0.19 lists first, does not stop the walk, so
//     its community is returned.
//   - lemmy10 (/api/v4, page_cursor), piefed and pylova (/api/alpha, page=N):
//     no hidden-community step, since neither Lemmy 1.0.0-beta.3 nor PieFed
//     1.8.8 has a hide route (peer_lemmy10.go HideCommunity, peer_piefed.go
//     HideCommunity). The featured post keeps its date order (Lemmy 1.0
//     orders featured posts first only outside sort new/old, lemmy-1.0
//     crates/db_views/post/src/impls.rs:577-584; ignore_sticky=true drops
//     PieFed's instance_sticky ordering, piefed app/api/alpha/utils/post.py
//     :456-458), so it sits below the mark and its community is not returned.
//   - mbin (/api/entries): mbinPostWalk, which does not require a second
//     page (Mbin's cached entry count, see there).
func TestPostWalk_FindsCommunitiesOfLocalPosts(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	if h.peer.Name() == mbinLane.name {
		mbinPostWalk(t, h)
		return
	}
	lemmy := h.lemmy(t)
	lemmyHost := lemmy.Host(t)
	_, postListPath := laneListingPaths(t, h)
	// Only Lemmy 0.19 has a hide-community route, and only Lemmy 0.19 lists
	// a featured post first in sort=New.
	hidesAndHoists := h.peer.Name() == "lemmy019"
	owner := lemmy.RegisterLemmyUser(t, h.uniqueName(t, "pw_own"))

	plainName := h.uniqueName(t, "pw_plain")
	plain := owner.CreateCommunity(t, plainName, "post walk "+plainName)
	nsfwName := h.uniqueName(t, "pw_nsfw")
	nsfw := owner.CreateCommunityWith(t, nsfwName, "post walk "+nsfwName, lemmyCommunityOptions{NSFW: true})
	var hidden lemmyCommunity
	if hidesAndHoists {
		hiddenName := h.uniqueName(t, "pw_hidden")
		hidden = owner.CreateCommunity(t, hiddenName, "post walk "+hiddenName)
	}

	// Created oldest first. The hidden community's post sits between the plain
	// and NSFW ones, so the page cap cannot explain its absence, and the NSFW
	// community's second post pushes the plain post to page 2 at a page size of
	// 2, so only following the peer's paging finds it.
	plainPost := owner.CreatePost(t, plain.ID, "post walk plain "+h.suffix, "plain")
	if hidesAndHoists {
		owner.CreatePost(t, hidden.ID, "post walk hidden "+h.suffix, "hidden")
	}
	owner.CreatePost(t, nsfw.ID, "post walk nsfw "+h.suffix, "nsfw")
	owner.CreatePost(t, nsfw.ID, "post walk nsfw again "+h.suffix, "nsfw again")

	transport := newRecordingLemmyTransport(t, lemmy)
	options := laneListerOptions(t, h, transport, "tidepool-e2e post walk")
	options.Logger = slog.New(slog.NewTextHandler(t.Output(), nil))
	options.PostLimit = 2
	lister, err := ingest.NewLemmyLister(options)
	require.NoError(t, err, "build the lister")

	if hidesAndHoists {
		require.NoError(t, lemmy.HideCommunity(hidden.ID, true), "hide community %s", hidden.APID)
		t.Cleanup(func() {
			if err := lemmy.HideCommunity(hidden.ID, false); err != nil {
				t.Errorf("unhide community %s: %v", hidden.APID, err)
			}
		})
	}

	// Other scenarios leave posts in the shared peer, but these are the newest,
	// well inside the 20 pages of 2 a walk from no mark reads.
	first := lister.RecentPostCommunities(t.Context(), lemmyHost, ingest.PostMark{})
	require.NoError(t, first.Err, "walk from no mark")
	requests := requireExchangesOn(t, "walk from no mark", transport.recorded(), postListPath)
	if len(requests) < 2 {
		t.Errorf("walk from no mark made %d requests, want it to page past page 1", len(requests))
	}
	assert.Contains(t, first.ActorIDs, plain.APID, "walk from no mark: plain community")
	assert.Contains(t, first.ActorIDs, nsfw.APID, "walk from no mark: NSFW community")
	if hidesAndHoists {
		assert.NotContains(t, first.ActorIDs, hidden.APID, "walk from no mark: hidden community")
	}

	mark := first.Newest
	require.False(t, mark.Published.IsZero(), "walk from no mark set no mark: %+v", mark)

	// The featured post is older than the mark. Where it is listed first, a
	// walk that stopped at it would read only the newest of the posts below.
	require.NoError(t, lemmy.FeaturePostLocal(plainPost.ID, true), "feature post %s", plainPost.APID)
	t.Cleanup(func() {
		if err := lemmy.FeaturePostLocal(plainPost.ID, false); err != nil {
			t.Errorf("unfeature post %s: %v", plainPost.APID, err)
		}
	})
	middleName := h.uniqueName(t, "pw_middle")
	middle := owner.CreateCommunity(t, middleName, "post walk "+middleName)
	newestName := h.uniqueName(t, "pw_newest")
	newest := owner.CreateCommunity(t, newestName, "post walk "+newestName)
	owner.CreatePost(t, nsfw.ID, "post walk after the mark nsfw "+h.suffix, "after the mark")
	owner.CreatePost(t, middle.ID, "post walk after the mark middle "+h.suffix, "after the mark")
	owner.CreatePost(t, newest.ID, "post walk after the mark newest "+h.suffix, "after the mark")

	second := lister.RecentPostCommunities(t.Context(), lemmyHost, mark)
	require.NoError(t, second.Err, "walk from the mark %+v", mark)
	requireExchangesOn(t, "walk from the mark", transport.recorded(), postListPath)
	assert.Contains(t, second.ActorIDs, nsfw.APID, "walk from the mark: oldest post after the mark")
	assert.Contains(t, second.ActorIDs, middle.APID, "walk from the mark: middle post after the mark")
	assert.Contains(t, second.ActorIDs, newest.APID, "walk from the mark: newest post after the mark")
	if hidesAndHoists {
		assert.Contains(t, second.ActorIDs, plain.APID, "walk from the mark: the featured post's community")
	} else {
		assert.NotContains(t, second.ActorIDs, plain.APID,
			"walk from the mark: the featured post keeps its date order below the mark")
	}
}

// mbinPostWalk is TestPostWalk on mbin: a walk from no mark over
// /api/entries succeeds, with every request answered 200, and finds the
// magazine of the newest entry; a walk from that walk's mark finds the
// magazine of an entry made after it and stops after one request.
//
// It does not require a page past the first. Mbin caches the /api/entries
// result count with no expiry while it is at most 1000 (mbin
// src/Pagination/NativeQueryAdapter.php:48-67, used with the app cache by
// src/Repository/ContentRepository.php:45-58), so once an earlier request of
// the suite counted fewer entries, pagination.maxPage stays stale and a p past
// it answers 500 (src/Pagination/Pagerfanta.php:197-224). Tidepool stops at
// the maxPage Mbin answers, so it cannot reach entries past a stale count over
// /api/entries. NEW GAP (upstream): mbin-entries-count-cached-forever.
func mbinPostWalk(t *testing.T, h *harness) {
	t.Helper()
	mbin := h.mbin(t)
	host := mbin.Host(t)
	_, postListPath := laneListingPaths(t, h)
	owner := mbin.RegisterMbinUser(t, h.uniqueName(t, "pw_own"))

	plainName := h.uniqueName(t, "pw_plain")
	plain := owner.CreateCommunity(t, plainName, "post walk "+plainName)
	owner.CreatePost(t, plain.ID, "post walk plain "+h.suffix, "the newest local entry")

	transport := newRecordingLemmyTransport(t, mbin)
	options := laneListerOptions(t, h, transport, "tidepool-e2e post walk")
	options.Logger = slog.New(slog.NewTextHandler(t.Output(), nil))
	lister, err := ingest.NewLemmyLister(options)
	require.NoError(t, err, "build the lister")

	first := lister.RecentPostCommunities(t.Context(), host, ingest.PostMark{})
	require.NoError(t, first.Err, "walk from no mark")
	requireExchangesOn(t, "walk from no mark", transport.recorded(), postListPath)
	assert.Contains(t, first.ActorIDs, plain.APID, "walk from no mark: the community of the newest entry")
	mark := first.Newest
	require.False(t, mark.Published.IsZero(), "walk from no mark set no mark: %+v", mark)

	afterName := h.uniqueName(t, "pw_after")
	after := owner.CreateCommunity(t, afterName, "post walk "+afterName)
	owner.CreatePost(t, after.ID, "post walk after the mark "+h.suffix, "after the mark")
	second := lister.RecentPostCommunities(t.Context(), host, mark)
	require.NoError(t, second.Err, "walk from the mark %+v", mark)
	if requests := requireExchangesOn(t, "walk from the mark", transport.recorded(), postListPath); len(requests) != 1 {
		t.Errorf("walk from the mark made %d requests, want only p=1: the mark is on it", len(requests))
	}
	assert.Contains(t, second.ActorIDs, after.APID, "walk from the mark: the entry after the mark")
}

// unpacedHosts is a HostLimiter that never waits: the direct listers send no
// by-id requests.
type unpacedHosts struct{}

func (unpacedHosts) WaitForHost(ctx context.Context, _ string) error { return ctx.Err() }
