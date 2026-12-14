package votes

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
)

// maxSeedResponseBytes caps a counts response — a Lemmy post_view or a
// Lemmy or PieFed resolve_object post is a few KB; anything near the cap is
// not the endpoint we think it is.
const maxSeedResponseBytes = 1 << 20 // 1 MiB

// maxSeedErrorBodyBytes is how much of a non-200 body is read: enough for a
// Lemmy or PieFed JSON error, which isMiss decodes.
const maxSeedErrorBodyBytes = 512

// maxSeedErrorSnippetBytes is how much of a non-200 body an error quotes.
const maxSeedErrorSnippetBytes = 200

// SeedStore is the slice of *Aggregator the seeder needs (tests inject
// recorders).
type SeedStore interface {
	SeedAggregates(ctx context.Context, subjectAPID string, upvotes, downvotes int) error
}

// PostCountSeeder imports historical vote counts for backfilled posts from
// the community host's public HTTP API — the seeding hook task 06's backfill
// calls, gated behind SEED_COUNTS_FROM_API, and the reseed-counts command's
// fetch. AP alone cannot provide this: outboxes announce historical Likes
// only sparsely, so without seeding backfilled posts start near zero. Counts
// are asked of the COMMUNITY's host, never a cross-host post's own: a post
// authored on host A in a community on host B is seeded from B's view of it,
// because A could assert any score it likes for its own post. The community
// IRI a caller passes must be the community the post is stored under: the
// seeder trusts that host for the post's counts and does not verify the
// binding, so callers must. Two APIs are spoken, chosen by the community
// host's nodeinfo software: PieFed's /api/alpha for "piefed" (PieFed and
// PyLova), Lemmy's /api/v3 for "lemmy" and for unknown software ("":
// discovery failed, timed out, or ctx was cancelled, so a Lemmy host whose
// discovery failed is still seeded and a non-Lemmy one yields an error the
// caller logs). A host running any other known software is never sent a
// request (the software lookup may run nodeinfo discovery against it).
// Comment counts are deliberately not seeded in v1 (one API call per comment
// would triple backfill egress for garnish); comments accumulate live votes
// only.
type PostCountSeeder struct {
	store     SeedStore
	software  SoftwareLookup
	client    *http.Client
	userAgent string
	logger    *slog.Logger
	// limiter paces every request and redirect hop to its host.
	limiter HostLimiter
}

// HostLimiter paces requests to one host.
type HostLimiter interface {
	WaitForHost(ctx context.Context, rawURL string) error
}

// SoftwareLookup answers a host's nodeinfo software name ("" when the host
// is unknown or its name could not be read). The seeder asks it for the
// community host before any request to pick PieFed's /api/alpha or Lemmy's
// /api/v3, and skips a host whose known software is neither; the origin
// verifier asks it for the voter host as the community_vouched gate.
type SoftwareLookup interface {
	Software(ctx context.Context, scheme, host string) string
}

// NewPostCountSeeder builds a seeder. client must be an SSRF-guarded HTTP
// client (ap.NewGuardedHTTPClient) — the API URL is derived from remote
// objects' self-asserted AP ids. software picks the community host's API
// (PieFed, Lemmy, or none) and must not be nil. limiter paces each request
// and each redirect hop to its host and must not be nil.
func NewPostCountSeeder(store SeedStore, software SoftwareLookup, client *http.Client, userAgent string, logger *slog.Logger, limiter HostLimiter) (*PostCountSeeder, error) {
	if store == nil {
		return nil, errors.NewValidationError("store", "must not be nil")
	}
	if software == nil {
		return nil, errors.NewValidationError("software", "must not be nil")
	}
	if client == nil {
		return nil, errors.NewValidationError("client", "must not be nil")
	}
	if limiter == nil {
		return nil, errors.NewValidationError("limiter", "must not be nil")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &PostCountSeeder{
		store: store, software: software, client: ap.PacedRedirectClient(client, limiter),
		userAgent: userAgent, logger: logger, limiter: limiter,
	}, nil
}

// lemmyCounts is the counts object every counts response carries (both
// Lemmy responses and PieFed's resolve_object). Every level of each response
// is a pointer so ABSENCE is detectable: a 200 whose JSON lacks the expected
// nesting (a proxy error page served as JSON, renamed fields in a future
// API, the wrong endpoint) must fail loudly, not
// decode cleanly to zeros — re-seeding REPLACES the baseline, so a silent
// 0/0 would overwrite a previously good one.
type lemmyCounts struct {
	Upvotes   *int `json:"upvotes"`
	Downvotes *int `json:"downvotes"`
}

// countsResponse is a decoded Lemmy or PieFed response that may carry post
// counts.
type countsResponse interface {
	counts() *lemmyCounts
	// countsPath names where the counts live, for the missing-fields error.
	countsPath() string
	// isMiss reports whether a non-200 answer means "this host has no counts
	// for the post" rather than a failure.
	isMiss(status int, body io.Reader) bool
}

// lemmyCountsResponse is the slice of GET /api/v3/post?id=N the seeder reads.
type lemmyCountsResponse struct {
	PostView *struct {
		Counts *lemmyCounts `json:"counts"`
	} `json:"post_view"`
}

func (r *lemmyCountsResponse) counts() *lemmyCounts {
	if r.PostView == nil {
		return nil
	}
	return r.PostView.Counts
}

func (r *lemmyCountsResponse) countsPath() string { return "post_view.counts" }

// isMiss is always false: the community host stores the post, so any non-200
// is a failure.
func (r *lemmyCountsResponse) isMiss(int, io.Reader) bool { return false }

// lemmyResolveResponse is the slice of GET /api/v3/resolve_object?q=<ap id>
// the seeder reads when the object is a post.
type lemmyResolveResponse struct {
	Post *struct {
		Counts *lemmyCounts `json:"counts"`
	} `json:"post"`
}

func (r *lemmyResolveResponse) counts() *lemmyCounts {
	if r.Post == nil {
		return nil
	}
	return r.Post.Counts
}

func (r *lemmyResolveResponse) countsPath() string { return "post.counts" }

// isMiss reports Lemmy's resolve_object miss: 400
// {"error":"couldnt_find_object"} (0.19) or {"error":"resolve_object_failed"}
// (1.0). 1.0 reports every failed anonymous local lookup (not found, URL
// parse failure, database error) as resolve_object_failed, and all are
// treated as misses: a host with a failing database is a quiet miss, which
// best-effort seeding accepts. (That holds for release builds; a debug-build
// Lemmy also does remote lookups for anonymous callers.) Any other non-200,
// a 404 included, is a host not answering as Lemmy and therefore a failure.
func (r *lemmyResolveResponse) isMiss(status int, body io.Reader) bool {
	if status != http.StatusBadRequest {
		return false
	}
	var lemmyError struct {
		Error string `json:"error"`
	}
	return json.NewDecoder(body).Decode(&lemmyError) == nil &&
		(lemmyError.Error == "couldnt_find_object" || lemmyError.Error == "resolve_object_failed")
}

// pieFedResolveResponse is the slice of PieFed's (and PyLova's)
// GET /api/alpha/resolve_object?q=<ap id> the seeder reads. A post answer
// carries the same post.counts nesting as Lemmy's resolve_object.
type pieFedResolveResponse struct {
	lemmyResolveResponse
}

// isMiss reports PieFed's resolve_object miss: 400 whose JSON "message" is
// exactly "No object found." (deleted posts answer the same). Every other
// non-200, a 400 "alpha api is not enabled" included, is a failure.
func (r *pieFedResolveResponse) isMiss(status int, body io.Reader) bool {
	if status != http.StatusBadRequest {
		return false
	}
	var pieFedError struct {
		Message string `json:"message"`
	}
	return json.NewDecoder(body).Decode(&pieFedError) == nil && pieFedError.Message == "No object found."
}

// SeedPostCounts fetches the post's current score from the community's host
// (FetchPostCounts) and stores it as the subject's seeded baseline
// (SeedAggregates). A miss or a skipped post is a quiet no-op;
// FetchPostCounts and SeedAggregates errors are returned for the caller to
// log — seeding is best-effort garnish on backfill, never fatal.
func (s *PostCountSeeder) SeedPostCounts(ctx context.Context, postAPID, communityIRI string) error {
	upvotes, downvotes, found, err := s.FetchPostCounts(ctx, postAPID, communityIRI)
	if err != nil || !found {
		return err
	}
	if err := s.store.SeedAggregates(ctx, postAPID, upvotes, downvotes); err != nil {
		return fmt.Errorf("votes: seed counts for %s: %w", postAPID, err)
	}
	s.logger.Debug("vote counts seeded from the community host's API",
		"post", postAPID, "community", communityIRI, "upvotes", upvotes, "downvotes", downvotes)
	return nil
}

// FetchPostCounts asks the community's host for the post's current score and
// returns it without storing anything. found=false with a nil error is a
// quiet miss or skip; the caller seeds nothing.
//
// communityIRI must be the community the post is stored under: the seeder
// trusts that host for the post's counts and does not verify the binding, so
// callers must. Every request goes to the community's host; the post's own
// host is never asked. Which endpoint depends on the community host's
// nodeinfo software:
//   - "piefed" (any case; PieFed and PyLova): GET
//     /api/alpha/resolve_object?q=<post AP id> for every post, whatever its
//     address shape or host. PieFed's miss, 400 {"message":"No object
//     found."}, is quiet.
//   - "lemmy", or unknown ("": discovery failed, timed out, or ctx was
//     cancelled): a same-host /post/N is GET /api/v3/post?id=N. Any other
//     same-host address (comments included) is a quiet no-op on a "lemmy"
//     host and, with no request, an error on a host of unknown software,
//     which may be a PieFed host whose discovery failed. A cross-host
//     post, under any http(s) address, is the community host's anonymous
//     /api/v3/resolve_object, which answers only from its local copy; Lemmy's
//     miss there (400 couldnt_find_object, or 1.0's resolve_object_failed) is
//     quiet. A non-Lemmy host of unknown software yields an error.
//   - any other known software: a quiet no-op (Debug log) with no request
//     (the software lookup may still run nodeinfo discovery against it).
//
// An AP id that is not an http(s) URL is a quiet no-op. An unusable
// communityIRI, fetch failures, a 200 without post counts, and negative
// counts are errors.
func (s *PostCountSeeder) FetchPostCounts(ctx context.Context, postAPID, communityIRI string) (upvotes, downvotes int, found bool, err error) {
	post, err := url.Parse(postAPID)
	if err != nil || post.Host == "" || (post.Scheme != "http" && post.Scheme != "https") {
		return 0, 0, false, nil
	}
	community, err := url.Parse(communityIRI)
	if err != nil || community.Host == "" || (community.Scheme != "http" && community.Scheme != "https") {
		return 0, 0, false, fmt.Errorf("votes: unusable community IRI %q for %s", communityIRI, postAPID)
	}
	host := strings.TrimSuffix(strings.ToLower(community.Host), ".")
	software := s.software.Software(ctx, community.Scheme, host)

	// Every request URL is built from the community's scheme and host; the
	// post's address only decides which endpoint to ask.
	api := url.URL{Scheme: community.Scheme, Host: community.Host}
	var payload countsResponse
	switch {
	case strings.EqualFold(software, "piefed"):
		api.Path, api.RawQuery = "/api/alpha/resolve_object", url.Values{"q": {postAPID}}.Encode()
		payload = &pieFedResolveResponse{}
	// Unknown software ("": discovery failed or ctx ended) is not a confirmed
	// non-Lemmy host and takes the /api/v3 path.
	case software != "" && !strings.EqualFold(software, "lemmy"):
		s.logger.Debug("vote counts not seeded: community host runs software the seeder does not speak",
			"post", postAPID, "community", communityIRI, "software", software)
		return 0, 0, false, nil
	case post.Host == community.Host:
		_, postID, ok := lemmyPostRef(postAPID)
		if !ok && software == "" {
			return 0, 0, false, fmt.Errorf("votes: community host %s of %s runs unknown software and %s is not a Lemmy /post/N address",
				host, communityIRI, postAPID)
		}
		if !ok {
			return 0, 0, false, nil
		}
		api.Path, api.RawQuery = "/api/v3/post", "id="+postID
		payload = &lemmyCountsResponse{}
	default:
		api.Path, api.RawQuery = "/api/v3/resolve_object", url.Values{"q": {postAPID}}.Encode()
		payload = &lemmyResolveResponse{}
	}
	apiURL := api.String()

	found, err = s.fetchCounts(ctx, postAPID, apiURL, payload)
	if err != nil {
		return 0, 0, false, err
	}
	if !found {
		s.logger.Debug("vote counts not seeded: community host has no counts for the post",
			"post", postAPID, "community", communityIRI)
		return 0, 0, false, nil
	}
	counts := payload.counts()
	if counts == nil || counts.Upvotes == nil || counts.Downvotes == nil {
		return 0, 0, false, fmt.Errorf("votes: counts response for %s from %s lacks %s.{upvotes,downvotes}",
			postAPID, apiURL, payload.countsPath())
	}
	upvotes, downvotes = *counts.Upvotes, *counts.Downvotes
	if upvotes < 0 || downvotes < 0 {
		return 0, 0, false, fmt.Errorf("votes: counts for %s from %s are negative (up=%d down=%d)",
			postAPID, apiURL, upvotes, downvotes)
	}
	return upvotes, downvotes, true, nil
}

// fetchCounts waits on the limiter for apiURL's host, GETs apiURL and decodes
// the bounded JSON body into payload. A non-200 that payload.isMiss accepts
// reports found=false and no error; every other non-200 is an error quoting
// the start of the body.
func (s *PostCountSeeder) fetchCounts(ctx context.Context, postAPID, apiURL string, payload countsResponse) (bool, error) {
	if err := s.limiter.WaitForHost(ctx, apiURL); err != nil {
		return false, fmt.Errorf("votes: wait on the host limiter for %s from %s: %w", postAPID, apiURL, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL, nil)
	if err != nil {
		return false, fmt.Errorf("votes: build counts request for %s from %s: %w", postAPID, apiURL, err)
	}
	req.Header.Set("Accept", "application/json")
	if s.userAgent != "" {
		req.Header.Set("User-Agent", s.userAgent)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return false, fmt.Errorf("votes: fetch counts for %s from %s: %w", postAPID, apiURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		prefix, err := io.ReadAll(io.LimitReader(resp.Body, maxSeedErrorBodyBytes))
		if err != nil {
			return false, fmt.Errorf("votes: fetch counts for %s from %s: unexpected status %d, read body: %w",
				postAPID, apiURL, resp.StatusCode, err)
		}
		if payload.isMiss(resp.StatusCode, bytes.NewReader(prefix)) {
			return false, nil
		}
		return false, fmt.Errorf("votes: fetch counts for %s from %s: unexpected status %d: %q",
			postAPID, apiURL, resp.StatusCode, errorSnippet(prefix))
	}
	body := io.LimitReader(resp.Body, maxSeedResponseBytes)

	if err := json.NewDecoder(body).Decode(payload); err != nil {
		return false, fmt.Errorf("votes: decode counts for %s from %s: %w", postAPID, apiURL, err)
	}
	return true, nil
}

// errorSnippet is the start of a non-200 body for an error message, cut to
// maxSeedErrorSnippetBytes and made valid UTF-8; the caller quotes it with %q
// so control characters are escaped.
func errorSnippet(body []byte) string {
	if len(body) > maxSeedErrorSnippetBytes {
		body = body[:maxSeedErrorSnippetBytes]
	}
	return strings.ToValidUTF8(string(body), "")
}

// lemmyPostRef validates a Lemmy post AP id (http(s)://host/post/123) and
// returns it parsed with its numeric post id. Anything else (comments,
// non-Lemmy URL shapes, native Coves objects) reports ok=false; these are the
// shapes TestLemmyPostAPIURL pins.
func lemmyPostRef(postAPID string) (post *url.URL, postID string, ok bool) {
	post, err := url.Parse(postAPID)
	if err != nil || post.Host == "" || (post.Scheme != "http" && post.Scheme != "https") {
		return nil, "", false
	}
	postID, ok = strings.CutPrefix(post.Path, "/post/")
	if !ok || postID == "" || strings.ContainsRune(postID, '/') {
		return nil, "", false
	}
	for _, r := range postID {
		if r < '0' || r > '9' {
			return nil, "", false
		}
	}
	return post, postID, true
}

// lemmyPostAPIURL is the post's own host's counts endpoint for a Lemmy post
// AP id: https://host/post/123 → https://host/api/v3/post?id=123, ok=false
// for every shape lemmyPostRef refuses. SeedPostCounts does not request it:
// it builds every request from the community's host.
func lemmyPostAPIURL(postAPID string) (string, bool) {
	post, postID, ok := lemmyPostRef(postAPID)
	if !ok {
		return "", false
	}
	api := url.URL{Scheme: post.Scheme, Host: post.Host, Path: "/api/v3/post", RawQuery: "id=" + postID}
	return api.String(), true
}
