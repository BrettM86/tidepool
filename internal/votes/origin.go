package votes

import (
	"context"
	stderrors "errors"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/hostgate"
)

// Origin verification (PLAN.md decision 21). An inbound vote reaches us inside
// the community's Announce, which signs only the community; nothing proves the
// voter cast it. Before a vote may become a record in the voter's repo, its
// activity is fetched from the voter's own instance and must match the claim.
// The one exception: a PieFed vote whose Like answers 404/410 is vouched for
// by the community that signed its Announce when that community is on the
// voter's own host; this adds no forgery power, since that host could serve
// a forged Like anyway. Anything not verified stays in the aggregate.

// VoteClaim is what an inbound vote claims: its activity id, voter, subject
// and type (ap.TypeLike or ap.TypeDislike). Announcer is the AP id of the
// community whose signature-verified Announce delivered the vote, "" when
// unknown (a vote stored before migration 083).
type VoteClaim struct {
	ActivityID, Actor, Object, Type string
	Announcer                       string
}

// OriginVerdict is the stored outcome of checking a vote at the voter's origin.
type OriginVerdict string

const (
	// OriginVerified: the origin serves the claimed activity. Final.
	OriginVerified OriginVerdict = "verified"
	// OriginMismatch: the activity id is not a vote activity URL on the
	// voter's host, the origin answered with a redirect, or the served
	// document is a different activity (an empty id included). Final.
	OriginMismatch OriginVerdict = "mismatch"
	// OriginNotFound: 400/401/403/404/410 or a Tombstone. Final: an origin
	// that refuses our signed fetch (401/403) is not asked again.
	OriginNotFound OriginVerdict = "not_found"
	// OriginExpired: still unavailable when the vote left the window. Final.
	OriginExpired OriginVerdict = "expired"
	// OriginUnavailable: timeout, network error, 429, 5xx, an unparseable
	// body, an egress refusal (the SSRF guard), or a missing Like whose
	// voter host's software is unknown. Retried inside the window.
	OriginUnavailable OriginVerdict = "unavailable"
	// OriginCommunityVouched: PieFed (and PyLova, which reports "piefed")
	// federates a vote in its own local community only inside that
	// community's Announce and serves no Like at its id. Such a vote is
	// vouched for by the community when the Like answered 404 or 410 (any
	// 410 body; not a 200 Tombstone body, not 401/403), the signing
	// Announcer shares the voter's host, that host's nodeinfo software is
	// "piefed", and the voter resolves there to an actor document with the
	// claimed id. Final; it becomes a record like OriginVerified.
	OriginCommunityVouched OriginVerdict = "community_vouched"
)

// OriginVerifier checks a vote claim at the voter's origin. deferred means no
// fetch slot was free (rate limit, host backoff or a host gate hold) or the caller's context
// ended first (the inline 2s, the sweep's per-fetch deadline, shutdown); the
// verdict is then "" and nothing is stored.
type OriginVerifier interface {
	Verify(ctx context.Context, claim VoteClaim) (verdict OriginVerdict, deferred bool)
}

// OriginFetcher fetches an object whose final URL keeps the requested
// authority (*ap.Client).
type OriginFetcher interface {
	FetchObjectSameAuthority(ctx context.Context, iri string) (*ap.Object, error)
	RefusesRedirects() bool
}

// OriginVerifierOptions pace the verifier. HostRPS and GlobalRPS are fetch
// START rates (burst 1); Timeout bounds the caller's wait for one fetch. In
// production the fetcher is a dedicated client that never retries.
type OriginVerifierOptions struct {
	HostRPS   float64
	GlobalRPS float64
	Timeout   time.Duration
	Now       func() time.Time
}

const (
	// DefaultVerifyHostRPS is the default fetch start rate per voter host.
	DefaultVerifyHostRPS = 1
	// DefaultVerifyGlobalRPS is the default fetch start rate over all hosts.
	DefaultVerifyGlobalRPS = 5
	// DefaultVerifyTimeout is the default bound on one fetch; a caller's
	// shorter deadline wins.
	DefaultVerifyTimeout = 10 * time.Second

	// A host that answered 'unavailable' is not fetched for originFirstBackoff,
	// doubling per further failure (at most originMaxBackoffShift doublings)
	// up to originMaxBackoff; any definitive answer resets it.
	originFirstBackoff    = 30 * time.Second
	originMaxBackoff      = 15 * time.Minute
	originMaxBackoffShift = 5
)

// NewOriginVerifier builds the origin verifier. software answers a voter
// host's nodeinfo software name, which gates OriginCommunityVouched; it must
// not be nil. Non-positive options take the defaults.
func NewOriginVerifier(fetcher OriginFetcher, software SoftwareLookup, opts OriginVerifierOptions, logger *slog.Logger) (OriginVerifier, error) {
	if fetcher == nil {
		return nil, errors.NewValidationError("fetcher", "must not be nil")
	}
	if software == nil {
		return nil, errors.NewValidationError("software", "must not be nil")
	}
	if !fetcher.RefusesRedirects() {
		// An open redirect on the voter's host could serve any document as
		// the activity.
		return nil, errors.NewValidationError("fetcher", "must refuse redirects")
	}
	if opts.HostRPS <= 0 {
		opts.HostRPS = DefaultVerifyHostRPS
	}
	if opts.GlobalRPS <= 0 {
		opts.GlobalRPS = DefaultVerifyGlobalRPS
	}
	if opts.Timeout <= 0 {
		opts.Timeout = DefaultVerifyTimeout
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &originVerifier{
		fetcher: fetcher, software: software, hostRPS: rate.Limit(opts.HostRPS), timeout: opts.Timeout, now: opts.Now, logger: logger,
		global: rate.NewLimiter(rate.Limit(opts.GlobalRPS), 1),
		hosts:  map[string]*originHost{},
	}, nil
}

type originVerifier struct {
	fetcher  OriginFetcher
	software SoftwareLookup
	hostRPS  rate.Limit
	timeout  time.Duration
	now      func() time.Time
	logger   *slog.Logger

	// mu guards the buckets and backoffs; it is never held during a fetch.
	// The host map grows with the hosts of eligible voters only (all in
	// memory; a restart starts every bucket full).
	mu     sync.Mutex
	global *rate.Limiter
	hosts  map[string]*originHost
}

type originHost struct {
	bucket       *rate.Limiter
	backoffUntil time.Time
	failures     int
}

func (v *originVerifier) Verify(ctx context.Context, claim VoteClaim) (OriginVerdict, bool) {
	if !voteActivityURL(claim.ActivityID) || !ap.SameAuthority(claim.ActivityID, claim.Actor) {
		return OriginMismatch, false
	}
	host := hostOf(claim.Actor)
	if !v.admit(host) {
		return "", true
	}
	fetchCtx, cancel := context.WithTimeout(ctx, v.timeout)
	fetched, err := v.fetcher.FetchObjectSameAuthority(fetchCtx, claim.ActivityID)
	cancel()
	if ctx.Err() != nil || stderrors.Is(err, ap.ErrRateLimitWait) || heldBeforeSend(err) {
		// Our caller gave up (shutdown), our own per-host limiter refused the
		// fetch, or a host gate hold refused it before it was sent: none says
		// anything about the origin, so nothing is stored and the host is not
		// backed off (the gate's hold already holds it off). A fetch the
		// origin answered 429 was sent: it is unavailable and backs off.
		return "", true
	}
	verdict := classifyOrigin(claim, fetched, err)
	if verdict == OriginNotFound && likeMissing(err) &&
		claim.Announcer != "" && ap.SameAuthority(claim.Announcer, claim.Actor) {
		var deferred bool
		if verdict, deferred = v.communityVouch(ctx, claim); deferred {
			return "", true
		}
	}
	v.settle(host, verdict)
	if verdict == OriginUnavailable {
		v.logger.Debug("vote origin unavailable", "activity", claim.ActivityID, "error", err)
	}
	return verdict, false
}

// communityVouch decides a vote whose Like is missing at a voter host that
// also signed the vote's Announce: community_vouched when the host runs
// PieFed and the voter resolves to an actor document with the claimed id;
// unavailable when the host's software is unknown ("", which may be a
// failed read) or the actor fetch fails transiently; mismatch when the
// actor fetch is a refused redirect; otherwise not_found. deferred means the
// caller's context ended first or our own per-host limiter refused the actor
// fetch (ap.ErrRateLimitWait) or a host gate hold refused it before it was
// sent (heldBeforeSend). The actor fetch rides the Like fetch's
// admission; a nodeinfo discovery for a host with no stored software name
// can make up to 2 more requests outside the verifier's buckets.
func (v *originVerifier) communityVouch(ctx context.Context, claim VoteClaim) (OriginVerdict, bool) {
	actor, err := url.Parse(claim.Actor)
	if err != nil {
		return OriginNotFound, false
	}
	software := v.software.Software(ctx, actor.Scheme, strings.ToLower(actor.Host))
	if ctx.Err() != nil {
		return "", true
	}
	if software == "" {
		v.logger.Debug("vote origin voter software unknown", "host", actor.Host)
		return OriginUnavailable, false
	}
	if !strings.EqualFold(software, "piefed") {
		return OriginNotFound, false
	}
	fetchCtx, cancel := context.WithTimeout(ctx, v.timeout)
	fetched, err := v.fetcher.FetchObjectSameAuthority(fetchCtx, claim.Actor)
	cancel()
	if ctx.Err() != nil || stderrors.Is(err, ap.ErrRateLimitWait) || heldBeforeSend(err) {
		return "", true
	}
	if err != nil {
		verdict := fetchErrorVerdict(err)
		if verdict == OriginUnavailable {
			v.logger.Debug("vote origin voter unavailable", "actor", claim.Actor, "error", err)
		}
		return verdict, false
	}
	if fetched == nil || fetched.ID != claim.Actor || !fetched.IsActor() {
		return OriginNotFound, false
	}
	return OriginCommunityVouched, false
}

// heldBeforeSend reports whether a fetch's err is a host gate hold that
// refused it before anything was sent: a *hostgate.RetryAtError that is not
// also an ap.HTTPError (a fetch answered 429 was sent).
func heldBeforeSend(err error) bool {
	var retryAt *hostgate.RetryAtError
	var httpErr ap.HTTPError
	return stderrors.As(err, &retryAt) && !stderrors.As(err, &httpErr)
}

// likeMissing reports whether a Like fetch failed because the origin
// answered 404 or 410 (any 410 counts, whatever its body, as a GoneError):
// not a 401/403 refusal, a 400, or a 200 Tombstone body (the vote was
// undone). It must stay a subset of fetchErrorVerdict's not_found cases.
func likeMissing(err error) bool {
	var gone ap.GoneError
	var refused ap.AccessRefusedError
	var httpErr ap.HTTPError
	switch {
	case stderrors.As(err, &gone):
		return true
	case stderrors.As(err, &refused):
		return false
	case errors.IsNotFound(err):
		return true
	case stderrors.As(err, &httpErr):
		// Reached only by fakes: *ap.Client returns a NotFoundError for 404
		// and a GoneError for 410.
		return httpErr.StatusCode == http.StatusNotFound || httpErr.StatusCode == http.StatusGone
	}
	return false
}

// admit is the paired admission check: a fetch starts only when the host is
// not backing off and BOTH the host's and the global bucket hold a token now.
// A refusal consumes neither.
func (v *originVerifier) admit(host string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	now := v.now()
	h := v.hosts[host]
	if h == nil {
		h = &originHost{bucket: rate.NewLimiter(v.hostRPS, 1)}
		v.hosts[host] = h
	}
	if now.Before(h.backoffUntil) || h.bucket.TokensAt(now) < 1 || v.global.TokensAt(now) < 1 {
		return false
	}
	h.bucket.AllowN(now, 1)
	v.global.AllowN(now, 1)
	return true
}

// settle moves the host's backoff after a fetch.
func (v *originVerifier) settle(host string, verdict OriginVerdict) {
	v.mu.Lock()
	defer v.mu.Unlock()
	h := v.hosts[host]
	if verdict != OriginUnavailable {
		h.failures, h.backoffUntil = 0, time.Time{}
		return
	}
	backoff := originFirstBackoff << min(h.failures, originMaxBackoffShift)
	h.failures++
	h.backoffUntil = v.now().Add(min(backoff, originMaxBackoff))
}

// classifyOrigin maps a fetch outcome to a verdict.
func classifyOrigin(claim VoteClaim, fetched *ap.Object, err error) OriginVerdict {
	if err != nil {
		return fetchErrorVerdict(err)
	}
	if fetched == nil {
		return OriginUnavailable
	}
	if fetched.IsTombstone() {
		return OriginNotFound
	}
	if fetched.ID != claim.ActivityID || fetched.Type != claim.Type ||
		refID(fetched.Actor) != claim.Actor || refID(fetched.Object) != claim.Object {
		return OriginMismatch
	}
	return OriginVerified
}

// fetchErrorVerdict maps a failed fetch to a verdict.
func fetchErrorVerdict(err error) OriginVerdict {
	var httpErr ap.HTTPError
	switch {
	case errors.IsNotFound(err), errors.IsTombstoned(err):
		return OriginNotFound
	case isRefusedRedirect(err):
		return OriginMismatch
	case stderrors.As(err, &httpErr):
		switch httpErr.StatusCode {
		case 400, 401, 403, 404, 410:
			// Lemmy answers a missing activity with 400.
			return OriginNotFound
		}
	}
	return OriginUnavailable
}

// isRefusedRedirect reports the fetcher's refusal to follow a redirect (the
// verification client follows none). Other validation errors (the egress guard, a bad URL)
// prove nothing about the vote and are 'unavailable'.
func isRefusedRedirect(err error) bool {
	var validation errors.ValidationError
	return stderrors.As(err, &validation) && validation.Field == "redirect"
}

// voteActivityURL reports whether id has the shape Lemmy and PieFed give vote
// activities: a path of exactly /activities/like/<segment> or
// /activities/dislike/<segment> (prefix case-insensitive), one non-empty
// segment that is not "." or "..", no percent-escape anywhere, no query or
// fragment. Anything else could resolve to a user upload on the voter's host
// that merely looks like the claimed activity.
func voteActivityURL(id string) bool {
	u, err := url.Parse(id)
	if err != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(id, "#") {
		return false
	}
	path := u.EscapedPath()
	if strings.Contains(path, "%") {
		return false
	}
	lower := strings.ToLower(path)
	var segment string
	switch {
	case strings.HasPrefix(lower, "/activities/like/"):
		segment = path[len("/activities/like/"):]
	case strings.HasPrefix(lower, "/activities/dislike/"):
		segment = path[len("/activities/dislike/"):]
	default:
		return false
	}
	return segment != "" && segment != "." && segment != ".." && !strings.Contains(segment, "/")
}

// hostOf is the lower-cased host of an absolute URL ("" when unparseable).
func hostOf(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Host)
}
