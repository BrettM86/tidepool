package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
	"unicode"

	"golang.org/x/time/rate"

	"tidepool/internal/ap"
	"tidepool/internal/config"
	"tidepool/internal/db"
	"tidepool/internal/echo"
	"tidepool/internal/materialize"
	"tidepool/internal/nodeinfo"
	"tidepool/internal/store"
	"tidepool/internal/votes"
)

// reseedCountsPageSize is how many posts one host's walk reads per query.
const reseedCountsPageSize = 500

// reseedCountsProgressEvery is how many posts pass between progress lines.
const reseedCountsProgressEvery = 500

// reseedCountsHTTPTimeout bounds one counts request.
const reseedCountsHTTPTimeout = 30 * time.Second

// reseedCountsOptions is the parsed reseed-counts command line.
type reseedCountsOptions struct {
	Hosts   []string
	RPS     float64
	AfterID int64
	DryRun  bool
}

// reseedCountsSummary is what one reseed-counts run did. LastID is the
// highest ap_objects id walked when every host's walk finished with no
// failed post. Otherwise it is the lowest resume point of any host that
// stopped early or had a failed post, where a host's resume point is the
// last post it completed before its first failed or interrupted one, so
// --after-id LastID never skips a failed or interrupted post.
type reseedCountsSummary struct {
	Seeded int
	Missed int
	Failed int
	LastID int64
}

// reseedCountsDeps is what runReseedCounts reaches: the database it walks,
// the store seeds are written through, the HTTP client and software lookup
// the seeder uses, the User-Agent it sends, the writer dry-run lines go to,
// and the logger.
type reseedCountsDeps struct {
	DB        *sql.DB
	Store     votes.SeedStore
	Client    *http.Client
	Software  votes.SoftwareLookup
	UserAgent string
	Out       io.Writer
	Logger    *slog.Logger
}

// hostFlags collects repeated --host values as lowercased host[:port] with
// any trailing dot trimmed.
type hostFlags []string

func (h *hostFlags) String() string { return strings.Join(*h, ",") }

func (h *hostFlags) Set(value string) error {
	host := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(value)), ".")
	if host == "" {
		return fmt.Errorf("must not be empty")
	}
	if strings.ContainsAny(host, "/?#@") || strings.IndexFunc(host, unicode.IsSpace) >= 0 {
		return fmt.Errorf("must be a bare host[:port], without scheme, path, query, fragment, userinfo or whitespace")
	}
	for _, existing := range *h {
		if existing == host {
			return fmt.Errorf("%s is named more than once", host)
		}
	}
	*h = append(*h, host)
	return nil
}

// parseReseedCountsArgs parses the arguments after "reseed-counts":
// --host (required, repeatable, a bare host[:port], lowercased with a
// trailing dot trimmed, each named once), --rps (default 1, positive and
// finite), --after-id (default 0, not negative) and --dry-run. An unknown
// flag or a positional argument is refused.
func parseReseedCountsArgs(args []string) (reseedCountsOptions, error) {
	flags := flag.NewFlagSet("reseed-counts", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var hosts hostFlags
	flags.Var(&hosts, "host", "community host whose bridged posts are re-seeded (repeatable)")
	rps := flags.Float64("rps", 1, "requests a second to each host")
	afterID := flags.Int64("after-id", 0, "walk only ap_objects ids above this one")
	dryRun := flags.Bool("dry-run", false, "fetch and print counts without writing")
	if err := flags.Parse(args); err != nil {
		return reseedCountsOptions{}, fmt.Errorf("reseed-counts: %w", err)
	}
	if flags.NArg() > 0 {
		return reseedCountsOptions{}, fmt.Errorf("reseed-counts: unexpected argument %q", flags.Arg(0))
	}
	if len(hosts) == 0 {
		return reseedCountsOptions{}, fmt.Errorf("reseed-counts: at least one --host is required")
	}
	if !(*rps > 0) || math.IsInf(*rps, 1) {
		return reseedCountsOptions{}, fmt.Errorf("reseed-counts: --rps must be positive, got %v", *rps)
	}
	if *afterID < 0 {
		return reseedCountsOptions{}, fmt.Errorf("reseed-counts: --after-id must not be negative, got %d", *afterID)
	}
	return reseedCountsOptions{Hosts: []string(hosts), RPS: *rps, AfterID: *afterID, DryRun: *dryRun}, nil
}

// reseedCountsCommand runs reseed-counts against the configured database. It
// reads DATABASE_URL, ENVIRONMENT, USER_AGENT and BRIDGE_HOSTNAME only and
// never calls config.Load. It returns an error when any post failed, after
// the summary is logged.
func reseedCountsCommand(ctx context.Context, logger *slog.Logger, options reseedCountsOptions) error {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return fmt.Errorf("reseed-counts: DATABASE_URL is required")
	}
	userAgent := os.Getenv("USER_AGENT")
	if userAgent == "" {
		hostname := os.Getenv("BRIDGE_HOSTNAME")
		if hostname == "" {
			return fmt.Errorf("reseed-counts: USER_AGENT or BRIDGE_HOSTNAME is required")
		}
		userAgent = fmt.Sprintf("tidepool/0.1 (Coves bridge; +https://%s)", hostname)
	}
	// The SSRF guard is relaxed only when ENVIRONMENT is development; unset
	// or any other value keeps it on.
	allowPrivate := reseedAllowsPrivateAddresses(os.Getenv("ENVIRONMENT"))

	database, err := db.Open(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("reseed-counts: %w", err)
	}
	defer func() { _ = database.Close() }()

	objects := store.NewAPObjects(database)
	echoClassifier, err := echo.New(echo.Options{
		Objects:         objects,
		OutboundObjects: store.NewOutboundObjects(database),
		Activities:      store.NewOutboundActivities(database),
		Actors:          store.NewAPActors(database),
	})
	if err != nil {
		return fmt.Errorf("reseed-counts: %w", err)
	}
	aggregator, err := votes.NewAggregator(database, objects, store.NewCommunities(database),
		unreadableRecords{}, echoClassifier, logger)
	if err != nil {
		return fmt.Errorf("reseed-counts: %w", err)
	}
	fetcher, err := nodeinfo.NewFetcher(ap.NewGuardedHTTPClient(allowPrivate, reseedCountsHTTPTimeout), userAgent)
	if err != nil {
		return fmt.Errorf("reseed-counts: nodeinfo fetcher: %w", err)
	}
	software, err := nodeinfo.NewCache(nodeinfo.CacheOptions{Fetcher: fetcher, Store: store.NewInstances(database), Logger: logger})
	if err != nil {
		return fmt.Errorf("reseed-counts: nodeinfo cache: %w", err)
	}

	_, err = runReseedCounts(ctx, reseedCountsDeps{
		DB:        database,
		Store:     aggregator,
		Client:    ap.NewGuardedHTTPClient(allowPrivate, reseedCountsHTTPTimeout),
		Software:  software,
		UserAgent: userAgent,
		Out:       os.Stdout,
		Logger:    logger,
	}, options)
	return err
}

// reseedAllowsPrivateAddresses reports whether the SSRF guard is relaxed for
// environment: only in development.
func reseedAllowsPrivateAddresses(environment string) bool {
	return environment == config.EnvironmentDevelopment
}

// unreadableRecords is the aggregator's RecordReader in reseed-counts.
// SeedAggregates reads no records (it binds subjects through ap_objects
// only), so the command opens no repo and needs no BRIDGE_KEK; a read
// reaching here is an error rather than a guess.
type unreadableRecords struct{}

func (unreadableRecords) GetRecord(_ context.Context, did, collection, rkey string) (map[string]any, string, error) {
	return nil, "", fmt.Errorf("reseed-counts: no record reader, cannot read %s/%s/%s", did, collection, rkey)
}

// reseedHostLimiter paces requests per host (burst 1) for one run. It
// replaces the server's limiter: reseed-counts runs in its own process.
type reseedHostLimiter struct {
	perSecond rate.Limit

	mu       sync.Mutex
	limiters map[string]*rate.Limiter
}

func newReseedHostLimiter(perSecond float64) *reseedHostLimiter {
	return &reseedHostLimiter{perSecond: rate.Limit(perSecond), limiters: map[string]*rate.Limiter{}}
}

func (l *reseedHostLimiter) WaitForHost(ctx context.Context, rawURL string) error {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("reseed-counts: parse %q: %w", rawURL, err)
	}
	// host[:port], the form --host names a host by: two hosts on one address
	// with different ports are paced apart.
	host := strings.TrimSuffix(strings.ToLower(parsed.Host), ".")
	l.mu.Lock()
	limiter, ok := l.limiters[host]
	if !ok {
		limiter = rate.NewLimiter(l.perSecond, 1)
		l.limiters[host] = limiter
	}
	l.mu.Unlock()
	if err := limiter.Wait(ctx); err != nil {
		return fmt.Errorf("reseed-counts: wait on the limiter for %s: %w", host, err)
	}
	return nil
}

// reseedPostRow is one post the walk visits.
type reseedPostRow struct {
	id           int64
	apID         string
	communityIRI string
}

// reseedRun is one run's shared state across the host walks.
type reseedRun struct {
	deps    reseedCountsDeps
	options reseedCountsOptions
	seeder  *votes.PostCountSeeder

	mu      sync.Mutex
	summary reseedCountsSummary
	walked  int
}

// runReseedCounts walks the live bridged post mappings (origin fediverse,
// not deleted, post collections) of communities whose AP id is on one of
// options.Hosts, ascending id above options.AfterID, and seeds each post's
// counts from its community's host. Hosts are walked in parallel, each paced
// at options.RPS. A named host whose nodeinfo software is neither PieFed
// (PieFed and PyLova) nor Lemmy is refused before any counts request: its
// walk ends with an error naming it. A post whose fetch or seed fails is
// counted and logged and the walk carries on; an error listing posts, or
// cancellation, stops that host's walk, and a post interrupted by
// cancellation is not counted as failed. A dry run prints
// "<id> <ap id> up=N down=N" for each post the host has counts for and
// writes no vote counts. Progress is logged every 500 posts and the summary
// at the end. The summary is returned in every case, with an error when any
// walk stopped early or any post failed.
func runReseedCounts(ctx context.Context, deps reseedCountsDeps, options reseedCountsOptions) (reseedCountsSummary, error) {
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
		deps.Logger = logger
	}
	seeder, err := votes.NewPostCountSeeder(deps.Store, deps.Software, deps.Client, deps.UserAgent,
		logger, newReseedHostLimiter(options.RPS))
	if err != nil {
		return reseedCountsSummary{}, fmt.Errorf("reseed-counts: %w", err)
	}
	run := &reseedRun{deps: deps, options: options, seeder: seeder}

	results := make([]hostWalk, len(options.Hosts))
	var wait sync.WaitGroup
	for i, host := range options.Hosts {
		wait.Add(1)
		go func() {
			defer wait.Done()
			results[i] = run.walkHost(ctx, host)
		}()
	}
	wait.Wait()

	var errs []error
	var highest int64
	resumeFrom := int64(-1)
	for _, result := range results {
		highest = max(highest, result.resumeID)
		if result.err != nil {
			errs = append(errs, result.err)
		}
		if result.err != nil || result.failed {
			if resumeFrom < 0 || result.resumeID < resumeFrom {
				resumeFrom = result.resumeID
			}
		}
	}
	summary := run.summary
	summary.LastID = highest
	if resumeFrom >= 0 {
		summary.LastID = resumeFrom
	}
	logger.Info("reseed-counts summary",
		"hosts", strings.Join(options.Hosts, ","), "dry_run", options.DryRun,
		"seeded", summary.Seeded, "missed", summary.Missed, "failed", summary.Failed,
		"last_id", summary.LastID, "complete", len(errs) == 0)
	if summary.Failed > 0 {
		errs = append(errs, fmt.Errorf("reseed-counts: %d posts failed; re-run with --after-id %d once the cause is fixed (running again is safe)",
			summary.Failed, summary.LastID))
	}
	if err := errors.Join(errs...); err != nil {
		return summary, fmt.Errorf("reseed-counts: the run did not complete cleanly: %w", err)
	}
	return summary, nil
}

// hostWalk is how one host's walk ended. resumeID is the last post the host
// completed before its first failed or interrupted post (options.AfterID
// when there is none); failed reports a failed post; err is why the walk
// stopped early.
type hostWalk struct {
	resumeID int64
	failed   bool
	err      error
}

// reseedSupportedSoftware reports whether reseed-counts walks a host running
// software: PieFed (PieFed and PyLova) or Lemmy, in any case.
func reseedSupportedSoftware(software string) bool {
	return strings.EqualFold(software, "piefed") || strings.EqualFold(software, "lemmy")
}

// walkHost checks host's software, then visits its posts page by page in
// ascending id.
func (r *reseedRun) walkHost(ctx context.Context, host string) hostWalk {
	walk := hostWalk{resumeID: r.options.AfterID}
	cursor := r.options.AfterID
	checked := false
	for {
		page, err := r.postPage(ctx, host, cursor)
		if err != nil {
			walk.err = err
			return walk
		}
		if !checked && len(page) > 0 {
			if err := r.checkSoftware(ctx, host, page[0]); err != nil {
				walk.err = err
				return walk
			}
			checked = true
		}
		for _, post := range page {
			if err := ctx.Err(); err != nil {
				walk.err = fmt.Errorf("reseed-counts: %s: %w", host, err)
				return walk
			}
			failed, err := r.visit(ctx, host, post)
			if err != nil {
				walk.err = err
				return walk
			}
			if failed {
				walk.failed = true
			} else if !walk.failed {
				walk.resumeID = post.id
			}
			cursor = post.id
		}
		if len(page) < reseedCountsPageSize {
			return walk
		}
	}
}

// checkSoftware refuses host unless its nodeinfo software is one
// reseed-counts speaks. The scheme is read off the first post's community.
func (r *reseedRun) checkSoftware(ctx context.Context, host string, first reseedPostRow) error {
	scheme := "https"
	if community, err := url.Parse(first.communityIRI); err == nil && community.Scheme != "" {
		scheme = community.Scheme
	}
	software := r.deps.Software.Software(ctx, scheme, host)
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("reseed-counts: %s: %w", host, err)
	}
	if !reseedSupportedSoftware(software) {
		return fmt.Errorf("reseed-counts: refusing %s: its software %q is neither PieFed/PyLova nor Lemmy (or could not be read)",
			host, software)
	}
	return nil
}

// postPage reads up to one page of host's posts above afterID. The host is
// matched on the lowercased host[:port] of the community's AP id.
func (r *reseedRun) postPage(ctx context.Context, host string, afterID int64) ([]reseedPostRow, error) {
	rows, err := r.deps.DB.QueryContext(ctx, `
		SELECT o.id, o.ap_id, c.ap_group_id
		FROM ap_objects o
		JOIN communities c ON c.did = o.community_did
		WHERE o.origin = $1
		  AND o.deleted_at IS NULL
		  AND o.collection IN ($2, $3)
		  AND o.id > $4
		  AND lower(substring(c.ap_group_id FROM '^https?://([^/?#]+)')) = $5
		ORDER BY o.id
		LIMIT $6`,
		string(store.OriginFediverse), materialize.CollectionPostV2, materialize.CollectionPost,
		afterID, host, reseedCountsPageSize)
	if err != nil {
		return nil, fmt.Errorf("reseed-counts: list posts on %s after %d: %w", host, afterID, err)
	}
	defer func() { _ = rows.Close() }()
	var page []reseedPostRow
	for rows.Next() {
		var post reseedPostRow
		if err := rows.Scan(&post.id, &post.apID, &post.communityIRI); err != nil {
			return nil, fmt.Errorf("reseed-counts: scan post on %s: %w", host, err)
		}
		page = append(page, post)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reseed-counts: list posts on %s after %d: %w", host, afterID, err)
	}
	return page, nil
}

// visit fetches one post's counts and, unless this is a dry run, seeds them.
// It reports whether the post failed. When the run's ctx ended, the post is
// neither counted nor reported failed, and the cancellation is returned.
func (r *reseedRun) visit(ctx context.Context, host string, post reseedPostRow) (bool, error) {
	upvotes, downvotes, found, err := r.seeder.FetchPostCounts(ctx, post.apID, post.communityIRI)
	if err == nil && found {
		if r.options.DryRun {
			r.mu.Lock()
			_, err = fmt.Fprintf(r.deps.Out, "%d %s up=%d down=%d\n", post.id, post.apID, upvotes, downvotes)
			r.mu.Unlock()
			if err != nil {
				err = fmt.Errorf("reseed-counts: print counts for %s: %w", post.apID, err)
			}
		} else if err = r.deps.Store.SeedAggregates(ctx, post.apID, upvotes, downvotes); err != nil {
			err = fmt.Errorf("reseed-counts: seed counts for %s: %w", post.apID, err)
		}
	}
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, fmt.Errorf("reseed-counts: %s: interrupted at id %d: %w", host, post.id, ctxErr)
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case err != nil:
		r.summary.Failed++
		r.deps.Logger.Warn("reseed-counts: post not seeded",
			"host", host, "id", post.id, "post", post.apID, "error", err)
	case found:
		r.summary.Seeded++
	default:
		r.summary.Missed++
	}
	r.walked++
	if r.walked%reseedCountsProgressEvery == 0 {
		r.deps.Logger.Info("reseed-counts progress",
			"walked", r.walked, "seeded", r.summary.Seeded, "missed", r.summary.Missed,
			"failed", r.summary.Failed, "host", host, "id", post.id)
	}
	return err != nil, nil
}
