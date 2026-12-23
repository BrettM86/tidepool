// Command tidepool runs the ActivityPub→atproto bridge. main stays thin:
// config, database, migrations (dev only), a chi router that later tasks
// register their subsystems on, and graceful shutdown.
package main

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gen2brain/avif"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"tidepool/internal/accept"
	"tidepool/internal/acceptrec"
	"tidepool/internal/ap"
	"tidepool/internal/blobstore"
	"tidepool/internal/blobwithhold"
	"tidepool/internal/communitystats"
	"tidepool/internal/config"
	"tidepool/internal/consume"
	"tidepool/internal/covesreports"
	"tidepool/internal/db"
	"tidepool/internal/delegation"
	"tidepool/internal/dns"
	"tidepool/internal/echo"
	"tidepool/internal/fanout"
	"tidepool/internal/groupcache"
	"tidepool/internal/handlemigration"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/hostgate"
	"tidepool/internal/identity"
	"tidepool/internal/ingest"
	"tidepool/internal/labels"
	"tidepool/internal/linkpreview"
	"tidepool/internal/materialize"
	"tidepool/internal/media"
	"tidepool/internal/nodeinfo"
	"tidepool/internal/optout"
	"tidepool/internal/outbound"
	"tidepool/internal/personas"
	"tidepool/internal/prune"
	"tidepool/internal/ratelimit"
	"tidepool/internal/repo"
	"tidepool/internal/store"
	tidepoolsync "tidepool/internal/sync"
	"tidepool/internal/votes"
)

const (
	readHeaderTimeout = 10 * time.Second
	writeTimeout      = 30 * time.Second
	idleTimeout       = 2 * time.Minute
	shutdownTimeout   = 15 * time.Second
	// avifDecoderCheckTimeout bounds the startup decoder check, whose WASM
	// compile takes about half a second.
	avifDecoderCheckTimeout = 30 * time.Second

	// outboundInboxTTL memoizes a community's resolved delivery inbox; a
	// rotation is caught by the worker's cache-bypassing re-resolve on a 4xx.
	outboundInboxTTL = time.Hour
	// outboundWorkerIdle is how long a delivery worker sleeps when the queue is
	// empty before polling ClaimNext again.
	outboundWorkerIdle = time.Second
	// mediaProbeTimeout bounds one media-gate HEAD to the Coves image proxy.
	mediaProbeTimeout = 5 * time.Second
)

// ingest.NewHandler finds the banned-content surface by asserting it on the
// Materializer it is handed, so a drifted method set would leave it nil and
// make every removeData ban fail with a retryable error. Fail the build instead.
var _ ingest.BannedContentRemover = (*materialize.Materializer)(nil)

// ingest.Admin finds the removal-withhold back-fill the same way; a drifted
// method set would make the route answer 501.
var _ ingest.RemovalWithholdBackfiller = (*materialize.Materializer)(nil)

// ingest.Admin finds the aspect ratio back-fill the same way.
var _ ingest.AspectRatioBackfiller = (*materialize.Materializer)(nil)

// ingest.NewHandler reads the ban-record publisher off the Materializer; a
// drifted method set would make every community ban fail with a retryable
// error.
var _ ingest.BanRecordPublisher = (*materialize.Materializer)(nil)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	slog.SetDefault(logger)

	if err := dispatch(logger, os.Args[1:]); err != nil {
		logger.Error("tidepool exited with error", "error", err)
		os.Exit(1)
	}
}

// dispatch selects the long-running server or an operational one-shot command.
// Keeping migrations in the same image guarantees the schema bundled with the
// binary is exactly the schema applied by deployment automation.
func dispatch(logger *slog.Logger, args []string) error {
	switch {
	case len(args) == 0:
		return run(logger)
	case len(args) == 1 && args[0] == "migrate":
		return runMigrations(logger)
	case len(args) == 1 && args[0] == "rotate-kek":
		return runRotateKEK(logger)
	case args[0] == "migrate-blobs":
		concurrency, err := parseMigrateBlobsArgs(args[1:])
		if err != nil {
			return err
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return runMigrateBlobs(ctx, logger, concurrency, nil)
	case args[0] == "reseed-counts":
		options, err := parseReseedCountsArgs(args[1:])
		if err != nil {
			return err
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return reseedCountsCommand(ctx, logger, options)
	default:
		return fmt.Errorf("usage: tidepool [migrate|rotate-kek|migrate-blobs [--concurrency N]] " +
			"or tidepool reseed-counts --host H [--host H...] [--rps N] [--after-id N] [--dry-run]")
	}
}

// runRotateKEK re-seals every KEK-sealed blob under the current BRIDGE_KEK so
// the operator can retire BRIDGE_KEK_PREVIOUS (the runbook is in DEPLOY.md).
//
// Like runMigrations it reads a minimal environment — DATABASE_URL,
// BRIDGE_KEK, BRIDGE_KEK_PREVIOUS — and deliberately never calls config.Load.
// Here that is load-bearing rather than tidy: the operator running this is
// mid-rotation, often from a one-off container or a maintenance shell that
// carries the database URL and the two keys and nothing else, and a rotation
// that refuses to start because some unrelated HTTP or relay variable is
// unset strands every sealed blob under the key being retired.
func runRotateKEK(logger *slog.Logger) error {
	// Every variable is checked BEFORE the database is dialled, and each is
	// blamed strictly by its own name: an operator holding two 32-byte secrets
	// who is sent to edit the one that is already correct will orphan the
	// material still sealed under it.
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return fmt.Errorf("rotate-kek: DATABASE_URL is required")
	}
	currentEncoded := strings.TrimSpace(os.Getenv("BRIDGE_KEK"))
	if currentEncoded == "" {
		return fmt.Errorf("rotate-kek: BRIDGE_KEK is required: it names the key every sealed blob is moved onto")
	}
	previousEncoded := strings.TrimSpace(os.Getenv("BRIDGE_KEK_PREVIOUS"))
	if previousEncoded == "" {
		return fmt.Errorf("rotate-kek: BRIDGE_KEK_PREVIOUS is required: it names the key the blobs are moved off, and without it there is nothing to re-seal")
	}

	current, err := config.DecodeKEK("BRIDGE_KEK", currentEncoded)
	if err != nil {
		return fmt.Errorf("rotate-kek: %w", err)
	}
	previous, err := config.DecodeKEK("BRIDGE_KEK_PREVIOUS", previousEncoded)
	if err != nil {
		return fmt.Errorf("rotate-kek: %w", err)
	}
	// Compared on the decoded bytes for the same reason config.Load does it:
	// one key pasted into both variables is not a rotation, and a walk that
	// reported every blob as already-current would be read as the zero-run
	// that clears the operator to retire a key.
	if bytes.Equal(current, previous) {
		return fmt.Errorf("rotate-kek: the two KEKs decode to the same key; a rotation needs two different keys")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	database, err := db.Open(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("rotate-kek: %w", err)
	}
	defer func() { _ = database.Close() }()

	// The report comes back even on the error path, and it is the whole point
	// of the command, so it is logged before the error is returned.
	report, resealErr := identity.Reseal(ctx, database, current, previous)
	if report != nil {
		logResealReport(logger, report)
	}
	if resealErr != nil {
		// Two very different errors reach here, and the counts just printed
		// mean different things under each.
		//
		// identity.ErrResealIncomplete means the walk finished every table and
		// some rows would not move: the inventory above is complete, and its
		// failure lines say which rows.
		//
		// Anything else aborted the walk partway — a dropped connection, a
		// revoked permission, a cancelled context. The counts then describe
		// only the rows reached before it, and every table after the failure
		// printed clean zeros that were never measured. Those zeros are
		// identical to what a healthy empty table prints, so without this line
		// an operator can read an aborted run as a covered one.
		if !errors.Is(resealErr, identity.ErrResealIncomplete) {
			logger.Error("the inventory above is PARTIAL: the re-seal walk aborted mid-table, so the counts describe only the rows it reached and every table after the failure shows zeros it never measured; re-run the drill and do not treat any table above as covered",
				"error", resealErr)
		}
		return fmt.Errorf("rotate-kek: %w", resealErr)
	}
	logger.Info("kek re-seal complete; re-run until every table reports resealed=0 and failed=0 before unsetting BRIDGE_KEK_PREVIOUS")
	return nil
}

// logResealReport writes the inventory one line per table, then one line per
// unmovable row. The operator's decision to retire a KEK is made from these
// lines, so nothing is folded into a grand total: a table is where they look
// for the zero-run, and a failure has to name its row and its class (wrong-key
// sends them to key history, malformed to backups, contended to a re-run).
func logResealReport(logger *slog.Logger, report *identity.ResealReport) {
	for _, table := range []struct {
		name   string
		counts identity.ResealCounts
	}{
		{"bridged_actors", report.BridgedActors},
		{"ap_actors", report.APActors},
		{"service_keys", report.ServiceKeys},
	} {
		logger.Info("kek re-seal table",
			"table", table.name,
			"resealed", table.counts.Resealed,
			"already_current", table.counts.AlreadyCurrent,
			"skipped", table.counts.Skipped,
			"failed", table.counts.Failed)
	}
	for _, failure := range report.Failures {
		logger.Error("kek re-seal failure",
			"table", failure.Table, "id", failure.ID, "reason", string(failure.Reason))
	}
}

// runMigrations applies every pending embedded Goose migration and exits. It
// intentionally reads only DATABASE_URL: migration jobs should not need HTTP,
// PLC, relay, or key-custody configuration merely to update the schema.
func runMigrations(logger *slog.Logger) error {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return fmt.Errorf("migrate: DATABASE_URL is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	database, err := db.Open(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	defer func() { _ = database.Close() }()

	if err := db.MigrateUp(ctx, database); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	logger.Info("database migrations completed")
	return nil
}

func run(logger *slog.Logger) error {
	if err := requireIsolatedAVIFDecoder(avif.Dynamic); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Compile the AVIF decoder now: a broken decoder must refuse startup
	// rather than make every AVIF undecodable, and the compile should not
	// spend the first ingest worker's lease.
	checkCtx, cancelCheck := context.WithTimeout(ctx, avifDecoderCheckTimeout)
	err := media.CheckDecoder(checkCtx)
	cancelCheck()
	if err != nil {
		return fmt.Errorf("avif decoder check failed: %w", err)
	}

	cfg, err := config.Load(logger)
	if err != nil {
		return err
	}

	database, err := db.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer func() { _ = database.Close() }()

	if cfg.IsDevelopment() {
		logger.Info("development environment: applying migrations on start")
		if err := db.MigrateUp(ctx, database); err != nil {
			return err
		}
	}
	// After the migrations: its first refresh reads the federation tables.
	startFederationMetrics(ctx, database, logger)

	// A database that holds bytes in the object store, or bucket deletes
	// still queued, cannot run in postgres mode: stop before anything binds.
	if cfg.BlobStore == "postgres" {
		if err := blobstore.CheckPostgresMode(ctx, database); err != nil {
			var modeErr *blobstore.ModeError
			if errors.As(err, &modeErr) {
				logger.Error("blob store mode refused", "code", modeErr.Code, "count", modeErr.Count)
			}
			return err
		}
	}

	// One byte store serves the repo Manager and the blob withhold store. In
	// s3 mode opening it checks the bucket; the error names the endpoint
	// host and bucket, never the raw endpoint or the secret access key.
	blobStore, s3Store, err := openBlobStore(ctx, database, cfg, logger, nil)
	if err != nil {
		logger.Error("blob store unavailable at startup", "error", err)
		return err
	}
	if s3Store != nil {
		go s3Store.Run(ctx)
	}

	router := chi.NewRouter()
	router.Use(middleware.RequestID)
	router.Use(middleware.Recoverer)

	router.Get("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := database.PingContext(r.Context()); err != nil {
			logger.Error("health check failed", "error", err)
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	// The bridge's own DID (community.profile createdBy/hostedBy, the bare
	// hostname's handle, and /.well-known/did.json). An operator may
	// pre-provision one; otherwise the bridge identifies as did:web on its
	// own hostname. Derived HERE, before the resolver, so the bare-hostname
	// handle resolves to it and the did:web document is served — consumers
	// (the Coves AppView's hostedBy verification) resolve that document and
	// fail closed when it is missing.
	serviceDID := cfg.BridgeServiceDID
	if serviceDID == "" {
		serviceDID = "did:web:" + cfg.BridgeHostname
		logger.Info("BRIDGE_SERVICE_DID not set, deriving from hostname", "did", serviceDID)
	}

	// Handle resolution for the bridged handle space (task 03). Bridged
	// handles are subdomains of BRIDGE_HOSTNAME; wildcard DNS routes them
	// all here (see HANDLE_SCHEME.md, "DNS").
	actors := store.NewBridgedActors(database)
	resolver := identity.NewStoreResolver(actors, cfg.BridgeHostname, serviceDID)
	dnsErrors, err := startDNSServer(ctx, cfg, resolver, logger)
	if err != nil {
		return err
	}
	router.Get("/xrpc/com.atproto.identity.resolveHandle", identity.ResolveHandleHandler(resolver, logger))
	router.Get("/.well-known/atproto-did", identity.WellKnownDIDHandler(resolver, logger))
	// Cert-issuance gate for TLS-terminating proxies with on-demand
	// issuance (production Caddy asks here before requesting a cert for a
	// bridged-handle subdomain; see docker-compose.prod.yml header).
	router.Get(identity.TLSAskPath, identity.TLSAskHandler(resolver, logger))
	// The bridge's own did:web document (404 when a non-did:web
	// BRIDGE_SERVICE_DID is provisioned).
	router.Get("/.well-known/did.json", identity.DIDWebHandler(serviceDID, cfg.BridgeHostname))

	// The sync surface (task 04): com.atproto.sync.* + subscribeRepos,
	// describeServer, _health — everything a relay or Jetstream needs to
	// treat Tidepool as a subscribeRepos upstream.
	custodian, err := identity.NewCustodianWithPrevious(cfg.BridgeKEK, cfg.BridgeKEKPrevious)
	if err != nil {
		return err
	}
	actorKeys := identity.NewActorKeys(actors, custodian)
	repoManager, err := repo.NewManager(database, actorKeys, logger,
		repo.WithTreeCacheSize(cfg.MSTCacheSize), repo.WithBlobStore(blobStore))
	if err != nil {
		return err
	}
	broadcaster, err := tidepoolsync.NewBroadcaster(cfg.DatabaseURL, 0, logger)
	if err != nil {
		return err
	}
	defer func() { _ = broadcaster.Close() }()
	go broadcaster.Run(ctx)
	// One client-IP resolver for every per-IP limiter (sync, inbox, votes
	// XRPC): X-Real-IP is trusted only from TRUSTED_PROXY_CIDRS peers.
	clientIPs := ratelimit.NewClientIPResolver(cfg.TrustedProxyCIDRs)
	logger.Info("per-IP rate limits: trusted proxy prefixes",
		"count", len(cfg.TrustedProxyCIDRs), "prefixes", cfg.TrustedProxyCIDRs)
	syncServer, err := tidepoolsync.NewServer(tidepoolsync.Options{
		Repo:                repoManager,
		Broadcaster:         broadcaster,
		Logger:              logger,
		Hostname:            cfg.BridgeHostname,
		ServiceDID:          cfg.BridgeServiceDID,
		HandleResolver:      resolver,
		RatePerSecond:       float64(cfg.SyncRatePerSecond),
		RateBurst:           cfg.SyncRateBurst,
		MaxSubscribers:      cfg.SyncMaxSubscribers,
		MaxSubscribersPerIP: cfg.SyncMaxSubscribersPerIP,
		ClientIPs:           clientIPs,
	})
	if err != nil {
		return err
	}
	syncServer.Routes(router)

	// Firehose retention: prune events older than FIREHOSE_RETENTION so the
	// replay window (and the table) stays bounded.
	go tidepoolsync.RunPruner(ctx, repoManager, cfg.FirehoseRetention, 0, logger)
	// Blocks GC (task 12): reclaim head-unreachable blocks older than
	// BLOCKS_GC_RETENTION (the invariant lives in internal/repo/gc.go). A
	// sweep walks every repo's live MST — heavier than the row pruners — so
	// it runs every 6h instead of the runner's hourly default.
	go prune.Run(ctx, "blocks(unreachable)", cfg.BlocksGCRetention, 6*time.Hour, repoManager.GCBlocks, logger)

	// Ask configured relays to crawl us. Development hosts are not publicly
	// reachable, so dev only logs what it would have sent (never touches a
	// live relay from a laptop) — unless ALLOW_DEV_REQUEST_CRAWL opts in,
	// which exists for the e2e harness's LOCAL BigSky relay and is refused
	// by config in production. Even then dev must not be able to poke public
	// infrastructure, so the dev-override path uses the private-only client:
	// it refuses any non-loopback/private/link-local destination at dial
	// time. Production keeps the standard SSRF-guarded client, where public
	// relays are the point.
	if len(cfg.RelayHosts) > 0 {
		if cfg.IsDevelopment() && !cfg.AllowDevRequestCrawl {
			logger.Info("development environment: skipping requestCrawl (set ALLOW_DEV_REQUEST_CRAWL=1 to send to a local relay)",
				"relays", cfg.RelayHosts, "hostname", cfg.BridgeHostname)
		} else {
			crawlClient := ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second)
			if cfg.IsDevelopment() {
				// Reached only under ALLOW_DEV_REQUEST_CRAWL: local relays only.
				crawlClient = ap.NewPrivateOnlyHTTPClient(30 * time.Second)
			}
			go tidepoolsync.RequestCrawlAll(ctx, crawlClient, cfg.RelayHosts, cfg.BridgeHostname, cfg.UserAgent, logger)
		}
	}

	// The ingestion pipeline (task 06): AP inbox + signature verification,
	// the durable work queue, activity dispatch into the materializer, the
	// community Follow lifecycle, outbox backfill, and consent enforcement.
	serviceKeys := store.NewServiceKeys(database)
	serviceActor, err := ap.LoadOrCreateServiceActor(ctx, serviceKeys, cfg.BridgeHostname, cfg.BridgeScheme)
	if err != nil {
		return err
	}
	// The one per-host gate every ap.Client takes its turns from, with the
	// stored 429 holds loaded, then the follow list's per-host request-rate
	// overrides applied to it before any client is built, so the first
	// request to an overridden or held host is paced or refused. The
	// reconciler pushes each later parse's set onto the same gate. A bad file
	// fails startup.
	processGate, err := newProcessGate(ctx, cfg, database)
	if err != nil {
		return err
	}
	clients, err := newFetchClients(cfg, processGate, serviceActor.Signer(), logger)
	if err != nil {
		return err
	}
	apClient := clients.API

	// The boot canary for BRIDGE_KEK: the rotation key is sealed under the KEK
	// and opened here, so a wrong or half-rotated key fails startup before any
	// traffic is served, rather than surfacing later as per-actor decrypt
	// failures scattered across the commit path.
	//
	// The database goes in beside the store because the canary has a second job
	// on the path where there is nothing to open — a restore that lost the
	// plc-rotation row. There it proves the KEK against the actor keys already
	// at rest instead of minting a fresh rotation key under an unproven one and
	// calling that a pass (identity.LoadOrCreateRotationKey says why).
	rotationKey, err := identity.LoadOrCreateRotationKey(ctx, database, serviceKeys, custodian)
	if err != nil {
		return err
	}
	// The mint budget gates every genesis PLC POST: the minter, the mint gate
	// and the follow reconciler share this instance. Handle updates (the
	// rename runner) share it too unless PLC_UPDATES_PER_MINUTE is set; then
	// they get their own, because plc.directory limits If-Match updates
	// separately from creates. The runner takes minter.UpdateBudget(), so it
	// always paces by the budget the minter charges updates to.
	plcWriteBudget, err := identity.NewPLCWriteBudget(identity.PLCWriteBudgetOptions{
		WritesPerMinute: cfg.PLCWritesPerMinute,
		Logger:          logger.With("plc_budget", "mint"),
	})
	if err != nil {
		return err
	}
	plcUpdateBudget, err := newPLCUpdateBudget(cfg.PLCUpdatesPerMinute, logger)
	if err != nil {
		return err
	}
	minter, err := identity.NewMinter(identity.MinterOptions{
		PLCDirectoryURL: cfg.PLCDirectoryURL,
		BridgeHostname:  cfg.BridgeHostname,
		HandleZoneRoot:  cfg.HandleZoneRoot,
		BridgeScheme:    cfg.BridgeScheme,
		RotationKey:     rotationKey,
		Custodian:       custodian,
		Actors:          actors,
		HTTPClient:      ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second),
		UserAgent:       cfg.UserAgent,
		Logger:          logger,
		Budget:          plcWriteBudget,
		UpdateBudget:    plcUpdateBudget,
	})
	if err != nil {
		return err
	}
	// Inbound AP activity can trigger DID minting (unseen authors), so the
	// materializer's minter goes through the rate gate.
	mintGate, err := ingest.NewMintGate(minter, plcWriteBudget, logger)
	if err != nil {
		return err
	}

	objects := store.NewAPObjects(database)
	communities := store.NewCommunities(database)
	tombstones := store.NewTombstones(database)
	instances := store.NewInstances(database)
	inboxEvents := store.NewInboxEvents(database)

	// The echo classifier reads the four tables the user origin serves from, so
	// "is this ours?" is answered against the ids this process actually minted
	// and actually serves. It is built HERE, before its first consumer: both
	// the vote aggregator's voter probe and the ingest dispatcher's envelope
	// suppression are the same classifier over the same state.
	echoClassifier, err := echo.New(echo.Options{
		Objects:         objects,
		OutboundObjects: store.NewOutboundObjects(database),
		Activities:      store.NewOutboundActivities(database),
		Actors:          store.NewAPActors(database),
	})
	if err != nil {
		return err
	}

	// The vote aggregation side channel (task 07): Like/Dislike activities
	// maintain bridge-side counts, served over
	// social.coves.bridge.getVoteAggregates; votes by bridged voters with a
	// repo can become records instead (the record writer below). Built before
	// the materializer because the materializer's actor scrub erases a deleted
	// voter's vote_events rows through it.
	voteAggregator, err := votes.NewAggregator(database, objects, communities, repoManager,
		echoClassifier, logger)
	if err != nil {
		return err
	}

	// The rename runner moves a person off the bare handle a new community
	// needs, so the materializer's group mints depend on it.
	renameRunner, err := handlemigration.NewRunner(handlemigration.Options{
		Actors: actors, Identity: minter, ActorFetcher: apClient, BridgeHostname: cfg.BridgeHostname,
		HandleZoneRoot: cfg.HandleZoneRoot, Logger: logger, Budget: minter.UpdateBudget(),
	})
	if err != nil {
		return err
	}

	// Community origin counts: the follow-list sweep observes them, the
	// community stats writer commits them, and the scrubs and reemit clear
	// what was written.
	originStats := store.NewCommunityOriginStats(database)
	materializer, err := materialize.New(materialize.Options{
		// Successful author and ancestor fetches (live or backfill) end the
		// host's host-gone streak, which makes its deferred backfill items due
		// at the next sweep.
		Fetcher:     ingest.NewHostHealthFetcher(apClient, instances, logger),
		Objects:     objects,
		Actors:      actors,
		Communities: communities,
		Repos:       repoManager,
		Minter:      mintGate,
		Votes:       voteAggregator,
		// Restoring a NATIVE post reads its pinned CID from here: the author's
		// repo is not one this bridge hosts.
		OutboundObjects: store.NewOutboundObjects(database),
		// The source URL of each gallery image, read on an edit to carry an
		// inline image whose fetch fails for now.
		ImageSources: store.NewRecordImageSources(database),
		// An inbound moderation decision updates the admissions ledger too, so
		// the operator surface reflects it when the MODERATOR acts.
		Ledger:                accept.NewAdmissions(database),
		ServiceDID:            serviceDID,
		ProfileRefreshTTL:     cfg.ProfileRefreshTTL,
		MaxBlobBytes:          cfg.MaxBlobBytes,
		MaxMediaDownloadBytes: cfg.MaxMediaDownloadBytes,
		StrictValidation:      cfg.IsDevelopment(),
		Logger:                logger,
		// Nodeinfo discovery for profiles' originSoftware goes through the
		// SSRF-guarded client like every other fetch of a remote instance.
		Instances:      instances,
		OriginStats:    originStats,
		NodeInfoClient: ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second),
		UserAgent:      cfg.UserAgent,
		// Link-post thumbnail unfurling (YouTube oEmbed, og:image) is guarded too.
		LinkPreviews: linkpreview.NewResolver(ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 10*time.Second), cfg.UserAgent),
		// A new community whose bare handle a person holds moves the person
		// to u- first.
		PersonDisplacer: renameRunner,
	})
	if err != nil {
		return err
	}

	// Remote followers of hosted Groups get a subscription record in their
	// Tidepool repo, minted first through the MintGate when needed. Ending a
	// follow deletes the record at once where it can (Undo, self-Delete,
	// consent withdrawal, admin removal) and through the sweep otherwise
	// (host block, cancelled Accept, retries). With the switch off the sweep
	// only finishes removals left from when it was on.
	followerSubscriptions, err := ingest.NewFollowerSubscriptions(ingest.FollowerSubscriptionOptions{
		DB:                  database,
		Materializer:        materializer,
		Repo:                repoManager,
		MintsPerHostPerHour: cfg.PerHostIdentityMintsPerHour,
		RemovalsOnly:        !cfg.NativeCommunityFederationEnabled,
		Logger:              logger,
	})
	if err != nil {
		return fmt.Errorf("follower subscriptions: %w", err)
	}
	// Set before anything else uses the materializer.
	materializer.SetFollowsEndedHook(followerSubscriptions.AfterFollowsEnded)

	// Task 11 retention pruners: ap_tombstones markers and undone
	// vote_events rows age out like firehose events do.
	go prune.Run(ctx, "ap_tombstones", cfg.TombstoneRetention, 0, tombstones.Prune, logger)
	go prune.Run(ctx, "vote_events(undone)", cfg.VoteEventRetention, 0, voteAggregator.PruneUndoneEvents, logger)

	// Bridged-vote-stats refresher (FOLLOWUPS locked decision 7 final
	// direction): fold changed vote_aggregates counts onto each subject's
	// materialized post/comment record as an optional bridgedStats field,
	// debounced so a hot post's votes coalesce into one record update per
	// sweep instead of one firehose event per vote. Emits through the
	// materializer (lexicon validation + mapping-CID bookkeeping) exactly
	// like every other record write.
	statsRefresher, err := votes.NewRefresher(database, objects, materializer,
		cfg.StatsRefreshInterval, cfg.StatsRefreshBatch, logger)
	if err != nil {
		return err
	}

	// Community stats writer: commits each eligible community's observed
	// origin counts as its bridgedStats record under the write rule.
	communityStatsWriter, err := communitystats.NewWriter(communitystats.Options{
		Stats:  originStats,
		Writer: materializer,
		Rule: store.OriginStatsWriteRule{
			MinDelta:   int64(cfg.CommunityStatsMinDelta),
			MinPercent: int64(cfg.CommunityStatsMinPercent),
			MinAge:     cfg.CommunityStatsMinAge,
			MaxAge:     cfg.CommunityStatsMaxAge,
		},
		Interval: cfg.CommunityStatsInterval,
		Batch:    cfg.CommunityStatsBatch,
		Logger:   logger,
	})
	if err != nil {
		return err
	}

	// Per-voter feed.vote records (PLAN.md decision 21): a bridged voter with
	// a repo gets their votes as records in that repo; everyone else stays in
	// the aggregate. The writer repins bridgedStats through the refresher
	// before each record commit, so it is built after it and attached before
	// any ingestion. It runs in every mode: off stops new records, but its
	// sweeper still drains pending creates and owed deletes.
	recordMode, err := votes.ParseRecordMode(cfg.BridgedVoteRecords)
	if err != nil {
		return err
	}
	// A vote becomes a record only once its activity is fetched from the
	// voter's own instance (the Announce signs only the community), through
	// its own client (newFetchClients) on the one gate.
	originClient := clients.Origin
	// The voter host's nodeinfo software name (the stored row, or a discovery
	// when none is stored or it is stale) gates community-vouched votes
	// (PieFed serves no Like for a vote in its own community).
	originSoftwareFetcher, err := nodeinfo.NewFetcher(ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second), cfg.UserAgent)
	if err != nil {
		return fmt.Errorf("vote origin nodeinfo fetcher: %w", err)
	}
	originSoftware, err := nodeinfo.NewCache(nodeinfo.CacheOptions{Fetcher: originSoftwareFetcher, Store: instances, Logger: logger})
	if err != nil {
		return fmt.Errorf("vote origin nodeinfo cache: %w", err)
	}
	originVerifier, err := votes.NewOriginVerifier(originClient, originSoftware, votes.OriginVerifierOptions{
		HostRPS:   cfg.BridgedVoteVerifyHostRPS,
		GlobalRPS: cfg.BridgedVoteVerifyGlobalRPS,
		Timeout:   votes.DefaultVerifyTimeout,
	}, logger)
	if err != nil {
		return err
	}
	recordWriter, err := votes.NewRecordWriter(database, repoManager, objects, statsRefresher,
		votes.RecordWriterOptions{
			Mode:        recordMode,
			DryRun:      cfg.BridgedVoteRecordsDryRun,
			Interval:    cfg.BridgedVoteRecordsInterval,
			Batch:       cfg.BridgedVoteRecordsBatch,
			Verifier:    originVerifier,
			Window:      cfg.BridgedVoteVerifyWindow,
			VerifyBatch: cfg.BridgedVoteVerifyBatch,
		}, logger)
	if err != nil {
		return err
	}
	voteAggregator.SetRecordWriter(recordWriter)
	logger.Info("bridged vote records configured",
		"mode", recordMode.String(), "dry_run", cfg.BridgedVoteRecordsDryRun,
		"interval", cfg.BridgedVoteRecordsInterval.String(), "batch", cfg.BridgedVoteRecordsBatch,
		"verify_host_rps", cfg.BridgedVoteVerifyHostRPS, "verify_global_rps", cfg.BridgedVoteVerifyGlobalRPS,
		"verify_window", cfg.BridgedVoteVerifyWindow.String(), "verify_batch", cfg.BridgedVoteVerifyBatch)
	// Seeding imports historical scores for backfilled posts from the
	// community host's public API (AP alone cannot provide them).
	var seeder ingest.CountSeeder
	if cfg.SeedCountsFromAPI {
		seedFetcher, err := nodeinfo.NewFetcher(ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second), cfg.UserAgent)
		if err != nil {
			return err
		}
		seedSoftware, err := nodeinfo.NewCache(nodeinfo.CacheOptions{Fetcher: seedFetcher, Store: instances, Logger: logger})
		if err != nil {
			return err
		}
		postCountSeeder, err := votes.NewPostCountSeeder(voteAggregator, seedSoftware,
			ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second), cfg.UserAgent, logger, apClient)
		if err != nil {
			return err
		}
		seeder = postCountSeeder
	}

	// A restored community's kept objects are reconciled with their origins
	// once its re-follow's backfill completes (OnComplete below), and by
	// sweeps at start and on an interval (restart resume, retries).
	communityReconciler, err := ingest.NewCommunityReconciler(ingest.CommunityReconcilerOptions{
		DB:           database,
		Fetcher:      apClient,
		Materializer: materializer,
		Logger:       logger,
	})
	if err != nil {
		return err
	}

	backfill, err := ingest.NewBackfill(ingest.BackfillOptions{
		Fetcher:      apClient,
		Materializer: materializer,
		Communities:  communities,
		Tombstones:   tombstones,
		Instances:    instances,
		Objects:      objects,
		Software:     instances,
		Prober:       apClient,
		Deferred:     store.NewDeferredBackfillItems(database),
		Seeder:       seeder,
		Echo:         echoClassifier,
		MaxPosts:     cfg.BackfillMaxPosts,
		// Async runs derive from the run context so a mid-run backfill stops
		// pulling remote pages once shutdown starts; the drain below waits for
		// it, and an interrupted run leaves last_backfill_at unset (resumable).
		BaseContext: ctx,
		Logger:      logger,
		OnComplete:  communityReconciler.TriggerAsync,
	})
	if err != nil {
		return err
	}
	// A hosted Group's Accept of a Follow is written by the ingest handler and
	// delivered by the outbound worker; this enqueuer only writes the Group's
	// activity and deliveries.
	groupDeliveries, err := outbound.NewEnqueuer(outbound.EnqueuerOptions{
		DB:         database,
		Translator: outbound.NewTranslator(cfg.APUserOrigin, cfg.CovesMediaBaseURL),
		Inboxes:    outbound.NewInboxResolver(apClient, outboundInboxTTL),
		Actors:     store.NewAPActors(database),
		UserOrigin: cfg.APUserOrigin,
		Logger:     logger,
		// Group fan-out holds deliveries to dropped follower hosts (docs/PROTOCOL.md "Dead-follower shedding").
		HostContacts: fanoutHostContacts(cfg, database),
	})
	if err != nil {
		return fmt.Errorf("group delivery enqueuer: %w", err)
	}
	// One instance of each, shared by the worker, the inbox door and the
	// admin API.
	hostedCommunities := store.NewHostedCommunities(database)
	groupFollowers := store.NewGroupFollowers(database)
	blockedHosts := store.NewBlockedHosts(database)
	// One Group document cache, shared by the user origin that serves from
	// it and every writer that invalidates it.
	groupCache := groupcache.New(groupcache.Options{})
	// Remote Flags of hosted Groups' subjects are filed as reports by their
	// reporters on the Coves labeler (docs/PROTOCOL.md "Remote reports in hosted Groups"); with the switch off nothing
	// is filed.
	var reports ingest.ReportFiler
	var reporterMints *ingest.FollowerSubscriptions
	if cfg.NativeCommunityFederationEnabled {
		labelerDID := cmp.Or(cfg.CovesLabelerDID, cfg.CovesInstanceDID)
		reportsClient, err := covesreports.New(covesreports.Options{
			AppViewURL: cfg.CovesAppViewURL,
			LabelerDID: labelerDID,
			HTTPClient: ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 20*time.Second),
			Keys:       actorKeys,
			Logger:     logger,
		})
		if err != nil {
			return err
		}
		logger.Info("remote reports are filed on the Coves labeler", "audience", labelerDID+"#atproto_labeler")
		reports, reporterMints = reportsClient, followerSubscriptions
	}
	handler, err := ingest.NewHandler(ingest.HandlerOptions{
		Materializer: materializer,
		Fetcher:      apClient,
		Objects:      objects,
		Actors:       actors,
		Communities:  communities,
		Tombstones:   tombstones,
		Records:      repoManager,
		Votes:        voteAggregator,
		Backfill:     backfill,
		Instances:    instances,
		Echo:         echoClassifier,
		// Passed explicitly rather than left to NewHandler's default: this is the
		// store every inbound moderation decision is RECORDED in, and production
		// should not depend on a type assertion to have one.
		Moderation:     store.NewObjectModeration(database),
		Bans:           store.NewCommunityBans(database),
		ServiceActorID: serviceActor.ID,
		Logger:         logger,

		DB:                        database,
		UserOrigin:                cfg.APUserOrigin,
		HostedCommunities:         hostedCommunities,
		GroupFollowers:            groupFollowers,
		GroupDeliveries:           groupDeliveries,
		NativeCommunityFederation: cfg.NativeCommunityFederationEnabled,
		HoldGroupFollows:          holdGroupFollows(cfg),
		BlockedHosts:              blockedHosts,
		FollowerSubscriptions:     followerSubscriptions,
		GroupCache:                groupCache,
		Reports:                   reports,
		ReporterMints:             reporterMints,
	})
	if err != nil {
		return err
	}
	// The loops that run the materializer start only now: NewHandler
	// installs the materializer's opted-out hook, and an opt-out a loop saw
	// before it was installed would be stamped without retracting the
	// author's posts and comments from hosted Groups' followers.
	go followerSubscriptions.Run(ctx, cfg.FollowerSubscriptionSweepInterval)
	go statsRefresher.Run(ctx)
	go communityStatsWriter.Run(ctx)
	go recordWriter.Run(ctx)
	go communityReconciler.Run(ctx)
	// Items a walk skipped because their host was dead are retried on their
	// schedule: one sweep at startup, then one per interval. The shutdown
	// drain waits for the loop, so a sweep ends before the database closes.
	var deferredRetries sync.WaitGroup
	deferredRetries.Add(1)
	go func() {
		defer deferredRetries.Done()
		runDeferredBackfillRetries(ctx, backfill, cfg.BackfillDeferredRetryInterval, cfg.BackfillDeferredRetryBatch, logger)
	}()
	queue, err := ingest.NewQueue(ingest.QueueOptions{
		Events:    inboxEvents,
		Processor: handler,
		Workers:   cfg.IngestWorkers,
		ParkDelay: cfg.IngestParkDelay,
		Logger:    logger,
		// A failing event whose content is on a dead or broken origin moves
		// to the backfill's deferred items instead of stalling its community.
		Deferrer: backfill,
	})
	if err != nil {
		return err
	}
	// The shutdown drain waits for the workers too: an outcome write lost to
	// process exit leaves the claim set, and a claim at the attempt cap is
	// poisoned after the restart.
	var inboxQueue sync.WaitGroup
	inboxQueue.Add(1)
	go func() {
		defer inboxQueue.Done()
		queue.Run(ctx)
	}()

	inbox, err := ingest.NewInbox(ingest.InboxOptions{
		Verifier:                      ap.NewVerifier(apClient),
		Events:                        inboxEvents,
		Queue:                         queue,
		Service:                       serviceActor,
		Fetcher:                       apClient,
		Logger:                        logger,
		HostContacts:                  inboundHostContacts(cfg, database),
		IPRatePerSecond:               float64(cfg.InboxIPRatePerSecond),
		IPRateBurst:                   cfg.InboxIPRateBurst,
		SignerRatePerSecond:           float64(cfg.InboxSignerRatePerSecond),
		SignerRateBurst:               cfg.InboxSignerRateBurst,
		TombstoneConfirmRatePerSecond: float64(cfg.InboxTombstoneConfirmsPerMinute) / 60,
		TombstoneConfirmBurst:         cfg.InboxTombstoneConfirmBurst,
		ClientIPs:                     clientIPs,
		UserOrigin:                    cfg.APUserOrigin,
		HostedCommunities:             hostedCommunities,
		BlockedHosts:                  blockedHosts,
		NativeCommunityFederation:     cfg.NativeCommunityFederationEnabled,
		FlagsPerHostPerMinute:         cfg.FlagsPerHostPerMinute,
	})
	if err != nil {
		return err
	}
	inbox.Routes(router)

	// Automatic Follow re-send for subscriptions stuck in pending (the
	// Lemmy first-contact Accept race; task 11).
	followRetrier, err := ingest.NewFollowRetrier(ingest.FollowRetrierOptions{
		Client:      apClient,
		Communities: communities,
		Service:     serviceActor,
		Logger:      logger,
	})
	if err != nil {
		return err
	}
	go followRetrier.Run(ctx)

	admin, err := ingest.NewAdmin(ingest.AdminOptions{
		Token:        cfg.AdminToken,
		Client:       apClient,
		Materializer: materializer,
		Communities:  communities,
		Actors:       actors,
		Service:      serviceActor,
		Backfill:     backfill,
		Repos:        repoManager,
		Bans:         materializer,
		Objects:      objects,
		OriginStats:  originStats,
		Sweeper:      handler,
		Deliveries:   store.NewOutboundDeliveries(database),
		BanReplayer:  ingest.NewBanReplayer(handler, inboxEvents),
		// The operator purge (POST /admin/actors/purge); its purger is wired
		// below with the consumer.
		APActors:      store.NewAPActors(database),
		OutboundVotes: store.NewOutboundVotes(database),
		// The instance block list and the hosted Groups' followers.
		BlockedHosts:          blockedHosts,
		GroupFollowers:        groupFollowers,
		FollowerSubscriptions: followerSubscriptions,
		// The operator purge's disable changes the moderators collections
		// that list the persona.
		GroupCache:    groupCache,
		GroupsShowing: store.NewAnnounceStates(database),
		// The refresh-profile walks derive from the run context so they
		// stop at their next community or user once shutdown starts; the
		// drain below waits for them, like the backfill drain.
		BaseContext: ctx,
		Logger:      logger,
	})
	if err != nil {
		return err
	}

	if _, err := startDelegation(ctx, cfg, actors, repoAcceptanceChecker{repos: repoManager}, admin, delegation.CloudflareAPIBaseURL, logger); err != nil {
		return fmt.Errorf("delegation: %w", err)
	}
	admin.Routes(router)
	renameAdmin, err := handlemigration.NewAdmin(handlemigration.AdminOptions{
		Token: cfg.AdminToken, Runner: renameRunner, BaseContext: ctx, Logger: logger,
		Runs: store.NewHandleMigrationRuns(database),
	})
	if err != nil {
		return err
	}
	if err := renameAdmin.ResumeActiveRun(ctx); err != nil {
		return fmt.Errorf("resume handle migration: %w", err)
	}
	renameAdmin.Routes(router)
	// Blob withholds are served whether or not the consumer runs: the
	// operator must be able to withhold and delete bytes at any time.
	blobAdmin, err := blobwithhold.NewAdmin(blobwithhold.AdminOptions{
		Token: cfg.AdminToken, Store: blobwithhold.NewStore(database, blobStore), Logger: logger,
	})
	if err != nil {
		return err
	}
	blobAdmin.Routes(router)

	// The one set of outbound switches, armed from the follow list before the
	// consumer's workers start, so the first delivery sees them. A missing or
	// malformed file fails startup here (fail fast on a bad deploy, like the
	// migration gate).
	outboundSwitches, err := newOutboundSwitches(cfg, logger)
	if err != nil {
		return err
	}

	// The community lister, used by the follow list and the single-community
	// read, picks each host's API (Lemmy v3 or v4, PieFed alpha, Mbin) from
	// its stored nodeinfo software name and version. It has its own Cache,
	// whatever SEED_COUNTS_FROM_API says; the rows are the shared instances
	// table. Each community-API request takes a host-gate turn through
	// apClient; the nodeinfo lookup that picks the API (listerFetcher) is not
	// gated until host-gate stage two chunk 6 moves it to the gate.
	listerFetcher, err := nodeinfo.NewFetcher(ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second), cfg.UserAgent)
	if err != nil {
		return fmt.Errorf("community lister nodeinfo fetcher: %w", err)
	}
	listerSoftware, err := nodeinfo.NewCache(nodeinfo.CacheOptions{Fetcher: listerFetcher, Store: instances, Logger: logger})
	if err != nil {
		return fmt.Errorf("community lister nodeinfo cache: %w", err)
	}
	lister, err := ingest.NewLemmyLister(ingest.LemmyListerOptions{
		Client:    ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second),
		Scheme:    cfg.BridgeScheme,
		UserAgent: cfg.UserAgent,
		Logger:    logger,
		Software:  listerSoftware,
		Limiter:   apClient,
	})
	if err != nil {
		return err
	}
	// The daily single-community read: every bridged community no listing
	// has observed in a day is read by name through the lister, its
	// community-API request through the host gate. The first pass waits one
	// interval.
	communityStatsReader, err := ingest.NewCommunityStatsReader(ingest.CommunityStatsReaderOptions{
		Stats:    originStats,
		Reader:   lister,
		Interval: cfg.CommunityStatsReadInterval,
		Logger:   logger,
	})
	if err != nil {
		return err
	}
	go communityStatsReader.Run(ctx)

	// Declarative follow list (FOLLOW_LIST_PATH): converge subscriptions to
	// the repo-committed YAML on startup and every FOLLOW_LIST_INTERVAL. The
	// reconciler goroutine only ever logs — a file that breaks AFTER startup
	// skips sweeps and keeps the last good switches and request-rate overrides
	// rather than unfollowing anything.
	if cfg.FollowListPath != "" {
		reconciler, err := ingest.NewFollowReconciler(ingest.FollowReconcilerOptions{
			Admin:       admin,
			Path:        cfg.FollowListPath,
			Interval:    cfg.FollowListInterval,
			Logger:      logger,
			Switches:    outboundSwitches,
			HostRates:   processGate,
			Backfill:    backfill,
			Lister:      lister,
			Posts:       lister,
			Budget:      plcWriteBudget,
			IDWalks:     store.NewInstanceIDWalks(database),
			IDReader:    lister,
			OriginStats: originStats,
		})
		if err != nil {
			return err
		}
		admin.SetFollowReconciler(reconciler)
		go reconciler.Run(ctx)
	}

	// The reconciliation sweep (task 17e, decision 19). Unlike the follow
	// reconciler there is nothing to gate it on: both sides of every comparison
	// are local, so the database is the only dependency, and the sweep writes
	// NOTHING — to peers or to our own tables — which is what makes running it
	// on a schedule safe. The interval only sets how often the background pass
	// refreshes the gauges; GET /admin/divergence runs one on demand.
	divergence, err := ingest.NewDivergenceReconciler(ingest.DivergenceOptions{
		DB:       database,
		Interval: cfg.DivergenceInterval,
		// The staleness window is CONFIGURED rather than left to default, because
		// it is the knob that decides whether the acceptance classes cry wolf on
		// a slow queue or stay quiet through a stopped one, and an operator who
		// has to rebuild the binary to tune it will instead learn to ignore the
		// report.
		AcceptanceStaleAfter: cfg.DivergenceAcceptanceStaleAfter,
		Logger:               logger,
	})
	if err != nil {
		return err
	}
	admin.SetDivergenceReconciler(divergence)
	go divergence.Run(ctx)

	// The vote-aggregate XRPC (the AppView's side-channel read).
	votesXRPC, err := votes.NewXRPC(votes.XRPCOptions{DB: database, Logger: logger, ClientIPs: clientIPs})
	if err != nil {
		return err
	}
	votesXRPC.Routes(router)

	// The Coves user origin (task 13): AP Person actors for Coves users,
	// served on AP_USER_ORIGIN's Host. It shares this listener with the
	// bridge's own surface, and the Host router below decides which one a
	// request belongs to. The inbox is handed the EXISTING ingest handler —
	// the user origin publishes a shared inbox but never a second verify
	// pipeline.
	personasService, err := startPersonas(ctx, cfg, personas.Options{
		DB:           database,
		Custodian:    custodian,
		UserOrigin:   cfg.APUserOrigin,
		ServiceActor: serviceActor,
		InboxHandler: inbox.InboxHandler(),
		MediaBaseURL: cfg.CovesMediaBaseURL,
		GroupCache:   groupCache,
	}, logger)
	if err != nil {
		return fmt.Errorf("user origin: %w", err)
	}

	// The Coves label consumer: follows the configured labeler's
	// subscribeLabels stream and applies `!takedown` labels on hosted bridged
	// records as blob withholds, and on native records as takedowns (Delete
	// on Lemmy, Undo{Delete} on restore). Account labels (the bare DID) pause a
	// native persona and take down its delivered objects, or withhold a bridged
	// person's blobs and hold native replies beneath its content; a label's exp
	// lapses like a negation on the consumer's lapse ticker (default 1 minute).
	// Community labels (a bridged community's bare DID) unfollow the
	// community and refuse every follow path, withhold the blobs of its bridged
	// records, and take down native work in it until the negation, which
	// re-follows by provenance. The store is built after the Admin, whose
	// community applier it runs, and started after the follow reconciler is
	// set on it, which the negation reads to decide a re-follow. With native
	// community federation on, the hosted-Group applier (fanout) also makes
	// the labels removal sources of hosted Group subjects, and of a hosted
	// community itself. The appliers run in the label's commit tx in the
	// order listed; the bridged ones activate stored labels on start, and the
	// hosted-Group one honors a stored label at a subject's first announce.
	// Off unless COVES_LABELER_DID is set.
	// DID resolution and the websocket both go through the SSRF egress guard.
	var labelsDone <-chan struct{}
	if cfg.CovesLabelerDID != "" {
		takedownEnqueuer, err := outbound.NewEnqueuer(outbound.EnqueuerOptions{
			DB:         database,
			Translator: outbound.NewTranslator(cfg.APUserOrigin, cfg.CovesMediaBaseURL),
			Inboxes:    outbound.NewInboxResolver(apClient, outboundInboxTTL),
			Actors:     store.NewAPActors(database),
			UserOrigin: cfg.APUserOrigin,
			Logger:     logger,
			// Group fan-out holds deliveries to dropped follower hosts (docs/PROTOCOL.md "Dead-follower shedding").
			HostContacts: fanoutHostContacts(cfg, database),
		})
		if err != nil {
			return fmt.Errorf("takedown enqueuer: %w", err)
		}
		takedowns, err := outbound.NewTakedowns(outbound.TakedownsOptions{
			DB: database, Enqueuer: takedownEnqueuer, Logger: logger,
		})
		if err != nil {
			return fmt.Errorf("takedowns: %w", err)
		}
		labelAppliers := []labels.Applier{materializer.LabelApplier()}
		// Hosted Group subjects: the community's removal sources. It
		// locks the hosted community row before any author or subject
		// lock, so it runs before the bridged takedowns applier, which
		// skips hosted Group subjects. It announces through the Group
		// delivery enqueuer and mints and fetches nothing. It is a second
		// fan-out Service beside the consumer's: every owed state lives
		// in the database, so the two share nothing in memory; both take
		// their Options from hostedFanoutOptions. The materializer applier
		// before it takes a bare-DID label's account lock (and a record
		// label's repo commit lock) first. It is registered whatever the
		// native community federation switch: with the switch off it still
		// moves removal sources and records each transition unsent, so a
		// takedown or its negation consumed meanwhile is sent once the
		// switch is back on.
		hostedLabels, err := hostedLabelApplier(cfg, database, personasService, groupDeliveries, groupCache, logger)
		if err != nil {
			return err
		}
		labelAppliers = append(labelAppliers, hostedLabels)
		labelAppliers = append(labelAppliers, takedowns.LabelApplier(), admin.CommunityLabelApplier())
		labelConsumer, err := labels.NewConsumer(labels.ConsumerOptions{
			LabelerDID: cfg.CovesLabelerDID,
			Resolver: &labels.Resolver{
				PLCDirectoryURL:       cfg.PLCDirectoryURL,
				HTTPClient:            ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second),
				AllowInsecureEndpoint: cfg.AllowPrivateAddresses,
			},
			Store:          labels.NewPostgresStore(database, labelAppliers...),
			Logger:         logger,
			NetDialContext: ap.NewGuardedDialContext(cfg.AllowPrivateAddresses),
		})
		if err != nil {
			return fmt.Errorf("label consumer: %w", err)
		}
		labels.PublishMetrics(labelConsumer)
		done := make(chan struct{})
		labelsDone = done
		go func() {
			defer close(done)
			labelConsumer.Run(ctx)
		}()
	}

	// Native community federation (docs/PROTOCOL.md "Hosted community Groups"): reconcile the communities the
	// configured Coves instance hosts into Groups, then keep their subscriber
	// counts fresh. Off, nothing here runs or reaches the AppView.
	//
	// communityRecords is the consumer's community record handler, a nil
	// interface with the switch off (hostedCommunityRecords).
	newHostedResolver := func() (hostedcommunities.HandleResolver, error) { return newHandleResolver(cfg, logger) }
	communityRecords, err := hostedCommunityRecords(ctx, cfg, personasService, database, newHostedResolver, logger)
	if err != nil {
		return err
	}

	// The Jetstream consumer (task 14): the atproto half of the world this
	// bridge does not host. Default OFF until task 18 wires the e2e path —
	// it writes durable outbound state, so a deployment that has not been
	// wired end to end must not start accumulating it.
	var consumerDone <-chan struct{}
	if cfg.ConsumerEnabled {
		var acceptEngine *accept.Engine
		var purger *outbound.Purger
		consumerDone, acceptEngine, purger, err = startConsumer(ctx, cfg, database, repoManager, personasService, clients, personasService, outboundSwitches, communityRecords, groupCache, logger)
		if err != nil {
			return err
		}
		admin.SetActorPurger(purger)
		// The acceptance-engine admin surface (task 16): list admissions with
		// their reasons + force re-admit. It shares the /admin bearer and mounts
		// only WITH the consumer, because a force re-admit needs the engine. A
		// deployment with the consumer off has no admissions to inspect.
		acceptAdmin, err := accept.NewAdmin(accept.AdminOptions{
			Token:      cfg.AdminToken,
			Admissions: accept.NewAdmissions(database),
			Engine:     acceptEngine,
			Logger:     logger,
		})
		if err != nil {
			return err
		}
		acceptAdmin.Routes(router)
	}

	// Host routing wraps everything: the chi router keeps answering for the
	// bridge hostname and its bridged-handle subdomains, the user origin
	// answers for its own Host, and an unrecognized Host is refused with 421
	// unless AP_HOST_FALLTHROUGH_DEV is on. Both hosts naming one authority
	// (the dev default) composes by path instead.
	userHost, err := url.Parse(cfg.APUserOrigin)
	if err != nil || userHost.Host == "" {
		return fmt.Errorf("user origin: AP_USER_ORIGIN %q is not an absolute origin URL", cfg.APUserOrigin)
	}
	hostRouter, err := personas.NewHostRouter(personas.HostRouterOptions{
		ServiceHost:    cfg.BridgeHostname,
		ServiceHandler: router,
		UserHost:       userHost.Host,
		UserHandler:    personasService,
		DevFallthrough: cfg.APHostFallthroughDev,
		// Caddy's on-demand TLS ask reaches this process by its container
		// DNS name (the compose ask URL is http://tidepool:80/...), so the
		// cert gate must answer under a Host neither surface claims —
		// refusing it denies issuance for every bridged handle.
		HostAgnosticPaths: []string{identity.TLSAskPath},
	})
	if err != nil {
		return fmt.Errorf("host router: %w", err)
	}

	// The host router runs OUTSIDE the chi router, so chi's middleware no
	// longer covers the user origin's requests. The two that must apply to
	// every request on this listener are re-applied here in the same order
	// chi chains them (RequestID first, so a panic recovered below is logged
	// with one): without Recoverer a panic in the user surface would kill the
	// whole process, taking the bridge down with it.
	server := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           middleware.RequestID(middleware.Recoverer(hostRouter)),
		ReadHeaderTimeout: readHeaderTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}

	serverErrors := make(chan error, 1)
	go func() {
		logger.Info("tidepool listening",
			"addr", cfg.ListenAddr,
			"environment", cfg.Environment,
			"bridge_hostname", cfg.BridgeHostname,
		)
		serverErrors <- server.ListenAndServe()
	}()

	for {
		select {
		case err := <-serverErrors:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				return fmt.Errorf("http server: %w", err)
			}
			return nil
		case err, open := <-dnsErrors:
			if !open {
				// Closed without an error: ctx was cancelled and the
				// ctx.Done case below runs the shutdown. A nil channel
				// (DNS disabled) never reaches here.
				dnsErrors = nil
				continue
			}
			// DNS stopped on its own. Exit non-zero so the supervisor
			// restarts the process instead of leaving HTTP healthy while
			// handle TXT lookups go unanswered.
			return fmt.Errorf("dns server: %w", err)
		case <-ctx.Done():
			logger.Info("shutdown signal received, draining connections")
			shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
			defer cancel()
			if err := server.Shutdown(shutdownCtx); err != nil {
				return fmt.Errorf("graceful shutdown: %w", err)
			}
			// Drain the inbox queue and in-flight backfill. ctx is already cancelled, so async runs
			// are unwinding (they stop pulling remote pages and leave
			// last_backfill_at unset, which is resumable). Wait bounded so a stuck
			// run can't hold shutdown open past the deadline.
			drained := make(chan struct{})
			go func() {
				// First: a worker finishing its event can still start a backfill.
				inboxQueue.Wait()
				backfill.Wait()
				deferredRetries.Wait()
				admin.Wait()
				renameAdmin.Wait()
				communityReconciler.Wait()
				close(drained)
			}()
			select {
			case <-drained:
			case <-shutdownCtx.Done():
				logger.Warn("inbox-queue/backfill/refresh-profile/handle-rename/community-reconcile drain timed out; abandoning in-flight run (re-triggerable on restart, except an inbox event on its last attempt, which is poisoned)")
			}
			// Wait for the consumer's read loop to exit. Its shutdown path flushes
			// the cursor on a fresh context, so cutting the process short here
			// would lose the progress since the last periodic flush and replay it
			// on the next boot.
			if consumerDone != nil {
				select {
				case <-consumerDone:
				case <-shutdownCtx.Done():
					logger.Warn("jetstream consumer did not stop in time; its cursor may replay on restart")
				}
			}
			// The label consumer commits each label in one transaction on the
			// cancelled signal context, so an in-flight commit rolls back and
			// its label replays on restart; nothing is lost. Waiting lets that
			// rollback and the lapse loop finish before shutdown continues.
			if labelsDone != nil {
				select {
				case <-labelsDone:
				case <-shutdownCtx.Done():
					logger.Warn("label consumer did not stop in time; its last label replays on restart")
				}
			}
			// ListenAndServe has returned by now (Shutdown guarantees it);
			// drain its error so a bind failure racing the signal still exits
			// non-zero instead of being lost in the buffered channel.
			if err := <-serverErrors; err != nil && !errors.Is(err, http.ErrServerClosed) {
				return fmt.Errorf("http server: %w", err)
			}
			logger.Info("shutdown complete")
			return nil
		}
	}
}

// newOutboundSwitches builds the outbound switches from cfg and applies the
// host and community sets from the follow list. A file that cannot be parsed is
// an error, which stops boot.
func newOutboundSwitches(cfg *config.Config, logger *slog.Logger) (*outbound.ConfigSwitches, error) {
	switches := &outbound.ConfigSwitches{
		Disabled:       cfg.OutboundDisabled,
		Dry:            cfg.OutboundDryRun,
		DisabledActors: cfg.OutboundDisabledActors,
	}
	if cfg.FollowListPath == "" {
		if cfg.OutboundWorkers > 0 {
			logger.Info("FOLLOW_LIST_PATH is unset: the outbound disabled host and community sets are empty")
		}
		return switches, nil
	}
	list, err := ingest.ParseFollowList(cfg.FollowListPath)
	if err != nil {
		return nil, err
	}
	switches.SetDisabledSets(list.OutboundDisabledHosts, list.OutboundDisabledCommunities)
	return switches, nil
}

// applyFollowListRates applies the follow list's requests_per_second
// overrides to gate. With no follow list it applies nothing; a file that
// fails to parse is an error.
func applyFollowListRates(cfg *config.Config, gate *hostgate.Gate, logger *slog.Logger) error {
	if cfg.FollowListPath == "" {
		return nil
	}
	list, err := ingest.ParseFollowList(cfg.FollowListPath)
	if err != nil {
		return err
	}
	rates := list.HostRequestsPerSecond()
	gate.SetOverrides(rates)
	if len(rates) > 0 {
		logger.Info("per-host request-rate overrides applied", "overrides", ingest.HostRatesForLog(rates))
	}
	return nil
}

// runDeferredBackfillRetries sweeps the deferred backfill items once at
// start and then every interval, at most batch per sweep, until ctx ends. A
// failed sweep is logged and the next one runs on schedule.
func runDeferredBackfillRetries(ctx context.Context, backfill *ingest.Backfill, interval time.Duration, batch int, logger *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := backfill.RetryDeferred(ctx, batch); err != nil && ctx.Err() == nil {
			logger.Error("backfill deferred retry sweep failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// startConsumer wires the Jetstream consumer (task 14) and starts its read
// loop. The returned channel closes when the connector's loop has exited, so
// shutdown can wait for the final cursor flush instead of racing it. The
// returned purger also serves the operator purge (POST /admin/actors/purge).
//
// Outbound delivery (task 15) is fully wired here:
//
//   - Enqueuer: the real persisting enqueuer is wired whenever CONSUMER_ENABLED
//     (this function only runs then), so intents past the rev gate always
//     persist to outbound_activities/deliveries. OUTBOUND_WORKERS>0 additionally
//     starts the delivery workers that POST them. There is no "noop enqueuer"
//     type — with the consumer off this function does not run at all.
//
// Engine, Terminator, and RemoteDeleter are all wired below. If any of these
// seams is ever left nil, it announces its no-op explicitly (postv2 skipped at
// debug, a deleteRemote opt-out recorded without acting, a deleted account
// logged rather than withdrawn) rather than quietly downgrading to a delivery
// pause.
func startConsumer(
	ctx context.Context,
	cfg *config.Config,
	database *sql.DB,
	repoManager *repo.Manager,
	minter consume.ActorMinter,
	clients *fetchClients,
	signers outbound.SignerProvider,
	switches *outbound.ConfigSwitches,
	communityRecords consume.CommunityRecordHandler,
	groupCache *groupcache.Cache,
	logger *slog.Logger,
) (<-chan struct{}, *accept.Engine, *outbound.Purger, error) {
	resolver, err := newHandleResolver(cfg, logger)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("consumer: handle resolver: %w", err)
	}

	// The outbound delivery pipe (task 15). Because this function runs ONLY when
	// the consumer is enabled, the REAL persisting enqueuer is always wired: it
	// writes outbound_activities/deliveries inside the consumer's gate tx, so an
	// intent past the gate is never dropped. OUTBOUND_WORKERS gates only whether
	// the delivery WORKER goroutines run — with workers=0, state accumulates but
	// nothing is POSTed. (There is no noop enqueuer type: with the consumer
	// disabled this function does not run at all.)
	apClient := clients.API
	inboxes := outbound.NewInboxResolver(apClient, outboundInboxTTL)
	enqueuer, err := outbound.NewEnqueuer(outbound.EnqueuerOptions{
		DB:         database,
		Translator: outbound.NewTranslator(cfg.APUserOrigin, cfg.CovesMediaBaseURL),
		Inboxes:    inboxes,
		Actors:     store.NewAPActors(database),
		UserOrigin: cfg.APUserOrigin,
		Logger:     logger,
		// Group fan-out holds deliveries to dropped follower hosts (docs/PROTOCOL.md "Dead-follower shedding").
		HostContacts: fanoutHostContacts(cfg, database),
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("consumer: outbound enqueuer: %w", err)
	}

	var worker *outbound.Worker
	var hostProbe *outbound.HostProbe
	if cfg.OutboundWorkers > 0 {
		// Gate is the process gate (which holds the per-host cap and pace);
		// newOutboundWorker adds the sender and the host contact state.
		worker, err = newOutboundWorker(database, clients, outbound.WorkerOptions{
			DB:       database,
			Actors:   store.NewAPActors(database),
			Prefs:    store.NewFederationPrefs(database),
			Signers:  signers,
			Inboxes:  inboxes,
			Switches: switches,
			Logger:   logger,
			// The media gate holds a first delivery until the Coves proxy
			// serves every image it carries.
			MediaBaseURL:     cfg.CovesMediaBaseURL,
			MediaProbeClient: ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, mediaProbeTimeout),
			// Group-signed deliveries (a hosted Group's Announces and its
			// Accept of a Follow) go out only to its followers, and only
			// while the Group federates, but for a deleted Group's
			// Delete{Group} and a removed Group's moderation Announce{Delete}.
			HostedCommunities:         store.NewHostedCommunities(database),
			GroupFollowers:            store.NewGroupFollowers(database),
			NativeCommunityFederation: cfg.NativeCommunityFederationEnabled,
			GroupCache:                groupCache,
			Gate:                      clients.Gate,
		})
		if err != nil {
			return nil, nil, nil, fmt.Errorf("consumer: outbound worker: %w", err)
		}
		hostProbe, err = followerHostProbe(cfg, database, logger)
		if err != nil {
			return nil, nil, nil, err
		}
	}

	// The acceptance engine (task 16): a native postv2 targeting a bridged
	// community is admitted here, the community-signed acceptance is written, and
	// the Create{Page} enqueued atomically with it. Wired whenever the consumer
	// runs, so postv2 events are admitted rather than skipped at debug.
	engine, err := accept.NewEngine(accept.Options{
		Repos:       repoManager,
		Enqueuer:    enqueuer,
		Actors:      minter,
		Resolver:    resolver,
		Communities: store.NewCommunities(database),
		Objects:     store.NewOutboundObjects(database),
		Prefs:       store.NewFederationPrefs(database),
		Admissions:  accept.NewAdmissions(database),
		// Passed explicitly rather than left to NewEngine's default: the ban gate
		// is what keeps a banned author's posts out of a community, and
		// production should not depend on a type assertion to have one.
		Bans:                     store.NewCommunityBans(database),
		APActors:                 store.NewAPActors(database),
		MaxPerAuthorPerCommunity: cfg.AdmissionMaxPerAuthorPerCommunity,
		UserOrigin:               cfg.APUserOrigin,
		Logger:                   logger,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("consumer: acceptance engine: %w", err)
	}

	// The DESTRUCTIVE tier (decision 11's second tier): one Delete{Person,
	// removeData:true} to every inbox this actor's content reached, an Undo for
	// every vote peers still hold, and a 410 on the actor document. Reached from
	// TWO doors — an explicit deleteRemote=true record, and a CONFIRMED account
	// deletion — and never inferred from either.
	purger := outbound.NewPurger(database, cfg.APUserOrigin, enqueuer).
		WithNativeCommunityFederation(cfg.NativeCommunityFederationEnabled).
		WithGroupCache(groupCache).
		WithLogger(logger)

	// The TERMINAL tier (decision 19): a #account status of deleted is a claim
	// about a moment that may have passed, so this confirms it against PLC and
	// the PDS before anything irreversible is sent. The resolver is the
	// confirmer — it already holds the guarded egress and the directory URL —
	// and the purger only runs once that confirm comes back true.
	terminator, err := optout.NewTerminator(optout.Options{
		Confirmer: resolver,
		Prefs:     store.NewFederationPrefs(database),
		Deleter:   purger,
		Logger:    logger,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("consumer: account terminator: %w", err)
	}

	// A confirmed #account takendown or suspended is an object takedown
	// source on every delivered object of the persona (Delete on Lemmy,
	// Undo{Delete} once a confirmed status lifts it). Built here, not with the
	// label consumer, because it applies whether or not COVES_LABELER_DID is set.
	accountTakedowns, err := outbound.NewTakedowns(outbound.TakedownsOptions{
		DB: database, Enqueuer: enqueuer, Logger: logger,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("consumer: account takedowns: %w", err)
	}

	// The hosted-community fan-out (native community federation): acceptance
	// records in hosted Group repos and native posts in them are announced by
	// the Group to its followers; it also consumes community removal records
	// and moves the PDS account-status takedown source of a DID's hosted-Group
	// subjects. It is wired whatever the switch: with the switch off it skips
	// acceptances, creates and edits unclaimed and records removals, author
	// deletes and takedown lifts unsent, for the owed-transition retry once
	// the switch is back on.
	seams, err := withHostedFanout(cfg, database, dispatcherSeams{
		Minter:           minter,
		Resolver:         resolver,
		Enqueuer:         enqueuer,
		Engine:           engine,
		Terminator:       terminator,
		Purger:           purger,
		Records:          repoManager,
		AccountTakedowns: accountTakedowns,
		GroupCache:       groupCache,
		Logger:           logger,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	dispatcher, err := consume.NewDispatcher(dispatcherOptions(cfg, database, communityRecords, seams))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("consumer: dispatcher: %w", err)
	}

	// The collection filter is load-bearing: without wantedCollections this
	// would subscribe to the entire network's firehose and discard it record
	// by record.
	subscribeURL, err := consume.SubscribeURL(cfg.JetstreamURL, consume.WantedCollections())
	if err != nil {
		return nil, nil, nil, fmt.Errorf("consumer: %w", err)
	}

	state := consume.NewPostgresStateStore(database, consume.CursorSchemaVersion)
	connector := consume.NewConnector(consume.ConsumerNative, subscribeURL, dispatcher,
		consume.WithCursorStore(state),
		consume.WithDeadLetterWriter(state),
		consume.WithConnectorLogger(logger))

	// The redriver makes transient failures self-healing: an event captured
	// during a postgres blip is replayed once the blip clears, without anyone
	// being paged.
	go consume.NewDeadLetterRedriver(state,
		map[string]consume.EventHandler{consume.ConsumerNative: dispatcher}).Run(ctx)

	// Cursor age and dead-letter depth are what make a STALLED consumer
	// visible: the process stays up and the health check stays green while
	// events quietly stop arriving.
	consume.PublishMetrics(context.Background(), connector, state)

	// The connector loop and every delivery worker share one WaitGroup, so the
	// returned done channel closes only after ALL of them have drained on ctx
	// cancellation — shutdown joins delivery the same way it joins the consumer.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := connector.Start(ctx); err != nil {
			logger.Error("jetstream consumer stopped", "error", err)
		}
	}()
	if worker != nil {
		for i := 0; i < cfg.OutboundWorkers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := worker.Run(ctx, outboundWorkerIdle); err != nil && !errors.Is(err, context.Canceled) {
					logger.Error("outbound worker stopped", "error", err)
				}
			}()
		}
		logger.Info("outbound delivery workers started",
			"count", cfg.OutboundWorkers, "dry_run", cfg.OutboundDryRun, "global_disabled", cfg.OutboundDisabled)
		// The dead-host sweep and nodeinfo probe run where the worker
		// does: a restore releases deliveries only a worker sends.
		if hostProbe != nil {
			wg.Add(1)
			go func() {
				defer wg.Done()
				hostProbe.Run(ctx, hostProbeTick)
			}()
		}
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	logger.Info("jetstream consumer started", "url", subscribeURL)
	return done, engine, purger, nil
}

// startDNSServer serves handle DNS over UDP and TCP when DNS_LISTEN is set. The
// returned channel carries Serve's unexpected-stop error; it is nil when
// DNS is disabled, so receiving from it in run's select blocks forever.
func startDNSServer(ctx context.Context, cfg *config.Config, resolver identity.Resolver, logger *slog.Logger) (<-chan error, error) {
	if cfg.DNSListen == "" {
		return nil, nil
	}
	handler, err := dns.NewHandler(dns.Options{
		ZoneRoot:        cfg.BridgeHostname,
		HandleZoneRoot:  cfg.HandleZoneRoot,
		Nameservers:     cfg.DNSNameservers,
		PublicIPv4:      cfg.DNSPublicIPv4,
		PublicIPv6:      cfg.DNSPublicIPv6,
		Serial:          uint32(time.Now().Unix()),
		Resolver:        resolver,
		Logger:          logger,
		UDPResponseRate: cfg.DNSUDPResponseRate,
	})
	if err != nil {
		return nil, fmt.Errorf("dns server %s: %w", cfg.DNSListen, err)
	}
	serveErrors, err := dns.Serve(ctx, cfg.DNSListen, handler, logger)
	if err != nil {
		return nil, fmt.Errorf("dns server %s: %w", cfg.DNSListen, err)
	}
	logger.Info("dns server listening", "addr", cfg.DNSListen, "zone_root", cfg.BridgeHostname, "handle_zone_root", cfg.HandleZoneRoot)
	return serveErrors, nil
}

// repoAcceptanceChecker reads standing acceptances from the community repos.
type repoAcceptanceChecker struct {
	repos *repo.Manager
}

func (checker repoAcceptanceChecker) AcceptanceStands(ctx context.Context, communityDID, subjectURI string) (bool, error) {
	return acceptrec.AcceptanceStands(ctx, checker.repos, communityDID, subjectURI)
}

// dnsReconcilerSetter receives the delegation reconciler so the admin API can
// run passes on demand.
type dnsReconcilerSetter interface {
	SetDNSReconciler(*delegation.Reconciler)
}

// startDelegation wires and starts scheduled delegation passes when a
// Cloudflare token is configured, returning without waiting for the first pass.
func startDelegation(ctx context.Context, cfg *config.Config, actors store.BridgedActors, acceptances delegation.AcceptanceChecker, admin dnsReconcilerSetter, cloudflareBaseURL string, logger *slog.Logger) (*delegation.Reconciler, error) {
	if cfg.CloudflareAPIToken == "" {
		return nil, nil
	}
	client, err := delegation.NewCloudflareClient(delegation.CloudflareOptions{
		BaseURL:    cloudflareBaseURL,
		Token:      cfg.CloudflareAPIToken,
		ZoneID:     cfg.CloudflareZoneID,
		HTTPClient: ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second),
	})
	if err != nil {
		return nil, fmt.Errorf("create Cloudflare client: %w", err)
	}
	reconciler, err := delegation.NewReconciler(delegation.Options{
		Client: client, Labels: actors, ZoneRoot: cfg.BridgeHostname,
		Nameservers: cfg.DNSNameservers, Logger: logger, Contributions: actors, Acceptances: acceptances,
		MaxNSRecords: cfg.DelegationMaxNSRecords,
	})
	if err != nil {
		return nil, fmt.Errorf("create delegation reconciler: %w", err)
	}
	admin.SetDNSReconciler(reconciler)
	go reconciler.Run(ctx)
	return reconciler, nil
}

// startPersonas builds the user origin's personas service under the native
// community federation switch and ensures the service moderation Person.
// Only a persona already holding the name (personas.ErrModerationNameTaken)
// is logged at ERROR and does not stop the bridge: only native community
// federation needs that Person, and the rest of the bridge serves without it.
// Any other ensure error fails start.
func startPersonas(ctx context.Context, cfg *config.Config, opts personas.Options, logger *slog.Logger) (*personas.Service, error) {
	opts.NativeCommunityFederation = cfg.NativeCommunityFederationEnabled
	if cfg.ConsumerEnabled {
		resolver, err := newHandleResolver(cfg, logger)
		if err != nil {
			return nil, err
		}
		opts.FetchProfile = resolver.FetchProfile
	}
	service, err := personas.New(opts)
	if err != nil {
		return nil, err
	}
	if _, err := service.EnsureModerationPerson(ctx); err != nil {
		if !errors.Is(err, personas.ErrModerationNameTaken) {
			return nil, fmt.Errorf("ensure service moderation person: %w", err)
		}
		logger.Error("service moderation person not minted; native community federation has no moderation actor",
			"local_part", personas.ModerationLocalPart, "error", err)
	}
	return service, nil
}

// dispatcherSeams are the consumer dispatcher's collaborators built in
// startConsumer.
type dispatcherSeams struct {
	// HostedPosts is the hosted-community fan-out, wired whatever the switch.
	HostedPosts consume.HostedPostHandler
	// CommunityRemovals is the same fan-out's removal record handler.
	CommunityRemovals consume.CommunityRemovalHandler
	// HostedAccountStatus is the same fan-out's account-status takedown
	// source of hosted-Group subjects.
	HostedAccountStatus consume.HostedAccountStatus
	Minter              consume.ActorMinter
	Resolver            *consume.HandleResolver
	Enqueuer            *outbound.Enqueuer
	Engine              *accept.Engine
	Terminator          *optout.Terminator
	Purger              *outbound.Purger
	Records             *repo.Manager
	AccountTakedowns    *outbound.Takedowns
	Logger              *slog.Logger
	// GroupCache is invalidated after a federation record changes a persona.
	GroupCache groupcache.Invalidator
}

// withHostedFanout builds the hosted-community fan-out from seams'
// collaborators and sets it as seams' hosted post, community removal and
// account-status handlers. It is wired whatever the native community
// federation switch (see startConsumer).
func withHostedFanout(cfg *config.Config, database *sql.DB, seams dispatcherSeams) (dispatcherSeams, error) {
	fanoutService, err := fanout.New(hostedFanoutOptions(cfg, database, cfg.APUserOrigin, seams.Enqueuer,
		seams.Resolver, seams.Minter, seams.Resolver, seams.GroupCache, seams.Logger))
	if err != nil {
		return seams, fmt.Errorf("consumer: hosted-community fan-out: %w", err)
	}
	seams.HostedPosts, seams.CommunityRemovals, seams.HostedAccountStatus = fanoutService, fanoutService, fanoutService
	return seams, nil
}

// hostedLabelApplier builds the hosted-Group label applier: a hosted Group
// fan-out Service's LabelApplier, announcing through groupDeliveries. It is
// built whatever the native community federation switch (see run).
func hostedLabelApplier(cfg *config.Config, database *sql.DB, personasService *personas.Service,
	groupDeliveries *outbound.Enqueuer, groupCache groupcache.Invalidator, logger *slog.Logger) (labels.Applier, error) {
	handleResolver, err := newHandleResolver(cfg, logger)
	if err != nil {
		return nil, fmt.Errorf("hosted-Group label applier: handle resolver: %w", err)
	}
	hostedLabels, err := fanout.New(hostedFanoutOptions(cfg, database, personasService.UserOrigin(),
		groupDeliveries, handleResolver, personasService, handleResolver, groupCache, logger))
	if err != nil {
		return nil, fmt.Errorf("hosted-Group label applier: %w", err)
	}
	return hostedLabels.LabelApplier(), nil
}

// dispatcherOptions is the consumer dispatcher's configuration.
// communityRecords is a required argument, not a seams field, so a caller
// cannot leave it out: it is hostedCommunityRecords' result.
func dispatcherOptions(cfg *config.Config, database *sql.DB, communityRecords consume.CommunityRecordHandler, seams dispatcherSeams) consume.Options {
	return consume.Options{
		DB:         database,
		Actors:     seams.Minter,
		Resolver:   seams.Resolver,
		Enqueuer:   seams.Enqueuer,
		Engine:     seams.Engine,
		Terminator: seams.Terminator,
		// The record door: enabled=false + deleteRemote=true, written by the
		// user themselves, so no confirmation is owed — the record IS the
		// instruction.
		RemoteDeleter: seams.Purger,
		// Reads committed records so a subject's community resolves for
		// mappings written before migration 016 filled community_did.
		Records:      seams.Records,
		UserOrigin:   cfg.APUserOrigin,
		MediaBaseURL: cfg.CovesMediaBaseURL,
		Logger:       seams.Logger,
		// A transient #account status is confirmed against the DID's PDS
		// before it moves an object takedown source, in both directions.
		AccountStatus:    seams.Resolver,
		AccountTakedowns: seams.AccountTakedowns,
		// Hosted community profile and roster records (native community
		// federation); nil with the switch off.
		CommunityRecords:    communityRecords,
		HostedPosts:         seams.HostedPosts,
		CommunityRemovals:   seams.CommunityRemovals,
		HostedAccountStatus: seams.HostedAccountStatus,
		CommunityBans:       communityBans(communityRecords),
		// A hosted community repo's #account frame queues its durable
		// account check whatever the switch; the reconciler drains the
		// queue once the switch is on.
		CommunityAccounts: hostedcommunities.NewAccountChecks(database),
		// An opt-out or re-enable changes the moderators collections that
		// list the persona.
		GroupCache: seams.GroupCache,
	}
}

// holdGroupFollows reports whether the inbox parks every Follow of a hosted
// Group: only with the consumer off. Delivery workers run only inside the
// consumer, so with it off a Follow's Accept could not go out, and Follows
// wait in the queue.
func holdGroupFollows(cfg *config.Config) bool {
	return !cfg.ConsumerEnabled
}

// The hosted community reconciler is the consumer's ban handler
// (communityBans), asserted at compile time so the runtime type assertion
// there cannot silently answer nil.
var _ consume.CommunityBanHandler = (*hostedcommunities.Reconciler)(nil)

// communityBans is the consumer's ban record handler: the hosted community
// reconciler that handles community records, or, with the switch off (no
// community record handler), a nil interface and never a typed nil, so ban
// records are skipped before the rev gate. They are not replayed: the start
// reconcile with the switch on reloads each Group's ban mirror instead.
func communityBans(communityRecords consume.CommunityRecordHandler) consume.CommunityBanHandler {
	bans, ok := communityRecords.(consume.CommunityBanHandler)
	if !ok {
		return nil
	}
	return bans
}

// newHandleResolver builds the verified DID-to-handle resolver.
func newHandleResolver(cfg *config.Config, logger *slog.Logger) (*consume.HandleResolver, error) {
	// The most SSRF-exposed egress in the bridge: the well-known host comes
	// from a DID document a stranger controls, so it shares the AP client's
	// guard rather than using a bare http.Client.
	return consume.NewHandleResolver(consume.ResolverOptions{
		PLCDirectoryURL: cfg.PLCDirectoryURL,
		HTTPClient:      ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second),
		UserAgent:       cfg.UserAgent,
		// DNS is the first half of handle verification and covers every
		// self-hosted handle that publishes no well-known.
		LookupTXT: consume.DefaultLookupTXT,
		Logger:    logger,
		// The #account confirmation read (getRepoStatus) may use an http PDS
		// endpoint only where the egress guard is off too (development); the
		// terminal deleted confirmation stays https-only regardless.
		AllowInsecureStatusEndpoint: cfg.AllowPrivateAddresses,
	})
}

// hostProbeTick is how often the dead-host sweep runs: it holds, expires
// and probes, and each dead host is probed on its schedule
// (store.HostProbeOffset). A verified inbound delivery from a dead
// host restores it sooner.
const hostProbeTick = 5 * time.Minute

// fanoutHostContacts is the host contact store Group fan-out writes new
// deliveries to dropped hosts held with, or nil when no outbound worker runs
// here (workers run only inside the consumer) or OUTBOUND_DISABLED is set:
// only a worker's failures drop a host, and under an emergency stop rows
// only queue (written pending; the claim holds them after the stop).
func fanoutHostContacts(cfg *config.Config, database *sql.DB) store.HostContacts {
	if !cfg.ConsumerEnabled || cfg.OutboundWorkers <= 0 || cfg.OutboundDisabled {
		return nil
	}
	return store.NewHostContacts(database)
}

// inboundHostContacts is the host contact store the inbox restores a dead
// host through on its verified inbound activity, or nil under an emergency
// stop (OUTBOUND_WORKERS=0 or OUTBOUND_DISABLED): a stop restores nothing.
func inboundHostContacts(cfg *config.Config, database *sql.DB) store.HostContacts {
	if cfg.OutboundWorkers <= 0 || cfg.OutboundDisabled {
		return nil
	}
	return store.NewHostContacts(database)
}

// followerHostProbe builds the nodeinfo probe of dead follower hosts, or
// nil while the native community federation switch is off: no follower host
// is then sent nodeinfo requests. The caller runs it only where delivery
// workers run.
func followerHostProbe(cfg *config.Config, database *sql.DB, logger *slog.Logger) (*outbound.HostProbe, error) {
	if !cfg.NativeCommunityFederationEnabled {
		return nil, nil
	}
	probeFetcher, err := nodeinfo.NewFetcher(ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second), cfg.UserAgent)
	if err != nil {
		return nil, fmt.Errorf("consumer: host probe fetcher: %w", err)
	}
	probe, err := outbound.NewHostProbe(outbound.HostProbeOptions{
		Contacts:   store.NewHostContacts(database),
		Instances:  store.NewInstances(database),
		Discoverer: probeFetcher,
		Scheme:     cfg.BridgeScheme,
		Logger:     logger,
		// OUTBOUND_DISABLED: the sweep holds, expires, probes and restores
		// nothing.
		Disabled: cfg.OutboundDisabled,
	})
	if err != nil {
		return nil, fmt.Errorf("consumer: host probe: %w", err)
	}
	return probe, nil
}

// newPLCUpdateBudget builds the separate handle-update budget when
// PLC_UPDATES_PER_MINUTE is set (updatesPerMinute > 0). Unset (0) returns nil,
// so the Minter charges updates to the mint budget, as before the setting.
func newPLCUpdateBudget(updatesPerMinute int, logger *slog.Logger) (*identity.PLCWriteBudget, error) {
	if updatesPerMinute == 0 {
		return nil, nil
	}
	return identity.NewPLCWriteBudget(identity.PLCWriteBudgetOptions{
		WritesPerMinute: updatesPerMinute,
		Logger:          logger.With("plc_budget", "update"),
	})
}

// newProcessGate builds the process's one per-host gate on the stored state,
// loading the stored 429 holds: deliveries paced at OUTBOUND_HOST_RATE with
// OUTBOUND_HOST_CONCURRENCY open, fetches at ap's default rate and burst, and
// a delivery 429 hold without Retry-After as long as the outbound worker's
// first backoff step.
func newProcessGate(ctx context.Context, cfg *config.Config, db *sql.DB) (*hostgate.Gate, error) {
	gate, err := hostgate.New(ctx, hostgate.Options{
		DeliveryRate:        cfg.OutboundHostRate,
		DeliveryConcurrency: cfg.OutboundHostConcurrency,
		FetchRate:           ap.DefaultPerHostRPS,
		FetchBurst:          ap.DefaultPerHostBurst,
		DeliveryHoldBase:    outbound.DefaultBackoffBase,
		Store:               store.NewHostGateStates(db),
	})
	if err != nil {
		return nil, fmt.Errorf("host gate: %w", err)
	}
	return gate, nil
}

// fetchClients are the ap clients main builds over the one gate.
type fetchClients struct {
	// Gate is the process gate API and Origin take their turns from.
	Gate   *hostgate.Gate
	API    *ap.Client
	Origin *ap.Client
}

// newOutboundWorker builds the outbound worker from base with clients' API
// client as its sender. base.Gate must be clients' gate, so a delivery 429
// hold a worker POST sets refuses the service actor's Follow and Undo to that
// host too. Every delivery is capped and paced per host (docs/PROTOCOL.md "Group
// fan-out pacing"), and a host's delivery outcomes feed its fan-out contact
// state.
func newOutboundWorker(database *sql.DB, clients *fetchClients, base outbound.WorkerOptions) (*outbound.Worker, error) {
	base.Sender = clients.API
	base.HostContacts = store.NewHostContacts(database)
	return outbound.NewWorker(base)
}

// newFetchClients applies the follow list's overrides to gate and builds the
// clients over it.
func newFetchClients(cfg *config.Config, gate *hostgate.Gate, signer *ap.Signer, logger *slog.Logger) (*fetchClients, error) {
	if err := applyFollowListRates(cfg, gate, logger); err != nil {
		return nil, err
	}
	api := ap.NewClient(ap.ClientOptions{
		UserAgent:           cfg.UserAgent,
		UserOriginUserAgent: cfg.UserOriginUserAgent,
		Signer:              signer,
		// The media cap is the larger of the download budget and the
		// stored-blob cap, so neither is clamped by the other; the
		// JSON-object cap keeps its own (smaller) default.
		MaxMediaBytes:         max(cfg.MaxMediaDownloadBytes, cfg.MaxBlobBytes),
		AllowPrivateAddresses: cfg.AllowPrivateAddresses,
		Gate:                  gate,
	})
	// The vote origin verifier's client is signed and SSRF-guarded, never
	// retries (the verifier's timeout bounds each check and the sweep retries
	// later) and follows no redirects (the fetched URL must be the activity
	// id itself).
	origin := ap.NewClient(ap.ClientOptions{
		UserAgent:             cfg.UserAgent,
		UserOriginUserAgent:   cfg.UserOriginUserAgent,
		Signer:                signer,
		HTTPClient:            &http.Client{Timeout: 10 * time.Second},
		MaxAttempts:           1,
		NoRedirects:           true,
		AllowPrivateAddresses: cfg.AllowPrivateAddresses,
		Gate:                  gate,
	})
	return &fetchClients{Gate: gate, API: api, Origin: origin}, nil
}
