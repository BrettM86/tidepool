package main

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/config"
	"tidepool/internal/consume"
	"tidepool/internal/fanout"
	"tidepool/internal/groupcache"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/outbound"
	"tidepool/internal/personas"
	"tidepool/internal/store"
)

// hostedCommunitiesHTTPTimeout bounds one Coves AppView request.
const hostedCommunitiesHTTPTimeout = 30 * time.Second

// startHostedCommunities builds the reconciler and starts, in the
// background, the start reconcile followed by the refresh loop
// (Reconciler.Run). With the native community federation switch off it does
// nothing, never calls the AppView, and returns nil, nil.
//
// The reconcile is not waited for: its AppView reads are paced (about one a
// second past a burst of 20), so it can take minutes, and the consumer and
// the HTTP server start beside it. Groups minted by earlier starts keep
// serving meanwhile; the consumer and the reconcile take a per-community
// lock, so neither undoes the other. A failed reconcile is logged, not fatal:
// the running process retries what it missed on every refresh tick.
func startHostedCommunities(ctx context.Context, cfg *config.Config, svc *personas.Service, db *sql.DB, resolver hostedcommunities.HandleResolver, logger *slog.Logger) (*hostedcommunities.Reconciler, error) {
	if !cfg.NativeCommunityFederationEnabled {
		return nil, nil
	}
	// The reconcile lists each community's ban records from the community
	// repo's PDS, resolved from its DID document. The production resolver
	// (*consume.HandleResolver) resolves PDS endpoints too; a start with one
	// that does not would leave every ban written before a Group's mint
	// unmirrored, so it fails.
	pds, ok := resolver.(hostedcommunities.PDSResolver)
	if !ok {
		return nil, fmt.Errorf("hosted communities: the handle resolver %T cannot resolve a community repo's PDS, so no ban record could be loaded", resolver)
	}
	// The reconciler's own enqueuer writes the Group's lifecycle activities
	// (its Announce of an Update{Group} or Delete{Group}) and their
	// deliveries; the outbound worker delivers them. Group activities address the followers' stored inboxes, so it
	// resolves no inbox and translates nothing.
	groupDeliveries, err := outbound.NewEnqueuer(outbound.EnqueuerOptions{
		DB:           db,
		Actors:       store.NewAPActors(db),
		UserOrigin:   cfg.APUserOrigin,
		Logger:       logger,
		HostContacts: fanoutHostContacts(cfg, db),
	})
	if err != nil {
		return nil, fmt.Errorf("hosted communities: group delivery enqueuer: %w", err)
	}
	// The resume replay: a change that makes a Group federate again (a
	// reconcile clearing status_removed, a profile record making it public)
	// sends, in the same transaction, the transitions owed while it did not
	// federate, and on every reconciler tick retries what a Group that
	// keeps federating still owes (RetryOwed). It is its own fan-out
	// instance, because the consumer's is built after this reconciler starts
	// its reconcile. The retry mints a persona or fetches a post record the
	// replay lacked, through the Actors and the guarded Fetcher. Its origin is the personas' own
	// (AP_USER_ORIGIN, canonicalized as the consumer's is).
	replay, err := fanout.New(hostedFanoutOptions(cfg, db, svc.UserOrigin(), groupDeliveries,
		pds, svc, resolver, svc.GroupCache(), logger))
	if err != nil {
		return nil, fmt.Errorf("hosted communities: resume replay: %w", err)
	}
	reconciler, err := hostedcommunities.NewReconciler(hostedcommunities.Options{
		DB:              db,
		AppViewURL:      cfg.CovesAppViewURL,
		HTTPClient:      ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, hostedCommunitiesHTTPTimeout),
		InstanceDID:     cfg.CovesInstanceDID,
		Personas:        svc,
		Resolver:        resolver,
		PDS:             pds,
		GroupDeliveries: groupDeliveries,
		Enabled:         true,
		RefreshInterval: cfg.HostedCommunitySubscriberRefreshInterval,
		Logger:          logger,
		GroupCache:      svc.GroupCache(),
		Resume:          replay.ReplayOwedTx,
		OwedRetry: func(ctx context.Context) error {
			return replay.RetryOwed(ctx, fanout.DefaultOwedRetryLimits)
		},
		DisabledActors: cfg.OutboundDisabledActors,
	})
	if err != nil {
		return nil, fmt.Errorf("hosted communities: %w", err)
	}
	go func() {
		logger.Info("hosted community reconcile at start running in the background")
		if err := reconciler.Reconcile(ctx); err != nil && ctx.Err() == nil {
			logger.Error("hosted community reconcile at start incomplete; communities it missed are retried by the running process",
				"error", err)
		}
		reconciler.Run(ctx)
	}()
	return reconciler, nil
}

// hostedCommunityRecords starts hosted communities (startHostedCommunities)
// and returns the consumer's community record handler: the started
// reconciler, or, with the switch off, a nil interface and never a typed nil
// *Reconciler, so the consumer leaves community.profile and
// community.moderator unhandled and skips them before the rev gate. They
// are not replayed: the start reconcile with the switch on reloads each
// Group's profile and roster instead. The same
// reconciler is the consumer's ban record handler (dispatcherOptions).
// newResolver is called only with the switch on.
func hostedCommunityRecords(ctx context.Context, cfg *config.Config, svc *personas.Service, db *sql.DB, newResolver func() (hostedcommunities.HandleResolver, error), logger *slog.Logger) (consume.CommunityRecordHandler, error) {
	if !cfg.NativeCommunityFederationEnabled {
		return nil, nil
	}
	resolver, err := newResolver()
	if err != nil {
		return nil, fmt.Errorf("hosted communities: handle resolver: %w", err)
	}
	reconciler, err := startHostedCommunities(ctx, cfg, svc, db, resolver, logger)
	if err != nil {
		return nil, err
	}
	return reconciler, nil
}

// hostedFanoutOptions builds the options of a hosted Group fan-out Service.
// The process builds three (the consumer's, the hosted-Group label
// applier's and the resume replay's); every owed state lives in the
// database, so they share nothing in memory, but each must carry the same
// switch, clock, Group cache and disabled actors, so all three are built
// here. The record fetcher reads from the PDS pds resolves through a guarded
// client.
func hostedFanoutOptions(cfg *config.Config, db *sql.DB, userOrigin string, enqueuer *outbound.Enqueuer,
	pds fanout.PDSResolver, actors consume.ActorMinter, resolver consume.DIDResolver,
	groupCache groupcache.Invalidator, logger *slog.Logger,
) fanout.Options {
	return fanout.Options{
		DB:           db,
		UserOrigin:   userOrigin,
		MediaBaseURL: cfg.CovesMediaBaseURL,
		Enqueuer:     enqueuer,
		// The PDS is named by a DID document its author controls, so the
		// fetch shares the AP client's SSRF guard.
		Fetcher: fanout.NewPDSRecordFetcher(
			ap.NewGuardedHTTPClient(cfg.AllowPrivateAddresses, 30*time.Second), pds),
		Actors:                    actors,
		Resolver:                  resolver,
		NativeCommunityFederation: cfg.NativeCommunityFederationEnabled,
		Logger:                    logger,
		// The ban predicate weighs ban expiries and label exps against it.
		Now:            time.Now,
		GroupCache:     groupCache,
		DisabledActors: cfg.OutboundDisabledActors,
	}
}
