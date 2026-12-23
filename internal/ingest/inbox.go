// Package ingest wires the fediverse to the materializer: the shared AP
// inbox (HTTP-signature verified, deduplicated, durably queued), the
// FEP-1b12 Announce dispatcher, the community Follow lifecycle, outbox
// backfill, and consent enforcement. After this package the bridge is
// functionally complete end-to-end (minus vote aggregates, task 07).
package ingest

import (
	"cmp"
	"context"
	"crypto/subtle"
	"encoding/json"
	stderrors "errors"
	"expvar"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/federationmetrics"
	"tidepool/internal/hostgate"
	"tidepool/internal/ratelimit"
	"tidepool/internal/store"
)

// InboxRateLimited counts inbox deliveries refused by admission control —
// the per-IP and per-signer token buckets and the tombstone-confirmation
// cap. Published to the admin /metrics surface as
// "tidepool_inbox_ratelimited" (mirrors materialize.ValidationFailures): a
// misconfigured tight limit that silently drops all traffic is otherwise
// invisible, since refusals are sampled in the logs. Every refusal
// increments it.
var InboxRateLimited = expvar.NewInt("tidepool_inbox_ratelimited")

// InboxBlockedHostRefusals counts Follows and Undo{Follow}s of a served
// hosted Group refused at the inbox door because the signer's host is on the
// block list. Published as "tidepool_inbox_blocked_host_refusals".
var InboxBlockedHostRefusals = expvar.NewInt("tidepool_inbox_blocked_host_refusals")

// refusalLogInterval throttles the (otherwise noisy) refusal Warn logs: a
// flood must be visible without drowning the log, and the expvar counter
// carries the true rate.
const refusalLogInterval = time.Second

// maxInboxBodyBytes caps inbound activity payloads. Lemmy activities are a
// few KB; anything approaching a megabyte is abuse.
const maxInboxBodyBytes = 1 << 20

// Inbox admission-control defaults (task 11; config INBOX_* overrides).
// Two token-bucket layers guard the queue-flood DoS:
//
//   - per client IP, checked before anything else — bounds total ingress
//     per host however many self-signed identities it mints;
//   - per verified signer, checked after signature verification — bounds
//     one identity spraying through many addresses.
//
// Both are DoS backstops, not fairness controls, so the defaults are
// generous: a real Lemmy instance delivers sequentially per peer (its
// federation worker awaits each POST), which tops out far below these
// rates even on a LAN.
const (
	defaultInboxIPRatePerSecond = 50
	defaultInboxIPRateBurst     = 200

	defaultInboxSignerRatePerSecond = 20
	defaultInboxSignerRateBurst     = 100

	// The tombstonedSelfDelete branch gets a DEDICATED, much tighter per-IP
	// cap: it is an UNAUTHENTICATED POST that costs the bridge an outbound
	// confirmation fetch and — when the claimed origin answers 410, which
	// any cheap attacker-run endpoint can — two durable writes. Legitimate
	// origins deliver account deletions rarely (humans deleting accounts),
	// so ~6/min sustained with a small burst is far above real traffic
	// while starving an amplification loop. Rate-limited confirmations
	// DEFER (503) rather than reject: a legitimate deletion behind the
	// limiter is redelivered by the sender's queue, never dropped.
	defaultTombstoneConfirmRatePerSecond = 0.1
	defaultTombstoneConfirmBurst         = 10

	// flagOrderingKeyPrefix prefixes the reporter's actor id in an admitted
	// Flag's ordering key.
	flagOrderingKeyPrefix = "flag:"
	// followOrderingKeyPrefix prefixes the follower's actor id in the
	// ordering key of a Follow of a hosted Group and of its Undo.
	followOrderingKeyPrefix = "follow:"
)

// DefaultFlagsPerHostPerMinute limits the Flags (reports) one sending host
// delivers to hosted Groups when InboxOptions.FlagsPerHostPerMinute is 0
// (and is FLAGS_PER_HOST_PER_MINUTE's default).
const DefaultFlagsPerHostPerMinute = 30

// ActorFetcher fetches an AP actor document by IRI — the slice of
// *ap.Client the inbox needs to confirm an actor tombstone (see
// tombstonedSelfDelete). The same-authority variant is required because that
// fetch is an authorization decision about the actor's own origin: a redirect
// off the origin must not be able to satisfy it (ap.Client pins every hop to
// the IRI's scheme+host).
type ActorFetcher interface {
	FetchActorSameAuthority(ctx context.Context, iri string) (*ap.Object, error)
}

// InboxOptions configures NewInbox. Verifier, Events, Service, Queue, and
// Fetcher are required.
type InboxOptions struct {
	// Verifier checks inbound HTTP signatures (task 02).
	Verifier *ap.Verifier
	// Events is the dedupe + queue store.
	Events store.InboxEvents
	// Queue is nudged after every enqueue.
	Queue *Queue
	// Service is the bridge's AP service actor (document served at /actor).
	Service *ap.ServiceActor
	// Fetcher independently confirms actor tombstones for the
	// deleted-actor Delete path (Lemmy signs account deletions with a key
	// whose actor document it already serves as 410 Gone).
	Fetcher ActorFetcher
	Logger  *slog.Logger
	// HostContacts restores a dead follower host on a verified delivery
	// signed by it (docs/PROTOCOL.md "Dead-follower shedding"). Nil, as under an outbound emergency stop,
	// restores nothing.
	HostContacts store.HostContacts

	// Admission-control tuning; zero values take the defaults above
	// (tests shrink them). See the default constants for the model.
	IPRatePerSecond               float64
	IPRateBurst                   int
	SignerRatePerSecond           float64
	SignerRateBurst               int
	TombstoneConfirmRatePerSecond float64
	TombstoneConfirmBurst         int

	// ClientIPs resolves the client IP the per-IP buckets key on; a
	// nil trusts nobody (keys on the TCP peer).
	ClientIPs *ratelimit.ClientIPResolver

	// Blocked-host door check for Follows of hosted Groups (all optional;
	// a nil BlockedHosts means no check).
	UserOrigin                string
	HostedCommunities         store.HostedCommunities
	BlockedHosts              store.BlockedHosts
	NativeCommunityFederation bool

	// FlagsPerHostPerMinute limits Flags per sending host; 0 means 30.
	FlagsPerHostPerMinute int
}

// Inbox is the HTTP face of ingestion: POST /inbox (+ the actor inbox
// alias), the service actor document, WebFinger for it, and nodeinfo.
type Inbox struct {
	verifier *ap.Verifier
	events   store.InboxEvents
	queue    *Queue
	service  *ap.ServiceActor
	fetcher  ActorFetcher
	logger   *slog.Logger

	clientIPs        *ratelimit.ClientIPResolver
	ipLimiter        *ratelimit.Limiter
	signerLimiter    *ratelimit.Limiter
	tombstoneLimiter *ratelimit.Limiter
	refusalLog       *ratelimit.Sampler

	// Blocked-host door check (see InboxOptions).
	userOrigin                string
	hostedCommunities         store.HostedCommunities
	blockedHosts              store.BlockedHosts
	nativeCommunityFederation bool
	// flagsPerHost limits Flags to hosted Groups per sending host.
	flagsPerHost *ratelimit.WindowCounter
	// inboundContacts records verified signers' hosts. Nil records nothing.
	inboundContacts *inboundContacts
}

// NewInbox validates options and builds the Inbox.
func NewInbox(opts InboxOptions) (*Inbox, error) {
	if opts.Verifier == nil {
		return nil, errors.NewValidationError("verifier", "must not be nil")
	}
	if opts.Events == nil {
		return nil, errors.NewValidationError("events", "must not be nil")
	}
	if opts.Queue == nil {
		return nil, errors.NewValidationError("queue", "must not be nil")
	}
	if opts.Service == nil {
		return nil, errors.NewValidationError("service", "must not be nil")
	}
	if opts.Fetcher == nil {
		return nil, errors.NewValidationError("fetcher", "must not be nil")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	limiterOf := func(rate float64, fallbackRate float64, burst, fallbackBurst int) *ratelimit.Limiter {
		if rate <= 0 {
			rate = fallbackRate
		}
		if burst <= 0 {
			burst = fallbackBurst
		}
		return ratelimit.New(rate, burst)
	}
	return &Inbox{
		verifier:  opts.Verifier,
		events:    opts.Events,
		queue:     opts.Queue,
		service:   opts.Service,
		fetcher:   opts.Fetcher,
		logger:    logger,
		clientIPs: opts.ClientIPs,
		ipLimiter: limiterOf(opts.IPRatePerSecond, defaultInboxIPRatePerSecond,
			opts.IPRateBurst, defaultInboxIPRateBurst),
		signerLimiter: limiterOf(opts.SignerRatePerSecond, defaultInboxSignerRatePerSecond,
			opts.SignerRateBurst, defaultInboxSignerRateBurst),
		tombstoneLimiter: limiterOf(opts.TombstoneConfirmRatePerSecond, defaultTombstoneConfirmRatePerSecond,
			opts.TombstoneConfirmBurst, defaultTombstoneConfirmBurst),
		refusalLog: ratelimit.NewSampler(refusalLogInterval),

		userOrigin:                opts.UserOrigin,
		hostedCommunities:         opts.HostedCommunities,
		blockedHosts:              opts.BlockedHosts,
		nativeCommunityFederation: opts.NativeCommunityFederation,
		flagsPerHost: ratelimit.NewWindowCounter(cmp.Or(opts.FlagsPerHostPerMinute, DefaultFlagsPerHostPerMinute),
			time.Minute, nil),
		inboundContacts: newInboundContacts(opts.HostContacts, logger),
	}, nil
}

// Routes mounts the AP-facing surface on a chi router.
func (ib *Inbox) Routes(r chi.Router) {
	r.Post("/inbox", ib.handleInbox)
	// The service actor's own inbox: Lemmy delivers Accepts wherever the
	// Follow actor's document says; both spellings land here.
	r.Post("/actor/inbox", ib.handleInbox)
	r.Get(ap.ServiceActorPath, ib.handleActor)
	// The INSTANCE actor at the origin apex. Lemmy resolves every peer's
	// instance ("Site") actor here and delivers its send-to-all-instances
	// activities — account deletions above all — only to the inbox this
	// document advertises; without it those activities are silently
	// skipped ("no inboxes"). See ap.ServiceActor.InstanceDocumentJSON.
	r.Get("/", ib.handleInstanceActor)
	r.Head("/", ib.handleInstanceActor)
	r.Get("/.well-known/webfinger", ib.handleWebFinger)
	r.Get("/.well-known/nodeinfo", ib.handleNodeInfoDiscovery)
	r.Get("/nodeinfo/2.0", ib.handleNodeInfo)
}

// InboxHandler is the delivery handler mounted at /inbox, exported so a
// SECOND origin can serve the same pipeline without duplicating it. The Coves
// user origin's POST /ap/inbox dispatches straight here: signature
// verification, actor binding, dedupe, admission control, and the refusal
// taxonomy are one implementation, and a second copy would drift.
//
// Deliveries through this handler are marked as received by the Coves inbox:
// only they pass the direct-delivery gate of hosted Groups (docs/PROTOCOL.md "Direct deliveries to hosted Groups").
func (ib *Inbox) InboxHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ib.receive(w, r, true)
	})
}

// handleInbox receives one delivery to the bridge /inbox.
func (ib *Inbox) handleInbox(w http.ResponseWriter, r *http.Request) {
	ib.receive(w, r, false)
}

// receive receives one AP delivery: verify the HTTP signature, bind the
// activity's actor to the signer, dedupe by activity id, enqueue for the
// worker pool, 202. Everything heavier happens async — remote instances
// time deliveries and treat slow inboxes as dead. covesInbox marks a delivery
// to the Coves user origin's /ap/inbox.
func (ib *Inbox) receive(w http.ResponseWriter, r *http.Request, covesInbox bool) {
	// Admission layer 1, per client IP, before the body is even read: one
	// host gets a bounded delivery rate no matter how many identities it
	// signs with. Refusals are 503, NOT 429: Lemmy's federation crate
	// treats server errors as retryable but drops 4xx permanently, and a
	// legitimate burst must be delayed, never lost.
	clientIP := ib.clientIPs.ClientIP(r)
	if !ib.ipLimiter.Allow(clientIP) {
		InboxRateLimited.Add(1)
		if ib.refusalLog.Allow(time.Now()) {
			ib.logger.Warn("inbox delivery rate-limited by ip (sampled)", "ip", clientIP)
		}
		http.Error(w, "delivery rate limit exceeded; retry later", http.StatusServiceUnavailable)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxInboxBodyBytes))
	if err != nil {
		http.Error(w, "request body too large or unreadable", http.StatusRequestEntityTooLarge)
		return
	}

	// Key resolution and the tombstone confirmation take Verification turns
	// from the host gate: a delivery waits on them.
	verifyCtx := hostgate.WithClass(r.Context(), hostgate.Verification)
	actorID, err := ib.verifier.Verify(verifyCtx, r, body)
	if err == nil {
		// A verified signature is the signer's host speaking: it restores
		// the host if fan-out to it was dropped dead (never a gone or
		// blocked host). It moves no outage clock. A failed write is
		// logged; it never refuses the delivery.
		host, _ := ap.HostKey(actorID)
		if recordErr := ib.inboundContacts.record(r.Context(), host, time.Now()); recordErr != nil {
			ib.logger.Warn("could not record a verified delivery's host contact", "host", host, "error", recordErr)
		}
	}
	var activity *ap.Object
	if err != nil {
		selfDelete, tombstonedActor, deferConfirm := ib.tombstonedSelfDelete(verifyCtx, body, err, clientIP)
		switch {
		case tombstonedActor != "":
			// A self-Delete whose actor is verifiably GONE at its own
			// origin: accept it on that origin evidence (see
			// tombstonedSelfDelete) — there is no key left to verify.
			actorID = tombstonedActor
			activity = selfDelete
		case deferConfirm:
			// The tombstone confirmation fetch failed for a reason that says
			// nothing about the actor (network blip, timeout, origin 5xx):
			// defer so the sender's queue redelivers. A transient failure
			// must never permanently drop a legitimate account deletion —
			// there is no rediscovery path for a deleted actor.
			// (tombstonedSelfDelete already logged the fetch error.)
			http.Error(w, "tombstone confirmation unavailable", http.StatusServiceUnavailable)
			return
		case stderrors.Is(err, ap.ErrPayloadShape):
			// The signer's actor (key) document exceeds the parser's shape
			// budget (nesting depth, element count) or a size cap:
			// definitive, since re-fetching yields the same document.
			// Checked before IsValidation, which ErrPayloadShape also
			// satisfies, so it is not reported as a bad signature. The
			// body is never logged.
			// The keyId is unverified and header-sized (up to 1 MiB), and
			// err's text embeds it, so log a truncated keyId and host (an
			// IPv6 zone identifier survives Hostname()) and a fixed reason
			// naming the cap.
			keyID := ap.SignatureKeyID(r)
			host, _ := ap.HostKey(ap.ActorIDFromKeyID(keyID))
			reason := ap.ErrPayloadShape.Error()
			switch {
			case stderrors.Is(err, ap.ErrPayloadTooDeep):
				reason = ap.ErrPayloadTooDeep.Error()
			case stderrors.Is(err, ap.ErrPayloadTooManyElements):
				reason = ap.ErrPayloadTooManyElements.Error()
			case stderrors.Is(err, ap.ErrResponseTooLarge):
				reason = ap.ErrResponseTooLarge.Error()
			case stderrors.Is(err, ap.ErrFieldTooLarge):
				reason = ap.ErrFieldTooLarge.Error()
			}
			ib.logger.Warn("inbox delivery rejected: signer key document payload shape",
				"key_id", truncateUTF8(keyID, maxLoggedKeyIDBytes),
				"host", truncateUTF8(host, maxLoggedKeyIDBytes), "reason", reason)
			http.Error(w, "signature key document rejected", http.StatusUnauthorized)
			return
		case errors.IsValidation(err):
			// Bad/expired/missing signature: a definitive rejection.
			ib.logger.Warn("inbox delivery rejected: signature", "error", err)
			http.Error(w, "signature verification failed", http.StatusUnauthorized)
			return
		case errors.IsTombstoned(err):
			// The signing key's actor is gone but the payload is not an
			// acceptable self-Delete — or it was one and the confirmation
			// fetch definitively did NOT show a tombstone (actor alive,
			// not-an-actor document, 404): definitive — retrying can never
			// succeed, and a 5xx would head-of-line block the sender's
			// per-instance delivery queue forever.
			ib.logger.Warn("inbox delivery rejected: signer tombstoned", "error", err)
			http.Error(w, "signing actor is gone", http.StatusUnauthorized)
			return
		default:
			// Key resolution failed transiently (network, remote down): tell
			// the sender to retry rather than swallowing the delivery. A
			// shape-rejected key document is definitive and handled above.
			ib.logger.Warn("inbox delivery deferred: key resolution", "error", err)
			http.Error(w, "signature key unavailable", http.StatusServiceUnavailable)
			return
		}
	}

	// Admission layer 2, per verified signer: one identity spraying from
	// many addresses is bounded too. Keyed on the SIGNER (the key owner
	// Verify authenticated — or, on the tombstone path, the confirmed-gone
	// actor), which is unforgeable, unlike the activity's claimed actor.
	if !ib.signerLimiter.Allow(actorID) {
		InboxRateLimited.Add(1)
		if ib.refusalLog.Allow(time.Now()) {
			ib.logger.Warn("inbox delivery rate-limited by signer (sampled)", "signer", actorID)
		}
		http.Error(w, "delivery rate limit exceeded; retry later", http.StatusServiceUnavailable)
		return
	}

	// The tombstoned-self-delete path already parsed the body; every other
	// path parses it here.
	if activity == nil {
		activity, err = ap.ParseObject(body)
		if err != nil {
			if stderrors.Is(err, ap.ErrPayloadShape) {
				host, _ := ap.HostKey(actorID)
				ib.logger.Warn("inbox delivery rejected: payload shape",
					"signer", actorID, "host", host, "reason", err.Error())
			}
			http.Error(w, "payload is not an AP activity", http.StatusBadRequest)
			return
		}
	}
	if activity.ID == "" || activity.Type == "" {
		http.Error(w, "activity must carry id and type", http.StatusBadRequest)
		return
	}

	// The direct-delivery gate's door (docs/PROTOCOL.md "Direct deliveries to hosted Groups"): an activity to the Coves
	// inbox naming a hosted Group is refused here when it names too many
	// Group-shaped addresses, its signer's host is blocked, or its signer is
	// not exactly its actor. An admitted one is ordered under the Group's
	// actor id however it addresses the Group, so a vote and its Undo share
	// a key.
	var direct directVerdict
	if covesInbox && ib.directGateWired() {
		var status int
		direct, status, err = ib.directDoor(r.Context(), activity, actorID)
		if err != nil {
			ib.logger.Error("inbox delivery deferred: direct-delivery gate", "activity_id", activity.ID, "error", err)
			http.Error(w, "direct-delivery check failed", http.StatusInternalServerError)
			return
		}
		if status != 0 {
			http.Error(w, "direct delivery to a hosted Group refused", status)
			return
		}
	}

	// THE QUEUED ACTOR IS THE VERIFIED SIGNER, NEVER THE ACTIVITY'S CLAIM.
	//
	// Downstream authorization keys off this id, and several decisions turn on
	// WHICH IDENTITY it is rather than which host it belongs to: the announcing
	// community that may moderate its own content, and handleAccept/handleReject
	// (which set communityID = signer and then compare communityID against
	// signer — a comparison that cannot fail once the claim is trusted). Queuing
	// the claim let any account on a host speak AS any other actor on that host:
	// an ordinary user could remove a native post from a community it has
	// nothing to do with, drive a pending follow to accepted, or unsubscribe us
	// from a community outright.
	//
	// The previous tolerance existed for instance-actor signing (Mastodon
	// secure-mode), but that applies to signed FETCHES, not delivery POSTs —
	// Lemmy signs as the acting actor, and no fixture or live path we receive
	// has an outer actor differing from its signer. So there is nothing to
	// tolerate, and the identity has to be the unforgeable one.
	//
	// A CROSS-AUTHORITY claim is still refused outright rather than silently
	// ignored: a delivery whose body claims another host's actor is malformed or
	// hostile whichever id we end up keying on, and the sender should learn that
	// at the door.
	if claimed := refID(activity.Actor); claimed != "" && !ap.SameAuthority(claimed, actorID) {
		ib.logger.Warn("inbox delivery rejected: actor/signer authority mismatch",
			"activity_actor", claimed, "signer", actorID)
		http.Error(w, "activity actor does not match signature", http.StatusForbidden)
		return
	}
	boundActor := actorID

	blocked, err := ib.followOfGroupFromBlockedHost(r.Context(), activity, boundActor)
	if err != nil {
		ib.logger.Error("inbox delivery deferred: blocked-host check", "activity_id", activity.ID, "error", err)
		http.Error(w, "blocked-host check failed", http.StatusInternalServerError)
		return
	}
	if blocked {
		InboxBlockedHostRefusals.Add(1)
		federationmetrics.RecordRefusal(string(refusalHostBlocked))
		http.Error(w, "host is blocked", http.StatusForbidden)
		return
	}

	bareFollowUndo, err := ib.undoesFollowByID(r.Context(), activity, boundActor)
	if err != nil {
		ib.logger.Error("inbox delivery deferred: bare-id Undo lookup", "activity_id", activity.ID, "error", err)
		http.Error(w, "undo lookup failed", http.StatusInternalServerError)
		return
	}

	orderingKey := orderingKeyFor(activity, boundActor)
	switch {
	case direct.admitted() && direct.Kind == directKindFlag:
		// A Flag may park for long (the reporter's mint limits, Coves's
		// 429s): ordered per reporter, it never holds the Group's other
		// deliveries, and one reporter's Flags stay serial for the
		// (subject, reporter) dedupe.
		orderingKey = flagOrderingKeyPrefix + boundActor
	case bareFollowUndo:
		// An Undo naming a Follow of a hosted Group by bare id is keyed as
		// one embedding it is (below), whatever the gate made of it.
		orderingKey = followOrderingKeyPrefix + boundActor
	case direct.admitted():
		orderingKey = direct.GroupActorID
	case followsGroupActor(activity, ib.userOrigin):
		// A Follow of a hosted Group parks while the consumer is off
		// (ErrGroupFollowsHeld): keyed apart from its follower's other
		// deliveries, it holds none of them (the follower's own
		// Delete{Person} among them). Its Undo shares the key, so it never
		// applies before the Follow.
		orderingKey = followOrderingKeyPrefix + boundActor
	}
	isNew, err := ib.events.Enqueue(r.Context(), store.InboxEvent{
		ActivityID:  activity.ID,
		Type:        activity.Type,
		Payload:     body,
		ActorID:     boundActor,
		OrderingKey: orderingKey,
		CovesInbox:  covesInbox,
	})
	if err != nil {
		ib.logger.Error("enqueue inbox event", "activity_id", activity.ID, "error", err)
		http.Error(w, "failed to record delivery", http.StatusInternalServerError)
		return
	}
	if !isNew {
		// Duplicate delivery: acknowledged, not re-queued.
		w.WriteHeader(http.StatusOK)
		return
	}
	ib.queue.Nudge()
	w.WriteHeader(http.StatusAccepted)
}

// followsGroupActor reports whether activity is a Follow, or an Undo of an
// embedded Follow, of a Group actor id on userOrigin (parseGroupFollow), read
// from the body alone as an ordering key must be.
func followsGroupActor(activity *ap.Object, userOrigin string) bool {
	follow := activity
	if activity.Type == ap.TypeUndo {
		follow = activity.Object
	}
	if follow == nil || follow.Type != ap.TypeFollow {
		return false
	}
	_, err := parseGroupFollow(follow, userOrigin)
	return err == nil
}

// undoesFollowByID reports whether activity is an Undo naming, by bare id, a
// Follow of a hosted Group by signer that the inbox queued (keyed
// follow:<signer>): the body alone cannot say what a bare id names, so the
// queued Follow is read.
func (ib *Inbox) undoesFollowByID(ctx context.Context, activity *ap.Object, signer string) (bool, error) {
	if activity.Type != ap.TypeUndo || activity.Object == nil || activity.Object.Type != "" || activity.Object.ID == "" {
		return false, nil
	}
	follow, err := ib.events.GetEvent(ctx, activity.Object.ID)
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("ingest: queued activity %s: %w", activity.Object.ID, err)
	}
	return follow.Type == ap.TypeFollow && follow.OrderingKey == followOrderingKeyPrefix+signer, nil
}

// followOfGroupFromBlockedHost reports whether activity is a Follow, or an
// Undo of an embedded Follow, of a served hosted Group signed from a blocked
// host (docs/PROTOCOL.md "Follows of hosted Groups"), or from a host with no canonical form a block could name. The block list is read only once the activity names such a
// Group, so other deliveries cost no extra query.
func (ib *Inbox) followOfGroupFromBlockedHost(ctx context.Context, activity *ap.Object, signer string) (bool, error) {
	if ib.blockedHosts == nil || ib.hostedCommunities == nil || ib.userOrigin == "" {
		return false, nil
	}
	follow := activity
	if activity.Type == ap.TypeUndo {
		follow = activity.Object
	}
	if follow == nil || follow.Type != ap.TypeFollow {
		return false, nil
	}
	parsed, err := parseGroupFollow(follow, ib.userOrigin)
	if err != nil {
		return false, nil //nolint:nilerr // not a Follow of a Tidepool actor: no Group to guard
	}
	if _, err := ib.hostedCommunities.GetServable(ctx, parsed.GroupDID, ib.nativeCommunityFederation); err != nil {
		if errors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("look up hosted Group %s: %w", parsed.GroupDID, err)
	}
	host, ok := canonicalActorHost(signer)
	if !ok {
		// No block can name this host, so the operator could never stop it:
		// refuse it as if blocked.
		return true, nil
	}
	return ib.blockedHosts.IsBlocked(ctx, host)
}

// tombstonedSelfDelete decides whether an unverifiable delivery must be
// accepted as an account deletion. On acceptance it returns the parsed
// activity and the deleted actor's IRI. Otherwise activity is nil and
// actorID is "": deferDelivery=false means the outcome is DEFINITIVE (fall
// through to the normal rejection paths, ultimately 401), deferDelivery=true
// means the tombstone confirmation was inconclusive and the caller must
// answer retryable (503) so the sender redelivers.
//
// Lemmy federates an account deletion as ONE Delete{Person} signed by the
// deleted user — whose actor document the origin, by the time the delivery
// lands, already serves as 410 Gone (observed live against Lemmy 0.19.19).
// Unless that user's key happens to sit in our cache from an earlier
// delivery, the signature can NEVER verify, and rejecting the Delete would
// mean Lemmy account deletions never tombstone bridged repos — a consent
// failure.
//
// The acceptance is NOT trust in the unverifiable signature. It requires,
// in order:
//   - verification failed specifically because a key fetch hit a tombstone
//     (IsTombstoned), for an otherwise well-formed delivery — Verify checks
//     date skew and the body digest before ever resolving the key;
//   - the payload is a bare self-referential Delete (actor == object) with
//     an id (the id gates the confirmation fetch: an unenqueueable activity
//     never earns an outbound request);
//   - the sender's IP has budget in the dedicated tombstone-confirmation
//     limiter (task 11) — otherwise the delivery DEFERS (503) without any
//     outbound fetch, bounding the fetch-and-write amplification this
//     branch could be farmed for;
//   - an INDEPENDENT fetch of that actor's own IRI — SSRF-guarded, derived
//     from the payload, not from any attacker-controllable keyId, and with
//     every redirect hop pinned to the IRI's own authority
//     (FetchActorSameAuthority), so an open redirect on the origin cannot
//     bounce the fetch to an attacker host serving 410 — confirms the origin
//     serves it as Gone.
//
// That last fetch is the authority: the actor's own origin asserting "this
// actor no longer exists" is exactly the evidence the bridge would act on
// if it discovered the tombstone itself (and host-granularity origin trust
// is the same unit bare-Delete authorization already uses). A forger can
// therefore only "forge" a deletion that is already true at the origin.
// Two scope notes, both deliberate:
//   - Confirmation requires the origin to answer 410 or a Tombstone body.
//     Mastodon-style origins that serve 404 for deleted actors fall to the
//     definitive 401 — this path is Lemmy-scoped by design; the PieFed/Mbin
//     follow-up must revisit the 404 case.
//   - The signing key's host and the claimed actor's host may differ (a
//     tombstoned keyId on host A, the actor on host B): that cross-authority
//     shape is allowed by design, because the confirmation fetch of the
//     actor's OWN origin is the sole authority — where the unverifiable
//     signature came from carries no weight either way.
//
// The confirmation outcome is three-way, never boolean:
//   - origin says Gone (IsTombstoned) → accept;
//   - origin answered definitively otherwise — a live actor document (nil
//     error), a not-an-actor/off-authority-redirect result (IsValidation),
//     or 404/401/403 (IsNotFound) → definitive reject;
//   - anything else (transport error, timeout, 5xx, context cancellation)
//     → defer: the failure says nothing about the actor, and permanently
//     dropping a legitimate deletion is unrecoverable.
func (ib *Inbox) tombstonedSelfDelete(ctx context.Context, body []byte, verifyErr error, clientIP string) (activity *ap.Object, actorID string, deferDelivery bool) {
	if !errors.IsTombstoned(verifyErr) {
		return nil, "", false
	}
	parsed, err := ap.ParseObject(body)
	if err != nil || parsed.Type != ap.TypeDelete || parsed.ID == "" {
		return nil, "", false
	}
	actorIRI, objectIRI := refID(parsed.Actor), refID(parsed.Object)
	if actorIRI == "" || actorIRI != objectIRI {
		return nil, "", false
	}
	// The dedicated (much tighter) per-IP cap sits exactly in front of the
	// costs this branch can be farmed for: the outbound confirmation fetch
	// and, on a 410 answer, two durable writes. Checked only after the
	// shape checks above, so an unenqueueable payload never spends a
	// token, and answered as DEFER (503): a legitimate deletion behind the
	// limiter is redelivered by the sender's queue, never dropped.
	if !ib.tombstoneLimiter.Allow(clientIP) {
		InboxRateLimited.Add(1)
		ib.logger.Warn("tombstone confirmation rate-limited; deferring self-delete",
			"ip", clientIP, "actor", actorIRI)
		return nil, "", true
	}
	_, fetchErr := ib.fetcher.FetchActorSameAuthority(ctx, actorIRI)
	switch {
	case errors.IsTombstoned(fetchErr):
		ib.logger.Info("accepting unverifiable self-delete: actor is tombstoned at its origin",
			"actor", actorIRI, "verify_error", verifyErr)
		return parsed, actorIRI, false
	case fetchErr == nil, errors.IsValidation(fetchErr), errors.IsNotFound(fetchErr):
		// The origin answered and did NOT say Gone: the actor is
		// demonstrably alive (nil), the document is not an actor / the
		// fetch was redirected off-authority (IsValidation), or the origin
		// serves 404/401/403 (IsNotFound). Definitive — fall through to the
		// caller's 401.
		ib.logger.Warn("rejecting unverifiable self-delete: origin does not confirm tombstone",
			"actor", actorIRI, "fetch_error", fetchErr, "verify_error", verifyErr)
		return nil, "", false
	default:
		// Transport failure, timeout, origin 5xx, context cancellation:
		// inconclusive. Defer so the sender's queue redelivers.
		ib.logger.Warn("deferring unverifiable self-delete: tombstone confirmation inconclusive",
			"actor", actorIRI, "fetch_error", fetchErr, "verify_error", verifyErr)
		return nil, "", true
	}
}

// orderingKeyFor derives the per-community serialization key without any
// network round-trip: the community IRI when the activity (or its nested
// objects) is addressed to one, otherwise the bound actor — so one
// community's events apply in order, and unrelated actors never block each
// other.
func orderingKeyFor(activity *ap.Object, boundActor string) string {
	for probe := activity; probe != nil; probe = probe.Object {
		if iri := communityIRIFrom(probe); iri != "" {
			return iri
		}
	}
	return boundActor
}

// handleActor serves the bridge's Service actor document (Lemmy fetches
// it to validate our Follow signatures).
func (ib *Inbox) handleActor(w http.ResponseWriter, _ *http.Request) {
	doc, err := ib.service.DocumentJSON()
	if err != nil {
		ib.logger.Error("render service actor document", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
	_, _ = w.Write(doc)
}

// handleInstanceActor serves the bridge's instance actor document at the
// origin apex (the id Lemmy derives for a peer's Site actor).
func (ib *Inbox) handleInstanceActor(w http.ResponseWriter, _ *http.Request) {
	doc, err := ib.service.InstanceDocumentJSON()
	if err != nil {
		ib.logger.Error("render instance actor document", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
	_, _ = w.Write(doc)
}

// handleWebFinger answers for the service actor only (needed so Lemmy
// accepts our Follow: it resolves the follower's account). The bridged
// handle space is atproto-side and never surfaces here.
func (ib *Inbox) handleWebFinger(w http.ResponseWriter, r *http.Request) {
	resource := r.URL.Query().Get("resource")
	acct := fmt.Sprintf("acct:%s@%s", ib.service.Hostname, ib.service.Hostname)
	if resource != acct && resource != ib.service.ID {
		http.Error(w, "resource not found", http.StatusNotFound)
		return
	}
	response := ap.WebFingerResponse{
		Subject: acct,
		Aliases: []string{ib.service.ID},
		Links: []ap.WebFingerLink{{
			Rel:  "self",
			Type: ap.ContentTypeActivityJSON,
			Href: ib.service.ID,
		}},
	}
	w.Header().Set("Content-Type", "application/jrd+json")
	_ = json.NewEncoder(w).Encode(response)
}

// handleNodeInfoDiscovery serves the nodeinfo well-known discovery document.
func (ib *Inbox) handleNodeInfoDiscovery(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"links": []any{map[string]any{
			"rel":  "http://nodeinfo.diaspora.software/ns/schema/2.0",
			"href": ib.service.BaseURL() + "/nodeinfo/2.0",
		}},
	})
}

// handleNodeInfo serves a minimal nodeinfo 2.0 document. Nodeinfo is how
// remote servers and directories identify the bridge's software.
func (ib *Inbox) handleNodeInfo(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"version": "2.0",
		"software": map[string]any{
			"name":    ap.BridgeSoftwareName,
			"version": ap.SoftwareVersion,
		},
		"protocols":         []any{"activitypub"},
		"services":          map[string]any{"inbound": []any{}, "outbound": []any{}},
		"openRegistrations": false,
		"usage":             map[string]any{"users": map[string]any{}},
		"metadata":          map[string]any{},
	})
}

// requireBearer is the admin-auth middleware shared with follow.go: a
// constant-time bearer-token check against ADMIN_TOKEN.
func requireBearer(token string, logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			const prefix = "Bearer "
			header := r.Header.Get("Authorization")
			if len(header) <= len(prefix) || header[:len(prefix)] != prefix ||
				subtle.ConstantTimeCompare([]byte(header[len(prefix):]), []byte(token)) != 1 {
				logger.Warn("admin request rejected: bad bearer token", "path", r.URL.Path)
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// decodeJSONBody decodes a small JSON request body into dst.
func decodeJSONBody(r *http.Request, dst any) error {
	defer func() { _, _ = io.Copy(io.Discard, r.Body) }()
	decoder := json.NewDecoder(io.LimitReader(r.Body, 1<<16))
	if err := decoder.Decode(dst); err != nil {
		return fmt.Errorf("decode request body: %w", err)
	}
	return nil
}

// maxLoggedKeyIDBytes caps an unverified keyId written to logs.
const maxLoggedKeyIDBytes = 256

// truncateUTF8 returns s cut to at most n bytes without splitting a UTF-8
// sequence.
func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
