// Package config loads Tidepool configuration from environment variables.
// In development, missing values fall back to logged dev defaults (Coves
// style, no config library). In production, required values must be set.
package config

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	miekgdns "github.com/miekg/dns"

	"tidepool/internal/ingest"
	"tidepool/internal/personas"
)

const (
	EnvironmentDevelopment = "development"
	EnvironmentProduction  = "production"
)

// Config holds all runtime configuration for the bridge.
type Config struct {
	// Environment is "development" or "production". Development enables
	// migrations-on-start and dev defaults for the other values.
	Environment string
	// DatabaseURL is the postgres connection string for bridge state.
	DatabaseURL string
	// BlobStore selects where blob bytes live (BLOB_STORE): "postgres" (the
	// blobs table, the default) or "s3" (an S3 bucket, BlobS3).
	BlobStore string
	// BlobS3 holds the BLOB_S3_* settings; zero unless BlobStore is "s3".
	BlobS3 S3Settings
	// ListenAddr is the address the HTTP server binds, e.g. ":8091".
	ListenAddr string
	// BridgeHostname is the public domain the bridge is served from,
	// e.g. "tidepool.example". Used for WebFinger, actor IDs, and handles.
	BridgeHostname string
	// HandleZoneRoot is the DNS zone for new bridged handles, under BridgeHostname.
	HandleZoneRoot     string
	DNSListen          string
	DNSUDPResponseRate int
	DNSPublicIPv4      netip.Addr
	DNSPublicIPv6      netip.Addr
	DNSNameservers     []string
	// CloudflareAPIToken enables delegation passes (at startup and every 15 minutes) when set.
	CloudflareAPIToken string
	// DelegationMaxNSRecords caps configured-nameserver NS records in the zone.
	DelegationMaxNSRecords int
	// CloudflareZoneID identifies the zone containing BridgeHostname.
	CloudflareZoneID string
	// BridgeScheme is the URL scheme the bridge's own AP URLs (service
	// actor id, inbox, activity ids, nodeinfo) are built with. BRIDGE_SCHEME,
	// default "https". "http" is only accepted in development — it exists for
	// the local e2e harness, where a debug-mode Lemmy federates with the
	// bridge over plain HTTP inside one compose network.
	BridgeScheme string
	// PLCDirectoryURL is the did:plc directory used to mint and resolve DIDs.
	// The dev default is a LOCAL directory (docker compose `plc` profile);
	// production points at https://plc.directory. Nothing ever falls back to
	// the live directory implicitly.
	PLCDirectoryURL string
	// BridgeKEK is the 32-byte key-encryption key that seals per-actor
	// signing keys (and the escrow rotation key) at rest, AES-256-GCM.
	// Set BRIDGE_KEK to 64 hex chars or standard base64 of 32 bytes. The
	// development default is a fixed, publicly known key — never usable in
	// production, where BRIDGE_KEK is required.
	BridgeKEK []byte
	// BridgeKEKPrevious is the KEK the bridge is rotating away from: key
	// material sealed under it must still open, but nothing new is sealed
	// under it. Nil when BRIDGE_KEK_PREVIOUS is unset — which is the steady
	// state, so the variable is optional in every environment and has no
	// development default.
	BridgeKEKPrevious []byte
	// BridgeServiceDID optionally pins a pre-provisioned service DID for the
	// bridge's own actor. Service-DID bootstrap is deferred: task 06 wires
	// the service actor; until then an empty value is handled gracefully
	// (the bridge hostname simply does not resolve to a DID).
	BridgeServiceDID string
	// CovesLabelerDID is the Coves labeler whose subscribeLabels stream the
	// label consumer follows (COVES_LABELER_DID); empty turns the consumer off.
	CovesLabelerDID string
	// UserAgent is sent on all outbound bridge traffic (signed fetches,
	// service-actor deliveries, relay crawl requests etc.).
	UserAgent string
	// UserOriginUserAgent is sent on outbound requests made as Coves users.
	// It is always derived from AP_USER_ORIGIN; USER_AGENT does not change it.
	UserOriginUserAgent string
	// FirehoseRetention is how long firehose events are kept for
	// subscribeRepos cursor replay (FIREHOSE_RETENTION, a Go duration,
	// default 72h). Consumers reconnecting with a cursor older than the
	// window get an OutdatedCursor #info frame and resume from the oldest
	// retained event.
	FirehoseRetention time.Duration
	// MaxBlobBytes caps the size of one stored media blob (avatars,
	// banners, post images; MAX_BLOB_BYTES, default 5 MiB). Individual
	// lexicon slots impose tighter caps (e.g. avatars max 1 MB). A still
	// image over its slot's cap is shrunk to fit; an animated one is
	// dropped. Never truncated.
	MaxBlobBytes int64
	// MaxMediaDownloadBytes caps how many bytes of one remote media file are
	// downloaded (MAX_MEDIA_DOWNLOAD_BYTES, default 25 MiB). Larger files
	// are dropped.
	MaxMediaDownloadBytes int64
	// ProfileRefreshTTL is how stale a bridged actor's materialized profile
	// may get before the materializer re-fetches and re-materializes it
	// (PROFILE_REFRESH_TTL, a Go duration, default 24h). AP Update{Person|
	// Group} activities refresh immediately regardless.
	ProfileRefreshTTL time.Duration
	// RelayHosts lists relays to send com.atproto.sync.requestCrawl to on
	// startup (RELAY_HOSTS, comma-separated, optional). In development the
	// request is logged instead of sent — dev hosts are not publicly
	// reachable and must never poke real relays — unless
	// ALLOW_DEV_REQUEST_CRAWL opts in, which sends but only to local
	// (loopback/private/link-local) relay addresses.
	RelayHosts []string
	// AllowPrivateAddresses disables the SSRF egress guard, letting the AP
	// client fetch loopback/private/link-local/metadata addresses. It defaults
	// to false (guard on) and must only be enabled for local development or
	// tests that hit httptest servers on 127.0.0.1. Set ALLOW_PRIVATE_FETCH=1
	// to enable.
	AllowPrivateAddresses bool
	// AllowDevRequestCrawl makes ENVIRONMENT=development actually SEND
	// com.atproto.sync.requestCrawl to RelayHosts on startup instead of only
	// logging the would-be request. It exists for harnesses that run a REAL
	// local relay (the e2e stack's BigSky) — dev hosts are otherwise not
	// publicly reachable and must never poke live relays. The local-only
	// invariant is enforced at dial time: when this flag is active the
	// crawl client (ap.NewPrivateOnlyHTTPClient) refuses any destination
	// that is not loopback/private/link-local, so a public relay in
	// RELAY_HOSTS cannot be contacted from dev. Refused in production,
	// where sending is already the behavior and the flag could only
	// mislead (the ALLOW_PRIVATE_FETCH pattern). Set
	// ALLOW_DEV_REQUEST_CRAWL=1 to enable.
	AllowDevRequestCrawl bool
	// APUserOrigin is the origin Coves users' ActivityPub actors live under
	// (AP_USER_ORIGIN, e.g. "https://coves.social"); dev defaults to
	// http://localhost:8091. It seeds NEW actor rows only — serving derives
	// every URL from the stored actor_id — and its host must not be
	// BRIDGE_HOSTNAME or a subdomain of it, which would shadow the bridged
	// handle namespace.
	APUserOrigin string
	// APHostFallthroughDev routes unknown Hosts to the service surface
	// instead of refusing them (AP_HOST_FALLTHROUGH_DEV). Unlike the other
	// dev flags this one defaults to TRUE in development — a laptop is
	// reached by IP or tunnel hostname — and setting it in production is
	// refused: an authenticated write surface must not answer under a Host
	// an attacker chose.
	APHostFallthroughDev bool

	// NativeCommunityFederationEnabled (NATIVE_COMMUNITY_FEDERATION_ENABLED)
	// is the one global switch for native community federation. Default OFF.
	// On, start mints the service moderation Person. Without ConsumerEnabled
	// or with OutboundWorkers at 0 (the emergency stops) Load warns and starts.
	NativeCommunityFederationEnabled bool

	// CovesAppViewURL (COVES_APPVIEW_URL) is the Coves AppView that hosted
	// communities are read from. Required when the switch is on.
	CovesAppViewURL string
	// CovesInstanceDID (COVES_INSTANCE_DID) is the DID a community's hostedBy
	// must equal for it to federate here. Required when the switch is on.
	CovesInstanceDID string
	// HostedCommunitySubscriberRefreshInterval
	// (HOSTED_COMMUNITY_SUBSCRIBER_REFRESH_INTERVAL, default 5m) is how old a
	// hosted community's subscriber count may get before it is refetched, and
	// how often reconciles and ban loads that failed are retried.
	HostedCommunitySubscriberRefreshInterval time.Duration
	// PerHostIdentityMintsPerHour (PER_HOST_IDENTITY_MINTS_PER_HOUR, default
	// 20) caps follower and reporter identity mints per sending host per hour.
	PerHostIdentityMintsPerHour int
	// FlagsPerHostPerMinute (FLAGS_PER_HOST_PER_MINUTE, default 30) caps the
	// Flags (reports) one sending host delivers to hosted Groups per minute.
	FlagsPerHostPerMinute int
	// FollowerSubscriptionSweepInterval (FOLLOWER_SUBSCRIPTION_SWEEP_INTERVAL)
	// is how often the follower subscription sweep runs: it finishes removals
	// left to it and retries pending follower subscriptions.
	FollowerSubscriptionSweepInterval time.Duration
	// Community stats writer and single-community reader (COMMUNITY_STATS_*):
	// the writer's sweep interval, the reader's pass interval
	// (COMMUNITY_STATS_READ_INTERVAL), commits per pass, and the write rule's
	// thresholds.
	CommunityStatsInterval     time.Duration
	CommunityStatsReadInterval time.Duration
	CommunityStatsBatch        int
	CommunityStatsMinDelta     int
	CommunityStatsMinPercent   int
	CommunityStatsMinAge       time.Duration
	CommunityStatsMaxAge       time.Duration

	// ConsumerEnabled turns on the Jetstream consumer (task 14). Default OFF:
	// the consumer writes durable outbound state and hands work to delivery,
	// so a deployment that has not been wired end to end should not start
	// silently accumulating it.
	ConsumerEnabled bool
	// JetstreamURL is the self-hosted Jetstream the consumer subscribes to
	// (ws:// or wss://). REQUIRED when ConsumerEnabled — a consumer with
	// nowhere to dial would come up "healthy" and consume nothing, which is
	// the failure mode cursors and lag metrics exist to make impossible.
	JetstreamURL string
	// CovesMediaBaseURL is the origin serving Coves gallery images
	// (COVES_MEDIA_BASE_URL), stored without a trailing slash. Image URLs in
	// federated objects are built under it, so it is REQUIRED when
	// ConsumerEnabled and must be a bare origin (no path, query, userinfo or
	// fragment); outside development it must be https.
	CovesMediaBaseURL string
	// OutboundWorkers is how many delivery workers to run (OUTBOUND_WORKERS,
	// default 0 = OFF). Delivery starts ONLY when this is >0 AND
	// ConsumerEnabled. With the consumer on and workers at 0 the REAL enqueuer
	// still persists every intent to outbound_activities/deliveries inside the
	// gate transaction — state accumulates and nothing is POSTed, so raising
	// workers later drains the backlog rather than starting from empty.
	OutboundWorkers int
	// OutboundHostConcurrency caps how many delivery POSTs are open to one host
	// at once: hosted-Group fan-out, legacy bridged deliveries and the service
	// actor's Follow and Undo{Follow} together (OUTBOUND_HOST_CONCURRENCY,
	// default 2).
	OutboundHostConcurrency int
	// OutboundHostRate paces delivery POSTs to one host, in POSTs a second with
	// no burst: hosted-Group fan-out, legacy bridged deliveries and the service
	// actor's Follow and Undo{Follow} share the one pace (OUTBOUND_HOST_RATE,
	// default 10). Its interval, 1/rate, must lie between 1ns and 1 hour.
	OutboundHostRate float64
	// AdmissionMaxPerAuthorPerCommunity caps how many posts one native author may
	// have accepted into one bridged community — the acceptance engine's flood
	// guard (ADMISSION_MAX_PER_AUTHOR_PER_COMMUNITY, generous default 50). 0 means
	// UNLIMITED. Tidepool signs the community's acceptance, so it must not let one
	// account flood a Lemmy community it vouches for.
	AdmissionMaxPerAuthorPerCommunity int
	// OutboundDryRun makes workers translate + log but POST nothing, leaving
	// deliveries pending (OUTBOUND_DRY_RUN, default false).
	OutboundDryRun bool
	// OutboundDisabled is the global kill switch: every delivery is PARKED
	// (stays pending, resumes when cleared), nothing federates
	// (OUTBOUND_DISABLED, default false).
	OutboundDisabled bool
	// OutboundDisabledActors is the scoped actor kill switch: any delivery whose
	// actor DID is in the set is parked (comma-separated
	// OUTBOUND_DISABLED_ACTORS), except a listed moderator's moderation
	// Announces, which go out as the service Person. Empty = allow. The host
	// and community switches live in the follow list.
	OutboundDisabledActors map[string]struct{}
	// AdminToken is the bearer token protecting the /admin API (community
	// subscribe/unsubscribe/backfill). ADMIN_TOKEN; required in production,
	// dev default is a fixed, publicly known value.
	AdminToken string
	// BackfillMaxPosts caps how many posts one community backfill run
	// materializes (BACKFILL_MAX_POSTS, default 100).
	BackfillMaxPosts int
	// BackfillDeferredRetryInterval is how often the sweep retries backfill
	// items skipped because their host was unreachable (BACKFILL_DEFERRED_RETRY_INTERVAL,
	// a Go duration, default 1h, must be positive). It runs once at startup
	// too.
	BackfillDeferredRetryInterval time.Duration
	// BackfillDeferredRetryBatch bounds how many due deferred items one sweep
	// retries (BACKFILL_DEFERRED_RETRY_BATCH, default 50, must be positive),
	// at most store.MaxDueItemsPerHost of them per host.
	BackfillDeferredRetryBatch int
	// PLCWritesPerMinute is the pace of PLC mints (genesis POSTs)
	// (PLC_WRITES_PER_MINUTE, default 5, burst 1). Inbound
	// AP activity can trigger minting (post/comment authors), so it must be
	// bounded — PLC registrations are forever.
	PLCWritesPerMinute int
	// PLCUpdatesPerMinute is the pace of PLC handle updates (the rename
	// job) (PLC_UPDATES_PER_MINUTE, burst 1). Zero means unset: updates
	// share the mint budget, one pace and one 429 pause for both. Set, it is
	// a budget of its own, so renames never slow mints and a 429 pauses only
	// its own kind. Updates carry If-Match: *, which plc.directory limits per
	// IP more generously than creates; no number is published.
	PLCUpdatesPerMinute int
	// IngestWorkers is the inbox queue worker-pool size (INGEST_WORKERS,
	// default 4).
	IngestWorkers int
	// IngestParkDelay is how long a throttled inbox event (mint rate, PLC
	// 429, byte-store outage) waits before its next claim (INGEST_PARK_DELAY,
	// a Go duration, default 2m, must be positive); up to a quarter more is
	// added as jitter. The e2e stack shortens it.
	IngestParkDelay time.Duration
	// SeedCountsFromAPI enables seeding backfilled posts' vote aggregates
	// from the community host's public API (Lemmy's `counts` field) —
	// history whose individual Like activities AP never delivers
	// (SEED_COUNTS_FROM_API, default on; set to 0/false to disable).
	SeedCountsFromAPI bool
	// TombstoneRetention is how long ap_tombstones markers (the
	// delete-before-create guard) are kept before the pruner reclaims them
	// (TOMBSTONE_RETENTION, a Go duration, default 720h = 30 days — orders
	// of magnitude above any real redelivery horizon).
	TombstoneRetention time.Duration
	// VoteEventRetention is how long undone (superseded/retracted)
	// vote_events rows are kept before pruning (VOTE_EVENT_RETENTION, a Go
	// duration, default 2160h = 90 days). Live rows are never pruned; see
	// votes.PruneUndoneEvents for the replay-dedupe trade-off.
	VoteEventRetention time.Duration
	// BlocksGCRetention is how long superseded (head-unreachable) repo
	// blocks are kept before the GC sweep reclaims them (BLOCKS_GC_RETENTION,
	// a Go duration, default 72h). The window doubles as the sweep's race
	// guard against concurrent commits — see internal/repo/gc.go — so it
	// must stay far above one sweep's duration (seconds); days is right.
	BlocksGCRetention time.Duration
	// MSTCacheSize is the per-DID MST tree cache's entry cap (MST_CACHE_SIZE,
	// default 512, must be positive). Each entry is one repo's fully decoded
	// live tree, so memory scales with the cached repos' sizes; operators
	// bridging many very large communities tune this down.
	MSTCacheSize int
	// TrustedProxyCIDRs (TRUSTED_PROXY_CIDRS): TCP peers whose X-Real-IP
	// header names the client for per-IP rate limiting. Comma-separated;
	// unset or empty trusts nobody. Must cover only the reverse proxy's
	// network, never one a direct client can connect from.
	TrustedProxyCIDRs []netip.Prefix
	// Inbox admission control (task 11): per-client-IP and per-verified-
	// signer token buckets on POST /inbox, plus the dedicated tighter cap
	// on the tombstoned-self-delete confirmation branch. All are generous
	// DoS backstops; see internal/ingest inbox.go for the model.
	// INBOX_IP_RATE_PER_SECOND (50) / INBOX_IP_RATE_BURST (200),
	// INBOX_SIGNER_RATE_PER_SECOND (20) / INBOX_SIGNER_RATE_BURST (100),
	// INBOX_TOMBSTONE_CONFIRMS_PER_MINUTE (6) /
	// INBOX_TOMBSTONE_CONFIRM_BURST (10).
	InboxIPRatePerSecond            int
	InboxIPRateBurst                int
	InboxSignerRatePerSecond        int
	InboxSignerRateBurst            int
	InboxTombstoneConfirmsPerMinute int
	InboxTombstoneConfirmBurst      int
	// Public sync surface admission control: per-client-IP token bucket
	// over every com.atproto.sync.* endpoint (SYNC_RATE_PER_SECOND, 25 /
	// SYNC_RATE_BURST, 200) and the concurrent subscribeRepos connection
	// cap (SYNC_MAX_SUBSCRIBERS, 100).
	SyncRatePerSecond  int
	SyncRateBurst      int
	SyncMaxSubscribers int
	// SyncMaxSubscribersPerIP caps concurrent subscribeRepos connections per
	// client IP (SYNC_MAX_SUBSCRIBERS_PER_IP, 4).
	SyncMaxSubscribersPerIP int
	// StatsRefreshInterval is how often the bridged-vote-stats refresher
	// sweeps vote_aggregates and folds changed counts onto the materialized
	// post/comment records' bridgedStats field (STATS_REFRESH_INTERVAL, a Go
	// duration, default 30s, must be positive). A debounce, not a deadline: a
	// hot subject's votes coalesce into at most one record update per sweep.
	// Longer quiesces emission (staler bridged counts, fewer firehose events);
	// shorter tightens freshness at more commit-lock traffic.
	StatsRefreshInterval time.Duration
	// StatsRefreshBatch bounds how many due aggregates one sweep emits
	// (STATS_REFRESH_BATCH, default 200, must be positive). Commits are
	// globally serialized, so the batch keeps one sweep from flooding the lock.
	StatsRefreshBatch int
	// BridgedVoteRecords selects which inbound fediverse votes by bridged
	// voters with a repo become social.coves.feed.vote records
	// (BRIDGED_VOTE_RECORDS: "off" none, "up" Likes only, "both" Likes and
	// Dislikes; default off; anything else fails boot). Off stops new records
	// only: outstanding deletes and pending creates still drain. PLAN.md
	// decision 21.
	BridgedVoteRecords string
	// BridgedVoteRecordsDryRun logs what the vote path and the sweeper would
	// record or convert and writes nothing (BRIDGED_VOTE_RECORDS_DRY_RUN,
	// default false). It also pauses the sweeper's repair and scrub, so owed
	// deletes wait; only the lifecycle scrubs (Delete(Actor), SuppressActor,
	// #nobridge) always delete records.
	BridgedVoteRecordsDryRun bool
	// BridgedVoteRecordsInterval is how often the vote-record sweeper repairs
	// outstanding record work, verifies votes at their origin (for at most 80%
	// of the interval) and converts eligible voters' verified aggregate votes
	// (BRIDGED_VOTE_RECORDS_INTERVAL, a Go duration, default 1m, must be
	// positive).
	BridgedVoteRecordsInterval time.Duration
	// BridgedVoteRecordsBatch bounds how many voters each sweep pass (repair,
	// scrub, convert) handles (BRIDGED_VOTE_RECORDS_BATCH, default 20, must be
	// positive).
	BridgedVoteRecordsBatch int
	// Origin verification of bridged votes before they become records:
	// fetch start rates per voter host and in all
	// (BRIDGED_VOTE_VERIFY_HOST_RPS default 1, BRIDGED_VOTE_VERIFY_GLOBAL_RPS
	// default 5, both positive), the age past which a vote is no longer
	// checked (BRIDGED_VOTE_VERIFY_WINDOW, default 144h, positive and under
	// 168h: Lemmy prunes sent activities at 7 days), and the candidates one
	// sweep reads (BRIDGED_VOTE_VERIFY_BATCH, default 300, positive).
	BridgedVoteVerifyHostRPS   float64
	BridgedVoteVerifyGlobalRPS float64
	BridgedVoteVerifyWindow    time.Duration
	BridgedVoteVerifyBatch     int
	// FollowListPath optionally points at the declarative follow list — a
	// repo-committed YAML file naming every community the bridge should
	// follow (FOLLOW_LIST_PATH). When set, a reconciler converges the
	// communities table to the file on startup and every
	// FollowListInterval: entries missing from the table are subscribed,
	// subscriptions missing from the file are unfollowed (records are
	// kept; content just stops flowing). Empty = feature off, the /admin
	// API is the only subscription control (the BRIDGE_SERVICE_DID
	// pattern). NOTE: when active, the file is authoritative — manual
	// /admin subscriptions not in the file are unfollowed at the next
	// sweep.
	FollowListPath string
	// FollowListInterval is the reconciler's sweep cadence
	// (FOLLOW_LIST_INTERVAL, a Go duration, default 15m, must be
	// positive). Periodic re-sweeps self-heal subscribes that failed
	// because the remote was down at startup; pending→accepted retries are
	// the follow retrier's job, not the reconciler's.
	FollowListInterval time.Duration
	// DivergenceInterval is the reconciliation sweep's cadence
	// (DIVERGENCE_INTERVAL, a Go duration, default 15m, must be positive).
	//
	// The sweep is always wired — both sides of every comparison are local, so
	// it has nothing to be configured WITH — and this knob only decides how
	// often the background pass refreshes the gauges. GET /admin/divergence
	// runs one on demand regardless. It never writes anything (decision 19),
	// which is what makes an always-on schedule safe.
	DivergenceInterval time.Duration
	// DivergenceAcceptanceStaleAfter is how long a pending delivery may sit
	// before the sweep reports its acceptance as STALE
	// (DIVERGENCE_ACCEPTANCE_STALE_AFTER, a Go duration, must be positive).
	//
	// It is the report's one crying-wolf knob: too short and every ordinary
	// in-flight post is a finding, too long and a queue that stopped this
	// morning is not in the report tonight. The default is derived from the
	// retry schedule and the causal wait budget — see
	// ingest.DefaultAcceptanceStaleAfter, which is NAMED here rather than
	// respelled as a number, so the reasoning and the value an operator
	// actually gets cannot come apart.
	DivergenceAcceptanceStaleAfter time.Duration
}

// Load reads configuration from the environment. logger must not be nil;
// every dev default that gets applied is logged so local runs are explicit
// about what they picked.
func Load(logger *slog.Logger) (*Config, error) {
	environment := os.Getenv("ENVIRONMENT")
	if environment == "" {
		environment = EnvironmentDevelopment
		logger.Info("ENVIRONMENT not set, defaulting to development")
	}
	if environment != EnvironmentDevelopment && environment != EnvironmentProduction {
		return nil, fmt.Errorf("config: ENVIRONMENT must be %q or %q, got %q",
			EnvironmentDevelopment, EnvironmentProduction, environment)
	}
	isDevelopment := environment == EnvironmentDevelopment

	cfg := &Config{Environment: environment}

	var err error
	cfg.DatabaseURL, err = stringVar(logger, isDevelopment, "DATABASE_URL",
		"postgres://tidepool:tidepool@localhost:5442/tidepool_dev?sslmode=disable")
	if err != nil {
		return nil, err
	}
	blobStore, err := LoadBlobStore()
	if err != nil {
		return nil, err
	}
	cfg.BlobStore = blobStore.Mode
	cfg.BlobS3 = blobStore.S3
	cfg.ListenAddr, err = stringVar(logger, isDevelopment, "LISTEN_ADDR", ":8091")
	if err != nil {
		return nil, err
	}
	cfg.BridgeHostname, err = stringVar(logger, isDevelopment, "BRIDGE_HOSTNAME", "localhost")
	if err != nil {
		return nil, err
	}
	bridgeHost := strings.ToLower(strings.TrimSpace(cfg.BridgeHostname))
	bridgeHost, _, _ = strings.Cut(bridgeHost, ":")
	bridgeHost = strings.TrimSuffix(bridgeHost, ".")
	cfg.DNSListen = os.Getenv("DNS_LISTEN")
	cfg.DNSUDPResponseRate, err = intVar(logger, "DNS_UDP_RESPONSE_RATE", 200)
	if err != nil {
		return nil, err
	}
	if cfg.DNSListen != "" {
		// The zone root and default nameservers derive from BRIDGE_HOSTNAME,
		// so it must be a DNS name before anything is built from it.
		root := strings.ToLower(strings.TrimSuffix(cfg.BridgeHostname, "."))
		if err := validateDNSName("BRIDGE_HOSTNAME", root); err != nil {
			return nil, err
		}
		ipv4 := os.Getenv("DNS_PUBLIC_IPV4")
		cfg.DNSPublicIPv4, err = netip.ParseAddr(ipv4)
		if err != nil || !cfg.DNSPublicIPv4.Is4() {
			return nil, fmt.Errorf("config: DNS_PUBLIC_IPV4 must be an IPv4 literal, got %q", ipv4)
		}
		if ipv6 := os.Getenv("DNS_PUBLIC_IPV6"); ipv6 != "" {
			cfg.DNSPublicIPv6, err = netip.ParseAddr(ipv6)
			if err != nil || !cfg.DNSPublicIPv6.Is6() || cfg.DNSPublicIPv6.Is4In6() {
				return nil, fmt.Errorf("config: DNS_PUBLIC_IPV6 must be an IPv6 literal, got %q", ipv6)
			}
		}
		if nameservers := os.Getenv("DNS_NAMESERVERS"); nameservers != "" {
			for _, nameserver := range strings.Split(nameservers, ",") {
				nameserver = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(nameserver)), ".")
				if nameserver == "" {
					return nil, fmt.Errorf("config: DNS_NAMESERVERS must not contain an empty entry")
				}
				if err := validateDNSName("DNS_NAMESERVERS", nameserver); err != nil {
					return nil, err
				}
				cfg.DNSNameservers = append(cfg.DNSNameservers, nameserver)
			}
		} else {
			cfg.DNSNameservers = []string{"ns1." + root, "ns2." + root}
		}
	}
	cfg.HandleZoneRoot = strings.TrimSpace(os.Getenv("HANDLE_ZONE_ROOT"))
	if cfg.HandleZoneRoot == "" {
		cfg.HandleZoneRoot = "ap." + bridgeHost
	}
	cfg.HandleZoneRoot = strings.ToLower(strings.TrimSuffix(cfg.HandleZoneRoot, "."))
	if err := validateDNSName("HANDLE_ZONE_ROOT", cfg.HandleZoneRoot); err != nil {
		return nil, err
	}
	for _, label := range strings.Split(cfg.HandleZoneRoot, ".") {
		if label[0] == '-' || label[len(label)-1] == '-' {
			return nil, fmt.Errorf("config: HANDLE_ZONE_ROOT must use hostname labels, got %q", cfg.HandleZoneRoot)
		}
		for _, character := range label {
			if (character < 'a' || character > 'z') && (character < '0' || character > '9') && character != '-' {
				return nil, fmt.Errorf("config: HANDLE_ZONE_ROOT must use hostname labels, got %q", cfg.HandleZoneRoot)
			}
		}
	}
	if !strings.HasSuffix(cfg.HandleZoneRoot, "."+bridgeHost) {
		return nil, fmt.Errorf("config: HANDLE_ZONE_ROOT must be strictly under BRIDGE_HOSTNAME, got %q", cfg.HandleZoneRoot)
	}
	cfg.CloudflareAPIToken = strings.TrimSpace(os.Getenv("CLOUDFLARE_API_TOKEN"))
	cfg.CloudflareZoneID = strings.TrimSpace(os.Getenv("CLOUDFLARE_ZONE_ID"))
	if cfg.CloudflareAPIToken != "" {
		if cfg.CloudflareZoneID == "" {
			return nil, fmt.Errorf("config: CLOUDFLARE_ZONE_ID is required when CLOUDFLARE_API_TOKEN is set")
		}
		if cfg.DNSListen == "" {
			return nil, fmt.Errorf("config: DNS_LISTEN is required when CLOUDFLARE_API_TOKEN is set")
		}
		raw := os.Getenv("DELEGATION_MAX_NS_RECORDS")
		cfg.DelegationMaxNSRecords, err = strconv.Atoi(raw)
		if err != nil || cfg.DelegationMaxNSRecords <= 0 {
			return nil, fmt.Errorf("config: DELEGATION_MAX_NS_RECORDS must be a positive integer, got %q", raw)
		}
	}
	cfg.PLCDirectoryURL, err = stringVar(logger, isDevelopment, "PLC_DIRECTORY_URL", "http://localhost:3002")
	if err != nil {
		return nil, err
	}

	// The bridge's own URL scheme. https everywhere real; http exists so the
	// e2e harness can federate with a debug-mode Lemmy over plain HTTP, and is
	// refused outside development (like ALLOW_PRIVATE_FETCH).
	cfg.BridgeScheme = os.Getenv("BRIDGE_SCHEME")
	switch cfg.BridgeScheme {
	case "":
		cfg.BridgeScheme = "https"
	case "https":
	case "http":
		if !isDevelopment {
			return nil, fmt.Errorf("config: BRIDGE_SCHEME=http must not be set in production")
		}
		logger.Warn("BRIDGE_SCHEME=http: bridge AP URLs are plain HTTP (local federation only)")
	default:
		return nil, fmt.Errorf("config: BRIDGE_SCHEME must be http or https, got %q", cfg.BridgeScheme)
	}

	// The dev-default KEK is fixed and public (sha256 of a known string):
	// fine for local development, catastrophic in production, hence the
	// required-in-production rule shared with every other stringVar.
	kekEncoded, err := stringVar(logger, isDevelopment, "BRIDGE_KEK",
		"9a80812a2a5e298fe6b36ba6ba99f33ca42a7a5b1cae7ff43a4b338bbbdd6a34")
	if err != nil {
		return nil, err
	}
	cfg.BridgeKEK, err = DecodeKEK("BRIDGE_KEK", kekEncoded)
	if err != nil {
		return nil, err
	}

	// Optional everywhere, deliberately NOT routed through stringVar: that
	// helper makes a variable required in production, and requiring a previous
	// KEK would refuse to boot every bridge that has never rotated. A rotation
	// is a temporary state; the absence of the variable is the normal one.
	if previousEncoded := strings.TrimSpace(os.Getenv("BRIDGE_KEK_PREVIOUS")); previousEncoded != "" {
		cfg.BridgeKEKPrevious, err = DecodeKEK("BRIDGE_KEK_PREVIOUS", previousEncoded)
		if err != nil {
			return nil, err
		}
		// Compared on the decoded bytes, not the strings: the same key pasted
		// as hex in one variable and base64 in the other is still one key, and
		// an operator who believes that is a rotation would retire the only
		// key every escrowed signing key is sealed under.
		if bytes.Equal(cfg.BridgeKEKPrevious, cfg.BridgeKEK) {
			return nil, fmt.Errorf("config: BRIDGE_KEK_PREVIOUS must decode to a different key than the current one; a rotation needs two different keys")
		}
	}

	// Optional in every environment: an operator may pre-provision the
	// bridge's service DID, otherwise identity bootstrap mints one.
	cfg.BridgeServiceDID = os.Getenv("BRIDGE_SERVICE_DID")

	// Optional: the Coves labeler DID whose labels Tidepool applies. Unset
	// leaves the label consumer off; a value that is not a DID is a boot
	// failure rather than a consumer that resolves nothing.
	cfg.CovesLabelerDID = strings.TrimSpace(os.Getenv("COVES_LABELER_DID"))
	if cfg.CovesLabelerDID != "" {
		if _, err := syntax.ParseDID(cfg.CovesLabelerDID); err != nil {
			return nil, fmt.Errorf("config: COVES_LABELER_DID must be a DID, got %q", cfg.CovesLabelerDID)
		}
	}

	// Firehose retention has a real default in every environment — it is a
	// tuning knob, not a deployment-specific value like hostnames or keys.
	retentionRaw := os.Getenv("FIREHOSE_RETENTION")
	if retentionRaw == "" {
		retentionRaw = "72h"
		logger.Info("FIREHOSE_RETENTION not set, using default", "value", retentionRaw)
	}
	cfg.FirehoseRetention, err = time.ParseDuration(retentionRaw)
	if err != nil {
		return nil, fmt.Errorf("config: FIREHOSE_RETENTION must be a Go duration (e.g. 72h): %w", err)
	}
	if cfg.FirehoseRetention <= 0 {
		return nil, fmt.Errorf("config: FIREHOSE_RETENTION must be positive, got %s", cfg.FirehoseRetention)
	}

	// Blob budget and profile refresh are tuning knobs like retention:
	// real defaults in every environment.
	maxBlobRaw := os.Getenv("MAX_BLOB_BYTES")
	if maxBlobRaw == "" {
		cfg.MaxBlobBytes = 5 << 20 // 5 MiB
		logger.Info("MAX_BLOB_BYTES not set, using default", "value", cfg.MaxBlobBytes)
	} else {
		parsed, err := strconv.ParseInt(maxBlobRaw, 10, 64)
		if err != nil || parsed <= 0 {
			return nil, fmt.Errorf("config: MAX_BLOB_BYTES must be a positive integer, got %q", maxBlobRaw)
		}
		cfg.MaxBlobBytes = parsed
	}
	maxMediaDownloadRaw := os.Getenv("MAX_MEDIA_DOWNLOAD_BYTES")
	if maxMediaDownloadRaw == "" {
		cfg.MaxMediaDownloadBytes = 25 << 20 // 25 MiB
		logger.Info("MAX_MEDIA_DOWNLOAD_BYTES not set, using default", "value", cfg.MaxMediaDownloadBytes)
	} else {
		parsed, err := strconv.ParseInt(maxMediaDownloadRaw, 10, 64)
		if err != nil || parsed <= 0 {
			return nil, fmt.Errorf("config: MAX_MEDIA_DOWNLOAD_BYTES must be a positive integer, got %q", maxMediaDownloadRaw)
		}
		cfg.MaxMediaDownloadBytes = parsed
	}

	profileTTLRaw := os.Getenv("PROFILE_REFRESH_TTL")
	if profileTTLRaw == "" {
		profileTTLRaw = "24h"
		logger.Info("PROFILE_REFRESH_TTL not set, using default", "value", profileTTLRaw)
	}
	cfg.ProfileRefreshTTL, err = time.ParseDuration(profileTTLRaw)
	if err != nil {
		return nil, fmt.Errorf("config: PROFILE_REFRESH_TTL must be a Go duration (e.g. 24h): %w", err)
	}
	if cfg.ProfileRefreshTTL <= 0 {
		return nil, fmt.Errorf("config: PROFILE_REFRESH_TTL must be positive, got %s", cfg.ProfileRefreshTTL)
	}

	// Optional relay list for requestCrawl on startup.
	if raw := os.Getenv("RELAY_HOSTS"); raw != "" {
		for _, host := range strings.Split(raw, ",") {
			if host = strings.TrimSpace(host); host != "" {
				cfg.RelayHosts = append(cfg.RelayHosts, host)
			}
		}
	}

	// SSRF egress guard is on by default; only local dev/tests should relax
	// it. Accept it in development but refuse to let production disable the
	// guard silently.
	cfg.AllowPrivateAddresses = boolVar("ALLOW_PRIVATE_FETCH")
	if cfg.AllowPrivateAddresses && !isDevelopment {
		return nil, fmt.Errorf("config: ALLOW_PRIVATE_FETCH must not be set in production")
	}

	// Dev-only requestCrawl override, same posture as ALLOW_PRIVATE_FETCH:
	// meaningful only where dev would otherwise log instead of send, refused
	// where it could mask a config mistake.
	cfg.AllowDevRequestCrawl = boolVar("ALLOW_DEV_REQUEST_CRAWL")
	if cfg.AllowDevRequestCrawl && !isDevelopment {
		return nil, fmt.Errorf("config: ALLOW_DEV_REQUEST_CRAWL must not be set in production (production always sends requestCrawl)")
	}

	// The Coves user origin. Required in production: it is baked into every
	// actor_id this deployment mints, so a wrong or missing value is not a
	// runtime inconvenience but a set of federated identities pointing at
	// the wrong place, forever.
	rawUserOrigin, err := stringVar(logger, isDevelopment, "AP_USER_ORIGIN", "http://localhost:8091")
	if err != nil {
		return nil, err
	}
	cfg.APUserOrigin, err = validateUserOrigin(rawUserOrigin, cfg.BridgeHostname, isDevelopment)
	if err != nil {
		return nil, err
	}

	// Unlike every other dev flag this one defaults ON in development: a
	// laptop is reached by IP, tunnel hostname, or whatever the tunnel
	// minted this morning, and a default-off flag would 421 every local
	// request. Production defaults it off and REFUSES it set — an
	// authenticated write surface must not answer under a Host an attacker
	// chose.
	cfg.APHostFallthroughDev, err = boolVarDefault(logger, "AP_HOST_FALLTHROUGH_DEV", isDevelopment)
	if err != nil {
		return nil, err
	}
	if cfg.APHostFallthroughDev && !isDevelopment {
		return nil, fmt.Errorf("config: AP_HOST_FALLTHROUGH_DEV must not be set in production " +
			"(unknown Hosts are refused there)")
	}

	// Admin API auth: like the KEK, the dev default is fixed and public —
	// required in production.
	cfg.AdminToken, err = stringVar(logger, isDevelopment, "ADMIN_TOKEN", "dev-admin-token")
	if err != nil {
		return nil, err
	}

	// Ingestion tuning knobs: real defaults in every environment.
	cfg.BackfillMaxPosts, err = intVar(logger, "BACKFILL_MAX_POSTS", 100)
	if err != nil {
		return nil, err
	}
	cfg.BackfillDeferredRetryInterval, err = durationVar(logger, "BACKFILL_DEFERRED_RETRY_INTERVAL", time.Hour)
	if err != nil {
		return nil, err
	}
	cfg.BackfillDeferredRetryBatch, err = intVar(logger, "BACKFILL_DEFERRED_RETRY_BATCH", 50)
	if err != nil {
		return nil, err
	}
	cfg.PLCWritesPerMinute, err = intVar(logger, "PLC_WRITES_PER_MINUTE", 5)
	if err != nil {
		return nil, err
	}
	cfg.PLCUpdatesPerMinute, err = intVar(logger, "PLC_UPDATES_PER_MINUTE", 0)
	if err != nil {
		return nil, err
	}
	cfg.IngestWorkers, err = intVar(logger, "INGEST_WORKERS", 4)
	if err != nil {
		return nil, err
	}
	cfg.IngestParkDelay, err = durationVar(logger, "INGEST_PARK_DELAY", 2*time.Minute)
	if err != nil {
		return nil, err
	}
	cfg.SeedCountsFromAPI, err = boolVarDefault(logger, "SEED_COUNTS_FROM_API", true)
	if err != nil {
		return nil, err
	}

	// The Jetstream consumer (task 14), default OFF until task 18 wires the
	// e2e path: it writes durable outbound state and hands work to delivery,
	// so a deployment that has not been wired end to end should not quietly
	// start accumulating it.
	cfg.ConsumerEnabled, err = boolVarDefault(logger, "CONSUMER_ENABLED", false)
	if err != nil {
		return nil, err
	}
	cfg.JetstreamURL = strings.TrimSpace(os.Getenv("JETSTREAM_URL"))
	// Validated whenever it is SET, not only when the consumer is on: staging
	// a URL ahead of the flag is how a deployment is prepared, and a typo
	// caught then is a boot failure with a clear message instead of a
	// reconnect loop on the day someone flips the switch.
	if cfg.JetstreamURL != "" {
		parsed, err := url.Parse(cfg.JetstreamURL)
		if err != nil {
			return nil, fmt.Errorf("config: JETSTREAM_URL is not a valid URL: %w", err)
		}
		if parsed.Scheme != "ws" && parsed.Scheme != "wss" || parsed.Host == "" {
			return nil, fmt.Errorf("config: JETSTREAM_URL must be an absolute ws:// or wss:// URL, got %q", cfg.JetstreamURL)
		}
	}
	if cfg.ConsumerEnabled && cfg.JetstreamURL == "" {
		// A consumer with nowhere to dial comes up looking healthy and
		// consumes NOTHING, and silence is indistinguishable from a quiet
		// stream — the exact failure the cursor and lag metrics exist to
		// expose. Refuse at boot instead.
		return nil, fmt.Errorf("config: JETSTREAM_URL is required when CONSUMER_ENABLED is set")
	}
	cfg.CovesMediaBaseURL, err = covesMediaBaseURL(cfg.IsDevelopment(), cfg.ConsumerEnabled)
	if err != nil {
		return nil, err
	}

	// Outbound delivery (task 15), default OFF: workers start only when
	// OUTBOUND_WORKERS>0 AND the consumer is on. At 0 the enqueuer still writes
	// outbound state; only the POSTing stops.
	cfg.OutboundWorkers, err = intVarNonNegative(logger, "OUTBOUND_WORKERS", 0)
	if err != nil {
		return nil, err
	}
	cfg.OutboundHostConcurrency, err = intVar(logger, "OUTBOUND_HOST_CONCURRENCY", 2)
	if err != nil {
		return nil, err
	}
	cfg.OutboundHostRate, err = positiveFloatVar(logger, "OUTBOUND_HOST_RATE", 10)
	if err != nil {
		return nil, err
	}
	if !hostRateIntervalInBounds(cfg.OutboundHostRate) {
		return nil, fmt.Errorf("config: OUTBOUND_HOST_RATE %v gives an interval outside 1ns to 1h: want a rate between 1/3600 and 1e9 a second", cfg.OutboundHostRate)
	}
	// The acceptance engine's per-author-per-community flood cap. Generous by
	// default so a legitimate poster is never throttled; 0 disables it entirely.
	cfg.AdmissionMaxPerAuthorPerCommunity, err = intVarNonNegative(logger, "ADMISSION_MAX_PER_AUTHOR_PER_COMMUNITY", 50)
	if err != nil {
		return nil, err
	}
	cfg.OutboundDryRun, err = boolVarDefault(logger, "OUTBOUND_DRY_RUN", false)
	if err != nil {
		return nil, err
	}
	cfg.OutboundDisabled, err = boolVarDefault(logger, "OUTBOUND_DISABLED", false)
	if err != nil {
		return nil, err
	}
	cfg.NativeCommunityFederationEnabled, err = boolVarDefault(logger, "NATIVE_COMMUNITY_FEDERATION_ENABLED", false)
	if err != nil {
		return nil, err
	}
	// The delivery worker, the host probe and record fan-out run only inside
	// the consumer, and delivery only with workers. Both are the documented
	// emergency stops, so neither refuses the switch: with workers at 0
	// deliveries queue and drain when workers return; with the consumer off
	// the inbox parks Follows of hosted Groups (no Accept could go out) and
	// nothing is fanned out until the consumer resumes from its cursor.
	if cfg.NativeCommunityFederationEnabled && !cfg.ConsumerEnabled {
		logger.Warn("NATIVE_COMMUNITY_FEDERATION_ENABLED is on with CONSUMER_ENABLED=false: " +
			"no Group delivery, host probe or record fan-out runs, and Follows of hosted Groups wait in the inbox queue until the consumer is back")
	}
	if cfg.NativeCommunityFederationEnabled && cfg.OutboundWorkers <= 0 {
		logger.Warn("NATIVE_COMMUNITY_FEDERATION_ENABLED is on with OUTBOUND_WORKERS=0: " +
			"Group deliveries queue and nothing is sent until workers are raised")
	}
	cfg.CovesAppViewURL, cfg.CovesInstanceDID, err = hostedCommunitySource(cfg.IsDevelopment(), cfg.NativeCommunityFederationEnabled)
	if err != nil {
		return nil, err
	}
	cfg.HostedCommunitySubscriberRefreshInterval, err = durationVar(logger, "HOSTED_COMMUNITY_SUBSCRIBER_REFRESH_INTERVAL", 5*time.Minute)
	if err != nil {
		return nil, err
	}
	cfg.PerHostIdentityMintsPerHour, err = intVar(logger, "PER_HOST_IDENTITY_MINTS_PER_HOUR", 20)
	if err != nil {
		return nil, err
	}
	cfg.FlagsPerHostPerMinute, err = intVar(logger, "FLAGS_PER_HOST_PER_MINUTE", ingest.DefaultFlagsPerHostPerMinute)
	if err != nil {
		return nil, err
	}
	cfg.FollowerSubscriptionSweepInterval, err = durationVar(logger, "FOLLOWER_SUBSCRIPTION_SWEEP_INTERVAL", time.Minute)
	if err != nil {
		return nil, err
	}
	for _, setting := range []struct {
		target   *time.Duration
		name     string
		fallback time.Duration
	}{
		{&cfg.CommunityStatsInterval, "COMMUNITY_STATS_INTERVAL", 10 * time.Minute},
		{&cfg.CommunityStatsReadInterval, "COMMUNITY_STATS_READ_INTERVAL", time.Hour},
		{&cfg.CommunityStatsMinAge, "COMMUNITY_STATS_MIN_AGE", 24 * time.Hour},
		{&cfg.CommunityStatsMaxAge, "COMMUNITY_STATS_MAX_AGE", 168 * time.Hour},
	} {
		if *setting.target, err = durationVar(logger, setting.name, setting.fallback); err != nil {
			return nil, err
		}
	}
	for _, setting := range []struct {
		target   *int
		name     string
		fallback int
	}{
		{&cfg.CommunityStatsBatch, "COMMUNITY_STATS_BATCH", 500},
		{&cfg.CommunityStatsMinDelta, "COMMUNITY_STATS_MIN_DELTA", 5},
		{&cfg.CommunityStatsMinPercent, "COMMUNITY_STATS_MIN_PERCENT", 2},
	} {
		if *setting.target, err = intVar(logger, setting.name, setting.fallback); err != nil {
			return nil, err
		}
	}
	cfg.OutboundDisabledActors = parseSet(os.Getenv("OUTBOUND_DISABLED_ACTORS"))
	// These two moved to the follow list and set nothing here. An operator who
	// still sets one may think a kill switch is engaged, so say so. The value
	// stays out of the log.
	for _, name := range []string{"OUTBOUND_DISABLED_HOSTS", "OUTBOUND_DISABLED_COMMUNITIES"} {
		if os.Getenv(name) != "" {
			logger.Warn("environment variable is ignored: this switch is set in communities.yaml", "variable", name)
		}
	}

	// Retention knobs for the task-11 pruners: same semantics as
	// FIREHOSE_RETENTION (real defaults everywhere, must be positive).
	cfg.TombstoneRetention, err = durationVar(logger, "TOMBSTONE_RETENTION", 720*time.Hour)
	if err != nil {
		return nil, err
	}
	cfg.VoteEventRetention, err = durationVar(logger, "VOTE_EVENT_RETENTION", 2160*time.Hour)
	if err != nil {
		return nil, err
	}
	cfg.BlocksGCRetention, err = durationVar(logger, "BLOCKS_GC_RETENTION", 72*time.Hour)
	if err != nil {
		return nil, err
	}
	// 512 mirrors repo.DefaultTreeCacheSize (importing repo here would point
	// the dependency the wrong way); if one moves, move the other.
	cfg.MSTCacheSize, err = intVar(logger, "MST_CACHE_SIZE", 512)
	if err != nil {
		return nil, err
	}

	// Trusted reverse-proxy peers for per-IP rate limiting. Unset trusts
	// nobody (limits key on the TCP peer).
	for _, entry := range strings.Split(os.Getenv("TRUSTED_PROXY_CIDRS"), ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		prefix, err := netip.ParsePrefix(entry)
		if err != nil {
			return nil, fmt.Errorf("config: TRUSTED_PROXY_CIDRS entry %q is not a CIDR prefix: %w", entry, err)
		}
		cfg.TrustedProxyCIDRs = append(cfg.TrustedProxyCIDRs, prefix)
	}

	// Admission-control knobs (task 11): tuning knobs with real defaults in
	// every environment, like the other rate limits.
	cfg.InboxIPRatePerSecond, err = intVar(logger, "INBOX_IP_RATE_PER_SECOND", 50)
	if err != nil {
		return nil, err
	}
	cfg.InboxIPRateBurst, err = intVar(logger, "INBOX_IP_RATE_BURST", 200)
	if err != nil {
		return nil, err
	}
	cfg.InboxSignerRatePerSecond, err = intVar(logger, "INBOX_SIGNER_RATE_PER_SECOND", 20)
	if err != nil {
		return nil, err
	}
	cfg.InboxSignerRateBurst, err = intVar(logger, "INBOX_SIGNER_RATE_BURST", 100)
	if err != nil {
		return nil, err
	}
	cfg.InboxTombstoneConfirmsPerMinute, err = intVar(logger, "INBOX_TOMBSTONE_CONFIRMS_PER_MINUTE", 6)
	if err != nil {
		return nil, err
	}
	cfg.InboxTombstoneConfirmBurst, err = intVar(logger, "INBOX_TOMBSTONE_CONFIRM_BURST", 10)
	if err != nil {
		return nil, err
	}
	cfg.SyncRatePerSecond, err = intVar(logger, "SYNC_RATE_PER_SECOND", 25)
	if err != nil {
		return nil, err
	}
	cfg.SyncRateBurst, err = intVar(logger, "SYNC_RATE_BURST", 200)
	if err != nil {
		return nil, err
	}
	cfg.SyncMaxSubscribers, err = intVar(logger, "SYNC_MAX_SUBSCRIBERS", 100)
	if err != nil {
		return nil, err
	}
	cfg.SyncMaxSubscribersPerIP, err = intVar(logger, "SYNC_MAX_SUBSCRIBERS_PER_IP", 4)
	if err != nil {
		return nil, err
	}

	// Bridged-vote-stats refresher: tuning knobs with real defaults in every
	// environment (positive-enforced, like the other interval/size knobs).
	cfg.StatsRefreshInterval, err = durationVar(logger, "STATS_REFRESH_INTERVAL", 30*time.Second)
	if err != nil {
		return nil, err
	}
	cfg.StatsRefreshBatch, err = intVar(logger, "STATS_REFRESH_BATCH", 200)
	if err != nil {
		return nil, err
	}

	// Bridged vote records (decision 21): default off in every environment.
	// The mode values mirror votes.ParseRecordMode, which main applies; config
	// validates them here so a typo fails boot rather than reading as off.
	cfg.BridgedVoteRecords = strings.ToLower(strings.TrimSpace(os.Getenv("BRIDGED_VOTE_RECORDS")))
	switch cfg.BridgedVoteRecords {
	case "":
		cfg.BridgedVoteRecords = "off"
		logger.Info("BRIDGED_VOTE_RECORDS not set, using default", "value", cfg.BridgedVoteRecords)
	case "off", "up", "both":
	default:
		return nil, fmt.Errorf("config: BRIDGED_VOTE_RECORDS must be off, up or both, got %q", cfg.BridgedVoteRecords)
	}
	cfg.BridgedVoteRecordsDryRun, err = boolVarDefault(logger, "BRIDGED_VOTE_RECORDS_DRY_RUN", false)
	if err != nil {
		return nil, err
	}
	cfg.BridgedVoteRecordsInterval, err = durationVar(logger, "BRIDGED_VOTE_RECORDS_INTERVAL", time.Minute)
	if err != nil {
		return nil, err
	}
	cfg.BridgedVoteRecordsBatch, err = intVar(logger, "BRIDGED_VOTE_RECORDS_BATCH", 20)
	if err != nil {
		return nil, err
	}
	cfg.BridgedVoteVerifyHostRPS, err = positiveFloatVar(logger, "BRIDGED_VOTE_VERIFY_HOST_RPS", 1)
	if err != nil {
		return nil, err
	}
	cfg.BridgedVoteVerifyGlobalRPS, err = positiveFloatVar(logger, "BRIDGED_VOTE_VERIFY_GLOBAL_RPS", 5)
	if err != nil {
		return nil, err
	}
	cfg.BridgedVoteVerifyWindow, err = durationVar(logger, "BRIDGED_VOTE_VERIFY_WINDOW", 144*time.Hour)
	if err != nil {
		return nil, err
	}
	if cfg.BridgedVoteVerifyWindow >= 168*time.Hour {
		return nil, fmt.Errorf("config: BRIDGED_VOTE_VERIFY_WINDOW must be under 168h (Lemmy prunes sent activities at 7 days), got %s",
			cfg.BridgedVoteVerifyWindow)
	}
	cfg.BridgedVoteVerifyBatch, err = intVar(logger, "BRIDGED_VOTE_VERIFY_BATCH", 300)
	if err != nil {
		return nil, err
	}

	// Declarative follow list: optional in every environment (unset = the
	// /admin API is the only subscription control). The path's existence and
	// contents are validated at startup by the caller, not here — config
	// only carries the knob.
	cfg.FollowListPath = os.Getenv("FOLLOW_LIST_PATH")
	cfg.FollowListInterval, err = durationVar(logger, "FOLLOW_LIST_INTERVAL", 15*time.Minute)
	if err != nil {
		return nil, err
	}
	cfg.DivergenceInterval, err = durationVar(logger, "DIVERGENCE_INTERVAL", 15*time.Minute)
	if err != nil {
		return nil, err
	}
	cfg.DivergenceAcceptanceStaleAfter, err = durationVar(logger,
		"DIVERGENCE_ACCEPTANCE_STALE_AFTER", ingest.DefaultAcceptanceStaleAfter)
	if err != nil {
		return nil, err
	}

	defaultUserAgent := fmt.Sprintf("tidepool/0.1 (Coves bridge; +https://%s)", cfg.BridgeHostname)
	cfg.UserAgent = os.Getenv("USER_AGENT")
	if cfg.UserAgent == "" {
		cfg.UserAgent = defaultUserAgent
		logger.Info("USER_AGENT not set, using default", "value", defaultUserAgent)
	}
	cfg.UserOriginUserAgent = fmt.Sprintf("coves/0.1 (+%s)", cfg.APUserOrigin)

	return cfg, nil
}

// IsDevelopment reports whether the bridge runs with dev conveniences
// (migrations-on-start, defaulted config).
func (c *Config) IsDevelopment() bool {
	return c.Environment == EnvironmentDevelopment
}

// DecodeKEK parses a KEK-carrying variable: 64 hex chars or standard base64,
// either way decoding to exactly 32 bytes. name is the environment variable
// the value came from, so an operator holding two KEKs mid-rotation is told
// which one they broke rather than being sent to check the good one.
//
// Exported for the rotate-kek one-shot, which reads BRIDGE_KEK and
// BRIDGE_KEK_PREVIOUS without going through Load (an operational command must
// not be blockable by config it does not use) and must still accept exactly
// the encodings the server does — a second decoder would eventually drift and
// reject the very key the running bridge is sealing under.
func DecodeKEK(name, encoded string) ([]byte, error) {
	encoded = strings.TrimSpace(encoded)
	if raw, err := hex.DecodeString(encoded); err == nil {
		if len(raw) != 32 {
			return nil, fmt.Errorf("config: %s must decode to 32 bytes, got %d", name, len(raw))
		}
		return raw, nil
	}
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("config: %s must be 64 hex chars or base64 of 32 bytes: %w", name, err)
	}
	if len(raw) != 32 {
		return nil, fmt.Errorf("config: %s must decode to 32 bytes, got %d", name, len(raw))
	}
	return raw, nil
}

// durationVar returns a positive Go-duration environment variable, falling
// back to a logged default in every environment (tuning-knob semantics,
// like FIREHOSE_RETENTION).
func durationVar(logger *slog.Logger, name string, fallback time.Duration) (time.Duration, error) {
	raw := os.Getenv(name)
	if raw == "" {
		logger.Info(name+" not set, using default", "value", fallback.String())
		return fallback, nil
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("config: %s must be a Go duration (e.g. 720h): %w", name, err)
	}
	if parsed <= 0 {
		return 0, fmt.Errorf("config: %s must be positive, got %s", name, parsed)
	}
	return parsed, nil
}

// positiveFloatVar returns a positive, finite float environment variable,
// falling back to a logged default.
func positiveFloatVar(logger *slog.Logger, name string, fallback float64) (float64, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		logger.Info(name+" not set, using default", "value", fallback)
		return fallback, nil
	}
	parsed, err := strconv.ParseFloat(raw, 64)
	if err != nil || !(parsed > 0) || math.IsInf(parsed, 0) {
		return 0, fmt.Errorf("config: %s must be a positive number, got %q", name, raw)
	}
	return parsed, nil
}

// maxHostRateInterval is the longest pace interval the host gate accepts.
// It must equal hostgate's maxHold. hostgate.validRate is unexported, so
// hostRateIntervalInBounds mirrors it here and the two are kept in step by
// hand.
const maxHostRateInterval = time.Hour

// hostRateIntervalInBounds reports whether rate is finite and positive and
// gives an interval in [1ns, maxHostRateInterval], so a rate Load accepts
// never fails hostgate.New at startup. It checks the unrounded interval,
// where hostgate.validRate rounds it to whole nanoseconds first: a rate
// above 1e9 and up to 2e9 a second (an interval under 1ns that rounds up to it)
// is refused here though the gate would take it.
func hostRateIntervalInBounds(rate float64) bool {
	if math.IsNaN(rate) || math.IsInf(rate, 0) || rate <= 0 {
		return false
	}
	interval := float64(time.Second) / rate
	return interval >= 1 && interval <= float64(maxHostRateInterval)
}

// intVar returns a positive-integer environment variable, falling back to a
// logged default in every environment (tuning knob semantics, like
// FIREHOSE_RETENTION).
func intVar(logger *slog.Logger, name string, fallback int) (int, error) {
	raw := os.Getenv(name)
	if raw == "" {
		logger.Info(name+" not set, using default", "value", fallback)
		return fallback, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("config: %s must be a positive integer, got %q", name, raw)
	}
	return parsed, nil
}

// intVarNonNegative is intVar for a knob whose OFF value is 0: it accepts 0 (and
// any positive int), unlike intVar which treats 0 as invalid. Used for
// OUTBOUND_WORKERS, where 0 means "no delivery workers".
func intVarNonNegative(logger *slog.Logger, name string, fallback int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		logger.Info(name+" not set, using default", "value", fallback)
		return fallback, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("config: %s must be a non-negative integer, got %q", name, raw)
	}
	return parsed, nil
}

// parseSet splits a comma-separated environment value into a set, dropping
// blanks. An empty or unset value yields an empty (but non-nil) set, which every
// membership test reads as "nothing disabled".
func parseSet(raw string) map[string]struct{} {
	set := make(map[string]struct{})
	for _, item := range strings.Split(raw, ",") {
		if item = strings.TrimSpace(item); item != "" {
			set[item] = struct{}{}
		}
	}
	return set
}

// boolVar reports whether an environment variable is set to a truthy value
// ("1", "true", "yes", case-insensitive).
func boolVar(name string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

// boolVarDefault parses a boolean environment variable with an explicit
// default when unset (tuning-knob semantics: same default in every
// environment, logged when applied). Unlike boolVar it rejects
// unrecognized values instead of silently reading them as false — a
// default-on flag "disabled" by a typo would be invisible.
func boolVarDefault(logger *slog.Logger, name string, fallback bool) (bool, error) {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(name)))
	if raw == "" {
		logger.Info(name+" not set, using default", "value", fallback)
		return fallback, nil
	}
	switch raw {
	case "1", "true", "yes", "on":
		return true, nil
	case "0", "false", "no", "off":
		return false, nil
	}
	return false, fmt.Errorf("config: %s must be a boolean (1/0, true/false, yes/no, on/off), got %q", name, raw)
}

// validateUserOrigin canonicalizes the user origin and refuses one that would
// shadow the bridge's own handle namespace, returning the CANONICAL origin —
// the value every minted actor_id is built from, so the canonicalization has
// to happen once, here, rather than at each use site.
//
// Bridged handles are subdomains of BRIDGE_HOSTNAME resolved off r.Host, so a
// user origin AT that name or UNDER it would swallow them — and the Host
// router could not tell the two surfaces apart in the first place.
//
// BOTH SIDES REDUCE THROUGH personas.NormalizeHost — the very function the Host
// router applies to every request. That is the point: a check that reduces
// differently from the router can pass a pair the router then collapses. It
// used to canonicalize only the ORIGIN side, so the spelling its own comment
// named ("https://TDPL.IO:443") walked straight past whenever it appeared on
// the BRIDGE_HOSTNAME side instead — and BRIDGE_HOSTNAME "tdpl.io:443" with
// AP_USER_ORIGIN "https://tdpl.io" passed boot, whereupon normalizeHost folded
// both to "tdpl.io" and the router quietly entered COMPOSED mode in production,
// a shape only the dev default was ever meant to reach.
//
// Matching is on a label boundary, so "nottidepool.example" is not under
// "tidepool.example", and a different port is a different authority (the dev
// defaults are exactly that shape: BRIDGE_HOSTNAME localhost, origin on
// :8091).
func validateUserOrigin(origin, bridgeHostname string, isDevelopment bool) (string, error) {
	canonical, host, err := personas.CanonicalizeOrigin(origin)
	if err != nil {
		return "", fmt.Errorf("config: AP_USER_ORIGIN: %w", err)
	}
	// http publishes actor ids peers fetch in plaintext, carrying signature
	// verification over an unauthenticated channel. It exists for the same
	// reason BRIDGE_SCHEME=http does — the local e2e harness — and is
	// refused outside development for the same reason.
	if !isDevelopment && !strings.HasPrefix(canonical, "https://") {
		return "", fmt.Errorf("config: AP_USER_ORIGIN must be https in production, got %q", canonical)
	}

	bridge := canonicalBridgeHost(bridgeHostname)
	if host == bridge || strings.HasSuffix(host, "."+bridge) {
		return "", fmt.Errorf("config: AP_USER_ORIGIN host %q must not be BRIDGE_HOSTNAME %q "+
			"or a subdomain of it: the bridged handle namespace lives there", host, bridge)
	}
	return canonical, nil
}

// canonicalBridgeHost reduces BRIDGE_HOSTNAME to the authority the Host router
// will compare it as. It is a HOSTNAME, not a URL, but operators write it as
// one often enough that a pasted "https://tdpl.io" must not read as a different
// authority than "tdpl.io" — the whole value of this check is that it agrees
// with the router, and the router only ever sees the authority.
func canonicalBridgeHost(raw string) string {
	host := strings.TrimSpace(raw)
	if _, after, found := strings.Cut(host, "://"); found {
		host = after
	}
	// A path, query, or fragment is not part of the authority; cutting at the
	// first delimiter leaves the part the router would key on.
	host, _, _ = strings.Cut(host, "/")
	host, _, _ = strings.Cut(host, "?")
	host, _, _ = strings.Cut(host, "#")
	return personas.NormalizeHost(host)
}

// stringVar returns the value of an environment variable. When unset it
// falls back to the logged dev default in development and errors in
// production.
// validateDNSName rejects a name the DNS server could not put on the wire:
// miekg packs an invalid name as "bad rdata" and the answer is never sent.
// A port (BRIDGE_HOSTNAME "tdpl.io:443") is rejected explicitly because
// IsDomainName treats ':' as an ordinary label byte.
func validateDNSName(variable, name string) error {
	if strings.Contains(name, ":") {
		return fmt.Errorf("config: %s must be a domain name without a port, got %q", variable, name)
	}
	if _, ok := miekgdns.IsDomainName(name); !ok {
		return fmt.Errorf("config: %s must be a valid domain name, got %q", variable, name)
	}
	for _, label := range strings.Split(name, ".") {
		if label == "" || len(label) > 63 {
			return fmt.Errorf("config: %s labels must be 1 to 63 bytes, got %q", variable, name)
		}
	}
	return nil
}

func stringVar(logger *slog.Logger, isDevelopment bool, name, devDefault string) (string, error) {
	if value := os.Getenv(name); value != "" {
		return value, nil
	}
	if !isDevelopment {
		return "", fmt.Errorf("config: %s is required in production", name)
	}
	logger.Info("environment variable not set, using dev default", "name", name, "value", devDefault)
	return devDefault, nil
}

// hostedCommunitySource reads COVES_APPVIEW_URL and COVES_INSTANCE_DID, the
// Coves AppView hosted communities are read from and the DID their hostedBy
// must equal. Both are required with the native community federation switch
// on: without them start cannot learn which communities federate. Rosters and
// profile fields are read from the AppView, so outside development it must be
// https; http stays allowed in development for the local e2e stack.
func hostedCommunitySource(development, enabled bool) (string, string, error) {
	appView := strings.TrimRight(strings.TrimSpace(os.Getenv("COVES_APPVIEW_URL")), "/")
	instanceDID := strings.TrimSpace(os.Getenv("COVES_INSTANCE_DID"))
	if enabled && appView == "" {
		return "", "", fmt.Errorf("config: COVES_APPVIEW_URL is required when NATIVE_COMMUNITY_FEDERATION_ENABLED is set")
	}
	if enabled && instanceDID == "" {
		return "", "", fmt.Errorf("config: COVES_INSTANCE_DID is required when NATIVE_COMMUNITY_FEDERATION_ENABLED is set")
	}
	if appView != "" {
		parsed, err := url.Parse(appView)
		if err != nil {
			return "", "", fmt.Errorf("config: COVES_APPVIEW_URL is not a valid URL: %w", err)
		}
		schemeAllowed := parsed.Scheme == "https" || development && parsed.Scheme == "http"
		if !schemeAllowed || parsed.Host == "" || parsed.User != nil ||
			parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || strings.Contains(appView, "#") {
			if development {
				return "", "", fmt.Errorf("config: COVES_APPVIEW_URL must be an http:// or https:// URL with no query, userinfo or fragment")
			}
			return "", "", fmt.Errorf("config: COVES_APPVIEW_URL must be an https:// URL with no query, userinfo or fragment")
		}
	}
	if instanceDID != "" {
		if _, err := syntax.ParseDID(instanceDID); err != nil {
			return "", "", fmt.Errorf("config: COVES_INSTANCE_DID must be a DID, got %q", instanceDID)
		}
	}
	return appView, instanceDID, nil
}

// covesMediaBaseURL reads COVES_MEDIA_BASE_URL. It is validated whenever set
// and required when the consumer is enabled: the enqueuer translates #image
// placements into URLs under it, and peers fetch those URLs.
func covesMediaBaseURL(development, consumerEnabled bool) (string, error) {
	raw := strings.TrimRight(strings.TrimSpace(os.Getenv("COVES_MEDIA_BASE_URL")), "/")
	if raw == "" {
		if consumerEnabled {
			return "", fmt.Errorf("config: COVES_MEDIA_BASE_URL is required when CONSUMER_ENABLED is set")
		}
		return "", nil
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("config: COVES_MEDIA_BASE_URL is not a valid URL: %w", err)
	}
	schemeAllowed := parsed.Scheme == "https" || development && parsed.Scheme == "http"
	if !schemeAllowed || parsed.Host == "" || parsed.Opaque != "" || parsed.User != nil ||
		parsed.Path != "" || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || strings.Contains(raw, "#") {
		if development {
			return "", fmt.Errorf("config: COVES_MEDIA_BASE_URL must be a bare http:// or https:// origin (no path, query, userinfo or fragment)")
		}
		return "", fmt.Errorf("config: COVES_MEDIA_BASE_URL must be a bare https:// origin (no path, query, userinfo or fragment)")
	}
	return raw, nil
}
