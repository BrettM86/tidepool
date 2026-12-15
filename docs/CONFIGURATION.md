# Configuration

Tidepool reads every setting from environment variables once, at process
start (`config.Load`). There is no reload signal. To change a value, recreate
the container.

## Rules that apply to every variable

- `ENVIRONMENT` is `development` (the default) or `production`. Any other value
  stops the process at boot.
- Seven variables are required in production: `DATABASE_URL`, `LISTEN_ADDR`,
  `BRIDGE_HOSTNAME`, `PLC_DIRECTORY_URL`, `BRIDGE_KEK`, `ADMIN_TOKEN` and
  `AP_USER_ORIGIN`. Development fills them with fixed dev defaults. In
  production an unset one stops the process with
  `config: <NAME> is required in production`. Several of these defaults are
  public (the KEK, the admin token), so never run production on them.
- Production refuses to start when any of these is set: `BRIDGE_SCHEME=http`,
  an `http://` `AP_USER_ORIGIN`, `ALLOW_PRIVATE_FETCH`,
  `ALLOW_DEV_REQUEST_CRAWL`, `AP_HOST_FALLTHROUGH_DEV`.
- Every other variable has the same default in every environment. Each applied
  default is logged at startup.
- Integer and duration settings must be positive. `0` or a negative value stops
  the process at boot. The exceptions are `OUTBOUND_WORKERS` and
  `ADMISSION_MAX_PER_AUTHOR_PER_COMMUNITY`, where `0` is allowed. Durations use
  Go syntax (`30s`, `15m`, `72h`).
- Boolean settings accept `1/0`, `true/false`, `yes/no` and `on/off`, case
  insensitive. An unrecognized value stops the process at boot. The two dev
  opt-ins, `ALLOW_PRIVATE_FETCH` and `ALLOW_DEV_REQUEST_CRAWL`, read any
  unrecognized value as off.
- The `tidepool migrate` and `tidepool rotate-kek` subcommands do not call
  `config.Load`. `migrate` reads only `DATABASE_URL`. `rotate-kek` reads
  `DATABASE_URL`, `BRIDGE_KEK` and `BRIDGE_KEK_PREVIOUS`, and requires all three.

## Core and identity

| Variable | Default | What it does |
|---|---|---|
| `ENVIRONMENT` | `development` | `development` or `production`. Development runs migrations on start, applies dev defaults, and fails writes on lexicon validation errors. Production logs those errors and writes anyway. |
| `DATABASE_URL` | local dev Postgres on port 5442 | Postgres connection string for bridge state. Required in production. |
| `BLOB_STORE` | `postgres` | Where blob bytes are stored: `postgres` (the `blobs` table) or `s3` (an S3 bucket, set by the five `BLOB_S3_*` variables). Any other value fails startup. In `s3` mode startup sends one HEAD for the bucket and fails when the bucket is missing, unreachable or the credentials are wrong; the error names the endpoint host and the bucket, never the full endpoint value or the secret access key. Startup fails in `postgres` mode when the database holds bytes in the object store or queued bucket deletes (`blob_bytes_in_object_store`, `blob_object_deletes_pending`), so once a blob was written in `s3` mode, switching back to `postgres` is refused. |
| `BLOB_S3_ENDPOINT` | none | S3 endpoint: scheme, host and optional port only, for example `https://s3.example.com` or `http://127.0.0.1:9000`. A value without a scheme, or with credentials, a path (other than a trailing `/`), a query or a fragment, fails; the error never repeats the value. `http` is accepted in every environment. In development the host must be `localhost`, a loopback IP or `minio`; any other host fails before any request. `s3` mode in development also needs `ALLOW_PRIVATE_FETCH=1`: S3 requests go through the SSRF-guarded client, which refuses loopback and private addresses unless `ALLOW_PRIVATE_FETCH` is set. Required when `BLOB_STORE=s3`, ignored otherwise. |
| `BLOB_S3_REGION` | none | Bucket region. Required when `BLOB_STORE=s3`, ignored otherwise. |
| `BLOB_S3_BUCKET` | none | Bucket name. The bucket must already exist. Required when `BLOB_STORE=s3`, ignored otherwise. |
| `BLOB_S3_ACCESS_KEY_ID` | none | Access key ID for the bucket. Required when `BLOB_STORE=s3`, ignored otherwise. |
| `BLOB_S3_SECRET_ACCESS_KEY` | none | Secret access key for the bucket. Never logged or included in errors. Required when `BLOB_STORE=s3`, ignored otherwise. In `s3` mode, startup fails naming every `BLOB_S3_*` variable that is unset. |
| `LISTEN_ADDR` | `:8091` | HTTP bind address. Required in production. |
| `BRIDGE_HOSTNAME` | `localhost` | Public domain of the bridge. Bridged handles and the PDS endpoint in minted DID documents are built from it. Required in production. |
| `BRIDGE_SCHEME` | `https` | Scheme of the bridge's own ActivityPub URLs (actor ids, inbox, activity ids). `http` exists for the local e2e stack and is refused in production. |
| `PLC_DIRECTORY_URL` | `http://localhost:3002` | did:plc directory. The dev default is the local PLC from `make plc-up`. Production uses `https://plc.directory`. Required in production. |
| `BRIDGE_KEK` | fixed public dev key | 32-byte key-encryption key, as 64 hex characters or base64. Seals per-actor signing keys and the escrow rotation key at rest (AES-256-GCM). Required in production. |
| `BRIDGE_KEK_PREVIOUS` | unset | The old KEK during a rotation, same encodings. Must decode to a different key than `BRIDGE_KEK`. See the note below. |
| `BRIDGE_SERVICE_DID` | unset | Pre-provisioned DID for the bridge's own service actor. When unset, the bridge uses `did:web:<BRIDGE_HOSTNAME>` and serves it at `/.well-known/did.json`; nothing is registered with PLC. |
| `COVES_LABELER_DID` | unset (label consumer off) | DID of the Coves labeler (the Coves instance DID, for example `did:web:coves.social`) whose `com.atproto.label.subscribeLabels` stream Tidepool follows. Its `#atproto_label` key and `#atproto_labeler` endpoint are read from its DID document: `did:plc` through `PLC_DIRECTORY_URL`, `did:web` over HTTPS. Every label is checked against that key and DID and stored. A `!takedown` on a bridged record withholds the record's blobs; on a bridged person's DID it withholds every blob the DID owns and holds native replies beneath that account's content; on a bridged community's DID it withholds the community's record blobs, unfollows the community (`Undo{Follow}`), answers 409 to `POST /admin/communities` and backfill for it, and after the negation re-follows it when it was followed and runs a restore reconcile that fetches each kept object from its origin and deletes the record on a 404. On native Coves content the bridge delivered, a record, account or community `!takedown` sends a `Delete` as the author and an `Undo{Delete}` on negation; an account label also pauses the persona and holds its queued deliveries. A negation lifts the label's withholds except those an author delete kept (`label-takedown-author-deleted`). See "Coves instance takedowns" in [PROTOCOL.md](PROTOCOL.md#coves-instance-takedowns). With `NATIVE_COMMUNITY_FEDERATION_ENABLED` on, it is also the audience (`<DID>#atproto_labeler`) of the service-auth tokens remote reports are filed with (falling back to `COVES_INSTANCE_DID` when unset); see "Remote reports in hosted Groups" in [PROTOCOL.md](PROTOCOL.md#remote-reports-in-hosted-groups). A value that is not a DID fails boot. |
| `AP_USER_ORIGIN` | `http://localhost:8091` | Origin that Coves users' ActivityPub actors live under, for example `https://coves.social`. Must be `https` in production. Its host must not be `BRIDGE_HOSTNAME` or a subdomain of it. Required in production. |
| `AP_HOST_FALLTHROUGH_DEV` | on in development, off in production | Sends requests with an unknown `Host` to the bridge instead of answering 421. Refused in production. |
| `ADMIN_TOKEN` | `dev-admin-token` | Bearer token for the `/admin` API. Required in production. |
| `USER_AGENT` | `tidepool/0.1 (Coves bridge; +https://<BRIDGE_HOSTNAME>)` | User agent for bridge traffic: signed fetches, media, relay `requestCrawl`, PLC. Deliveries sent as Coves users always use `coves/0.1 (+<AP_USER_ORIGIN>)`, and this setting does not change that. |
| `ALLOW_PRIVATE_FETCH` | off | Dev only. Turns off the SSRF egress guard for ActivityPub fetches and PLC requests so localhost targets work, and lets the Coves label consumer accept a plain-http `#atproto_labeler` endpoint. Refused in production. |

`AP_USER_ORIGIN` is written into every `actor_id` minted under it. Changing it
later does not move existing actors, because serving reads the stored row.
Pick the final value before the first Coves user federates.

To rotate the KEK, set the old key as `BRIDGE_KEK_PREVIOUS` and the new one as
`BRIDGE_KEK`. While both are set, sealed material opens under either key and
new material is sealed only under `BRIDGE_KEK`. Run `tidepool rotate-kek` to
re-seal every blob under `BRIDGE_KEK`, then unset `BRIDGE_KEK_PREVIOUS`. The
runbook is [DEPLOY.md](DEPLOY.md) §6.

## DNS and handles

| Variable | Default | What it does |
|---|---|---|
| `HANDLE_ZONE_ROOT` | `ap.<BRIDGE_HOSTNAME>` | DNS zone for new-format bridged handles. Must be a valid hostname strictly under `BRIDGE_HOSTNAME`. |
| `DNS_LISTEN` | empty (DNS off) | UDP and TCP listen address for the built-in DNS server, for example `:53`. Serves the handle zone and per-instance subzones (TXT, SOA, NS, A, AAAA). Zone transfers are refused. When set, `BRIDGE_HOSTNAME` must be a domain name with no port. |
| `DNS_UDP_RESPONSE_RATE` | `200` | UDP responses per second per client IPv4 /24 or IPv6 /56. Over the limit, every second suppressed response is an empty truncated reply and the rest are dropped. TCP is not limited. |
| `DNS_PUBLIC_IPV4` | unset | IPv4 address returned in A answers. Required when `DNS_LISTEN` is set. |
| `DNS_PUBLIC_IPV6` | unset | IPv6 address returned in AAAA answers. Optional. |
| `DNS_NAMESERVERS` | `ns1.<BRIDGE_HOSTNAME>,ns2.<BRIDGE_HOSTNAME>` | Comma-separated nameserver hostnames for apex NS answers. The first is the SOA primary. |
| `CLOUDFLARE_API_TOKEN` | empty (delegation off) | Cloudflare API token with DNS edit rights on the zone. Turns on NS delegation, described below. Requires `DNS_LISTEN`, `CLOUDFLARE_ZONE_ID` and `DELEGATION_MAX_NS_RECORDS`. |
| `CLOUDFLARE_ZONE_ID` | unset | Zone ID of the Cloudflare zone holding `BRIDGE_HOSTNAME`. Required when `CLOUDFLARE_API_TOKEN` is set. |
| `DELEGATION_MAX_NS_RECORDS` | unset | Ceiling on NS records pointing at the configured nameservers in the zone. Required when `CLOUDFLARE_API_TOKEN` is set. Use 3,000 on Cloudflare Pro and 150 on Free. |

`DNS_PUBLIC_IPV4`, `DNS_PUBLIC_IPV6` and `DNS_NAMESERVERS` are read only when
`DNS_LISTEN` is set. `DELEGATION_MAX_NS_RECORDS` is read only when
`CLOUDFLARE_API_TOKEN` is set.

Delegation runs one pass at startup and one every 15 minutes. Each pass creates
`<label>.<BRIDGE_HOSTNAME> NS <first DNS_NAMESERVERS entry>` records, oldest
qualified label first. Creation is capped at 20 records per rolling hour across
the whole zone, counted from Cloudflare's `created_on`. A pass also stops at
`DELEGATION_MAX_NS_RECORDS`. Labels it skips wait for a later pass.

## Ingest and rate limits

| Variable | Default | What it does |
|---|---|---|
| `INGEST_WORKERS` | `4` | Inbox queue worker count. |
| `INGEST_PARK_DELAY` | `2m` | How long an inbox event held back by the mint rate limit, a PLC 429 or a blob store outage waits before its next try, plus up to a quarter more as jitter. Parked events use no retry attempts. An event whose fetch was answered 429 or refused by a peer's stored 429 hold waits until the hold ends instead, and announced content leaves the queue as a deferred item due then; an Announce of a bare IRI under a hold ending within this delay waits too, rather than being deferred (see [PROTOCOL.md](PROTOCOL.md#requests-to-peer-hosts)). |
| `BACKFILL_MAX_POSTS` | `100` | Posts materialized per community backfill run. |
| `BACKFILL_DEFERRED_RETRY_INTERVAL` | `1h` | How often backfill retries items it skipped because their host was unreachable, and inbox posts and comments deferred out of the queue. Each item is retried 1h, 6h, 24h, 72h, 1 week, 2 weeks, 30 days and 90 days after its skip, and dropped after the 90-day attempt. A successful fetch from its host that ends the host's host-gone streak makes it due, so it runs at the next sweep. The sweep also runs at startup. |
| `BACKFILL_DEFERRED_RETRY_BATCH` | `50` | Most deferred items retried per sweep, and at most 20 per host. The rest wait for the next one. |
| `PLC_WRITES_PER_MINUTE` | `5` | PLC mint POSTs (new DIDs) per minute, with a burst of 1, and handle-update POSTs too while `PLC_UPDATES_PER_MINUTE` is unset. Unseen authors in delivered content trigger mints, and PLC registrations are permanent. Any positive integer. See the note below. |
| `PLC_UPDATES_PER_MINUTE` | unset | PLC handle-update POSTs per minute (the rename job), with a burst of 1. Unset, updates share the `PLC_WRITES_PER_MINUTE` budget with mints, and a 429 on either pauses both. Set, updates get a separate budget at this pace. Updates send `If-Match: *`, which plc.directory limits per IP more generously than creates ([announcement](https://discourse.atmosphere.community/t/plc-directory-and-rate-limits/1506)), though the announcement also describes per-identifier limits that this budget does not track; no number is published, so start near 30 and raise it if no 429s are logged. Any positive integer. |
| `SEED_COUNTS_FROM_API` | on | Seeds backfilled posts' vote counts from the community's host. A Lemmy host is asked through its public API: `/api/v3/post` for its own posts and anonymous `/api/v3/resolve_object` for posts from other instances. A PieFed or PyLova host (nodeinfo software `piefed`) is asked anonymous `/api/alpha/resolve_object` for every post. Hosts running other known software are skipped. Never queries the post's own host. Set `0` to turn off. `tidepool reseed-counts` (`DEPLOY.md`) re-seeds posts already bridged. |
| `MAX_BLOB_BYTES` | `5242880` (5 MiB) | Largest media file (avatar, banner, post image, link thumbnail) the materializer stores. Lexicon slots set tighter limits of their own, for example 1 MB for avatars. A still image over its slot's limit is shrunk and re-encoded as JPEG or PNG until it fits; an animated one is dropped. Never truncated. |
| `MAX_MEDIA_DOWNLOAD_BYTES` | `26214400` (25 MiB) | Largest remote media file the materializer downloads, before any shrinking to fit `MAX_BLOB_BYTES`. Larger files are dropped. Any positive integer. |
| `PROFILE_REFRESH_TTL` | `24h` | How old a bridged actor's profile may get before it is fetched again. `Update{Person}` and `Update{Group}` refresh it immediately. The TTL catches what Lemmy does not federate, such as bio edits and the `#nobridge` marker. |
| `TRUSTED_PROXY_CIDRS` | unset | Comma-separated CIDR prefixes of reverse proxies whose `X-Real-IP` header names the client for the per-IP limits on `POST /inbox`, the tombstone confirmations, the `com.atproto.sync.*` endpoints and `getVoteAggregates`. Unset trusts nobody, and every limit keys on the TCP peer. Set it to the Docker network Caddy sits on so the limits key on the address Caddy reports. Never include a network a client can connect from directly, or that client can choose its own rate-limit key. `X-Forwarded-For` is never read. An invalid entry stops startup. |
| `INBOX_IP_RATE_PER_SECOND` / `INBOX_IP_RATE_BURST` | `50` / `200` | Per-client-IP limit on `POST /inbox`. Refusals are 503, which federation queues retry. |
| `INBOX_SIGNER_RATE_PER_SECOND` / `INBOX_SIGNER_RATE_BURST` | `20` / `100` | Per-verified-signer limit on `POST /inbox`. |
| `INBOX_TOMBSTONE_CONFIRMS_PER_MINUTE` / `INBOX_TOMBSTONE_CONFIRM_BURST` | `6` / `10` | Per-IP limit on the unauthenticated path that confirms a tombstoned actor's self-delete. Each request costs an outbound fetch and database writes. Over the limit the delivery gets 503 so the sender retries the deletion. |
| `SYNC_RATE_PER_SECOND` / `SYNC_RATE_BURST` | `25` / `200` | Per-client-IP limit on the public `com.atproto.sync.*` endpoints. Refusals are 429. `_health` is exempt. |
| `SYNC_MAX_SUBSCRIBERS` | `100` | Maximum concurrent `subscribeRepos` connections. |
| `SYNC_MAX_SUBSCRIBERS_PER_IP` | `4` | Maximum concurrent `subscribeRepos` connections from one client IP, keyed the same way as the other per-IP limits (see `TRUSTED_PROXY_CIDRS`). |
| `RELAY_HOSTS` | unset | Comma-separated relays sent `com.atproto.sync.requestCrawl` at startup, each retried for a bounded time. In development the request is logged and not sent unless `ALLOW_DEV_REQUEST_CRAWL` is on. |
| `ALLOW_DEV_REQUEST_CRAWL` | off | Dev only. Sends `requestCrawl` to `RELAY_HOSTS` in development, for the e2e stack's local relay. Refused in production, which always sends. |
| `FOLLOW_LIST_PATH` | unset | Path to the declarative follow list. See [ADMIN_API.md](ADMIN_API.md#declarative-follow-list-follow_list_path). Its `instances` key names a whole instance; see [Instance entries](ADMIN_API.md#instance-entries). When unset, the `/admin` API is the only way to manage subscriptions, and the outbound host and community switches are empty. |
| `FOLLOW_LIST_INTERVAL` | `15m` | How often the follow-list reconciler runs. |

`PLC_WRITES_PER_MINUTE` replaces `MINT_RATE_PER_MINUTE`, `MINT_BURST` and
`HANDLE_MIGRATION_RATE`, which are no longer read. Every PLC POST, retries
included, goes through one budget while `PLC_UPDATES_PER_MINUTE` is unset, and
any PLC 429 pauses all writes. With it set, handle-update POSTs get a second
budget, and a 429 pauses only the writes of its own kind (a 429 on an update's
`/log/last` read counts as an update). The pause lasts `Retry-After`,
or for 1 hour if it is missing or invalid. The pause is not persisted across
restarts. An inbox event refused a mint, or stopped by a PLC 429, waits
`INGEST_PARK_DELAY` (default 2 minutes) plus jitter and retries without using a
retry attempt. Every other failing event
is retried and, after 3 attempts (down from 5), poisoned, except a community's
Announce of a post or comment: that content is deferred to the backfill retry
system, on its first failure when its host looks gone, else after its third. An
announced post or comment whose host is up but answers its URL with a web page
instead of ActivityPub is skipped. See [HANDLE_SCHEME.md](HANDLE_SCHEME.md).

## Outbound federation

Outbound federation sends native Coves users' opt-outs, profiles, posts,
comments and votes to ActivityPub peers. Delivery runs only when
`CONSUMER_ENABLED` is on and `OUTBOUND_WORKERS` is above 0. There is no
`OUTBOUND_ENABLED` variable.

| Variable | Default | What it does |
|---|---|---|
| `CONSUMER_ENABLED` | off | Starts the Jetstream consumer. It writes durable outbound state: queued deliveries, community-signed acceptances for postv2 posts, and opt-out and account-deletion purges at peers. Also enables `POST /admin/actors/purge` and the `/admin/admissions` routes. Requires `JETSTREAM_URL`. |
| `JETSTREAM_URL` | unset | Self-hosted Jetstream to subscribe to (`ws://` or `wss://`). Validated whenever set, so it can be staged before `CONSUMER_ENABLED` and a typo fails at boot. |
| `COVES_MEDIA_BASE_URL` | unset | Origin of the Coves image proxy. Gallery images placed by `#image` facets federate as `<base>/img/content_full/plain/<did>/<cid>`. The delivery worker holds a Create or Update carrying such URLs (parked as `media_pending`, probed every 10 seconds, at most 2 minutes from the delivery's creation) until the proxy answers 2xx for each. Required when `CONSUMER_ENABLED` is on. Must be a bare origin (no path, query, userinfo or fragment); outside development it must be `https://`. A trailing slash is dropped. |
| `OUTBOUND_WORKERS` | `0` | Number of delivery workers. With the consumer on and this at `0`, deliveries queue up and nothing is sent, held, cancelled, restored or probed; this emergency stop moves no hosted-Group host outage clock (only delivery attempts do). Raising it sends the whole backlog right away. |
| `OUTBOUND_HOST_CONCURRENCY` | `2` | Most delivery POSTs open to one host at once: hosted-Group fan-out, legacy bridged deliveries and the service actor's `Follow` and `Undo{Follow}` together. A positive integer. It caps the service actor's `Follow` and `Undo{Follow}` whatever the consumer settings. See [PROTOCOL.md](PROTOCOL.md#group-fan-out-pacing) and [PROTOCOL.md](PROTOCOL.md#requests-to-peer-hosts). |
| `OUTBOUND_HOST_RATE` | `10` | Delivery POSTs a second to one host, with no burst: hosted-Group fan-out, legacy bridged deliveries and the service actor's `Follow` and `Undo{Follow}` share the one pace. A finite number whose interval, 1/rate, lies between 1ns and 1 hour: a rate from 1/3600 to 1e9 a second; any other value stops startup. It paces the service actor's `Follow` and `Undo{Follow}` whatever the consumer settings. On a host with a follow-list `requests_per_second` override, deliveries share that override's one schedule (burst 1) with the host's fetches instead. A worker delivery the cap or pace refuses goes back to the queue without using an attempt; it waits for its slot in place instead only when the slot is at most one pace interval away and the wait fits in its claim's lease less one request timeout (30 seconds). Any delivery answered 429 holds every delivery to that host, the worker's and the service actor's; the hold is stored and survives a restart. A worker delivery's 429 holds the host for the peer's `Retry-After` or the worker's backoff, whichever is longer, at most an hour; a `Follow` or `Undo{Follow}` answered 429 holds it for its `Retry-After` directly, at most an hour, or 30 seconds with none. A hosted-Group 429 never counts as a failure; a legacy 429 uses an attempt. The worker's delivery capping and pacing and dead-follower shedding apply only with `CONSUMER_ENABLED` on, `OUTBOUND_WORKERS` above `0` and `OUTBOUND_DISABLED` off; otherwise Group fan-out writes every delivery pending and drops no host. A host is dead after 72 hours of accumulated delivery failures (at most 2 hours counted per gap between failures); its deliveries are held, the ones that are not removals, author deletes, bans or roster changes cancelled once held 30 days (counted from the host's last accepted delivery when that is later than the hold) and a delivery failure or failed probe at or after that confirms the host still dead (time stopped never cancels one). A dead host with held deliveries is probed by nodeinfo 72 hours, 1 week, 2 weeks and 1 month after its drop, then monthly; an accepted delivery, a verified inbound activity or an answered probe restores it with no operator action. The probe also needs `NATIVE_COMMUNITY_FEDERATION_ENABLED` on. The intervals and the 30 days are constants, not settings. See [PROTOCOL.md](PROTOCOL.md#group-delivery-retry-outage-and-settle) and [PROTOCOL.md](PROTOCOL.md#dead-follower-shedding). |
| `OUTBOUND_DISABLED` | off | Global delivery kill switch, an emergency stop. Workers claim nothing: deliveries stay `pending` and resume when the switch is cleared. Nothing is cancelled, held, restored, probed or swept while it is on, and no hosted-Group host outage clock moves. |
| `OUTBOUND_DISABLED_ACTORS` | empty | Comma-separated actor DIDs to park. Exact match. A listed moderator's moderation Announces (removal, ban, roster) are not parked: they go out as the service Person (`@moderation`), and new ones are built for it. |
| `OUTBOUND_DRY_RUN` | off | Logs each claimed delivery and sends nothing. The worker parks before signing, so deliveries resume when the flag is cleared. |
| `NATIVE_COMMUNITY_FEDERATION_ENABLED` | off | The one global switch for native community federation. Sends only with `CONSUMER_ENABLED` on and `OUTBOUND_WORKERS` above `0`: the delivery worker, the follower host probe and record fan-out run only inside the consumer. Without either, boot logs a WARN and starts, since both are emergency stops: with workers at `0` Group deliveries (Accepts included) queue, and with the consumer off Follows of hosted Groups wait in the inbox queue, attempt-neutral, until the consumer is back. Only `CONSUMER_ENABLED=false` holds Follows back: with `OUTBOUND_WORKERS=0` or `OUTBOUND_DISABLED=true` a Follow of a hosted Group is admitted, and its Accept queues and goes out in order, before the Group's later work to that follower, once workers return or the switch clears. On, start mints the service moderation Person (`@moderation@<user origin host>`), and public communities hosted by `COVES_INSTANCE_DID` are served as Groups (see [PROTOCOL.md](PROTOCOL.md#hosted-community-groups)). If a persona already holds that name, start logs the refusal at ERROR and continues without it. Switching it off stops serving the service Person (WebFinger and actor document) but keeps its row and key; switching it on again serves the same actor and key. While it is off after having been on, community removals, author deletes (native, remote authors' `Delete` and `Delete{Person}`, and a remote author's site ban with `removeData`), native vote withdrawals, label and account-status takedowns and their lifts are applied and recorded unsent, removed and deleted subjects are not served, and an inbound `Undo{Follow}` removes the follower; the owed-transition retry sends what was recorded once the switch is back on. Native acceptances, creates and edits (vote casts included) consumed while it is off are skipped and not replayed. Community ban, roster and profile records consumed while it is off are skipped too: at switch-on the start reconcile reloads each Group's ban mirror and roster and announces a changed profile (`Update{Group}`), but the `Block`, `Undo{Block}`, `Add` and `Remove` those records would have sent are not sent. |
| `COVES_APPVIEW_URL` | unset | The Coves AppView hosted communities, their rosters and subscriber counts are read from, and remote reports are filed on (`com.atproto.moderation.createReport`). Must be `https://`; `http://` is accepted only when `ENVIRONMENT=development`. Required when `NATIVE_COMMUNITY_FEDERATION_ENABLED` is on. |
| `COVES_INSTANCE_DID` | unset | The DID a community's `hostedBy` must equal for it to federate here as a Group. Required when `NATIVE_COMMUNITY_FEDERATION_ENABLED` is on. |
| `HOSTED_COMMUNITY_SUBSCRIBER_REFRESH_INTERVAL` | `5m` | How often each hosted community's Coves subscriber count (the Group's followers `totalItems`) is read again, how often communities a reconcile missed are retried, and how often queued community account checks (an `#account` frame for a hosted community's repo, queued whatever `NATIVE_COMMUNITY_FEDERATION_ENABLED`) are drained: each tick asks those communities' PDSes whether the account was deleted. AppView reads are paced (at most 80 a minute); a reconcile or refresh read retries a 429 for up to 70s. A Go duration. |
| `PER_HOST_IDENTITY_MINTS_PER_HOUR` | `20` | Most Tidepool identities minted for remote followers and reporters (`Flag` senders) of hosted Groups from one sending host in an hour, one count shared by both (a host's hour counts from its first such mint). A follower over the cap stays `pending` and is minted by a later sweep; a reporter's `Flag` over it is parked and retried. Must be positive. |
| `FLAGS_PER_HOST_PER_MINUTE` | `30` | Most `Flag`s (reports) of hosted Groups' subjects one sending host may deliver to the Coves inbox in a minute. A `Flag` over the limit is answered 202 at the door, dropped and counted `flag_rate_limited` in `tidepool_direct_delivery_refusals`; no `429` is sent. Must be positive. |
| `FOLLOWER_SUBSCRIPTION_SWEEP_INTERVAL` | `1m` | How often the follower subscription sweep runs. It finishes removals left to it (deleting a removed follower's subscription record, then its row), even with `NATIVE_COMMUNITY_FEDERATION_ENABLED` off; with the switch on it also deletes the records of subscribed followers who no longer consent and retries `pending` followers, at most 50 follower mints and about 2 minutes per pass, resuming where the last pass stopped. A Go duration; must be positive. |
| `ADMISSION_MAX_PER_AUTHOR_PER_COMMUNITY` | `50` | Most posts one native author may have accepted into one bridged community. Tidepool signs the community's acceptance, so this caps what it vouches for. `0` means no limit. |

Notes on the kill switches and dry run:

- The host and community switches are in the follow-list file, as
  `outbound_disabled_hosts` and `outbound_disabled_communities`. See
  [ADMIN_API.md](ADMIN_API.md#declarative-follow-list-follow_list_path). A
  change applies at the next sweep, or at once with
  `POST /admin/communities/reconcile`, with no restart. A change to any
  variable in the table above needs a restart.
- `OUTBOUND_DISABLED_HOSTS` and `OUTBOUND_DISABLED_COMMUNITIES` no longer set
  any switch. When either is non-empty, boot logs a warning that names the
  variable and continues. Move its entries to the file.
- A park does not use up a retry attempt and never poisons or cancels a
  delivery. No `redrive` is needed afterward.
- While a host, community or actor switch, or dry run, is engaged and
  workers are running, each affected ordering key's head delivery is claimed
  and parked again about every 5 seconds. That is a steady stream of
  database writes. `OUTBOUND_DISABLED` claims nothing. To stop all delivery,
  `OUTBOUND_WORKERS=0` is cheapest, because no worker is built. It works with
  `NATIVE_COMMUNITY_FEDERATION_ENABLED` on too: boot logs a WARN and Group
  deliveries queue until workers return. Follows of hosted Groups are still
  admitted under either stop; their Accepts queue and drain in order.
- The switches and dry run have no effect while `OUTBOUND_WORKERS=0`.
- There is no allowlist. To canary one community, disable every other
  community.
- Dry run does not test the translator. Translation happens when a delivery is
  queued, inside the consumer, and the worker sends the stored payload as is.
  The translator has already run on everything once `CONSUMER_ENABLED` is on.
- Do not use `redrive` to resume after a dry run. It matches only `poisoned`
  rows, and an unscoped `{"all":true}` redrive would replay unrelated poisoned
  deliveries.

See [DEPLOY.md](DEPLOY.md) §2 for how these flags fit together and §5 for the rollout order.

## Bridged vote records

By default, inbound fediverse votes stay in bridge-side tallies (`bridgedStats`
and `getVoteAggregates`). When enabled, verified votes by bridged users who
already have a repo become `social.coves.feed.vote` records in that repo
([PLAN.md](PLAN.md) decision 21).

| Variable | Default | What it does |
|---|---|---|
| `BRIDGED_VOTE_RECORDS` | `off` | `off`, `up` (upvotes only), or `both` (upvotes and downvotes). Any other value stops startup. `off` stops writing new vote records while still draining owed deletes. |
| `BRIDGED_VOTE_RECORDS_DRY_RUN` | off | Logs eligible vote records without writing them. Dry-run does not run origin verification, so it previews only votes already verified or vouched. |
| `BRIDGED_VOTE_RECORDS_INTERVAL` | `1m` | How often the record-writer and origin-verification sweeps run. |
| `BRIDGED_VOTE_RECORDS_BATCH` | `20` | Most eligible voters synced per record-writer sweep. |
| `BRIDGED_VOTE_VERIFY_HOST_RPS` | `1` | Per-voter-host origin-verification fetch rate (requests per second, positive float). |
| `BRIDGED_VOTE_VERIFY_GLOBAL_RPS` | `5` | Global origin-verification fetch rate across all hosts (requests per second, positive float). |
| `BRIDGED_VOTE_VERIFY_WINDOW` | `144h` | Maximum age of an unchecked vote eligible for origin verification. Must be strictly under `168h` (Lemmy prunes sent activities at 7 days); older votes stay in the aggregate. |
| `BRIDGED_VOTE_VERIFY_BATCH` | `300` | Most unchecked or retryable votes read per verification sweep. |

## Retention and tuning

| Variable | Default | What it does |
|---|---|---|
| `FIREHOSE_RETENTION` | `72h` | How long `firehose_events` rows are kept for `subscribeRepos` cursor replay. Pruned hourly. |
| `TOMBSTONE_RETENTION` | `720h` | How long `ap_tombstones` markers are kept. They stop a Create that arrives after its Delete from recreating the object. Pruned hourly. |
| `VOTE_EVENT_RETENTION` | `2160h` | How long undone (superseded or retracted) `vote_events` rows are kept. Live rows are the counts and are never pruned. |
| `BLOCKS_GC_RETENTION` | `72h` | How long unreachable repo blocks are kept before the 6-hourly GC sweep deletes them. Keep it far above the sweep's run time and any clock skew between the app and the database. See the note below. |
| `MST_CACHE_SIZE` | `512` | Number of repos held as decoded MST trees in memory. Memory use grows with the size of the cached repos. Lower it when bridging many very large communities. |
| `STATS_REFRESH_INTERVAL` | `30s` | How often bridged vote counts are written onto post and comment records (the `bridgedStats` field). Votes on one subject within an interval become one record update. Longer means staler counts and fewer firehose events. |
| `STATS_REFRESH_BATCH` | `200` | Most vote aggregates processed per refresh. The rest wait for the next one. Keeps one refresh from holding the commit lock for too long. |
| `COMMUNITY_STATS_INTERVAL` | `10m` | How often the community stats writer runs. Each pass commits the `social.coves.community.bridgedStats/self` record of communities whose observed origin counts are due under the write rule below. A Go duration; must be positive. |
| `COMMUNITY_STATS_READ_INTERVAL` | `1h` | How often the single-community reader runs; the first pass runs one interval after startup. Each pass reads, with one community-API request through the host gate, every bridged community with `consent_state = 'ok'` and a live profile that has no observation and no failed read in the last 24 hours, so each community is read at most once a day however short the interval; each community is rechecked just before its read, so one the follow-list listing observed during the pass is skipped. After a host-gate refusal, a 429, any 5xx, or a transport failure (timeout, refused connection, DNS or TLS error), the host is skipped for the rest of the pass; the attempt is stored for the one community it tried, except after a gate refusal, which stores none. The nodeinfo lookup that picks a host's API is not gated (host-gate stage two, chunk 6). A Go duration; must be positive. |
| `COMMUNITY_STATS_BATCH` | `500` | Most community stats records written per pass, never-written communities first, then the oldest writes. Must be positive. |
| `COMMUNITY_STATS_MIN_DELTA` | `5` | Smallest subscriber change, up or down, that rewrites a record after `COMMUNITY_STATS_MIN_AGE`. Must be positive. |
| `COMMUNITY_STATS_MIN_PERCENT` | `2` | The subscriber change must also be at least this percent of the written subscriber count. Must be positive. |
| `COMMUNITY_STATS_MIN_AGE` | `24h` | How old a record must be before a subscriber change rewrites it. A Go duration; must be positive. |
| `COMMUNITY_STATS_MAX_AGE` | `168h` | How old a record must be before any changed count (posts, comments, monthly active users, a small subscriber drift) rewrites it. A record whose counts do not change is never rewritten. A Go duration; must be positive. |
| `DIVERGENCE_INTERVAL` | `15m` | How often the reconciliation sweep compares atproto state with outbound state and updates the `tidepool_divergence_*` gauges. The sweep always runs, once at startup and then on this interval. It only reports and never repairs. `GET /admin/divergence` runs one on demand. |
| `DIVERGENCE_ACCEPTANCE_STALE_AFTER` | `12h` | How long a pending delivery may wait before the sweep reports its acceptance as stale. Shorter flags every in-flight post. Longer hides a queue that stopped hours ago. |

`BLOCKS_GC_RETENTION`: the retention window also protects a block that a
concurrent commit makes reachable again. The cutoff uses the app clock while
the commit's `created_at` refresh uses the database clock, so the window must
exceed clock skew plus the gap between the sweep selecting and deleting blocks.
See `internal/repo/gc.go`.

`DIVERGENCE_ACCEPTANCE_STALE_AFTER`: a failing bridged delivery is poisoned
after 8 attempts with backoff starting at 30 seconds and doubling, about 63
minutes in all. 12 hours sits well past that. Hosted-Group deliveries settle
on counted failures instead (see
[PROTOCOL.md](PROTOCOL.md#group-delivery-retry-outage-and-settle)) and can
stay pending far longer while their host is in an outage.
