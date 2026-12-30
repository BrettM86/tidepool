# Protocol surfaces

What Tidepool serves and accepts on each side of the bridge.

## ActivityPub surface (bridge origin)

The bridge origin (`BRIDGE_HOSTNAME`) serves:

| Route | Purpose |
|---|---|
| `POST /inbox`, `POST /actor/inbox` | Inbox for fediverse deliveries |
| `GET /actor` | The service actor document |
| `GET /`, `HEAD /` | The instance actor (type `Application`) |
| `GET /.well-known/webfinger` | WebFinger for the service actor |
| `GET /.well-known/nodeinfo`, `GET /nodeinfo/2.0` | nodeinfo 2.0 with `software.name: "tidepool"`, which is how remote servers and directories identify the bridge |

Lemmy resolves every peer's instance ("Site") actor at the origin apex. It
delivers send-to-all-instances activities, such as account deletions, only to
the inbox that document advertises. Without the instance actor, Lemmy skips
those activities without an error.

### What the inbox accepts

- Deliveries need a valid draft-cavage HTTP signature: rsa-sha256, a `Digest`
  header, and a `Date` within one hour.
- Posts, comments, edits and restores are materialized only from the
  subscribed community's own `Announce`. When the signer has no authority over
  an embedded object's id, the bridge re-fetches the object from its origin.
- Bare `Create` and `Update` of content are dropped and counted on
  `tidepool_content_bare_dropped`. This includes replies sent straight to a
  persona inbox and replies with no audience. Bare `Undo{Delete}` restores are
  dropped the same way.
- A bare `Update{Person|Service|Group}` only refreshes actors already bridged.
- Activities the bridge sent itself come back inside community `Announce`s.
  The bridge recognizes them as its own and drops them, so they are not
  duplicated, counted twice, or read as moderation.

### Post images

A bridged post's gallery (`social.coves.embed.images`, at most 8 images)
holds its image attachments and the inline markdown images of its body,
stored as blobs in the author's repo.

- Order (D5): the first image attachment, then the inline images in body
  order, then the remaining attachments, until 8 images.
- Each fetched inline image is placed with a
  `social.coves.richtext.facet#image` facet over its alt text, and its
  markdown alt becomes the image's `alt` (truncated as an attachment's is).
- An inline image that is not placed stays the link facet it was before:
  one that fails to fetch, one past the 8-image cap, one inside a spoiler
  (never fetched), and a second use of a URL already in the gallery (each
  URL is placed once, at its existing index; an inline use of an
  attachment's URL is placed at that attachment's index).
- Bounds (D6): image attachments are fetched as before, with no attempt cap
  and no time budget. At most 8 inline images are fetched per record,
  failures included, all within the direct media budget (45 seconds)
  counted from the first inline fetch; an inline image not fetched in time
  keeps the image the record holds for its source URL, or stays a link.
- A link post (`social.coves.embed.external`) with at least one fetched
  inline image becomes `social.coves.embed.imagesWithAttachment`: the inline
  images, with the external link (title and thumb) as its `attachment`. With
  no inline image fetched, the embed is unchanged.
- On an edit, an image attachment that fails to fetch transiently keeps the
  image the record holds for it, found by the D5 layout
  `[A0, inline-only images, A1..]`; an attachment whose URL is also used
  inline is found by its source URL instead. An inline image that fails to
  fetch transiently keeps the image the record holds for its source URL,
  placed at its new range, wherever the edit moved it. An inline image
  removed at origin (404, 401, 403, 410) becomes a link, even when another
  held URL served the same bytes; so does one the record holds no source
  URL for. When no attachment fetches or maps and the record keeps the
  images it holds, the inline images keep these decisions: one removed at
  origin is dropped, one carried keeps its placement, and a held inline
  image the edit spoilered or removed from the body is dropped.
- The record does not carry its images' source URLs, so Tidepool keeps them
  in `record_image_sources`: one row per (record, blob CID, source URL), so
  two URLs that served the same bytes each keep a row; the key holds the
  URL's sha256, so every image gets its row whatever the URL's length;
  replaced in the
  transaction of each commit that writes the record and cleared by the
  commit that deletes it, an actor scrub's included. Records written before the table have no rows
  and are not backfilled: their inline images are not carried forward.

### Comment images

A bridged comment's inline markdown images are fetched into the author's
repo and held in a `social.coves.embed.images` embed, placed with `#image`
facets as a post's are (spoilered images, failed fetches, images past the
8-image cap and repeated URLs stay links). A comment's attachments are not
fetched. At most 8 inline images are fetched per record, failures included,
within the 45-second direct media budget; one not fetched in time keeps the
image the comment holds for its source URL, or stays a link. The media is stored under the comment's at-uri, or
under no record while a community removal of the comment stands, so the
comment removal withhold covers it. A comment whose body is only an image
converts to its alt text (`image` when it has none) and is bridged. On an
edit, an inline image that fails to fetch transiently keeps the image the
comment holds for its source URL, as a post's does; one removed at origin
becomes a link.

### Moderation from Lemmy

Posts live in the author's repo as `community.postv2`. The community's repo
holds a `community.acceptance` while a post is visible, and a
`community.removal` once a moderator takes it down.

- A moderator `Delete` with a reason (`summary`) replaces the acceptance with
  a removal record in one commit. The author's post is not touched.
- `Undo{Delete}` from a moderator writes a fresh acceptance pinned to the
  post's current version.
- An author's own `Delete` (no `summary`) deletes the post and its
  acceptance, and writes no removal.
- A Lemmy post purge arrives as an announced moderator `Delete` and is handled
  as a removal.
- An announced `Lock` records that the thread is locked. Native replies to a
  locked post are not federated, because Lemmy rejects them.
- An announced `Block` from a community bans a native author from posting
  into it. With `removeData`, a ban of a bridged Lemmy user removes their
  earlier content from that community.
- A home instance's site ban of its own user with `removeData` arrives as a
  direct `Block` and removes that user's bridged content. Other direct
  `Block`s are ignored.
- `Add`, `Remove` and `Flag` are not translated.

## Consent policy (#nobridge / #nobot)

Tidepool follows the [Bridgy Fed](https://fed.brid.gy/docs#opt-out) opt-out
norms. The materializer enforces them and fails closed.

- An actor whose profile summary or hashtags contain `#nobridge` or `#nobot`
  is never bridged. No DID is minted, and each post or comment they write is
  dropped with the reason logged.
- If a bridged actor adds the marker, the bridge sees it on a profile `Update`
  or the next profile re-fetch. It deletes every record they authored, the
  blobs those records referenced, and their `vote_events` rows, and stops
  materializing new content. To restore bridging, Tidepool fetches the current
  profile from the origin, even for a signed `Update`. If the marker is gone,
  it restores consent and the profile on the same DID in one transaction.
  New content can bridge again; scrubbed posts and comments stay deleted. No
  `#account` frame is sent and the repo stays active. Each of their posts and
  comments a hosted Group holds is retracted as for an account deletion (see
  Remote author deletes outside the Group inbox), with
  `summary` `Author withdrew consent to bridging`.
- `Delete(Actor)` (account deletion upstream) deletes all their records, the
  blobs those records referenced, and
  their `vote_events` rows. The bridged repo is then tombstoned permanently:
  the sync surface reports `active: false` with status `deleted`, and an
  `#account{active:false, status:"deleted"}` frame goes out on the firehose
  so relays purge the repo too.
- An object `Delete` tombstones the mapped record. A `Delete` that arrives
  before its object is remembered in `ap_tombstones`, so a late or re-delivered
  `Create` cannot bring the content back. `Undo{Delete}` restores by
  re-fetching the object from its origin.
- Bridged profiles are labeled. Bios and descriptions end with a "bridged
  from … by Tidepool" line, and community profiles set `hostedBy` to the
  bridge's service DID.

## Sync surface (what relays and Jetstream consume)

Tidepool serves the `com.atproto.sync.*` XRPC endpoints a relay needs to use
it as a `subscribeRepos` upstream.

`GET /xrpc/com.atproto.sync.subscribeRepos` is a WebSocket:

- `?cursor=N` replays from the durable event log, then tails live.
- A cursor older than retention gets an `#info OutdatedCursor` frame first.
- Slow consumers are disconnected and resume by reconnecting with their last
  cursor.
- The stream carries `#commit` frames.
- `#identity` frames are sent when a bridged actor is minted (before its first
  `#commit`), when a handle is renamed, and when a rename is rolled back,
  including a PLC update reverted to the old handle partway through.
- `#account{active:false, status:"deleted"}` frames are sent on
  `Delete(Actor)`, after the delete commits, in the same durable log. Relays
  purge the repo on this frame. BigSky tombstones the account and drops it
  from its `listRepos`. `#nobridge` is reversible, so it sends no `#account`
  frame.

Other endpoints:

- `getRepo` (full CAR), `getLatestCommit`, `getRecord` (proof CAR), `getBlob`,
  `listRepos` (paginated), `getRepoStatus`.
- `com.atproto.repo.getRecord`, the JSON read that AppView reconcilers such as
  the Coves profile backfill use. `repo` accepts a DID or a bridged handle.
- `com.atproto.server.describeServer` and `/xrpc/_health`.
- `com.atproto.identity.resolveHandle` and `/.well-known/atproto-did`.
- `/.well-known/did.json`, the DID document for the bridge's own
  `did:web:<BRIDGE_HOSTNAME>` identity. Every bridged community profile names
  it in `hostedBy`, and consumers verify that claim here. It returns 404 when
  `BRIDGE_SERVICE_DID` is set to something other than a did:web.

Bridged handles also resolve over DNS when `DNS_LISTEN` is set: the bridge
answers `_atproto.<handle>` TXT queries itself. See
[HANDLE_SCHEME.md](HANDLE_SCHEME.md) and
[CONFIGURATION.md](CONFIGURATION.md#dns-and-handles).

Tombstoned repos report `RepoDeactivated` / `active: false` with status
`deleted`, and their content endpoints stop serving.

### Rate limits

- The sync surface has a per-client-IP token bucket
  (`SYNC_RATE_PER_SECOND`, `SYNC_RATE_BURST`). Over the limit returns 429
  `RateLimitExceeded`. `/xrpc/_health` is exempt so container healthchecks do
  not flap.
- `subscribeRepos` has a concurrent-subscriber cap (`SYNC_MAX_SUBSCRIBERS`) and a per-client-IP cap (`SYNC_MAX_SUBSCRIBERS_PER_IP`).
  Over the cap returns 429 `SubscriberLimitExceeded`.
- `POST /inbox` is limited per client IP and per verified signer. The branch
  that confirms a self-delete of a tombstoned actor has a much tighter per-IP
  cap. Inbox refusals return 503, because federation queues drop 4xx
  responses permanently and retry on server errors.

Every per-IP limiter keys on the client address from `X-Real-IP` when the
TCP peer is inside a prefix listed in `TRUSTED_PROXY_CIDRS`, and on the
connection's `RemoteAddr` otherwise. `X-Forwarded-For` is never read. With
`TRUSTED_PROXY_CIDRS` unset, a proxy in front of the bridge puts every client
in the proxy's single IP bucket, and the self-delete confirmation cap becomes
one global cap. [CONFIGURATION.md](CONFIGURATION.md) describes the setting.

### Requests to peer hosts

Every request the ActivityPub client makes (object, actor and collection
fetches, every redirect hop, media downloads, and the service actor's
`Follow` and `Undo{Follow}`) takes a turn from one per-host gate shared by the
whole process, and so does every POST the outbound worker sends (its Group
and legacy deliveries). The worker takes the turn for its POST; the client
call that sends it (`SendActivityAs`) takes none of its own. A host's budgets
are the same whichever part of Tidepool asks:

- Fetches share one bucket per host, 5 a second with a burst of 10, or the
  host's follow-list `requests_per_second` override when it is slower. At
  most 2 fetches are open to one host at once, and at most 1 of them
  background work (backfill, listing, deferred retries, the follow retrier),
  so an inbound fetch always has a slot. A delivery's signer-key fetch and the
  tombstoned self-delete confirmation go first, then the inbox queue's
  fetches, then background work.
- Deliveries (the outbound worker's Group and legacy deliveries and the
  service actor's `Follow` and `Undo{Follow}`) share one pace of
  `OUTBOUND_HOST_RATE` with no burst and at most `OUTBOUND_HOST_CONCURRENCY`
  open to one host. On a host with a follow-list `requests_per_second`
  override, every request, deliveries included, shares the override's one
  schedule (burst 1) with the host's fetches.

A peer's 429 sets a hold on its host, stored on its `instances` row so it
outlives a restart. A media host with no row keeps the hold in memory only.
A fetch 429 holds every fetch to the host for its `Retry-After`, at most an
hour; with no `Retry-After` the hold is 1 minute, doubling with each
consecutive fetch 429 up to an hour, and an answered fetch resets the
doubling. A 429 on any delivery holds every delivery to that host, the
worker's and the service actor's. A `Follow` or `Undo{Follow}` answered 429
holds the host for its `Retry-After`, at most an hour, or 30 seconds with
none. A worker's Group delivery answered 429 holds the host until the time
the worker retries that delivery; a legacy delivery answered 429 holds it for
the longer of `Retry-After` and the delivery's backoff, at most an hour,
while the delivery itself retries after its backoff and is poisoned at its
attempt cap (8). A legacy delivery's re-resolved inbox (after a 404 or 410)
answered 429 holds that host the same way, but the delivery is poisoned
`inbox_gone` at once, except a vote `Undo`, which is retried (see "Group
fan-out pacing"). A fetch hold does not hold deliveries, and a delivery hold does
not hold fetches. A request the hold covers is not sent: it fails at once
with the time the hold ends.

A GET or media download answered 429 is not retried inside the call; a 5xx
answer to a GET still is. A `Follow` or `Undo{Follow}` waits out a delivery
hold that ends before its send deadline and then sends, within its usual
attempts; a hold that ends later fails the send at once. What the callers
do with a held host:

- The inbox answers 503 when a held host refuses the signer-key fetch, as
  for any key fetch that fails for now. That includes the refresh after a
  signature fails against the cached key (the signer rotated its key): a
  refresh the gate refused tested nothing, so it is not a signature failure
  (401).
- The inbox queue moves announced content whose fetch was answered 429 or
  refused by a hold to the deferred items, due when the hold ends, and marks
  the event processed, so the community's later events go on. Any other
  event (a vote, delete or undo), and content the deferral refuses or cannot
  write, is parked until the hold ends. Neither spends an attempt, and a
  parked event is never poisoned for a hold.
- An Announce whose object is a bare IRI cannot be known to be content until
  the fetch the hold refused. When the hold ends within the queue's park
  delay (`INGEST_PARK_DELAY`, default 2 minutes) it is parked like a
  non-content event, so a short hold loses nothing. Under a longer hold it is
  deferred as content, so the community's line keeps moving; if the deferred
  retry then finds a vote, `Delete` or `Undo` rather than content, that
  activity is dropped. This is an accepted limitation of long holds.
- The follow retrier gives a claim's attempt back when its Group fetch was
  answered 429 or refused by a hold, or when a hold refused its `Follow` or `Undo{Follow}` before it was sent,
  so a hold cannot use up the five attempts and the next claim repeats the
  same step. An unsent `Undo{Follow}`'s refund also puts back the
  outstanding `Follow` id it cleared before sending, so a delayed `Accept` or
  `Reject` of that `Follow` still matches. A `Follow` or `Undo{Follow}` the
  peer answered 429 was sent and spends its attempt.
- A deferred item's retry that a hold refuses, on its own origin or on a
  host it fetches while landing, counts the attempt and moves to its next
  retry step, as an HTTP 429 does. A hold never marks a host gone.
- The vote origin verifier defers a check whose fetch the gate refused
  before sending (a hold or a pacing wait): it stores no verdict and adds no backoff of its own, and the vote
  is checked again on a later sweep. A fetch the origin answered 429 was
  sent: the check counts the origin unavailable and backs off its host.

## Votes (aggregates and vote records)

By default, inbound fediverse votes do not become records (nothing may
strongRef a vote). Fediverse `Like`, `Dislike` and `Undo` activities update
aggregate counts kept by the bridge. The counts reach the AppView two ways.

The main path is the content record. Post and comment records carry an
optional `bridgedStats {upvotes, downvotes, asOf}` field. A debounced sweeper
(`STATS_REFRESH_INTERVAL`, `STATS_REFRESH_BATCH`) writes it as the
aggregates change, so the counts reach the AppView on the firehose it already
reads. Each subject gets at most one record update per sweep, so a burst of
votes becomes one event.

The second path is an XRPC the Coves AppView can poll, kept for legacy use and
debugging:

```
GET /xrpc/social.coves.bridge.getVoteAggregates?uris=at://…&uris=at://…
```

- `uris`: at-uris of bridged posts or comments, as repeated `uris` params
  (comma-separated values are also accepted). At most 100 per call; more
  returns `InvalidRequest`.
- Response: `{"aggregates":[{"uri","upvotes","downvotes","updatedAt"}]}` in
  request order. Unknown or never-voted uris are left out, which is not an
  error.
- Public, `Cache-Control: public, max-age=30`, rate limited per client IP.
  The client IP is `X-Real-IP` from a peer in `TRUSTED_PROXY_CIDRS`, otherwise
  `RemoteAddr`; see [CONFIGURATION.md](CONFIGURATION.md).

The contract is the lexicon at
[`lexicons/social/coves/bridge/getVoteAggregates.json`](../lexicons/social/coves/bridge/getVoteAggregates.json).
It is versioned by NSID: breaking changes ship under a new name.

Optional per-voter records ([PLAN.md](PLAN.md) decision 21): with
`BRIDGED_VOTE_RECORDS=up|both` (default `off`), a vote by a bridged user who
already has a repo is written as a `social.coves.feed.vote` record in that
repo and removed from the aggregate so Coves counts it natively. A vote
becomes a record only after Tidepool verifies it against the voter's own
instance (because the `Announce` signs only the community), except for
`community_vouched` PieFed and PyLova local-community votes (see
[PEER_SUPPORT.md](PEER_SUPPORT.md#piefed)). Votes older than
`BRIDGED_VOTE_VERIFY_WINDOW` (default `144h`, strictly under `168h`) are not
verified and stay in the aggregate. See
[CONFIGURATION.md](CONFIGURATION.md#bridged-vote-records) for the pacing and
batch settings.

How votes are counted:

- Counts reflect each voter's latest state. Flips (`Like` to `Dislike`) and
  `Undo`s are folded in, and re-delivered activities are deduplicated by
  activity id.
- Votes on content the bridge never materialized are dropped and logged at
  debug.
- Only votes inside the community's own `Announce` count. Bare `Like`,
  `Dislike` and `Undo` are dropped, including Mastodon- or Misskey-style Likes
  sent to a persona inbox on Coves-authored posts.
- Votes from the bridge's own personas (native Coves users' votes coming back
  from Lemmy) are dropped. Coves counts those in its native column, so the
  served aggregate is the fediverse-only tally.

Backfilled posts and seeding:

- ActivityPub delivers votes only going forward, and Lemmy outboxes announce
  historical Likes sparsely, so backfilled posts would start near zero.
- `SEED_COUNTS_FROM_API` (default on) seeds a baseline from the community
  host's public API during backfill. A post from another instance is looked
  up on the community's host, never its own. If that host does not know the
  post, it is not re-seeded and any earlier baseline is kept.
- The baseline is stored net of votes that also arrived live and of votes the
  bridge delivered for native users, clamped at zero.
- Live votes add to the baseline. An undo of a vote that exists only in the
  baseline does nothing; the drift is corrected on the next re-seed.
- Comment scores are not seeded. Comments count live votes only, and a
  comment with live votes still gets a `bridgedStats` field.

Both surfaces read the same `vote_aggregates` totals, so `bridgedStats` and
`getVoteAggregates` differ by at most the sweep delay. `asOf` is the
aggregate's `updated_at`, which the AppView can use to discard a stale update.
Every `bridgedStats` write goes through the same lexicon validation and
mapping bookkeeping as any other record commit. A Lemmy edit that rebuilds a
record keeps its existing `bridgedStats`.

## Community origin counts (`bridgedStats` record)

Each bridged community's repo holds one
`social.coves.community.bridgedStats/self` record: the subscribers, and
where the home instance reports them the posts, comments and monthly active
users, that its home instance reports for it. `asOf` is when Tidepool read the
counts. Two readings feed `community_origin_stats`: the follow-list sweep
stores the counts each community listing reports, and a daily
single-community read covers every community no listing has observed in the
last 24 hours (a pass every `COMMUNITY_STATS_READ_INTERVAL`, default 1h,
reads each such community once from its home instance). The community stats
writer commits the stored reading.

- Write rule. Every `COMMUNITY_STATS_INTERVAL` the writer takes up to
  `COMMUNITY_STATS_BATCH` communities with consent `ok` and a live profile,
  never-written first, then the oldest writes, and commits the record when
  no record was written yet; or the last write is at least
  `COMMUNITY_STATS_MIN_AGE` (24h) old and the subscriber count moved by at
  least `COMMUNITY_STATS_MIN_DELTA` (5) and `COMMUNITY_STATS_MIN_PERCENT` (2%)
  of the written count; or the last write is at least
  `COMMUNITY_STATS_MAX_AGE` (7 days) old and any count differs. An unchanged
  record is never rewritten, and nothing expires one.
- Consent. The commit takes the community's account lock and re-checks
  consent and the profile before it lands; a community that opted out in the
  meantime gets no record.
- Scrub. Every community scrub (`#nobridge`, suppression, `Delete(Actor)`)
  deletes the record after the profile and before the consent state changes;
  a failed delete leaves the scrub to be retried. The writer writes a new
  record only once consent is `ok` and the profile is bridged again (a live
  profile). The next stats pass can write the record after the profile refresh
  confirms that the community withdrew `#nobridge`.
- Reemit. `POST /admin/reemit` re-creates the record after the profile, then
  marks it unwritten, so the next pass writes the current counts over the
  re-emitted snapshot.

## Outbound: native Coves content to the fediverse

When `CONSUMER_ENABLED` is on, the bridge reads native Coves repos from a
self-hosted Jetstream (`JETSTREAM_URL`). It turns native users' activity in
bridged communities into ActivityPub and delivers it to the community's inbox
(the Group's `sharedInbox` when it has one).

| Native record change | Delivered as |
|---|---|
| Post create, edit, delete | `Create`, `Update`, `Delete` of a `Page` (including external links, `#image` facet placements, and unplaced gallery `Image` attachments served via `COVES_MEDIA_BASE_URL`) |
| Comment create, edit, delete | `Create`, `Update`, `Delete` of a `Note` (including `#image` placements and gallery `Image` attachments) |
| Vote create, delete | `Like` or `Dislike`, and `Undo` |
| Profile change | Nothing. Lemmy has no `Update{Person}` handler and rejects it with 400, so peers pick up profile changes through their own actor re-fetch |

- Posts into a bridged community go through the acceptance engine. On admit,
  the bridge writes the community-signed acceptance record and queues the
  `Page` delivery in the same commit. Posts that are not accepted are not
  visible on either side.
- The engine refuses authors the community has banned and caps accepted
  posts per author per community (`ADMISSION_MAX_PER_AUTHOR_PER_COMMUNITY`,
  default 50). Every rejection is recorded with a reason code.
- A native author's AP actor is minted on their first federating post,
  comment or vote, after
  their handle is verified (DNS TXT, then the HTTPS well-known).
- Each delivery is signed as the author's persona, delivered at least once,
  ordered per community, and held until anything it depends on (such as the
  parent post) has been delivered. Consent is checked again just before
  sending.
- Nothing is sent unless `OUTBOUND_WORKERS` is above 0. With the consumer on
  and no workers, deliveries are queued and sent once workers start. Kill
  switches and dry run are in
  [CONFIGURATION.md](CONFIGURATION.md#outbound-federation).

### Coves instance takedowns

A Coves instance admin's `removeContent` or account and community takedown
reaches Tidepool as a signed `!takedown` label (see the label consumer in
[CONFIGURATION.md](CONFIGURATION.md)). For native content the bridge
delivered, Tidepool acts as the author:

- Each native object has a set of takedown sources: its record label, its
  author's account label or account status, and its community's label. The
  object is removed while the set is non-empty.
- When the set becomes non-empty and the object reached its community, the
  bridge sends a `Delete` of the object from the author's persona, without
  `summary`, so Lemmy treats it as the author's delete and not as a failed
  moderator action. An object never delivered gets no `Delete`; one still
  in flight gets it once its delivery settles.
- When the set becomes empty again, the bridge sends `Undo{Delete}` whose
  `object` is that episode's `Delete`, unless the author deleted the object
  or the author's identity was withdrawn. A second removal is a new episode
  with its own `Delete` and `Undo` ids.
- Queued `Create` and `Update` deliveries of a removed object, and replies
  under a removed parent, are held, not cancelled. They are released to the
  tail of their community's queue behind the `Undo{Delete}`, in their
  original order. The restore `Undo` waits while the author's delivery is
  paused.
- `GET` of a removed object's id answers 410 with an AS2 `Tombstone`
  (`formerType` set). The restore brings the 200 back.
- Lemmy announces the author's `Delete` and `Undo{Delete}` to the
  community's followers, so other instances that copied the object follow
  it. A Lemmy moderator's removal of the same object is separate state on
  Lemmy and stays in force after the Coves restore.
- A takedown is not an erasure: it never sends `Delete{Person}` and never
  calls the purger.

Account takedowns:

- An account label names the bare DID. On a native persona it adds an
  account-label source to the persona's pause and to every delivered object;
  a negation removes both. A label's `exp` lapsing is applied like a
  negation by a periodic check (every minute). A re-ban is a newer label
  that replaces the expiry, so an older label's lapse never lifts it.
- A `#account` frame applies its status pause at once, then confirms the
  status with `com.atproto.sync.getRepoStatus` at the DID's PDS. A confirmed
  `takendown` or `suspended` adds the account-status source to every
  delivered object. A confirmed `active`, `deactivated` or `throttled`
  removes it; any other answer changes nothing. A relay `active` lifts the
  status pause only when the PDS confirms `active`. A failed read leaves the
  object sources as they were and retries the frame. `deactivated` and
  `throttled` alone pause and send no `Delete`.
- The label and the status are separate pause sources: delivery resumes, and
  an object restores, only when every source is gone. While a takedown
  source (label, `takendown` or `suspended`) pauses the persona, its queued
  deliveries are held and released on restore, and an edit to an accepted
  post is kept and delivered after the `Undo{Delete}`. A pause from
  `deactivated` or `throttled` alone cancels queued work as before.
- On a bridged person (not a community), an account label withholds every
  blob the DID owns, including blobs stored later, and holds native replies
  beneath that account's bridged content, including replies already queued.
  Negation or lapse lifts the withhold and releases the replies.
- Labels stored before the subject existed apply when it becomes actionable:
  at start for existing personas and bridged accounts, and in the mint
  transaction for a persona or bridged person created later. A
  purger-tombstoned persona gets no restore.

Community takedowns:

- A label on a bridged community's bare DID removes the community. Tidepool
  records the removal with the community's follow state and follow
  provenance. A `pending`, `accepted` or `gave_up` community (a `gave_up`
  community's final Follow may have reached the peer) is set to `none`, and
  once the label is committed it is sent `Undo{Follow}`; a `none` or
  `rejected` one keeps its state and is sent nothing. The removal records the
  `Undo{Follow}` as owed; a
  failed send stays owed and the follow retrier resends it at its start and
  every sweep. Records already bridged stay.
- While the removal stands, nothing follows the community again: a follow
  sweep skips it (listed under `suppressed`), the follow retrier does not
  resend (and takes back with `Undo{Follow}` a resend the removal overtook),
  `POST /admin/communities` and `POST /admin/communities/backfill` answer
  409, queued backfill walks are dropped and a running walk stops before its
  next item, and an `Accept` that arrives is ignored. A label that arrives
  before Tidepool has the community refuses the follow the same way.
  `DELETE /admin/communities` during the removal records the community as
  not followed at the removal.
- Every blob of the community's hosted bridged records is withheld,
  including records committed later. The negation lifts only these rows,
  except those an author delete kept (`label-takedown-author-deleted`: the
  author deleted the record while the label stood, and its bytes stay
  stored); those stay until an operator deletes the bytes or the record is
  undeleted.
- Native objects in the community get the community-label source: delivered
  ones get a `Delete`, queued `Create`, `Update`, votes and replies under the
  community's bridged posts are held. An edit of an accepted post is kept
  and delivered after the `Undo{Delete}`; a new post is refused as not
  followed.
- The negation clears the removal, sends `Undo{Delete}` and releases held
  work. It follows the community again only when the follow state at removal
  was `accepted` or `pending` and the follow was manual or the follow list
  still wants the community: it records the community `pending` with the
  `Follow` owed, and the follow retrier's next sweep sends it. An `Accept`
  before that send is ignored; the `Accept` of the sent `Follow` triggers a
  backfill. An `Undo{Follow}` still owed is then dropped unsent; one already
  in flight that lands after the community is followed again leaves it
  `pending` with a fresh `Follow` owed.
- A negation that clears a removal also marks the community's reconcile
  pending, followed again or not. A reconcile pass runs once the community
  is ready: not removed, its follow not `pending`, and an `accepted` follow's
  backfill completed cleanly. The clean backfill walk starts the pass;
  sweeps at start and every 10 minutes run pending passes too. A pass
  fetches each kept object (a live bridged post or comment of the community)
  from its origin with a pinned-authority signed GET:
  - live (200 with the requested object: same id, a supported
    `Page`/`Note`/`Article` type), with a removal record standing, and the
    object on the community's own instance (same scheme and host as the
    `Group`): the removal is restored as an `Undo{Delete}` would (removal
    record deleted, its removal withholds lifted);
  - live, otherwise: nothing. An object on another instance is fetched from
    that instance, which answers for its own deletions but not for the
    community's removals, so its removal record stays;
  - 404, or Lemmy's 400 `couldnt_find_post` for a post or
    `couldnt_find_comment` for a comment (its answer for a purged object),
    which counts as 404: the record is deleted, on any instance;
  - 410 or a `Tombstone` body: a `moderator-discretion` removal record is
    written and the record kept, unless a removal record already stands, on
    any instance;
  - a copy over a size or shape cap: nothing, and not retried (another fetch
    would be refused the same way);
  - anything else (401/403, 429/5xx, any other 400, an off-authority
    redirect, a transport error, a dead instance): nothing; a later pass
    fetches it again. The pinned-authority GET does not report a gone host,
    so a dead instance is retried like any other failure.
  The first pass for a pending mark records when it started. The mark is
  cleared, by compare-and-set on the value the pass read at its start (a
  newer negation during the pass sets a newer value, which keeps the
  reconcile pending for its own pass), when every kept object got one of
  the final outcomes above and every write succeeded. Until 72 hours
  (DeadHostAfter, used only by the reconcile) have passed since the first
  pass, any fetch failure to be retried keeps it; after that, a pass whose only non-final
  objects are fetch failures counts them `unreachable`, logs one warning
  naming their ap ids, changes nothing for them, and clears the mark. A failed write
  keeps the mark however old it is, and a fetch failure never deletes or
  removes anything. A new mark restarts the 72 hours. Each outcome is
  idempotent, so processing is eventual, not exactly-once: objects handled
  before a restart are fetched again. Operator and label withholds are not
  touched. A pass stops when the community is removed again, checked before each
  fetch and again before applying its answer, and never clears the marker of
  a removed community. Counters
  `tidepool_community_reconcile_{live,restored,deleted,removed,retry,
  unreachable,passes_completed}`; one `community reconcile pass` log line
  per pass.
- Labels stored before start are applied at start.

Hosted community Groups (switch on; see "Community removals in hosted
Groups"). The bridged paths above skip posts and comments in hosted Groups;
for those, the Group announces:

- A record `!takedown` on the subject, an account `!takedown` label or a
  confirmed PDS `takendown`/`suspended` status of its author (native or
  remote), and a `!takedown` on the community's DID each join the subject's
  removal-source set in `group_removal_sources`, per (Group, subject), beside
  community removal records. An account source covers every `announced`,
  `held` or `removed` subject of that author in every hosted Group. A
  confirmed `active`, `deactivated` or `throttled` status clears the
  account-status source.
- When a subject's set goes from empty to non-empty, the Group announces one
  `Announce{Delete}`; when it empties, one `Announce{Undo{Delete}}`. Lifting
  one source while another stands sends nothing, so an admin `removeContent`
  (removal record plus record label) is one `Delete`, restored only once
  both are gone. A label-driven `Delete` and every `Undo` are acted by the
  service Person `@moderation`. No author `Delete` is sent.
- A community `!takedown` sets the Group's `label_removed` (separate from
  `status_removed`, which the reconcile sets): new fan-out stops, direct
  deliveries are refused (`group_not_federating`), Follows are not accepted,
  and queued deliveries are cancelled at claim. No `Delete{Group}` is sent.
  In the same transaction it adds the community source to every subject, so
  each subject peers may hold (a delivery of its `Create` or `Update` was
  delivered or attempted, or the Group stored a remote author's `Create` or
  `Update` of it and an accepted follower inbox is on that author's host)
  gets its `Delete`; a removed, public Group that is
  neither frozen nor deleted still sends those moderation `Delete`s. The source follows
  the label alone, whatever `status_removed` holds. Each change of
  `label_removed` drops the Group's cached documents.
- A negation, or a label's `exp` lapsing, clears its source as a negation
  does. Clearing `label_removed` resumes fan-out and inbound and replays the
  `Undo{Delete}`s owed while the Group was removed.
- Labels stored before a subject's first announce, and a standing PDS
  takedown of its author, are honored then: the subject is recorded removed
  with that source and never announced. A first announce and a takedown of
  its subject or author serialize (the author's account lock, the subject's
  record label lock), so neither misses the other.
- A community `!takedown` stored before the Group was minted (or before
  Tidepool hosted the community) is read by the mint, which sets
  `label_removed`. A label or negation consumed while the switch is off
  moves the sources as it would with the switch on; each transition is
  recorded unsent and the owed-transition retry sends it once the switch is
  back on. At start every standing label is applied again, idempotently.

## Coves user origin (the `coves.social` AP surface)

Coves users get their own ActivityPub identities on `AP_USER_ORIGIN`. This is
a second origin on the same listener, separate from the bridge's
`BRIDGE_HOSTNAME`. A `Host` router splits them:

- The bridge hostname, its bridged-handle subdomains, `localhost`, loopback
  IPs, and requests with no `Host` (container healthchecks) reach the bridge.
- The user origin's `Host` reaches the user surface.
- Any other `Host`, including a public bare IP, gets 421 Misdirected Request.
  `AP_HOST_FALLTHROUGH_DEV` sends those to the bridge instead. It defaults on
  in development and is refused in production.
- When both names are the same authority (the dev default, `localhost:8091`),
  the split uses the path. The user surface answers first, and its 404s fall
  through to the bridge.

What the user origin serves:

| Route | Purpose |
|---|---|
| `GET /.well-known/webfinger?resource=acct:alice@…` | Discovery for a minted local part, scoped to the request's `Host`. Lists every enabled actor of the name, Person first (see below) |
| `GET /ap/actor/{did}` | The user's `Person` or `Service` document (`publicKey`, `inbox`, `endpoints.sharedInbox`, `outbox`, `published`) |
| `GET /ap/actor/{did}/outbox` | An empty `OrderedCollection`. Lemmy requires the field and rejects an actor without it |
| `GET /ap/object/{did}/{collection}/{rkey}` | A native post or comment the bridge delivered directly to a bridged community, so peers can re-fetch it by id. A native post or comment a hosted Group announced is served here at its last announced version, and a browser opening it is redirected to its Coves page: see "Native posts in hosted Groups" |
| `GET /ap/activity/{hash}` | An activity the bridge delivered |
| `POST /ap/inbox` | Shared inbox. Requests go unchanged to the bridge's ingest pipeline, with the same verification, dedupe and refusals, so bare content sent here is dropped like anywhere else |
| `GET /` | The origin's instance (`Application`) actor, using the bridge's key. Lemmy sends `Delete{Person}` and other send-to-all-instances activities only to this inbox |
| `GET /.well-known/nodeinfo`, `GET /nodeinfo/2.0` | `software.name: coves`, `metadata.nodeName: Coves` |

A tombstoned actor's objects and activities return 410.

An actor is minted the first time a user federates something. Its local part
is set once and never changes:

- A native handle (`alice.coves.social`) gives `alice`.
- Any other handle keeps its full name (`bretton.dev` stays `bretton.dev`).
- Collisions get `-2`, `-3`, and so on. Names are unique per actor kind
  (migration 085), so a Group named `tech` does not push a Person to `tech-2`.
- A later handle change fills only a missing display name.

The Person's `icon` is an `Image` served from the Coves image proxy at
`/img/avatar/plain/<did>/<cid>`. Profile writes replace the cached URL;
removing the avatar or deleting the profile clears it. For existing users
and profiles written before their first federated interaction, the first
Person fetch reads `social.coves.actor.profile/self` from the user's PDS.
Tidepool caches a confirmed absence. Concurrent lookups share one read per
DID. Each process allows eight simultaneous backfills, each with a three-second
deadline. When busy, it serves the cached Person immediately. Failed reads
and malformed avatar references enter a one-minute retry cooldown in a
bounded, in-memory cache. Profile events bypass this cooldown.

Avatar URLs use the current media origin even after a proxy move. A newly
uploaded image can briefly return 404 until the AppView indexes it. Unlike
attachments, an avatar does not hold up a post or comment. See [peer refresh
and removal behavior](PEER_SUPPORT.md#outbound-profile-updates).

The RSA private key is encrypted with `BRIDGE_KEK` (AES-256-GCM, bound to the
DID) and never stored in plain text. Only the public PEM is published.

A Person and a Group can share a name, so WebFinger for `acct:name@host`
returns every enabled actor with that name, the Person first. Each actor gets
two `rel: self` links (`application/activity+json`, then `application/ld+json`),
and each link carries
`properties["https://www.w3.org/ns/activitystreams#type"]` set to `Person` or
`Group`, as Lemmy's links do. `aliases` lists the actor ids in the same order.

Like Lemmy and PieFed, Tidepool advertises bots as users (`Person`) in
WebFinger and marks them as `Service` in the actor document. With the
consumer enabled, Tidepool checks `social.coves.aggregator.service/self`
on the user's PDS at most once an hour during normal operation. The last
confirmed type (initially `Person`) survives restarts, pauses and outages,
and supplies `formerType` on tombstones. After a restart the first eligible
request checks again. Failed lookups retry on demand after a minute.
Peers see changes when they next fetch the actor. A remote `Service`
uses the same bridged identity and consent rules as a `Person`.

Tidepool writes `originBot: true` on a `Service` profile and omits it for a
`Person`. Coves accepts this badge only from a trusted bridge. It grants no
aggregator permissions. Deploy the Coves reader first. Existing accounts pick
up the badge at their next profile refresh or through the [admin profile
refresh](ADMIN_API.md) for all users.

With `NATIVE_COMMUNITY_FEDERATION_ENABLED` on, start mints one service Person,
`@moderation@<user origin host>`, DID `did:tidepool:moderation`, served at
`/ap/actor/did:tidepool:moderation`. If a persona already holds `moderation`,
the service Person is not minted, the persona is left alone, and start logs the
refusal at ERROR.

Switching it off after it was on stops serving the service Person: WebFinger
leaves it out (so `acct:moderation@<host>` answers as if it did not exist,
listing any other actor of that name or returning 404), and its actor document
and outbox return 404 like an unknown actor. `GET /ap/object` of a record
under its DID, and `GET /ap/activity/{hash}` of an activity it acts in (the
row's actor or inner author, or the payload's `actor` or embedded object's
`actor`, as in a Group's `Announce{Update{Group}}`), answer 404 too. Its row
and sealed key are kept, so switching on again serves the same actor with the
same key.

### Hosted community Groups

With `NATIVE_COMMUNITY_FEDERATION_ENABLED` on, a public community hosted by the
configured Coves instance (`COVES_INSTANCE_DID`) federates as a `Group` on the
user origin, keyed by the community's DID: `/ap/actor/{community did}`. Its
name is the community name without Coves's `c-` prefix, so `c-tech` is
`!tech@<user origin host>`. The Group's RSA key is sealed like a Person's.

A Group federates while the switch is on, the Group is minted, the community
is public, and it is not frozen, removed (by status or label) or deleted. One
store query, `HostedCommunities.GetFederating`, decides this. WebFinger lists
a Group only while it federates: a name it shares with a Person answers with
the Person alone, and a name only it holds answers 404.

The actor document (with its key) and every collection are served while the
switch is on, the Group is minted and the community is not deleted
(`HostedCommunities.GetServable`). A Group that is not public, frozen or
removed keeps serving them, so peers can still verify what it signed. A
deleted Group answers its actor URL and every collection with 410 and a
`Tombstone` (see "Group updates and deletion" below). With the switch off,
every Group answers its actor URL and every collection with 404, like an
unknown actor.

Start reconciles against the Coves AppView (`COVES_APPVIEW_URL`), in the
background: the consumer and the HTTP server start without waiting for it.
It pages `social.coves.community.list`, skips each listed community whose
handle is not under the `COVES_INSTANCE_DID` domain (the communities Coves
bridges from other platforms), reads each other one with
`social.coves.community.get`, and for each one hosted by `COVES_INSTANCE_DID`,
`public` and not `removed` reads its roster from
`social.coves.community.getModerators`, then mints the Group, stores its
profile and subscriber count, mirrors the roster, and mints a persona for each
roster member who has not opted out of federation. The subscriber count is
read from `community.get`'s top-level `subscriberCount` (the lexicon's
`stats.subscriberCount` is also accepted). A community whose `community.get`
carries no count, or whose `getModerators` read fails, is not published on
that reconcile: it gets no Group and no stored row, and is retried on every
`HOSTED_COMMUNITY_SUBSCRIBER_REFRESH_INTERVAL` tick until it succeeds. A
failed `community.list` or minted-Group list retries the whole reconcile; a
failed minted-Group reconcile is retried the same way, and a failed ban load
on its own retry. A listed community that `community.get` answers `NotFound`,
whose name makes no Group name or whose DID is already a Person is not
retried, and a full reconcile forgets earlier misses it no longer lists. The
reconcile is idempotent. A failed reconcile is logged at ERROR; Groups minted
earlier keep serving. The reconcile and the consumer's community record
handling take a per-community lock, so a profile delete consumed while the
reconcile mints that community deletes the Group after the mint. AppView reads
are paced at one a second with a burst of 20 (at most 80 in any minute, under
Coves's 100 per minute). An answer of 429 is counted in
`tidepool_hosted_community_appview_rate_limited`. A reconcile or refresh read
retries it after its `Retry-After` (seconds or an HTTP-date, at least 1s), or
else after 1s doubling to 16s, while the read, pacing waits included, stays
within 70s of its start; a retry that could not start inside that bound is not
made and the read fails. A read made while consuming a community record does
not retry a 429: the event fails and the consumer's retry handles it. The
subscriber count of
each Group is read again every `HOSTED_COMMUNITY_SUBSCRIBER_REFRESH_INTERVAL`
(default 5 minutes). A failed read, including an answer with no
`subscriberCount`, keeps the last count and adds one to
`tidepool_hosted_community_subscriber_refresh_failures`.

| Route | Purpose |
|---|---|
| `GET /ap/actor/{did}` | The `Group` document. A browser (`Accept` naming HTML and no ActivityPub type) gets a 302 to `<user origin>/c/<community handle>` instead |
| `GET /ap/actor/{did}/outbox` | An `OrderedCollection` of the 50 most recently announced posts, newest first, as inline `Announce{Create{Page}}` items (see below) |
| `GET /ap/actor/{did}/featured` | An empty `OrderedCollection` |
| `GET /ap/actor/{did}/followers` | A `Collection` with an integer `totalItems`, Coves's subscriber count, and `items: []` (Lemmy does not read the count without `items`). It is a `Collection`, not an `OrderedCollection`, because PieFed ignores the count on an `OrderedCollection` |
| `GET /ap/actor/{did}/moderators` | An `OrderedCollection` of persona ids: the owner, then the moderators, then the service moderation Person |

The Group document carries `type`, `preferredUsername`, `name` (the display
name, or the community name), `summary` (the description as HTML) with
`source` (the description, `text/markdown`), `icon` (avatar) and `image`
(banner) as `Image` objects, `inbox` and `endpoints.sharedInbox` (the shared
inbox), `outbox`, `followers`, `featured`, `attributedTo` (the moderators
collection, which is where Lemmy reads a community's moderators),
`publicKey`, `sensitive`, `postingRestrictedToMods: false`, `published` and
`updated`. Empty profile fields are left out. `preferredUsername`, `name`,
`outbox` and `publicKey.publicKeyPem` are always present: Lemmy 1.0 and Mbin
reject a Group without them.

The moderators collection follows Coves's owner rule: among owner records the
latest record `createdAt` is the owner, a tie going to the greatest record
key, and every other owner record reads as a moderator. Moderators are ordered
by record key. A member without a persona, or whose persona is disabled
because they opted out of federation, is left out.

#### Group updates and deletion

A Group's profile edits and its deletion go out the way Lemmy 0.19 federates
a community edit or deletion: a moderator's `Update` or `Delete` of the Group,
wrapped in the Group's `Announce`. The moderator is the service moderation
Person (`<user origin>/ap/actor/did:tidepool:moderation`, Q1), which every
Group lists in its moderators collection and which sits on the Group's
origin. The Group signs the `Announce` with its own key, as it signs every
Group delivery. The Group itself is not the inner `actor`, because:

- Lemmy 0.19.20 takes the actor of a community `Update` and of a `Delete`
  only as a Person (`crates/apub/src/protocol/activities/community/update.rs:22`,
  `crates/apub/src/protocol/activities/deletion/delete.rs:27`) and checks
  it is a moderator, an admin, or on the community's domain
  (`crates/apub/src/activities/mod.rs:104-123`, called from
  `crates/apub/src/activities/community/update.rs:83` and
  `crates/apub/src/activities/deletion/mod.rs:181`). A Group actor fails
  that check, so Lemmy would reject both.
- PieFed 1.8.8 reads a `Delete` whose `actor` equals its string `object` as
  an account deletion and looks only for a user
  (`app/activitypub/routes.py:665-671`).

Lemmy's own shapes, which these follow: `send_update_community`
(`crates/apub/src/activities/community/update.rs:44-50`: `actor` the
moderator, `to` Public, `cc` and `audience` the community, `object` the
Group), `Delete::new` (`crates/apub/src/activities/deletion/delete.rs:99-105`:
`object` the community's id as a string, no `summary`), and
`AnnounceActivity::new` (`crates/apub/src/activities/community/announce.rs:94-97`:
`actor` the community, `to` Public, `cc` its followers). A receiving Lemmy
verifies the inner activity after the `Announce`
(`crates/apub/src/activities/community/announce.rs:162-176`); for a `Delete`
it requires Public in `to` (`crates/apub/src/activities/deletion/mod.rs:174`)
and, without a `summary`, marks the community deleted
(`crates/apub/src/activities/deletion/mod.rs:246-262`).

On PieFed 1.8.8 the `Announce`'s inner `actor` must be a user
(`app/activitypub/routes.py:893`), an `Update` of a `Group` refreshes the
community from the embedded document (`app/activitypub/routes.py:1228-1232`),
and it reads `attributedTo` only as a string
(`app/activitypub/util.py:744`) and `icon.url` as one URL
(`app/activitypub/util.py:795`). That is why the `Update` embeds the Group
document byte for byte as served. A `Delete` in an `Announce` is matched
only against posts, comments and private messages
(`app/activitypub/routes.py:1278-1302`), so PieFed keeps a deleted Group
until it refetches the actor and gets the 410.

**Profile edits.** A `social.coves.community.profile` create or update of a
minted Group writes its profile. In the same transaction it enqueues the
Group's `Announce{Update}` to each accepted follower's inbox, when both of
these hold after the write:

- a field the Group document serves changed (`name`, `summary`/`source`,
  `sensitive`, `icon`, `image`);
- the Group federates.

A frozen, non-public (including one made non-public by the same update) or
removed Group stores the edit and announces nothing. A redelivered record
that changes nothing announces nothing.

The record carries only the avatar and banner blob CIDs, and the served URLs
are the AppView's, which name the CID. So when the record names a blob the
stored URL does not, the URLs are read from `social.coves.community.get`. An
AppView that does not show the new blob yet fails the event, which is
retried. A removed image the view still shows keeps the stored URL until the
next reconcile.

The reconcile's refresh of an already-minted Group announces the same
`Update` when its write changed a served field and the Group federates. This
covers an avatar or banner change, and an edit made while Tidepool was down.

The `Announce` carries:

- the ActivityStreams `@context`;
- an id under `<user origin>/ap/activity/`;
- the Group as `actor`;
- `to` Public and `cc` the followers collection.

Its `object` is the `Update`, which has its own id (both ids are derived
from the Group and the row's `updated_at`), the service Person as `actor`,
`to` Public, `cc` and `audience` the Group, and as `object` the Group's
current document exactly as it is served.

A failed enqueue rolls the write back and the event is retried. With the
service Person absent (its name taken, logged at start) the `Update` is not
sent and that is logged.

**Deletion.** A Group is deleted when one of these happens:

- its community's `social.coves.community.profile` record (rkey `self`) is
  deleted;
- with the switch on, the reconcile's `social.coves.community.get` for a
  minted Group answers 404 with the XRPC error `NotFound` (counted in
  `tidepool_hosted_community_reconcile_not_found`) and the community's own
  PDS confirms the deletion. The repo is the source of truth:
  `com.atproto.sync.getRepoStatus` answers 400 `RepoNotFound` (the account
  and its repo are gone) or 200 for the DID with `active: false, status:
  "deleted"`; or it answers the DID active and `com.atproto.sync.getRecord`
  of the profile `self` record answers a proof CAR that shows the record's
  key absent from the commit's MST. The proof must verify: every block
  hashes to its CID, the root is a well-formed commit of the community's
  DID, and the MST nodes on the path to the key are present. These PDS reads
  run before the community's lock is taken, through the guarded client and
  not the AppView's paced retries, and follow a redirect only on the same
  host and scheme as the PDS the DID document names.
- the consumer sees an `#account` frame for the community's repo (any
  status) and the community's PDS proves the deletion the same way, whatever
  `community.get` answers: Coves ignores deleted-account events and keeps
  serving the community. The frame queues a check in
  `hosted_community_account_checks` before it is acknowledged, whatever the
  native community federation switch, and a failed write fails the frame.
  With the switch on, the start reconcile and every reconciler tick ask the
  PDS for each queued community; a frame seen while the switch was off is
  asked about once it is on. A check is cleared once a reconcile that asked
  the PDS succeeds (a check queued again meanwhile stays). A PDS that holds
  the community (a takedown or deactivation included) leaves the Group to
  what `community.get` answers. A PDS that gives no verified answer keeps
  the check queued and deletes nothing, while the Group's freeze, visibility
  and status removal from `community.get` are still applied. The frame
  alone never deletes a Group, and the Person account lifecycle never runs
  on a Group actor.

`com.atproto.repo.getRecord` does not decide: a PDS answers it
`RecordNotFound` for a profile record taken down
(`com.atproto.admin.updateSubjectStatus` on its strongRef) that is still in
the repo, and `sync.getRecord`'s proof still includes such a record, so a
record takedown keeps the Group. The commit's signature is not checked: the
verdict trusts the PDS the DID document names, which could answer
`RepoNotFound` anyway.

The AppView's `NotFound` alone never deletes a Group. When the proof
includes the profile or does not verify, `getRepoStatus` answers without the
DID or `active`, either read answers 5xx, 429 or any other status (even with
a `RecordNotFound` or `RepoNotFound` body off a 400), redirects to another
host or scheme, or times out, the DID's PDS cannot be found, no resolver is
configured, or the repo is `takendown`, `suspended` or `deactivated`, the
reconcile counts a NotFound and a failure and retries the community later.
Absence from `community.list`, status `removed`, a failed read and a 404
with any other body (counted in
`tidepool_hosted_community_reconcile_failures`) never delete a Group. A
profile delete for a DID with no hosted community is skipped, unclaimed, and
one at another rkey is ignored.

In one transaction, which first locks the Group's `hosted_communities` row,
the row's `deleted_at` is set. While the switch is on and the Group is
minted, the same transaction enqueues one `Announce{Delete}` to each
accepted follower's inbox, whatever the Group's freeze or removal state. The
`Announce` is addressed as above. Its `Delete` has the service Person as
`actor`, the Group's actor id as a string `object`, `to` Public, `cc` and
`audience` the Group, and no `summary`. Both ids are derived from the Group
alone.

A Group already deleted sends nothing more, so a replay or a later reconcile
sends no second `Delete`. A failed enqueue rolls the deletion back and is
retried. Follower rows, the Group's actor row and its key are kept.

Deletion is terminal:

- A profile create or update of a deleted Group is claimed and ignored.
- A reconcile view of it (an AppView that has not caught up) writes nothing.
- Its subscriber count is no longer refreshed.

**Delivery and serving.** At claim, the outbound worker lets two kinds of
delivery out for a Group that does not federate. The first is a deleted
Group's own `Delete{Group}`. It needs all of these:

- the switch is on;
- the Group is minted and deleted;
- the activity is the Group's `Announce` of a `Delete` that has an `actor`
  and whose `object` is the Group's actor id.

The second is a removed Group's moderation `Announce{Delete}` of a subject
(see "Coves instance takedowns"). It needs all of these:

- the switch is on;
- the Group is minted, public, removed (`status_removed` or
  `label_removed`), and neither frozen nor deleted;
- the activity is the Group's `Announce` with inner kind moderation
  `Delete`, of a `Delete` that has an `actor` and whose `object` is not the
  Group's actor id.

Either still goes only to a follower inbox of the Group. Every other
delivery of a Group that does not federate, a removed Group's
`Undo{Delete}` included, and any `Announce{Delete}` of a frozen Group, is
cancelled `group_not_federating`. A payload that does not parse is logged
and cancelled the same way.

A deleted Group's actor URL answers 410 with a `Tombstone` (`id` the actor
id, `formerType` `Group`, `deleted`) that keeps its `publicKey`, so peers can
still verify the `Announce` the Group signed. Each collection answers 410
with a `Tombstone` of the collection (`formerType` its collection type).
WebFinger leaves the deleted Group out, and it takes no Follow.

#### Follows of hosted Groups

A `Follow` posted to `/ap/inbox` whose object is `<user origin>/ap/actor/<did>`
of a Group that federates (`HostedCommunities.GetFederating`) is accepted. The
verified signer must be the Follow's `actor` exactly; another account on the
same host is refused. The follower's actor document is fetched from its own
authority, and its `endpoints.sharedInbox`, or else its `inbox`, must be on
that authority. In one transaction, which first checks again that the Group
federates while holding its `hosted_communities` row (a freeze during the
fetch refuses the Follow), the follower is stored in `group_followers`
(state `accepted`, one row per Group and follower, so a repeated Follow
refreshes the row) and the Group's `Accept` is enqueued to that inbox. Any
other Follow is skipped as an unsupported type, as before.

The `Accept` carries the ActivityStreams `@context`, an id under
`<user origin>/ap/activity/` derived from the Group and the Follow's id, the
Group as `actor`, the follower in `to`, and the Follow embedded with its `id`,
`actor`, `object` (the Group) and `to`. It is signed with the Group's key
(`keyId` `<group actor id>#main-key`).

A direct `Undo{Follow}` of a Group removes the follower's row only when the
verified signer is both the Undo's `actor` and the inner Follow's `actor`. Any
served Group takes it (`HostedCommunities.GetServable`), including a frozen or
removed one: removing the row sends nothing. A frozen or removed Group takes
no Follow. With the switch off no Follow is taken, but an `Undo{Follow}` of a
minted, not deleted Group still removes the follower's row, so the follower
gets nothing once the Group federates again.

Each accepted follower is counted by Coves through a
`social.coves.community.subscription` record (`subject` the community DID) in
the follower's own Tidepool repo. The row's `subscription_state` tracks it:

- After the Follow's transaction commits (the `Accept` never waits), a
  follower that withholds bridging consent becomes `consent_withheld`: its
  actor document carries `#nobridge` or `#nobot`, or its Tidepool identity is
  `nobridge` or deleted. Nothing is minted and no record is written, but it
  stays a follower and receives the Group's fan-out. It is never retried.
- Any other follower is `pending` until its record is written. A follower
  with a Tidepool identity gets the record at once; one without is minted
  first through the same mint gate and PLC budget as a remote author, on the
  non-waiting path only: no follower mint takes a PLC token while an author
  mint waits for one in-process or an inbox event is parked on the mint
  budget (a DID mint rate refusal or a PLC 429), and each sending host gets
  at most `PER_HOST_IDENTITY_MINTS_PER_HOUR` follower mints an hour. A refused
  mint or a failed record write leaves the row `pending`; the follower keeps
  its follow and its fan-out.
- The record and the `subscribed` state commit together. The subscription
  sweep (every `FOLLOWER_SUBSCRIPTION_SWEEP_INTERVAL`) retries `pending` rows
  under the same limits, and moves a pending follower whose document now
  carries `#nobridge` or `#nobot` to `consent_withheld`. A pass attempts a
  bounded number of mints, resumes after the follower the last pass stopped
  at, and asks nothing more of a host once one of its follower documents
  fails in that pass.
- A follow ends on `Undo{Follow}`, the follower's `Delete` of itself (in any
  subscription state, bridged or not), consent withdrawn (a profile re-read,
  from `Update{Person}` or a stale profile, that now carries `#nobridge` or
  `#nobot`), admin removal, a host block, or a cancelled `Accept`. A row with
  no record is deleted. A row holding a record is marked `removing`, which no
  follower read returns, so fan-out stops at once; the record is then
  deleted, and the row in the same commit. The `Undo`, the self-`Delete`, the
  consent withdrawal and the admin removal do this at once; the sweep does it
  for a host block or a cancelled `Accept`, and retries any that failed. The
  self-`Delete` deletes the records before the actor's account is tombstoned,
  so the deletion precedes the `#account` event; if a deletion fails, the
  account is deleted anyway and the sweep deletes the record afterwards (a
  late record deletion is the lesser harm than a stalled account deletion).
  A minted identity is kept.
- A `Follow` of the Group again while the row is `removing` restores it to
  `subscribed` with its record. If the follower then withholds consent (its
  document carries `#nobridge` or `#nobot`, or its identity is `nobridge` or
  deleted), the record is deleted and the row becomes `consent_withheld`, so
  it keeps fan-out and is not counted. The sweep does the same for any
  `subscribed` row whose identity no longer consents.

Group-signed deliveries differ from community deliveries in the outbound
worker:

- Ordering is per (Group actor id, target inbox): a stuck inbox holds only
  that Group's later deliveries to it.
- The kill switches read the Group's actor id as the community
  (`outbound_deliveries.kill_switch_community`), so the per-community switch
  on that id parks them (`switch_parked`).
- At claim, a Group that no longer federates has the delivery cancelled with
  `last_error_class` `group_not_federating`. When the cancelled delivery is
  the Group's `Accept`, the follower's row is removed in the same
  transaction, unless an earlier `Accept` of that follower was delivered
  after the row was created.
- `POST /admin/outbound/cancel` and `/redrive` with `{"community": "<Group
  actor id>"}` match the Group's rows by `kill_switch_community`.
- The delivery goes only to an inbox that follows that Group in
  `group_followers`. Any other inbox, including one on the Group's own
  authority, is poisoned `cross_authority`. A 404 or 410 is not re-resolved.
- Blocking a host (`POST /admin/blocked-hosts`) cancels the Group-signed
  deliveries pending to inboxes on it, with `last_error_class` `host_blocked`.

#### Native posts in hosted Groups

With the switch on, the consumer reads `social.coves.community.acceptance`
records in minted Group repos and native `postv2` records whose community is a
hosted Group. One announce state per (Group, post) in
`group_announce_states` (`announced`, `held`, `deleted` or `removed`) is updated after
every acceptance or author event from the stored state alone, so the outcome
does not depend on how the two repos' events interleave:

- The first acceptance of a post announces `Create{Page}`. A replayed
  acceptance announces nothing; an acceptance update with a CID other than the
  last announced one announces `Update{Page}`. A second `Create` is never sent.
- An acceptance delete with no author delete (a removal) moves the post to
  `held` and announces nothing; an acceptance written again on a `held` post
  (a restore) moves it back to `announced` and announces nothing. A
  community removal record announces the removal and its restore (see
  "Community removals in hosted Groups").
  Each move from `announced` to `held` counts in the expvar map
  `tidepool_fanout_held_subjects` under `acceptance_deleted`.
- The author's delete of an `announced` or `held` post announces the author's
  `Delete`, whichever of it and the acceptance delete arrives first. An author
  delete seen before any acceptance leaves `deleted`, and later acceptances of
  it announce nothing.
- An acceptance naming a post Tidepool does not hold at the accepted CID
  fetches it from the author's PDS: `com.atproto.repo.getRecord` names the CID
  the PDS holds, and the record block from `com.atproto.sync.getRecord` must
  hash to the accepted CID. Content that does not hash to it announces nothing
  and is retried. A PDS that holds a newer version (the author edited the post
  after the accepted one) defers the acceptance in
  `deferred_accepted_cid`: it is applied when the author's record at that CID
  is consumed, and a later acceptance supersedes it; nothing is retried in
  line. A PDS that no longer holds the post is the author's delete.
- A post belongs to the community its first record names (`postv2`'s
  `community` is immutable): one announce state per post, and a later record
  or acceptance naming another community, hosted or bridged, is refused and
  logged. A post Tidepool delivered to a bridged community keeps its takedown
  on the bridged path whatever a later record names.
- A post whose author opted out, or the switch off, announces nothing.
- A Group that does not federate (frozen, not public, removed or deleted)
  sends nothing, except a removed Group's moderation `Delete` of a subject
  peers may hold (see "Coves instance takedowns"), and the state records
  only what was sent:
  `last_announced_cid`, `announce_seq` and `outbox_item` keep their last-sent
  values and `unsent_transition` names what was not sent. A post first
  accepted while the Group does not federate is `create_withheld`: it was
  private when posted, so it is never announced, nor are its later edits and
  deletes, even after the Group federates again. An edit or author delete of a
  post announced before is `update_owed` or `delete_owed`, for the resume
  replay of a Group that federates again to send once (see "Resume after a
  Group federates again").

Each announce is one `Announce` signed by the Group (`actor` the Group, `to`
the Group and `as:Public`, `cc` the Group's followers) embedding the author
persona's `Create`, `Update` or `Delete` of the `Page` (the Page names the
Group in `to` and `audience`). It is one `outbound_activities` row, with the
inner author's DID and the inner activity's type in `inner_author_did` and
`inner_kind`, and one delivery per distinct follower shared inbox. Consent,
takedown pause, per-actor kill switch and retraction rules read the inner
author and inner kind, so an opt-out cancels a pending `Announce{Create}` and
still delivers an `Announce{Delete}`. The author's destructive opt-out sends
`Delete{Person}` to every follower inbox their announced posts reached, and
`GET /ap/activity/{hash}` of such an `Announce` answers 410. A record or
account `!takedown` on a hosted Group's post joins its removal-source set
and the Group announces the removal (see "Coves instance takedowns"); no
author `Delete` is sent.

A hosted Group's `Page` id, and a native comment's `Note` id, is
`GET /ap/object/{did}/{collection}/{rkey}`, answered from the subject's
`group_announce_states` row. The checks run in this order and the first
match wins:

1. With the switch off: 404.
2. A remote author's subject (a bridged author, or one with stored inbound
   activities): 404 whatever its state; its origin serves the object.
3. A subject never announced (no `last_announced_cid`: `create_withheld`, or
   stored but never accepted), whatever its later state (deleted, held, its
   author opted out): 404.
4. The Group deleted (`hosted_communities.deleted_at` set, its actor
   answering a 410 `Tombstone`), or the subject `deleted`, `held` or
   `removed`: 410 with
   an AS2 `Tombstone` (`formerType` `Page` or `Note`).
5. An author who opted out of federation, or whose persona is tombstoned or
   disabled: a plain 410 with no `Tombstone` body.
6. `announced`: 200 `application/activity+json` with the `Page` or `Note` as
   the peers were last sent it (`announced_object`, the inner object of the
   Group's `Create` or `Update`, with its own `@context`). An edit not yet
   announced, such as an `update_owed` edit while the Group is frozen, is not
   served until its `Update` is announced. An `Update` cancelled at its
   claim because the Group stopped federating puts `announced_object` back
   to the previous announced version until the resume replay sends it.
7. Otherwise, including a row announced before migration 097 added
   `announced_object` and not updated since: 404.

A browser gets a `302` to the subject's Coves web page in place of the
200: a request whose `Accept` names `text/html` or
`application/xhtml+xml` and neither `application/activity+json` nor
`application/ld+json` (a peer that also lists `text/html` gets the JSON).
The page is built from the configured user origin and the Group's
community handle: `<origin>/c/<handle>/post/<author DID>/<rkey>` for a
post, and for a comment
`<origin>/c/<handle>/post/<root author DID>/<root rkey>/comment/<commenter DID>/<rkey>`,
the root read from the comment record's `reply.root`. A Group with no
handle, or a comment whose root cannot be read, serves the JSON. The 200
and the 302 both carry `Vary: Accept`; the 404 and 410 answers are the
same for a browser as for a peer, so the redirect never names a subject
the JSON path would not serve.

A deleted subject keeps no `announced_object`. The 200 and `Tombstone`
answers are cached under the Group (the `groupcache` TTL and bound), and
every write that changes the served document (an announced `Update`, a
claim-time cancel of one, the author's delete, held, release, the Group's
deletion, a resume replay, the author's federation record or purge)
invalidates the Group's entries after it commits. The 404s and the plain 410
are not cached.
`GET /ap/activity/{hash}` of a Group `Announce{Create}` or
`Announce{Update}` answers 410 once its post is `deleted`, `held` or
`removed`. A Group's moderation `Announce{Delete}` is served whatever its
subject's state.

The Group outbox serves the 50 most recently announced posts in state
`announced`, newest first by first announce, as inline `Announce{Create{Page}}`
items with the ids of the `Create` the followers were sent and the content of
the last announced edit (after an `Update` cancelled at claim, the version
peers hold, until the owed `Update` is sent). Held, removed and deleted posts, and posts whose author
persona is tombstoned, are left out; a restored post is back.

#### Native comments and votes in hosted Groups

With the switch on, every native `social.coves.community.comment` and
`social.coves.feed.vote` commit is offered to the hosted-Group fan-out first;
a comment or vote outside a hosted Group goes on to the bridged path
unchanged. The Group announces them the way it announces posts: one Group
`Announce` per activity, inner actor the commenter's or voter's persona, inner
author and inner kind stored on the row, so a comment `Delete` and a vote
`Undo` are retractions under the consent rules above.

- A comment is announced only when its thread root (`reply.root`) is a post
  the Group announced (not `held`, `deleted` or `create_withheld`) and its
  parent (`reply.parent`) is that root or a comment peers were sent (one the
  Group announced, or one deleted after it was announced: Coves keeps a
  deleted comment as its thread's placeholder). Otherwise nothing is
  announced. Create, edit and delete announce `Create{Note}`,
  `Update{Note}` and `Delete`; the Note's `inReplyTo` is the parent's object
  id and its `audience` the Group. The comment gets a row in
  `group_announce_states` (`subject_kind` `comment`, no acceptance key) that
  moves from `announced` to `deleted`; a deleted comment's row keeps only
  its reply refs. A replayed create, or an edit at the last announced CID,
  announces nothing. An edit of a comment peers were never sent announces
  nothing (Coves keeps a comment hidden at create hidden). An edit whose
  `reply.root` or `reply.parent` (uri or cid) differs from the comment's
  stored ones announces nothing: Coves refuses it, threading references are
  immutable.
- A new comment deeper than Lemmy's nesting cap of 50 (a comment on the post
  is at depth 1) announces nothing and counts in the expvar map
  `tidepool_fanout_comment_refusals` under `depth`, as the direct path
  refuses it.
- A vote on a post or comment the Group announced announces the voter's
  `Like` or `Dislike`, recorded in `outbound_votes` (`community_did` the Group,
  `record_cid` the vote record's CID). A re-cast at the same key is a new
  activity; a replay at the same CID announces nothing; a cast after the
  vote's retraction is a new activity. A vote delete announces the `Undo`
  embedding the live vote activity, and nothing for a vote never announced.
  A re-cast or delete cancels the held deliveries (a voter's takedown pause)
  of the Announce it replaces or withdraws, even when the re-cast itself is
  refused; a held one whose vote is no longer live is cancelled at its
  release, and a poisoned one is not redriven (as for direct votes). A
  delivered Group Announce settles the vote row as a direct vote's delivery
  does: the `Like`/`Dislike` marks it `delivered`, the `Undo` clears it. The
  destructive opt-out withdraws a standing Group vote with the Group's
  `Announce` of the voter's `Undo` (owed instead while the Group does not
  federate).
- A Group that does not federate announces no comment or vote. A comment
  records its transition as unsent (`create_withheld`, `update_owed`,
  `delete_owed`) as posts do, and an edit reverted to the announced version
  drops the owed `update_owed`. A new vote writes nothing. The delete of an
  announced vote marks its row retracting (so the voter's next vote on the
  subject is not blocked) with `outbound_votes.unsent_transition` set to
  `undo_owed`: the resume replay sends that `Undo` once. A re-cast
  at the same key after the resume replaces the owed `Undo`.
- An author who opted out has no comment or vote announced; their deletes
  are still announced.
- A comment create or edit, and a vote, whose author is under a ban in force
  at the fan-out's clock announces nothing and counts in the expvar map
  `tidepool_fanout_ban_refusals` under the reason: `community_ban` (the
  community's mirrored ban record has no `expiresAt` or one in the future),
  `account_takedown_label` (the DID's latest account `!takedown` label is
  not negated and its `exp` is absent or in the future), or
  `account_status_takedown` (the persona holds a confirmed `#account`
  takendown or suspended status). The delete of an announced comment or vote
  is still announced.

The ban mirror (`hosted_community_bans`, one row per community and subject)
holds each hosted community's `social.coves.moderation.ban` records. Each
restart reconcile, and each mint of a Group from the firehose, loads a
community's mirror: it resolves the community repo's PDS from its `did:plc`
DID document (a start whose resolver cannot resolve PDS endpoints fails) and
pages the unauthenticated `com.atproto.repo.listRecords` for that
collection, within two minutes in all. The listing replaces the community's
mirror only when every page succeeds; a failed load leaves the mirror as it
was, counts in `tidepool_hosted_community_reconcile_failures` and is retried
on every subscriber-count refresh tick until it succeeds. A load may run
beside the firehose: the listing records the database clock before its
first page, a row the firehose wrote after that is neither overwritten nor
dropped, and a firehose delete after it (kept as a tombstone in
`hosted_community_ban_deletes`) is not undone by a listing that read the
record first. The consumer subscribes to `social.coves.moderation.ban`: a
create or update in a hosted community repo upserts the subject's row
(Coves rewrites a ban in place at `BanRecordKey(subject)` for an expiry
change or a re-ban), and a delete removes it. A record whose key is not its
subject's ban key, or with a missing subject, a subject that is not a DID,
or an unparsable `expiresAt`, is ignored and counted in
`tidepool_hosted_community_record_skips`; a ban the mirror already holds at
that record is kept (fail closed), by the firehose and by the listing alike.
A `moderator` that is not a DID is not stored (the ban is), and `createdAt`
is not read. Ban commits in a repo whose Group is not yet minted are skipped;
the load at mint reads them. With the switch off ban records are not read.

While the Group federates, a firehose ban commit is announced to its
accepted followers; the listing loads announce nothing. A create or update
sends `Announce{Block}` when the subject has an AP actor (a bridged DID's
`bridged_actors` id, or a native account's enabled persona; none is
minted), the ban's `expiresAt` has not passed, and no `Block` is kept for
the record or the kept one's `endTime` differs from the new `expiresAt`
(changed, set or removed; a re-ban after a lapse is such a change). A ban
whose `expiresAt` has already passed, at its create or at an update, sends
no `Block`: PieFed's `ban_user` (`app/activitypub/util.py`) stores a
`ban_until` only when it is in the future, so a past `endTime` would ban
for good. When a `Block` with another `endTime` (permanent, or ending
later) is kept for that record, it still stands at peers, so it is undone
as for the record's delete (below): a permanent ban shortened to an expiry
that has passed by the time the update is consumed sends
`Announce{Undo{Block}}` of the kept `Block`. A replay of the commit the kept `Block` was announced for, and an
update that changes only the `reason`, send nothing. When a `Block` is
kept, the new one follows `Announce{Undo{Block}}` of the kept one (built as
an unban's, below) on the same per-inbox ordering, so a peer that keeps an
existing ban as it is takes the new expiry: PieFed's `ban_user` acts only
`if not existing` and its `unban_user` deletes the `CommunityBan`; Lemmy
0.19 upserts a ban (`CommunityPersonBan::ban`,
`crates/db_schema/src/impls/community.rs`) and takes the `Undo` then the
`Block` alike. The `Block` is acted by the record's `moderator` persona while
that moderator is on the roster, listed to the Group's peers (a
`hosted_community_moderator_listings` row, below), with a persona that can
send and has not opted out, else by the service Person (`.../ap/actor/did:tidepool:moderation`);
the delivery worker rebuilds it as the service Person's if the moderator
cannot act at claim. It is addressed to Public with the Group in `cc` and
`audience`, has the Group as `target`, `removeData: false`, no `summary`
(Coves shows a ban's reason only to the banned account), and for an
expiring ban the expiry as both `endTime` (Lemmy) and `expires` (Mbin 1.11
reads only that), RFC 3339 UTC. Each `Block` id derives from the record
URI and CID, the kept `Block`'s id and the time it is announced, so a
commit back to an earlier CID, or a ban recreated after its delete, gets a
new id that peers do not drop as one they have seen. The last `Block` announced for a record is kept in
`hosted_community_ban_blocks` (by record URI, apart from the mirror, so a
listing that drops the mirror row cannot lose it); the record's delete
sends `Announce{Undo{Block}}` of it, the `Undo` and its embedded `Block`
both acted by the service Person (Lemmy 1.0 requires the two to match), and
drops the kept row. A delete with no kept `Block` sends nothing; with no
accepted follower the kept row is dropped without an `Undo`, and with the
service Person absent nothing is sent, the kept row stays and the record is
kept owed (below). A queued `Block` whose `endTime` has passed by the time
the delivery worker claims it is cancelled (`block_ended`), never sent: a
peer that has it expires it itself, and PieFed would store it as
permanent. Ban commits
while the Group does not federate update the mirror only and are not
replayed when it federates again, except as below.

Roster changes go out the same way. A firehose `community.moderator` create
or update that brings its member into the Group's served moderators
collection (role `owner` or `moderator` and an enabled persona, minted
first; an opted-out member never enters it) sends `Announce{Add}` with the
member's persona as `object` and `<groupActorID>/moderators` as `target`,
addressed as a `Block`. The `Add` is acted by the record's `moderator`
persona under the same rule as a `Block` (an admin not on the roster, no
`moderator`, or one who cannot act gives the service Person), and is
rebuilt as the service Person's at claim the same way. A member the
collection already serves gets no `Add`: an ownership transfer (two role
updates, in either order) only reorders the collection, and a create whose
persona mint failed announces its `Add` when the event is retried. Each
listed member is kept in `hosted_community_moderator_listings` (by role
record URI, apart from the roster mirror, which every refresh replaces):
a live `Add` keeps it, and a mint or reconcile refresh of a Group with no
accepted follower keeps every member the collection then serves without
announcing anything. A refresh of a followed Group keeps nobody, so a
member it reads before the firehose delivers their role create still gets
the create's `Add`. A refresh never drops a kept row. With neither the
moderator nor the service Person able to act, an `Add` (or a `Remove`) is
not sent, the kept row is left as it was and the record is kept owed
(below), so it is sent once the service Person is back. Each `Add` id
derives from the role record URI and the time the member was kept, so a
member added again after a removal gets a new one. A role record delete, or an update to a role Coves does
not know, of a kept member sends `Announce{Remove}` of the same `object`
and `target`, acted by the service Person, and drops the kept row; with no
kept row it sends nothing. Roster commits while the Group does not
federate update the mirror only.

A `Block`, `Undo{Block}`, `Add` or `Remove` Announce carries its ban or role
record's at-uri on its outbound row. When a delivery of one is cancelled at
claim (the Group stopped federating, or nobody can act it), or when nobody
could act it at enqueue, the record is kept owed
(`hosted_community_moderation_owed`). Once the Group federates
again, in the transaction that makes it federate and on every reconciler
tick, each owed record has its cancelled deliveries to current followers
revived in their original order (unless a later Announce of the record was
already delivered at that inbox, or the delivery is a `Block` whose
`endTime` has passed), then gets what its current state still
lacks, decided as the live paths decide it: a ban in force with no kept
`Block` (or another `endTime`) its `Block`, a kept `Block` whose ban is gone
its `Undo`, a served member with no kept row an `Add` by the service Person,
a kept member no longer served a `Remove`. Records stay owed while the
service Person is absent. A ban or roster commit made while the Group did
not federate is sent this way only when its record was already owed.

#### Community removals in hosted Groups

With the switch on, the consumer reads `social.coves.community.removal`
records in minted Group repos (rkey: the subject's removal key; `subject`,
`code`, optional `moderator`). Each record is one removal source of its post
or comment in `group_removal_sources`; Tidepool never calls Coves's modlog
API. When a subject's source set becomes non-empty the subject goes to
`removed` and the Group announces `Announce{Delete}` of the subject's AP id
(a native `/ap/object` URL or a remote author's own id) with `summary` the
record's `code`, `to` Public and `cc` and `audience` the Group. When the set
empties the Group announces `Announce{Undo{Delete}}` of that same `Delete`
and the subject goes back to `announced`; a post whose acceptance is not yet
back stays `held` until the acceptance create arrives, which then sends the
`Undo` and the catch-up below. A comment has no acceptance, so
its `Undo` goes out when its sources clear. After the `Undo` a restore
sends one `Update` at the subject's current version when it differs from the
version last announced (author edits made while removed are stored and
announced nothing), or when the `Update` of the version last announced was
cancelled at its claim, on the same (Group, inbox) queue; a comment whose root
post is still removed gets its `Update` at the root's restore instead,
because a peer refuses an `Update` under a removed post. Native replies made
while the thread's root post is removed, or after its removal cleared but
before the acceptance that carries the restore, are held (`reply_held`).
After the root's restore and its `Update`, the root's thread is caught up
in thread order, parent before child (a root `Update` that waits for a
persona, a record fetch or a newer acceptance holds the thread; one refused
for good, because the root's author may not federate or it fails to build,
does not, and the thread goes out under the version peers hold): each held reply's `Create` at its
current version, re-checked against the depth cap, bans, the author's
consent and its own removal, and one `Update` of each announced comment
edited while the root was removed. A held reply deleted meanwhile sends
nothing, one that fails a re-check is never announced, one removed itself
gets its first `Create` when its own removal clears, and a reply under it
follows its `Create`. A held reply whose `Create` fails is rolled back alone
and sent by the Group's retry pass; the restore still goes out. So is a
native comment edit whose catch-up `Update` fails, or waits on a root
`Update` that is then reverted: it is recorded `update_owed`. An owed
comment `Update` waits while its root is removed or held, and the root's
restore catches it up. A reply by
an author who has opted out is not held. Native replies under a removed
comment of an announced post are announced at once, as Coves shows them
under a placeholder; the comment's restore sends no reply `Create`. Remote
replies delivered directly under a removed comment of an announced post are
accepted and announced the same way; one under a removed post is refused
(`root_removed`). A
removal sends no author `Delete`. A subject the Group
never announced records the source and sends nothing; the author's delete
of a `removed` subject sends the author's `Delete`, after which clearing the
sources sends nothing. A record consumed again sends nothing.

The inner actor is a `Person`, never the Group. A removal is acted by the
persona of the moderator the record's `moderator` names when that DID is on
the community's roster, listed to the Group's peers (a
`hosted_community_moderator_listings` row: PieFed refuses moderation by a
moderator its `Add` never reached), with a persona that can send (enabled,
not delivery-paused or tombstoned) and has not opted out of federation;
otherwise (an admin not on the roster, a moderator never listed to peers, a
stopped or opted-out moderator, no `moderator`) by the service Person `@moderation@<user origin>`, with no inner
author. Every restore is acted by the service Person, as are both the
`Undo` and the `Delete` it embeds (Lemmy 1.0 requires the two actors to
match).

Moderation `Announce`s (`inner_kind` `moderation_delete` and
`moderation_undo_delete`, and the ban and roster kinds) are not the
moderator's own outward work: the consent sweep, the consent recheck at
claim and the takedown-pause hold never cancel or hold them, and an
operator switch aimed at the moderator alone (`OUTBOUND_DISABLED_ACTORS`,
or an actor cancel through `POST /admin/outbound/cancel`) sends them as the
service Person instead of parking or cancelling them; fan-out builds new
ones for the service Person while the moderator is listed. A host,
community or global switch parks them with their moderator kept. At claim, when the inner moderator is disabled,
delivery-paused, takedown-paused, opted out, or no longer on the Group's
roster and listed to its peers with a persona, the worker rewrites the stored `Delete` once for the
service Person (same ids, object and `summary`; inner author cleared; the
one exception to stored payloads never changing, so `GET /ap/activity`
serves the service Person's version from then on) and sends it in its
place in the (Group, inbox) queue. Deliveries already sent are not sent
again, so one inbox may hold the moderator's `Delete` and another the
service Person's. Without a service Person the delivery is cancelled, not
sent, also when the moderator is blocked only by `OUTBOUND_DISABLED_ACTORS`
(`moderation_actor_absent`), logged, and its removal recorded owed: the
Group's retry pass sends it once someone can act it. The fan-out and the
worker decide who can act with the same check, so while nobody can, the
retry pass enqueues nothing and the removal stays owed. A removal or restore made
while the Group does not federate is recorded and sent on resume (see
"Resume after a Group federates again"), except that a removed Group (public,
neither frozen nor deleted) sends a removal's `Delete` at once when a peer
may hold the subject: a delivery of its `Create` or `Update` was delivered
or attempted, or the Group stored a remote author's `Create` or `Update` of
it and an accepted follower inbox of the Group is on that author's host
(hostname without regard to case, port ignored): the author's host holds
what it authored and is sent no `Announce` of it, so it has no delivery. A
remote author's host that does not follow the Group does not count. A removed subject is served as a
410 `Tombstone` until it is restored, and each removal and restore drops the
Group's cached documents.

#### Direct deliveries to hosted Groups

With the switch on, an activity posted to the Coves inbox (`/ap/inbox` on the
user origin) that names a hosted Group passes the direct-delivery gate. It
names a Group when that Group's exact actor id (`<user origin>/ap/actor/<did>`,
a minted Group in any federation state) is in its `to`, `cc` or `audience`, or,
for an `Undo`, in those of the activity it embeds; the same Group named twice
counts once. A `Follow` or `Undo{Follow}` keeps the dispatch above, and so does
a `Delete` or `Update` whose object is the activity's own actor (the actor
lifecycle path). The bridge
`/inbox` has no gate: a hosted-Group vote delivered there is a bare vote and is
dropped (`tidepool_vote_bare_dropped`), as is a vote naming no hosted Group, and
every vote with the switch off. `inbox_events.coves_inbox` records which inbox
received an event.

The gate admits a `Like` or `Dislike` (a vote), and an `Undo` of one (a vote
retraction), that names exactly one hosted Group, and a remote author's
comment activity (`Create{Note}`, `Update{Note}`, `Delete`; see Remote
comments in hosted Groups below) or post activity (`Create{Page}`,
`Update{Page}`, `Delete`; see Remote posts in hosted Groups below), or a
`Flag` of one object (a report; see Remote reports in hosted Groups below). Every refusal is counted in
the expvar map `tidepool_direct_delivery_refusals` under its reason:

- `too_many_addresses`: it names more than 64 distinct IRIs of the shape
  `<user origin>/ap/actor/did:...` (Groups and personas alike), which are
  looked up in one query otherwise. Refused at the door with 403, before any
  lookup.
- `host_blocked`: the signer's host is blocked, or has no form a block could
  name. Refused at the door with 403, where
  `tidepool_inbox_blocked_host_refusals` counts it too, and again by the
  worker for a delivery whose host was blocked after the door let it through.
  One exception: an author's `Delete` of their own post or comment is applied
  from a blocked host (remote deletes are retracted from every path). The
  stored-author check still refuses a `Delete` of anyone else's object
  (`not_stored_author`), so a blocked host can take down only its own users'
  content; every other kind from it stays `host_blocked`.
- `signer_mismatch`: the activity's `actor` is not exactly the verified
  signer, on the same host or another. Refused at the door with 403.
- `several_groups`: it names more than one hosted Group.
- `foreign_activity_id`: the activity's id is not on its signer's authority
  (scheme and host), so a signer cannot store a vote under another server's
  activity id.
- `unsupported_type`: it is none of the kinds the gate admits (a vote, an
  `Undo` of one, a comment or a post activity, a `Flag`), or one of the
  wrong shape (see Remote comments in hosted Groups below); a `Flag` with
  no object, or any `Flag` while reports are not wired (the switch off).
- `group_not_federating`: the Group does not federate
  (`FederationState.Federates`). A retraction is never refused for this: it
  is applied whatever the Group's state, and its re-announce is owed (see
  Re-announced remote votes below). With the switch off the Coves inbox
  still takes a vote `Undo` naming a hosted Group through the gate, since
  the legacy path drops a bare vote `Undo`.
- `subject_not_in_group`: the vote's object is not
  `<user origin>/ap/object/<did>/<collection>/<rkey>`, nor a remote post's
  or comment's own AP id mapped in `ap_objects`, of a subject announced
  in that Group (state `announced`, not `create_withheld`); a post announced
  in another Group, or deleted or held since, is refused. A retraction's
  subject (from the stored vote, or the embedded vote) must have a state row
  in that Group in any state.
- `voter_banned`: the voter has a Tidepool repo and is under a ban in force in
  the Group's community (`community_ban`, `account_takedown_label` or
  `account_status_takedown`, as for the fan-out). The ban and the vote's
  subject are checked again in the transaction that counts the vote, under
  the Group's row, so a ban or removal committed meanwhile refuses it.
- `undo_not_by_actor`: the `Undo`'s actor is not the voter. An embedded vote
  naming another actor is refused, and so is an `Undo` naming the id of a
  stored `vote_events` row by another voter, whatever actor its embedded vote
  claims.
- `undo_unknown_vote`: the `Undo` names only a vote id with no stored row (or
  an embedded vote with no object), so it names no subject. The vote, if it
  arrives later, is counted.

Refusals other than the door's are answered 202 and skipped by the worker.

An admitted vote counts on the native subject, keyed by its object id with
`subject_at_uri` the post's at-uri, so `getVoteAggregates` answers it for that
at-uri. The signature verified it: its `vote_events` row has `origin_check`
`verified`, and the vote is never fetched. A voter without a Tidepool repo is
not minted (no PLC call, no `bridged_actors` row) and its vote stays in the
aggregate. A voter with a repo gets a `social.coves.feed.vote` record as for
any verified vote (`BRIDGED_VOTE_RECORDS`), whose subject is the post's at-uri
and the `record_cid` of its `group_announce_states` row; the aggregate then
excludes it. An admitted retraction removes the Undo actor's vote on the
subject, which may since have been deleted: the stored vote it names, or, for
an embedded vote with a fresh id (Lemmy 0.19 clears a vote that way, typed
`Like` even for a `Dislike`), the Undo actor's live vote on the embedded
subject. An admitted delivery is queued under the Group's actor id as its
ordering key, so a vote and its `Undo` are processed in order however each
addresses the Group.

#### Re-announced remote votes

An admitted vote or retraction that changes the count is stored and announced
by the Group. The store and the enqueue run inside the aggregator's
transaction that writes the vote's `vote_events` row or marks one undone, so
the count, the stored row and the `Announce` commit or roll back together,
and a vote or retraction that changes nothing (a duplicate id, a vote counted
before this store existed, an `Undo` with no live vote to retract) is neither
stored nor announced. In that transaction the Group's `hosted_communities`
row is held and rechecked as federating (a retraction while it does not
federate is still stored and its `Announce` enqueued: the claim cancels it
`group_not_federating` and records it owed, and it goes out when the Group
federates again), the verbatim signed request body is
stored in `stored_inbound_activities` (activity id, Group, actor, type, body,
subject at-uri, received time; one row per activity id), and one `Announce`
is enqueued whose `object` is that body embedded unchanged, to every accepted
follower inbox of the Group except those on the host of the activity's id:
the sending instance already holds the activity, and Lemmy answers 400 to an
`Announce` of a comment or post it created itself. Hosts are compared by
hostname without regard to case, and the comparison ignores the port. When
every follower inbox of the Group is on the sending instance's host, the
activity is stored and applied, and no outbound activity or delivery is
written; the Group's `Announce` id then has no activity to serve at
`GET /ap/activity`, and a later acceptance of the same stored activity is
not refused `already_announced`. The same rule holds for every
re-announce of a remote author's stored activity (a comment's or post's
`Create`, `Update` and `Delete`, live or replayed on resume). Its id is
`<origin of the Group actor id>/ap/activity/<sha256("tidepool:group-reannounce:v1"
"\n" groupActorID "\n" innerActivityID)>`. Only the insert that creates the
stored row enqueues, so a replayed or retried delivery is announced once. A
refused vote is neither stored nor announced; one applied after the Group
stopped federating stays counted and is not announced. An `Undo` first
cancels the held `Announce` deliveries of the voter's withdrawn votes on the
subject. No Tidepool URL is minted for the stored activity: it is
dereferenceable at its own id on the sender's host only.

The body is embedded verbatim, not re-serialized, so before a vote is counted
the worker refuses (`malformed_body`) any body whose bytes could mean
something other to a peer than what the gate checked, or that the outbound
queue's jsonb column cannot hold:

- a body over 64 KiB (peers send votes of a few hundred bytes);
- an IRI the gate reads longer than 2,048 bytes: the signer, the activity's
  `id`, `actor` and `object`, each `to`, `cc` and `audience` entry, and an
  `Undo`'s inner `id`, `actor` and `object` (peers' IRIs are under 200
  bytes; a few-KB one cannot be a key of the `vote_events` indexes);
- any other string longer than 2,048 bytes, unless it is text: `content`,
  `summary`, `name`, `description`, `publicKeyPem`, `_misskey_content`,
  `_misskey_summary`, or a value in `contentMap`, `summaryMap` or `nameMap`.
  The parser clears an IRI over 8 KiB, so the gate cannot see one that the
  re-announce would carry;
- invalid UTF-8, a `\u0000` escape, or an unpaired surrogate escape;
- objects and arrays nested deeper than 32 (the outermost object is depth
  1; the inbox door applies the same cap to every payload);
- a number longer than 64 characters (jsonb numeric holds at most 16,383
  fractional digits), a number with an exponent beyond ±400 (past float64's
  range), or numbers that together print to more than 64 KiB: jsonb stores a numeric compactly
  but prints it in full decimal, so `1e-10000` is 8 bytes in and 10,002
  characters out, and enough of them make a payload no read can render;
- in any JSON object of the body, two keys equal under case folding (an
  exact duplicate included), or a key that case-folds to a field Tidepool's
  parser reads (`id`, `type`, `actor`, `object`, `to`, `cc`, `audience` and
  the rest of `ap.Object`) without being spelled exactly so: Go's decoder
  matches such keys case-insensitively, last one winning, while Lemmy
  (serde) and PieFed (Python dicts) read keys exactly;
- an `id`, `type` or `actor` that is not a JSON string (Tidepool's parser
  takes the first element of an array);
- a vote whose `object` is not an IRI string; an `Undo` whose `object` is
  neither an IRI string nor an object with a string `id` and, when present,
  string `type`, `actor` and `object`.

Whatever else the body trips inside the transaction that counts or
retracts the vote (the `Announce` encoder's error, or SQLSTATE class 22 or
54 from any statement, the `vote_events` write included), rolls the
count back and is refused the same way (`malformed_body`), completing the
inbox event instead of retrying it; transient failures still retry.

Lemmy, PieFed and Mbin send votes in exactly these shapes, so verbatim
embedding loses no peer. An `Undo` is admitted only when its undone vote's id
is on its signer's authority (else `foreign_activity_id`), and when that id
names a counted vote, an embedded vote must carry that vote's direction and
subject, and an untyped one may name no other subject (else
`undo_vote_mismatch`); an `Undo` with an unknown id (Lemmy 0.19
embeds a fresh id typed `Like`) retracts the signer's live vote on the
subject it names. As a backstop, the outbound worker poisons a delivery whose stored activity
Postgres refuses to render with a program limit or a data exception (class
`payload_unreadable`, counter `tidepool_outbound_unreadable_payloads`), so
the rows behind it on its ordering key proceed. Out of memory (53200) can be
transient, so it is retried with backoff under the same class: a legacy
delivery is poisoned at the attempt cap, a Group delivery never is (a local
error). Delivering the Group's `Announce` never settles a native
persona's `outbound_votes` row: only an announce whose inner author is that
row's actor does.

The `Announce` row's inner kind is the stored activity's type (`Like`,
`Dislike` or `Undo`, and for a remote comment `Create`, `Update` or
`Delete`). Its inner author is the voter's DID when the voter has a
Tidepool repo (a `bridged_actors` row with `repo_state`), and null for a
repo-less voter, who is never minted. At claim the worker checks a
non-null inner author by the table it is in:

- in `ap_actors` (a native persona): `Enabled`, `DeliveryPaused`, takedown
  pause sources and `federation_prefs`, as for native posts;
- in `bridged_actors`: `consent_state` `nobridge` or `deleted` cancels the
  delivery (a retraction, a vote's `Undo` or a comment's `Delete`, is still
  delivered), and a standing account
  `!takedown` label on the DID holds it (`held`, reason pause) until the
  label is negated or lapses, when the label applier puts it back on the
  queue; a held vote whose `vote_events` row is no longer live (marked
  undone, or gone) is cancelled instead;
- in neither: cancelled.

The per-actor kill switch applies to the inner author in either table.

#### Remote comments in hosted Groups

With the switch on, a remote author comments in a hosted Group by delivering
`Create{Note}`, `Update{Note}` or `Delete` to the Coves inbox, addressed to
the Group as for votes (see "Direct deliveries to hosted Groups"). The gate checks authorship before any
lookup:

- a `Create` or `Update` whose object is neither a `Note` nor a `Page` (a
  post, see Remote posts in hosted Groups below) is `unsupported_type`;
- the Note's `attributedTo` must be exactly one actor, the activity's
  `actor` (else `attributed_to_mismatch`), and the Note's id must be on the
  signer's authority (else `foreign_object_id`);
- the activity and the Note must each be addressed to the public collection
  in `to` or `cc` (the full IRI, `as:Public` or `Public`; `audience` alone
  does not count), else `not_public`: the Group would otherwise publish a
  private reply to every follower;
- the Note's own `to`, `cc` and `audience` name Groups as the activity's do,
  so a Note addressed to a second hosted Group is `several_groups`;
- a `Delete` carrying a `summary` (Lemmy's form of a moderator's removal) is
  `moderator_delete`; a `Delete` whose object is not on the signer's
  authority is `unsupported_type`;
- an `Undo{Delete}` is `undo_delete_unsupported`: a deleted comment stays
  deleted.

The body cap for a `Create` or `Update` of a Note or a Page is 256 KiB
(64 KiB for votes, their `Undo`s, `Delete`s and `Flag`s). A Note must
carry string `id`, `type`, `attributedTo`, `content` and `inReplyTo`; a
`Delete`'s object is an IRI or
an object with a string `id`. Anything else is `malformed_body`. An embedded
Note's `attributedTo`, `inReplyTo` and `url`, and each `href` and `url` of
its `tag` and `attachment` entries (re-announced verbatim), count among the
IRIs capped at 2,048 bytes.

The worker then applies the activity, refusing under these reasons:

- `group_not_federating`: a `Create` or `Update` while the Group does not
  federate. The author's `Delete` is applied whatever the Group's state (see
  below).
- `subject_not_in_group`: a `Create`'s `inReplyTo` names nothing stored, or
  a subject with no state row in the Group; an `Update` or `Delete` names a
  Note that is not a comment of the Group; a `Create` of a Note already
  mapped as another Group's comment, or a reply whose parent comment peers
  were never sent, is refused the same way.
- Root rules, for a `Create` and an `Update`: the thread's root must be a
  post the Group announced and still holds. A root never accepted (not
  `announced`, or `create_withheld`) is `root_not_accepted`, a held one
  `root_held`, a deleted one `root_deleted`, one removed by the community
  `root_removed`. Nothing is written or announced.
- Parent rules: `inReplyTo` names the root post (a native post by its
  `/ap/object` URL, any other by its `ap_objects` mapping) or a comment of the
  Group peers were sent (announced, deleted after it was announced, or
  removed by the community after it was announced). A
  reply to a comment takes that comment's stored reply root as its root.
- `comment_too_deep`: a `Create` replying beyond Lemmy's nesting cap of 50,
  as the native fan-out refuses one.
- `comment_deleted`: a `Create` or `Update` names a deleted comment, or a
  `Delete` names one already deleted.
- `comment_removed`: an `Update` names a comment the community removed.
  Peers hold its removal; nothing is written or announced.
- `not_stored_author`: an `Update`, `Delete` or repeated `Create` of a stored
  comment by an actor who is not its stored author. The stored author
  decides; a refetch never does. A repeated `Create` by the stored author is
  skipped as already stored, and nothing is written or announced.
- `edit_moves_comment`: an `Update` whose `inReplyTo` names another parent
  than the stored comment's. An edit keeps the stored reply root and parent.
- `author_community_banned`: a community ban in force on the author in the
  Group's community; `author_account_takedown`: a standing account
  `!takedown` label on the author's DID, or an account-status takedown (both
  from `store.BanInForceTx`). Checked for a `Create` and an `Update`, not for
  a `Delete`.
- `content_too_long`: the Note's whole content, converted to the comment's
  text, is over 10,000 graphemes or 100,000 bytes, its Markdown is over
  504,096 bytes, or its record would be over 1 MiB.
  A Page, Note or Article whose decoded `content` or `source` is over 512 KiB
  (524,288 bytes, the admission cap) is refused before any conversion: a
  mirrored one is skipped, and a direct write refuses it with this reason. A
  direct delivery that large is normally `malformed_body` first, for its
  256 KiB body cap.
- `too_many_spoilers`: the content has more distinct spoiler ranges than a
  record holds facets (200); storing it would cut the text.
- `comment_empty`: the content converts to no text and no inline image (an
  attachment-only reply).
- `malformed_body` also covers a Note with no usable `published` time (the
  record key is derived from it), a body Postgres refuses for good
  (SQLSTATE class 22 or 54), or Markdown that exceeds the parser limits.
  Spoiler blocks, quotes, lists and list items share 64 levels of nesting.
  Each list and its item count separately. The parser also limits each body
  to 262,144 checks of open containers across subsequent lines, including
  blank lines, and to a fixed budget (67,108,864 units, about one per byte
  or node visited) for work that inline markup, tables and link reference
  definitions repeat over the same text. Blocks and inline markup together
  can nest at most 200 levels when rendered. Link destinations shown because
  the link has no text can total at most the body's length plus 65,536
  bytes. These limits are independent of reply depth and facet count.
  Mirrored posts and comments that hit any of them are skipped, so an
  over-limit edit leaves the previous record intact. So is a body whose text
  would be cut to nothing.
  A body with no Markdown `source` is converted from its HTML `content`
  under limits of the same kind: 1 MiB of HTML, 150,000 nodes and attributes
  the parser could create, 30,000 parsed nodes, 512 open elements and a fixed
  budget (67,108,864 units) for the work of converting it. The 1 MiB is the
  conversion's own ceiling: a size cap applied when the object is received or
  fetched may refuse the body earlier. Elements nested
  more than 24 levels deep are replaced by their content, except that a
  `<details>` that deep refuses the body. Of `svg` and `math` only the text is
  kept; one that is never closed, or whose markup leaves unclear what is text
  and what is script or style source, refuses the body. A body containing `:::`
  (or `||` from PyLova), which can delimit a spoiler, is refused when it has `svg` or
  `math`, elements nested too deep, or so much formatting that the tags are not
  all parsed as formatting: a delimiter could then pair with the wrong one. An
  actor's bio or a community's description that is refused is omitted and the
  actor still bridged.
- `author_not_bridgeable`: the author cannot be bridged (`#nobridge` or
  `#nobot`, no usable `preferredUsername`, a tombstoned actor).
- `comment_not_written`: the materializer skipped the comment for any other
  reason (a concurrent binding of its Note to another community, say).

Content checks run before the author is minted; the text is never cut, so
the record holds what the Group re-announces.

Its inline images are fetched after the author is minted and placed as a
bridged comment's (see Comment images), under a hosted-Group post's bounds:
at most 8 fetches, failures included, all within the 45-second direct media
budget; images that do not arrive in time stay links.

Refusals are counted in `tidepool_direct_delivery_refusals`, answered 202 and
skipped, as for votes.

An admitted comment is written as a `social.coves.community.comment` record
in the remote author's Tidepool repo, with `reply.root` and `reply.parent`
strongRefs to the stored CIDs, and an `ap_objects` mapping from the Note id
to that record with `community_did` the Group. The author is minted through
the materializer's mint path (`EnsureActor`, behind the mint gate) outside
any transaction; a mint over the PLC budget is parked by the queue and
retried, not refused. Then the record write (or delete), the comment's
`group_announce_states` row, the stored activity and the Group's `Announce`
commit in one transaction, and a refusal decided in it rolls the record
back. For a `Create` or `Update` it rechecks under lock that the Group
federates, that the thread holds (and, for a `Create`, the nesting cap) and
that the comment is not deleted; the ban check (`store.BanInForceTx`) reads
the ban mirror and labels in the same transaction without locking them. For
a `Delete` it rechecks under lock that the comment is not already deleted.
Locks are taken in this order: the repo commit lock, the Group's
`hosted_communities` row (shared), the thread's root's and then its
parent's state rows, the comment's state row, its takedown subject lock,
then delivery rows; the native fan-out locks a comment's thread the same
way, ancestors first. The Group announces the verbatim activity once, as
for re-announced votes, with the author's DID as the `Announce` row's
inner author, so that DID's per-author controls apply at claim, and a
`Create`'s or `Update`'s `Announce` records the comment's at-uri as its
object (`object_at_uri`), so a held `Announce` of a comment deleted since is
cancelled on release and `GET /ap/activity` answers 410 for it, as for
native rows. A `Delete` leaves the comment's state `deleted` with only its
thread kept, so replies under it still thread. The author's `Delete` while
the Group does not federate is still applied (removal wins): the record is
deleted, the activity stored, nothing announced, and the comment's state
`deleted` with `unsent_transition` `delete_owed` for the resume replay.

A native user's comment replying to a remote comment (its parent at-uri is
in the remote author's Tidepool repo) is announced with `inReplyTo` the
remote Note's original id from its `ap_objects` mapping, so peers thread it
under the Note they already hold. A native parent keeps its `/ap/object`
URL.

#### Remote posts in hosted Groups

With the switch on, a remote author posts in a hosted Group by delivering
`Create{Page}`, `Update{Page}` or `Delete` to the Coves inbox, addressed to
the Group as for comments (see "Direct deliveries to hosted Groups"). The gate applies the Note's rules to a
Page: `attributedTo` exactly the activity's `actor`
(`attributed_to_mismatch`), the Page's id on the signer's authority
(`foreign_object_id`), the activity and the Page addressed to the public
collection (`not_public`), the Page's `audience` present and naming the
Group alone and the activity's absent or naming the Group alone
(`foreign_audience`: Lemmy files a Page under its audience, or with none
under a community in `to` or `cc`, so the Group would vouch for a post in
another community; the worker also refuses `foreign_audience` a Page whose
activity or Page addresses name another community Tidepool knows: a bridged
community or another Group actor), a
`Delete` with a `summary` refused
`moderator_delete`, and an `Undo{Delete}` refused `undo_delete_unsupported`.
The Page's `url`, its `image` (id and url) and each `href` and `url` of its
`tag` and `attachment` entries count among the IRIs capped at 2,048 bytes.
The body cap is 256 KiB, and the Page must carry string `id`, `type` and
`attributedTo`, and a `name` and `content` that are strings or null when
present (Mbin sends a body-less entry's `content` as null); anything else
is `malformed_body`. The case-folding key check covers every field the
decoder reads in nested objects too (a `Link`'s `href`, `url` and
`mediaType`, a `Language`'s `identifier`, `source`, and the rest): a key
spelled `HREF` is `malformed_body`, since Tidepool would read it and peers
would not. A `Delete` goes to the post path when its object
maps a `social.coves.community.postv2` record, to the comment path
otherwise.

The worker then applies the activity, refusing under these reasons:

- `group_not_federating`: a `Create` or `Update` while the Group does not
  federate. The author's `Delete` is applied whatever the Group's state.
- `subject_not_in_group`: a `Create` of a Page already mapped as something
  other than a post of this Group, or an `Update` or `Delete` naming no post
  of the Group.
- `not_stored_author`: an `Update`, `Delete` or repeated `Create` of a
  stored post by an actor who is not its stored author (the
  `group_announce_states` row's `author_did`; a refetch never decides). A
  repeated `Create` by the stored author is skipped as already stored.
- `post_not_accepted`, `post_held`, `post_removed`, `post_deleted`: an
  `Update` applies only to a post Coves currently accepts in the Group
  (state `announced`); with no acceptance yet it is `post_not_accepted`,
  with the acceptance withdrawn `post_held`, on a post the community
  removed `post_removed`, and on a deleted post `post_deleted`. A `Create` or `Delete`
  naming a deleted post is `post_deleted` too.
- `content_too_long`: the title is over 300 graphemes or 3,000 bytes, or
  the whole content, converted, over 50,000 graphemes or 500,000 bytes, or
  its Markdown over 504,096 bytes, or its `content` or `source` over the
  512 KiB admission cap described for comments, or its record over 1 MiB;
  `too_many_spoilers`: more spoiler ranges than a record holds facets. The
  text is never cut, so the record holds what the Group re-announces.
- `malformed_body` also covers a Page with no usable `published` time,
  Markdown or HTML exceeding the same limits as comments, and a body Postgres
  refuses for good (SQLSTATE class 22 or 54). The `Announce` the Group will
  send for a `Create` or `Update` is built and converted to jsonb in the
  write transaction, so such a body is refused before its record is written,
  never when Coves accepts it.
- `author_not_bridgeable`, as for comments (an author whose actor document
  is unusable included); `post_not_written`: the materializer skipped the
  post for any other reason.

The record is built from the Page's markdown `source` (its HTML `content`
when there is none), while the Group re-announces the activity verbatim, so
a peer that renders `content` shows the author's HTML, which can differ
from the markdown Coves shows. Its gallery is assembled as a bridged
post's (see Post images), under tighter bounds: at most 8 images are
fetched, image attachments and inline images together, failures included,
and all of the post's media fetches together run within a 45-second budget
(well under the inbox queue's 2-minute lease); no inline image fetch starts after
it, and images that do not arrive in time are left out of the record (an
inline one stays a link). On an edit, an image not fetched in time or past
the attempt cap keeps the image the record holds for it.

No ban or acceptance is checked at write time: Coves admits the post under
the same policy as a native one. An admitted `Create` is written as a
`social.coves.community.postv2` record naming the Group's community DID in
the remote author's Tidepool repo, with an `ap_objects` mapping from the
Page id; no acceptance record is written. The author is minted through the
materializer's mint path behind the mint gate, outside any transaction; a
mint over the PLC budget is parked by the queue and retried. Then the
record write, the stored activity (`stored_inbound_activities`, with
`subject_uri` the post's at-uri and `record_cid` the CID of the record it
produced) and the post's `group_announce_states` row (state NULL, the
author's DID) commit in one transaction, which rechecks under lock that the
Group federates, that the signer is the post's stored author and that the
post's state still admits the activity. Locks are taken in this order: the
repo commit lock, the Group's `hosted_communities` row (shared), the post's
state row, its takedown subject lock (a `Delete`, on every branch), then
delivery rows: the fan-out's order without its author `ap_actors` share
lock, as on the comment path. A `Create` or `Update` enqueues nothing;
an `Update` refreshes the state row's record and leaves its state as it
was.

The Group announces a remote post only when Coves's acceptance of it is
consumed. Because Jetstream skips Tidepool-hosted author repos, the
acceptance handler never reads the record: when a stored activity produced
a version of the subject, it announces `Announce{<stored Create>}` for the
first acceptance and `Announce{<stored Update>}` for an acceptance update,
choosing a stored activity of that type whose `record_cid` is the accepted
CID, never the latest edit. Several can match, since an edit reverting to
an earlier text produces that text's CID again: the latest received is
chosen, so the revert is announced, not the `Create` peers already hold.
Nothing is announced, and the post's `last_announced_cid` stays what peers
hold, when the author opted out (a persona's preference or the bridged
actor's withdrawn consent), when no stored activity of that type produced
the CID (Coves moving its acceptance back to a version only the `Create`
produced), when that activity's `Announce` was enqueued before (peers apply
an activity id once), or when Postgres refuses its body as jsonb. The last
three are counted in the expvar map `tidepool_fanout_stored_inbound_refusals`
(`no_stored_activity`, `already_announced`, `body_unstorable`), logged,
and never retried.
The activity is embedded as the author sent it, under the re-announce id
`sha256("tidepool:group-reannounce:v1\n" + groupActorID + "\n" + innerID)`,
with the author's DID as inner author and the post's at-uri as
`object_at_uri`; nothing is fetched, translated or minted. The `Announce`
of the `Create` is the subject's outbox item. A post Coves never accepts
is never announced. The author's instance is sent no `Announce` of its own
post, accepted or not (see "Re-announced remote votes").

The author's `Delete` applies the fan-out's author-delete transition in the
transaction that deletes the record: the `Delete` is stored, and a post
peers were sent (state `announced` or `held`) gets one
`Announce{<stored Delete>}` to every follower inbox except those on the
author's host (see "Re-announced remote votes") and becomes `deleted`;
a post never accepted becomes `deleted` and nothing is announced. Coves's
acceptance delete, consumed before or after, holds an announced post or is
a no-op on a deleted one, and a later acceptance create of a deleted post
is ignored. While the Group does not federate the `Delete` is stored and
not announced: a post peers were sent becomes `deleted` with
`unsent_transition` `delete_owed`, while a post never accepted, or first
accepted while the Group did not federate (`create_withheld`, never sent),
becomes `deleted` with nothing owed. A post first accepted while the Group
did not federate is never announced, so its `Delete` is not announced after
the Group federates again either.

#### Remote author deletes outside the Group inbox

A remote author's delete of their post or comment in a hosted Group reaches
the Group's followers however their instance sends it.

A `Delete` that names no hosted Group (addressed to `as:Public` only, its
object an id or an embedded `Tombstone`), or that arrives at the bridge
`/inbox`, goes to the direct delete path when its object maps a remote
author's subject a hosted Group holds. It passes the gate's checks for a
`Delete` naming that Group: the IRIs within bounds (`malformed_body`), the
`actor` the signer (`signer_mismatch`), the id on the signer's authority
(`foreign_activity_id`), no `summary` (`moderator_delete`) and the object on
the signer's authority (`unsupported_type`). Then it is applied exactly as a
`Delete` delivered to the Group: `not_stored_author` for anyone but the
stored author, the subject `deleted`, and the author's `Delete`
re-announced verbatim by the Group (or `delete_owed` while it does not
federate). The same `Delete` delivered again, to either inbox, announces
nothing more. A `Delete` naming an object the bridge has not stored keeps the
bare-delete path, which lays the origin-wide tombstone marker; a direct
`Create` of that object arriving afterwards (the two travel on different
ordering keys) is refused `post_deleted` or `comment_deleted`.

A bare `Delete{Person}` the bridge accepts (signed on the person's own
authority: the person, or their instance's admin) scrubs their bridged
records and marks the account deleted, as before. Then each of their posts
and comments a hosted Group holds and has not deleted becomes `deleted`.
Nothing of the author's can be re-announced (Lemmy 0.19 refuses an
`Announce` of a `Delete{Person}`: the Person is not part of the community),
so the Group announces the service moderation Person's `Delete` of each
subject that peers may hold, with `summary` `Author account deleted`, to
every follower inbox. The same retraction follows the author's `#nobridge` or
`#nobot` opt-out (`summary` `Author withdrew consent to bridging`) and their
home instance's site ban with `removeData` (`summary` `Author banned by their
instance`). Its ids are deterministic per (Group, subject). While
the Group does not federate, is removed, or the service Person is absent, the
subject is recorded `delete_owed` and the resume replay sends the same
`Announce`; one cancelled at its claim records the same. The summary is
stored with the subject when the retraction is applied
(`group_announce_states.author_retraction_summary`), and the replay sends
that one, so restoring consent before the replay does not change what peers'
modlogs show. A subject recorded before that column existed has none; its
replay picks the summary from the author's consent at replay time. A subject peers were
never sent (`create_withheld`, a held reply) is deleted with nothing owed.
The subjects are listed after the account is marked deleted, under the
author's account lock; a direct `Create`'s commit takes that lock and is
refused `author_not_bridgeable` once the account is marked deleted, so a
`Create` racing the deletion is either listed or not written. A subject
that fails is logged and the others still run; the activity is retried.
A cross-authority `Delete{Person}` is refused and changes nothing.

#### Remote reports in hosted Groups

A remote user's report of a hosted Group's subject arrives as a `Flag` (Lemmy
0.19 sends one addressed to the Group in `to` and `audience`, the reported
object as a string or a one-element array, the reason in `summary` and
`content`). The gate admits a `Flag` of one object; a body whose `object` is
anything but an IRI or an array of one IRI, or whose `summary` or `content`
is neither a string nor null, is `malformed_body`. The inbox door limits
`Flag`s per sending host to `FLAGS_PER_HOST_PER_MINUTE` (default 30): one
over the limit is answered 202, dropped and counted `flag_rate_limited`. The
limit is charged once per delivery, so a parked `Flag` processed again is
not charged twice.

The limit is charged at the door before the body checks, so a `Flag` later
refused as `malformed_body` still counts, and a sender's redelivery of a
`Flag` it was answered 202 for is charged again. An admitted `Flag` is
queued under its reporter (ordering key `flag:<actor id>`), not under the
Group: one parked on the mint limits or on Coves's 429s never holds the
Group's other deliveries, and one reporter's `Flag`s are processed one at a
time.

The worker files an admitted `Flag` as a report by its signer:

1. The Group must federate (`group_not_federating`) and the object must be a
   subject announced in it, as for a vote (`subject_not_in_group`). A
   subject with neither a last announced CID nor a record CID is
   `report_unfileable`.
2. A reporter whose report of the subject was filed before files nothing
   again: `remote_report_filings` (migration 103) keeps one row per subject
   at-uri and reporter AP id. The row is claimed before the report is sent
   and marked filed once Coves answered 2xx; a 2xx is never sent again, even
   when marking it fails (logged at ERROR, the event processed). A request
   that got no answer (a transport failure or timeout, the lease running
   out) may have been filed and is sent again by the retry, so filing is at
   least once: Coves takes no idempotency key and does not deduplicate
   ordinary reports.
3. A reporter with a stored identity files as its DID; a stored identity
   that is not bridged (`nobridge`, deleted) is `reporter_consent_withheld`.
   The stored profile is re-read once stale (the profile TTL), so a
   reporter who later adds `#nobridge` or `#nobot` is
   `reporter_consent_withheld` from then on. A reporter with none is minted
   under the follower mint limits (the PLC budget only when no other mint
   waits, no author event parked on the budget,
   `PER_HOST_IDENTITY_MINTS_PER_HOUR` shared with followers); a document
   carrying `#nobridge` or `#nobot` is `reporter_consent_withheld` and
   nothing is minted. A mint a limit refuses parks the event without
   spending an attempt; a parked `Flag` never counts as a parked author. An
   identity that is not a Person is `reporter_not_person`; one the
   materializer cannot bridge otherwise is `author_not_bridgeable`.
4. Tidepool POSTs `com.atproto.moderation.createReport` to
   `COVES_APPVIEW_URL` with `Authorization: Bearer <service-auth JWT>`,
   signed (ES256K) with the reporter's repo key: `iss` the reporter's DID,
   `aud` `<COVES_LABELER_DID>#atproto_labeler` (`COVES_INSTANCE_DID` when
   unset), `lxm` `com.atproto.moderation.createReport`, expiring in 60s.
   The body is `reasonType` `com.atproto.moderation.defs#reasonOther`,
   `reason` the `Flag`'s `content` (its `summary` when the content is empty),
   invalid UTF-8 replaced by U+FFFD, cut to its first 1000 runes, and
   `subject` the strongRef of the subject's at-uri and last announced CID
   (its record CID when none was announced).

A 5xx or transport failure is retried in-process with a doubling backoff
(500ms first), at most 3 tries of 20s each, then by the inbox queue, which
spends an attempt. A 429 is retried after its `Retry-After` (seconds or an
HTTP date) or the backoff; 429s that outlast the tries, a `Retry-After` over
30s, or a wait that would leave less than one try before the event's lease
(less 15s kept for recording the outcome) runs out park the event without
spending an attempt, for at least the `Retry-After`. A 400 is
`report_rejected` and logged at WARN with Coves's XRPC `error` and `message`
(never the report's text). A 401, 403, 404 or other 4xx, a reporter signing
key that is tombstoned or not escrowed, and a token that cannot be built are
`report_unfileable` (a 401 or 403 is logged at ERROR with the audience: it
is usually a wrong `COVES_LABELER_DID`). Neither is retried. Any other
failure is retried and spends an attempt. Nothing is filed with the switch
off.

#### Resume after a Group federates again

A transition recorded while a Group does not federate is announced once,
late, when the Group federates again: the edit of an announced post or
comment (`update_owed`, the `Update` of the owed version), the author's
`Delete` of one (`delete_owed`; a remote author's stored `Delete`
re-announced verbatim), and the `Undo` of a vote (`undo_owed`, cleared
without sending when the vote's `Announce` has no delivery that was
delivered or may still be: pending or held). "Once" is once per owed
transition, not per inbox: a native author's owed `Update` or `Delete` is a
new activity sent to every current follower, including one that received
the cancelled original, and peers apply it by object id.

An `Announce` of an `Update` or author `Delete` enqueued while the Group
federated and cancelled at claim (`group_not_federating`) is recorded owed
the same way, an `Update` of a removed or held subject included (sent after
its restore or next acceptance); a cancelled `Create` or `Like` records nothing. While the
latest `Announce` of a subject has such a cancelled delivery, an edit back to
its version is no revert: the `Update` stays owed. Every Group `Announce` of
a vote `Undo` (a native voter's or a remote voter's) with a delivery
cancelled at claim has that delivery revived on resume, whether or not a
vote row is left to mark it owed, unless a later vote of the same voter on
the same post reached that inbox or still may (the peer would drop that
vote). One with no vote row to mark marks the Group
(`hosted_communities.vote_undos_owed_at`, migration 110), so the retry pass
reads the Group too; the replay clears the mark once it has revived them. An `Announce` under a stable id (a remote author's activity, a vote
`Undo`) always has its cancelled deliveries revived instead of being
enqueued twice.

The replay runs in the transaction of the change that makes the Group
federate (a freeze lifted, public again, `status_removed` or `label_removed`
cleared), only
when the Group federates after it, and sends to the current accepted
followers. A post first accepted while the Group did not federate
(`create_withheld`) is never announced, nor are its edits and deletes. A
deleted Group replays nothing: it announces only its own `Delete{Group}`. An
owed `Update` whose author has since opted out, been tombstoned or
withdrawn bridging consent is not sent, nor a comment's whose author has
been banned from the community (a post follows Coves's acceptance). A subject
that cannot be sent now (that, a missing persona or stored activity, or a
replay that fails: its `Announce` refused, its record undecodable) is
logged, its own writes rolled back, and stays owed; the change still
commits. Only a cancelled context or a transient error (SQLSTATE class 40,
53, 57, 58, or a dropped connection: a network error, a bad or closed
connection, a deadline on I/O) fails the change, for its caller to retry.
A Group that keeps federating never meets that change again, so every
hosted-communities reconciler tick retries the federating Groups that
still owe a transition (at most 20 Groups a pass, each pass starting after
the last Group the one before it replayed), each in its own transaction
with the same per-subject isolation. A retry first mints a missing persona
or fetches a post's owed accepted version from the author's PDS (the
acceptance path's verified fetch) outside the transaction, then replays.
A pass makes at most 20 mints and fetches, fetches nothing more from a PDS
host a fetch failed to in that pass, starts nothing after one minute and
is cut off at the tick interval; what it leaves stays owed for the next.
A need tried and still owed waits before its next try (5 minutes, doubling
up to 6 hours), each pass starts within a Group after the last need tried,
and a pass that spends its mints and fetches leaves the next pass to start
with the following Group, so needs that never resolve (the PDS holds a
newer version) cannot starve the rest.
A post whose PDS holds a newer version than the owed one stays owed:
Coves's acceptance of a later version announces that one and clears it.
A post its PDS answers gone is applied as the author's delete: its
`Delete` is announced once and the owed `Update` cleared. The retry runs only while the
switch is on (the reconciler does not start with it off). Turning the
switch on after it was off sends what was recorded unsent meanwhile:
community removals, author deletes (a remote author's site ban with
`removeData` included), native vote withdrawals (`undo_owed`), label and
account-status takedowns and their lifts. Native acceptances, creates and
edits (vote casts included) consumed while the switch was off are skipped
and not replayed. So are community ban, roster and profile records: the
start reconcile reloads each Group's ban mirror and roster and announces a
changed profile (`Update{Group}`), but the `Block`, `Undo{Block}`, `Add`
and `Remove` those records would have sent are not sent.

Removals replay by state, not by event: each subject keeps the removal
state last announced to followers (`announced_removal`: `removed`,
`restored`, or `partial`). A `removed` subject whose removal did not reach
every follower gets one `Announce{Delete}` with its `summary` (a removed
Group's subject no peer may hold is settled `removed` with no `Delete`, and
its later restore sends no `Undo`), acted by the
recorded moderator while they are still on the roster, listed to the
Group's peers, with a persona and not opted out, else by the service Person; an `announced` subject whose
removal reached some follower and whose restore did not reach all of them
gets one service-Person `Announce{Undo{Delete}}`, followed by the restore's
catch-up `Update` and its thread's held reply `Create`s and comment
`Update`s once. A removal and its restore both made while the Group did not
federate, with nothing cancelled at claim, send no `Delete` or `Undo`, only
the catch-up `Update` when the version changed meanwhile, and so does a post whose removal record was deleted
but whose acceptance has not come back (`held`; the acceptance sends the
`Undo` when it arrives). Deliveries are per inbox and the state per
subject, so a delivery of the subject's latest moderation `Announce`
cancelled at claim (`group_not_federating`, or `moderation_actor_absent`
when nobody can act it) marks the subject `partial`: some followers may
hold the removal and others not, and the replay sends the subject's current
removal state again to every current follower. `Delete` and `Undo` are
idempotent on peers, and an `Undo` of a `Delete` a peer never received is
ignored (when in doubt, the removal goes out). A subject whose removal
source was consumed before its first announce (the removal is in the
community's repo and the subject in its author's, so the firehose does not
order them) is recorded `removed` and never announced (`create_withheld`):
no `Create`, and its restore, edits and deletes announce nothing.

A vote on a remote post (or a remote comment) names the object by its own
AP id, which `ap_objects` maps to the record's at-uri; the gate and the
aggregator resolve it that way as well as by
`<user origin>/ap/object/<did>/<collection>/<rkey>`, so it is counted on
the post's at-uri and re-announced as on a native post. Either id counts
under the subject's one canonical id (its `ap_objects` id when it has one),
so a subject has one `vote_aggregates` row; `getVoteAggregates` sums any
rows that share an at-uri rather than picking one. Coves polls those
counts through `getVoteAggregates`: the vote-stats refresher never stamps
`bridgedStats` on a hosted Group's subject (Tidepool holds no key for the
community repo an acceptance repin would write), and the record sweep never
converts a vote on one into a record.

#### Group fan-out pacing

The delivery worker caps and paces its deliveries per target host (the
inbox URL's host), Group-signed and legacy alike, on the process's per-host
gate (see "Requests to peer hosts"): at most `OUTBOUND_HOST_CONCURRENCY`
POSTs open to one host at once (default 2), and successive POSTs to one
host at least 1/`OUTBOUND_HOST_RATE` seconds apart (default 10 a second, no
burst). The service actor's `Follow` and `Undo{Follow}` count against the
same cap and pace. A claimed delivery whose host has no free slot, or whose
host is under a delivery 429 hold, is not sent: it goes back to the queue
attempt-neutral and labelled `host_paced`. The one exception is a delivery
whose next slot is at most one delivery pace interval away, on a host whose
schedule is no slower than the delivery pace (a follow-list override slower
than `OUTBOUND_HOST_RATE` always parks), while no other delivery waits on the
host: it waits for that slot in place, but only when the wait
fits in what is left of its claim's lease less one request timeout (30
seconds); otherwise it parks the same way. This holds for legacy deliveries
too: the refusal uses no attempt and never poisons one. A worker checks its
claim's lease again just before each POST; a claim whose lease has run out
(a slow moderation read, a long wait) sends nothing. When the claim has sent
no POST yet, the delivery goes back to the queue due at once with its attempt
handed back (`lease_lapsed`), unless another worker has claimed it since. When
the lease runs out during an inbox rotation, after the first POST was
answered 404 or 410, the unused second turn is returned and that first answer
counts toward the attempt cap (`inbox_gone`). A delivery parked
for a busy host comes back at a slot of its own: each parked delivery gets
the slot one pace interval after the last one handed
out, so many lines waiting on one busy host come back one per slot, not all
at once. A slow or busy host never delays deliveries to other hosts, and a
parked delivery keeps its place in its (Group, inbox) line, so pacing never
reorders one inbox's deliveries.
A host with a follow-list `requests_per_second` override is paced on the
override's one schedule (burst 1), which its deliveries share with its
fetches; a delivery that finds no slot on it parks the same way.
The pace and cap hold per Tidepool process.

A legacy delivery whose stored inbox answers 404 or 410 re-resolves
the community's inbox once and POSTs again (a 401 is retried without a
re-resolve), and that second POST takes a
turn of its own. On another host, a refusal parks the delivery
attempt-neutral, and its next claim starts again from the stored inbox. On
the same host, the second POST waits for the host's next slot instead,
bounded by 10 seconds (one interval at the slowest follow-list rate, 0.1
a second) and by the claim's lease less one request timeout, and is then
sent: a park there would loop,
because the next claim's first POST would spend the host's slot on the same
404 again. When that wait gets no slot (a delivery 429 hold, or the next
slot past the bound), the delivery is released with its first answer
counted as a failed attempt (`inbox_gone`), so a stored inbox that keeps
failing runs out of attempts. A second POST that is sent and fails is
poisoned `inbox_gone` at once, whatever it was answered, a 429 included:
the 429 holds the re-resolved inbox's host, but the delivery is not retried
(redrive it once the hold ends). Only a vote `Undo` is retried there, when
the answer is a transport failure, 401, 408, 429 or 5xx, and a vote the
fresh inbox refuses as `vote_not_allowed` is refused as a vote.

A Group-signed delivery answered 429 is retried after the peer's
`Retry-After` (delta-seconds or an HTTP-date) or the worker's growing
backoff, whichever is longer, at most an hour. The retry is
attempt-neutral: a 429 is never counted, never settles a delivery and moves
no host clock. It counts as `retried` in `Deliveries`. A legacy delivery
answered 429 uses an attempt and is retried after its backoff, until a
retryable failure finds it at the attempt cap (`MaxAttempts`, 8) and
poisons it;
it holds its host for the longer of `Retry-After` and that backoff, at most
an hour. Either 429 sets a delivery hold on the host: no delivery to it,
and no `Follow` or `Undo{Follow}`, is sent before the hold ends. The hold
is stored on the host's `instances` row, so it survives a restart. The pace
runs on the wall clock.

#### Group delivery retry, outage and settle

One state machine decides what a failed Group-signed delivery does
(`store.NextGroupState`, applied by `store.SettleGroupFailure` in one
transaction under the host's contact lock). It applies to Group deliveries
only; legacy bridged deliveries keep their attempt cap. Every stamp and
comparison in it, the claim's due and lease checks included, uses the
worker's clock.

- A host-attributable failure is a connection refused or reset, a DNS
  failure for the host, a TLS failure, a timeout, a 5xx, or any 4xx except
  429 and the known Lemmy dedupe answers. A 401, 403, 404 or 408, and a 410
  from a follower's own inbox, are host-attributable failures like any
  other. Local errors (signing, a key that does not open under
  `BRIDGE_KEK`, encoding, the database, the egress guard, shutdown) are not:
  the delivery is released with backoff, never counted, and no clock moves.
  Only a stored activity Postgres cannot render (class
  `payload_unreadable`, above) is poisoned at once.
- An accepted delivery is any 2xx or Lemmy dedupe answer from the host,
  for any delivery, any Group, legacy included. It is recorded on the
  host's `instances` row (`last_delivery_success_at`) before the delivery is
  marked, in its own transaction, before any restore it causes; a failed
  write is tried again up to three times, then logged at Error and counted
  (`tidepool_outbound_accept_not_recorded`).
- Host outage: the first host-attributable Group failure after the host's
  last accepted delivery starts its outage (`delivery_failing_since`); an
  accepted delivery ends it. Idle time never counts: the clock starts at
  the first failure, not at the last accept. Each later failure adds the
  time since the host's previous failure, at most 2 hours per interval
  (`delivery_outage_elapsed`), so time with no attempts, an emergency stop
  included, adds at most 2 hours. Nodeinfo answers and inbound activity
  never move these clocks: a host whose inbox fails while its nodeinfo
  answers is in an outage.
- Counted failures: a delivery's failure is counted
  (`counted_failures`) only when its host accepted some delivery after this
  delivery's previous failure (`last_failure_at`), so at most one count per
  accept. A delivery's first failure never counts, and neither does a
  failure with no accept since the delivery's previous one; a failure can
  count inside an outage that began after that accept. Each failure that
  does not end the delivery releases it with exponential backoff, capped at
  an hour.
- Settle: when a delivery's counted failures reach `MaxAttempts` (8), a
  delivery of an owed kind (below) is cancelled `host_refused` with nothing
  recorded owed, so no owed retry sends it again and no redrive revives it;
  any other delivery is poisoned. Each settle is logged at Warn once and
  counted. Lifetime attempts never settle a Group delivery, and a host that
  accepts nothing never settles its deliveries this way: with no accept no
  failure counts, and the host goes dead instead (below). The line behind a
  settled delivery drains at normal speed.
- Two answers are terminal at once, because Lemmy records the activity id
  before it refuses: a Group's `Announce` of a `Like` or `Dislike` answered
  `vote_not_allowed` (poisoned under that class; the refusal is written
  first, and no `outbound_votes` row is marked, since the Group's other
  followers may have counted the vote), and a dedupe answer after an
  earlier recorded rejection (an owed kind is then cancelled `host_refused`
  and counted as a settle, as above; another kind is poisoned). A retry of
  either would only meet the dedupe answer. A Group's `Announce` of a vote `Undo` that the host refuses is an
  ordinary counted failure; when it settles, the withdrawn vote's
  `outbound_votes` row is deleted first, as a delivered `Undo` deletes it,
  and if that local delete fails the delivery is held for it and retried
  without another POST.

#### Dead-follower shedding

A host whose outage accumulates 72 hours of failing time is dead. Only
deliveries decide this. The failure that makes it dead drops it (reason
`dead`): the failed delivery and the host's other pending unclaimed Group
deliveries are held (`held_reason` `host`, `host_held_at`), locked in seq
order. A 410 from a follower's shared inbox drops its host at once (reason
`gone`, which replaces any other drop reason) and holds its deliveries the
same way; it moves no clock. Follower rows are never touched: the admin
follower list and the Group's followers collection still count the host's
followers.

Fan-out never skips a host. A new activity's deliveries to a dropped host
are written held when the enqueue gets the host's lock without waiting;
when another transaction holds that lock they are written pending, and the
worker holds them at claim (counted `held` in `Deliveries`, with the
claim's attempt given back). Every probe pass also holds the pending
deliveries of dropped hosts.

A delivery's hold clock (`host_held_at`) is when it first went into hold
during its host's current outage, not when it was queued, so a delivery
parked by a kill switch, `OUTBOUND_DISABLED` or a frozen Group is never
cancelled for its age. A restore that only makes the host eligible again (a
probe answer, a verified inbound activity) keeps it while the outage lasts,
and a re-hold keeps the earlier time; an accepted delivery that ends the
outage (or a restore after it), a hold for another
reason (a pause, consent, a missing object or parent, a community hold), or
the delivery's end, clears it, so a later outage holds it from its own
start. A held delivery that is not of an owed kind (Creates,
Updates, votes and vote Undos, Accepts) is cancelled `host_dropped_stale`
once both hold: it has been held 30 days, and its host is confirmed still
dead after that point, by a Group delivery failure or a failed probe
recorded at or after `host_held_at` plus 30 days (`delivery_last_failure_at`,
`fanout_probe_failed_at`), or by a drop nothing restores (`gone`, or a
blocked host). Both are measured from the host's last accepted delivery
instead when it is later than `host_held_at`, so a delivery still held when
an accept ended the outage (its restore not yet run) is not cancelled on
the ended outage's clock. Time with no attempt, an emergency stop among it, confirms
nothing. So a host whose inbox fails while its nodeinfo answers, restored
by each probe and dropped again by the next failure, has its
non-owed held deliveries cancelled 30 days after their first hold, and a
single line whose head the host refuses forever, with no accept to count
against, drains once that head is cancelled. A cancelled Accept ends the
follow it accepted unless the follower holds it as accepted otherwise, as a
Group Accept cancelled at claim does.
A held delivery of an owed kind never expires: a Group Announce of an
author's `Delete` (native or remote), a moderation removal or restore (the
service Person's `Delete` for a deleted account included), a ban or unban
(`Block`, `Undo{Block}`), a roster `Add` or `Remove`, and a deleted Group's
own `Delete{Group}`. It stays held until its host is restored, then goes
out in order; it is never re-sent to other followers. The kind is read from
stored columns, never the payload. Blocking a host cancels its held
deliveries `host_blocked`.

A dead host is restored by any accepted delivery to it, by a verified
inbound delivery from it (the restore runs in the background, never on the
peer's request), or by a probe that succeeds; it never needs a manual
re-enable (owner decision 2026-12-08: maintenance downtime is expected, and
deliveries may stop while a host is down). A dead host is probed on a
schedule measured from its drop: 72 hours, 1 week, 2 weeks, 1 month, then
every month (`instances.fanout_probe_step` counts the current drop's failed
probes; a probe made late, after a stop, is followed by the next step still
ahead rather than every step it missed). A new drop starts the schedule
over. Wherever delivery workers run (the
consumer on, `OUTBOUND_WORKERS` above 0), only while
`NATIVE_COMMUNITY_FEDERATION_ENABLED` is on and not under
`OUTBOUND_DISABLED`, a pass every 5 minutes holds the pending deliveries of
dropped hosts, fetches the nodeinfo of each dead, unblocked host with held
deliveries whose probe is due (at most 500 a pass, the longest due first;
no POST; an unanswered probe is recorded as a failed probe), cancels the held deliveries past their 30 days that a failure
confirms (never those of a host a probe of the same pass restored), and
refreshes the gauges. A probe or inbound restore restores eligibility
only: the host's outage clocks are kept, so if its next delivery fails the
outage goes on from its original first failure and the host is dropped
again at once, its deliveries re-held from their first hold. A `gone` drop
and a blocked host are never restored. A restore releases every delivery
held on the host to the queue at its own seq, in seq order, re-sequencing
nothing, however long it was held: a host that answers again gets its
deliveries.

A delivery is never claimed while a lower-seq delivery on its (Group,
inbox) line is pending, claimed, or held on its host; the claim itself
checks this, so a `Delete` never overtakes the held `Create` it deletes.
Other hold reasons (a pause, consent, a missing object or parent, a
community hold) keep their own per-subject order rules.

Drop, restore and the claim-time hold take one advisory lock per host,
waiting for it only as their transaction's first lock, so a restore that
commits while a worker is about to hold a delivery lets the worker send it;
the enqueue decision takes it only without waiting. These transactions lock
the delivery rows they change with one `SELECT ... ORDER BY seq FOR UPDATE`
before they change them, so none of them waits on another's rows in a
cycle: a drop, a restore, the 30-day cancel, a vote's held-row cancel, and a
removal's lock of its subject's unsent announces. A transaction that
removes several subjects at once (a removed Group's owed removal replay, a
standing removal label such as a community `!takedown` across the subjects
of Groups that announce removals only) first locks every subject's unsent
announces in one such statement (`store.LockGroupSubjectsAnnouncesTx`),
then each subject's again. Other bulk updates of delivery rows, such as the
actor and community cancels (`CancelForActor`, `CancelForCommunity`), run
as one `UPDATE` without that ordered lock.

Under an emergency stop (`OUTBOUND_WORKERS=0` or `OUTBOUND_DISABLED`)
nothing is claimed, cancelled, held, restored, probed or swept, and
verified inbound restores nothing; deliveries only queue. No clock moves
without a delivery attempt, so the stop adds at most the 2-hour interval
cap to an outage. The 30-day hold counts wall time, but a held delivery is
cancelled only after a failure at or after its 30 days confirms its host dead,
so after a stop of any length nothing is cancelled until such a failure,
and a host that recovered during the stop gets its deliveries.

The expvars `tidepool_outbound_hosts_in_outage`,
`tidepool_outbound_hosts_dead`, `tidepool_outbound_hosts_gone` and
`tidepool_outbound_held_deliveries` (held deliveries by reason) are gauges
refreshed by each probe pass;
`tidepool_outbound_group_settled_host_refused`,
`tidepool_outbound_group_settled_poisoned` and
`tidepool_outbound_group_host_dropped_stale` count settles and expiries;
`tidepool_outbound_accept_not_recorded` counts accepts whose host write
failed every try.

#### Group cache and federation metrics

The user origin caches what it serves for a hosted Group (its actor
document, followers, outbox, moderators and featured collections, or its
deletion Tombstone), and the `/ap/object` documents of its announced
subjects, for 60 seconds, at most 4096 entries (Group and object entries
share the bound), in the process's memory only. Each write that changes what
a Group serves drops the Group's entry and its object entries through
`groupcache.Invalidate` once it commits: the profile, freeze,
removal and deletion, the roster and the personas it lists (a role record,
a persona minted for a member, a member's federation opt-out or re-enable,
the operator purge's disable, an actor purge), the subscriber count, and
post announce states (the fan-out, a direct remote post or its Delete,
including a Delete whose later step failed after its commit). A read that
began before the Invalidate does not store its result, so a read racing a
write cannot cache the old state. Accepted staleness: between a write's
commit and its Invalidate, a request can still be answered from the entry;
a change no listed write makes (a direct database edit) is served after the
entry expires; and each Tidepool process has its own cache. A failed read of
the outbox or roster on a request for another document serves that
document and caches nothing.

Native community federation also publishes the expvar
`tidepool_federation`, one JSON snapshot read from memory, never from the
database:

- `FollowersPerGroup`: accepted followers not being removed, per Group DID,
  counted from `group_followers` at start and every minute. It is `null`
  before the first count and after a failed one, with the error in
  `FollowersError`.
- `FanoutLag`: count, total and maximum milliseconds from a Group-signed
  delivery's enqueue to its delivery. It includes retry backoff and a
  redriven poisoned delivery's wait; a sample below zero (the enqueue time
  is the database's clock) counts as zero.
- `Deliveries`: Group-signed deliveries per target host by outcome:
  `delivered`, `retried` (each failed attempt that will be retried, and
  each 429 retried attempt-neutral), `poisoned`, `cancelled` (a delivery
  the worker cancels; bulk cancellations, such as a newly blocked host's
  deliveries or a dropped host's expired held ones, are not counted) and
  `held` (a delivery the worker holds because its host is dropped, at
  claim or at the failure that dropped it).
  An inbox with no parseable host counts under `unparseable`; past 1024
  hosts, further hosts count under `other`.
- `Refusals`: refused inbound deliveries by reason: the direct-delivery
  reasons above, and `host_blocked` for a delivery or a Follow of a hosted
  Group from a blocked host, one count per refused delivery.

The counters reset when the process restarts.

### Federation opt-out

The opt-out is a Tidepool-owned record,
[`lexicons/social/coves/bridge/federation.json`](../lexicons/social/coves/bridge/federation.json)
(`key: literal:self`, one per repo). Federation is on by default. A repo with
no record is federated, and the record exists only to turn federation down.

With `CONSUMER_ENABLED` on, the Jetstream consumer reads and enforces it:

- `enabled: false` is a soft disable. The actor stops resolving through
  WebFinger and nothing more is delivered. The actor document and
  already-federated references stay.
- Deleting the record or writing `enabled: true` turns federation back on
  under the same actor, because the local part never changes.
- `deleteRemote: true` is permanent. The bridge sends
  `Delete{Person, removeData: true}` to every inbox that received the user's
  content, sends `Undo` for votes peers still hold, tombstones the actor
  (410), and marks the identity purged. Re-enabling is refused afterwards.

With `CONSUMER_ENABLED` off (the default), nothing reads the record and
nothing is delivered outbound. Actors already disabled or tombstoned stay
that way. The lexicon is still published so the Coves
settings UI can write against a stable shape.
