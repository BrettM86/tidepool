# Bridged handle scheme and origin fields

How Tidepool names bridged actors on atproto, how it renames existing actors
to that scheme, which fediverse origin fields it writes into profiles, and
how native Coves users are addressed on the fediverse.

## Why

Bridged handles used to be `<user>.<instance host with dots as dashes>.<BRIDGE_HOSTNAME>`
(`alice.lemmy-world.tdpl.io`). That shape had three problems:

- DNS needed one NS delegation per instance label, because a DNS provider
  cannot delegate a wildcard. The record count outgrew the free DNS plan and
  needed a reconciler with flood guards. A new instance's handles did not
  resolve until its delegation was created.
- Dots became dashes, so `my-lemmy.org` and `my.lemmy.org` collided. The
  second actor got a `-2` suffix that looked like a second account, and the
  fediverse address could not be recovered from the handle.
- Third-party clients showed a handle that did not name the real instance.

The new scheme keeps the host intact under one zone, delegated once. Coves
displays bridged users as `@alice@lemmy.world`. It reads that address from
the origin fields in the profile record, because the handle loses case and
underscores.

## Handle scheme

New handles are `<user label>.<instance host>.<HANDLE_ZONE_ROOT>`, for
example `alice.lemmy.world.ap.tdpl.io`. `HANDLE_ZONE_ROOT` defaults to
`ap.<BRIDGE_HOSTNAME>` and must be a hostname strictly under
`BRIDGE_HOSTNAME`. The e2e stack uses `ap.tidepool`.

- Host: lowercased, dots kept, port dropped. Tidepool refuses a host that
  contains `:` or parses as an IP address, before any PLC call.
- User label: built from `bridged_actors.preferred_username`, the raw
  `preferredUsername`. Tidepool writes it at mint and on every profile sync.
  It is never derived from the old handle or the actor URL, except by the
  rename job's fallback (see "Username fetch" below). The name is
  NFC-normalized and reduced to `[a-z0-9-]`, so `A日本_B` becomes `a-b`.
  Only a name with no ASCII letters or digits left gets a punycode `xn--`
  label instead. A name IDNA2008 rejects, or a punycode label
  that would need a suffix or truncation, falls back to a stable
  `u<sha256 prefix>` label.
- Community labels: a group's user label is bare, for example
  `technology.lemmy.world.ap.tdpl.io`. A group label that would start with
  `c-` or `u-` (after any suffix and truncation) gets `c-` in front:
  `c_foo` becomes `c-c-foo`, `u_foo` becomes `c-u-foo`, and a group `u`
  whose `u` is taken by another group becomes `c-u-2`. A bare group label therefore never
  starts with `c-` or `u-`. Groups minted before bare labels hold
  `c-<label>` until the community-bare migration moves them.
- Person labels: a person whose label would start with `c-` gets `u-` in
  front (`c_tech` becomes `u-c-tech`; a person `c` whose `c` is taken by
  another person becomes `u-c-2`). A person named `u_foo` keeps `u-foo`.
- Communities have priority. A label L is group-reserved when a group holds
  L, or when a live (not deleted) group holds the legacy `c-L` and L does
  not start with `c-` or `u-`. A person whose first label is group-reserved gets `u-L`
  (`u-L-2`, ... when taken). A new group whose bare label a live person
  holds as its current handle moves that person to `u-` plus the person's
  current label first (`foo` becomes `u-foo`, `foo-2` becomes `u-foo-2`),
  then takes the bare label. A bare label held by a deleted person, or
  held only as a person's pending handle, is an ordinary collision: the
  group takes a suffix (`foo-2`).
- Collisions: two usernames on the same host can normalize to the same
  label. The later actor gets `-2`, `-3`, and so on, at the end of the
  label (`technology-2`, `u-c-tech-2`). A group's first label held or
  reserved by another group takes a suffix. After the first attempt, any
  held or group-reserved candidate is skipped; only the unsuffixed bare
  label moves a person. Prefixes and suffixes count toward the
  63-character label limit and the 253-character handle limit; a long
  name is truncated, never the prefix or suffix. A punycode label that
  needs a suffix or does not fit falls back to the hash label.
- Reservation: `handle_claims` (migration 033, `handle` primary key,
  `actor_id`) holds every handle an actor has or has reserved. The minter
  and the rename job both claim through it inside the transaction that sets
  `handle` or `pending_handle`, so neither can take the other's handle.
  `HandleHolder` returns the actor holding a handle through the claims
  table or `bridged_actors.handle`. Handles
  that existed before migration 033 were not backfilled into the claims
  table.

Actors minted before this change had old-format handles. The rename job
has moved them to the new format in production.

## DNS

`internal/dns` serves the `HANDLE_ZONE_ROOT` zone: SOA, NS, `_atproto` TXT at
any depth, A/AAAA for handles, and an empty NOERROR for anything else. It
also serves the old per-instance subzones, which keep answering until their
delegations are deleted. Both zones use the same TXT lookup, with the same
limit, timeout and SERVFAIL behaviour. A handle with a `pending_handle`
resolves under both names, so DNS and `/.well-known/atproto-did` answer for
the new handle before PLC lists it.

UDP responses are rate limited per client prefix (IPv4 /24, IPv6 /56) to
`DNS_UDP_RESPONSE_RATE` per second (default 200). Over the limit, every
second response is an empty truncated reply, which tells the client to retry
over TCP, and the rest are dropped. TCP is not limited. There is no
aggregate cap, by decision. A large shared resolver sends many clients'
lookups from one prefix. At the old default of 20, a Coves handle sweep
through a hosting provider's shared resolver lost 16 to 75 responses a second, and handles that
resolved fine afterwards came back unverified.

### Old-format handles

Old-format handles (`alice.lemmy-world.<BRIDGE_HOSTNAME>`) resolve over DNS
only through the per-instance delegations. Without those, they resolve only
if the operator configures wildcard DNS, `*.<BRIDGE_HOSTNAME>` pointing at
the bridge. A DNS wildcard matches multiple label levels, so one record
covers every bridged instance. The bridge answers both HTTP resolution
paths:

- `GET /xrpc/com.atproto.identity.resolveHandle?handle=…`
- `GET https://<handle>/.well-known/atproto-did`, answered from the `Host`
  header.

A wildcard certificate covers only one label level, and these handles sit
two levels below `BRIDGE_HOSTNAME`. Terminate TLS with on-demand certificate
issuance (for example Caddy) or per-instance wildcard certificates.

## Identity firehose events

`#identity` frames (`did`, `seq`, `time`, `handle`) are stored in
`firehose_events` (migration 035), so cursor replay includes them.
`repo.AppendIdentityEventTx` appends them inside the caller's transaction,
under the commit advisory lock, so they always become visible in `seq`
order. Tidepool emits one on mint (before the first `#commit`), on a forward
rename, and on a rollback that changed PLC.

## Rename job

`internal/handlemigration`. `POST /admin/handles/migrate` starts a run and
`GET /admin/handles/migrate` reports progress (see the
[admin API](ADMIN_API.md)).

For each actor the job:

1. computes the target handle, or reuses a stored `pending_handle`;
2. reserves it in `handle_claims`;
3. submits a PLC update (`identity.Minter.UpdateHandle`, signed with the
   escrow rotation key) that copies the head operation's keys and services
   and sets `alsoKnownAs` to the new handle;
4. after PLC accepts, in one transaction, swaps `handle` and
   `previous_handle`, releases the old claim, sets `handle_migrated_at` and
   appends `#identity` last.

Details:

- Reconciliation: the job reads PLC `/log/last` again before submitting and
  after an unclear result. If the head already lists the target, it
  finalizes the actor without a second operation.
- Handle-update POSTs send `If-Match: *`, so PLC refuses an update for a
  DID it has no record of. Genesis POSTs never send `If-Match`.
- Error codes in `handle_migration_error`:
  - `plc_rejected`: PLC answered 400, or 412 (DID not registered) to the
    `If-Match: *` update. The body is kept in `handle_migration_message`.
  - `plc_not_controlled`: the escrow key is not in `rotationKeys`, or the
    head is a tombstone or a legacy create.
  - `handle_invalid`
  - `username_unavailable`

  429, 5xx and transport errors are retried 5 times with backoff. After
  that the actor keeps its pending handle and stays a candidate for the
  next run.
- Username fetch: when `preferred_username` is empty, the job fetches the
  actor through the guarded AP client (same-authority redirects only)
  before it reserves a target. If the origin gives no answer (timeout,
  transport error, truncated body, HTTP 429, 5xx, 401, 403 or 404), the job
  reads the username from an actor URL of the form
  `https://<host>/{u,c,m,users}/<name>`. It accepts `<name>` only when it is
  valid UTF-8 without NUL and the user-label rule maps it to the old
  handle's first label, or to that label minus one `-<digits>` collision
  suffix. The check refuses some valid names, which is safe: a name whose
  old label was truncated before a collision suffix, a name that differs
  from the minted name only by Unicode normalization, and any name with no
  ASCII letters or digits (its old label was a hash). Because a 404 counts
  as no answer, a deleted actor on software that serves its tombstone with
  404 (Mastodon) can still be renamed through this fallback. A 410 cannot.
  A 410, a refused redirect, a document that fails validation, or a name
  that fails the check records `username_unavailable`.
- Bulk runs: a body without `dids` selects every candidate. While
  `PLC_UPDATES_PER_MINUTE` is unset, PLC POSTs share one
  `PLC_WRITES_PER_MINUTE` budget (default 5, burst 1) with DID mints. Set,
  they go through a separate budget at that pace (burst 1). The run is stored
  in `handle_migration_runs`, one active row at a time. A run interrupted by
  shutdown resumes in the same mode at boot.
- PLC rate limits: each 429 from plc.directory (POST or `/log/last`) logs a
  Warn with the DID and these headers: `Retry-After` (first value only),
  `RateLimit`, `RateLimit-*`, `X-RateLimit` and `X-RateLimit-*` (repeated
  values joined with `, `). Values are cut to 128 bytes, and at most 16
  headers besides `Retry-After` are logged. No other headers are logged.
  A PLC 429 pauses the budget its request was paced by: with
  `PLC_UPDATES_PER_MINUTE` unset that is the shared budget, so any 429
  pauses every PLC write, mints included; set, a 429 on an update (POST or
  `/log/last`) pauses updates only and a 429 on a mint pauses mints only.
  The Warn names the `kind` (`mint` or `update`) and the `plc_budget`
  paused. The pause lasts `Retry-After`
  (seconds or HTTP-date), or for 1 hour if it is missing or invalid. The
  pause is not persisted across restarts. When an actor's request is still
  429 after its 5 attempts, the run (forward or rollback) waits out the
  pause, then retries the same actor. It never moves on to the next DID
  while rate limited. Cancelling during the pause stops the run with the
  actor still pending.
- Rollback: `{"rollback": true}` targets `previous_handle` for renamed
  actors. For an actor caught mid-forward, the job moves its PLC head back
  to the old handle if the head already lists the new one, releases its
  pending handle and claim, and emits `#identity` only when PLC changed.
  Run rollback while both DNS zones are still served.

### Community-bare run

`{"mode":"community-bare"}` moves communities minted with `c-` labels to
their bare label. It renames through the same reserve, PLC update and
finalize steps as the forward run.

1. Persons first: every live person whose label L is the bare label of a
   live community holding `c-L` (L not starting `c-` or `u-`) moves to
   `u-` plus its current label (`foo` to `u-foo`, `-2` and on when taken).
   A person with a `u-` rename in flight resumes it.
2. Then communities: every live community at `c-L` with L not starting
   `c-` or `u-` moves to L. A community whose L a person still holds (for
   example one that appeared after phase 1, or a run limited by `dids`)
   displaces that person first. A community records `handle_invalid` with
   a message and keeps `c-L` when its L is held by another community, by a
   deleted person, only as a person's pending handle, or by a person with
   another rename pending, or when the person's displacement failed (a
   person that failed in phase 1 is not sent a second PLC update).

Communities named `c_…` or `u_…` keep `c-c-…` and `c-u-…` and are not
moved. Between the phases L stays reserved: a new person whose label a
community holds as `c-L` gets `u-L`, and a new community whose label is L
gets `L-2`. `"dids"` limits both phases. `{"mode":"community-bare",
"dry_run":true}` returns the planned renames without writing anything; it
leaves out the communities the run would record as `handle_invalid`.

Displacement at mint: when a new community's bare label is held by a
person, the minter refuses the mint (`identity.HandleHeldByPersonError`).
The materializer then has the rename runner move the person to `u-` (one
PLC update) and mints again. This displacement never waits: when another
displacement is running, PLC writes are paused, or no update-budget token
is free right now, it refuses before any PLC write
(`identity.ErrPLCWritesPaused`) and the ingest queue parks the activity as
throttled and retries it later. A failed displacement mints nothing and the
activity is retried.

After PLC rejects a person's displacement (`plc_rejected`) or Tidepool does
not control the person's PLC head (`plc_not_controlled`), group mints and
forward runs stop sending that person PLC updates: the displacement fails
with the recorded error still in place and sends nothing. Only an explicit
`{"mode":"community-bare"}` run retries it. Either failure releases the
person's `u-` reservation. The legacy forward
run does the same for an old-format community whose bare label a person
holds.

Rollback: `{"mode":"community-bare","rollback":true}` returns communities
renamed from `c-L` to L back to `c-L`, then returns persons from their
`u-` handle to `previous_handle` when no other actor holds it (a community
that the first phase moves back does not count). It finishes or reverts
renames left in flight in either direction. A person displaced at a
community's mint keeps its `u-` handle, because the community never had a
`c-` handle and keeps L. A person the legacy forward run displaced (to
make room for an old-format community's bare label) is rolled back by this
rollback, not by the legacy one, once no other actor holds its previous
handle (after the legacy rollback has returned the community). `previous_handle` holds one value: an actor
renamed twice (old format to `foo` by the forward run, then to `u-foo`)
rolls back to `foo` only. The legacy `{"rollback":true}` leaves
community-bare renames alone, and that actor's old-format handle is no
longer recorded.

## Origin fields

Bridged user profiles (`social.coves.actor.profile`) carry `origin` (host)
and `originUsername` (exact `preferredUsername`, at most 256 UTF-8 bytes).
When the username is longer, both fields are omitted. User and community
profiles both carry:

- `originUrl`: the actor's `url` when it is a single https link on the actor
  id's host, otherwise the actor id. Omitted when neither is a valid http(s)
  URI.
- `originSoftware`: the host's NodeInfo platform label: `software.name`,
  lowercased, at most 64 bytes, read from the 2.1 document when listed, else
  2.0. A `piefed` name whose `software.repository` is PyLova's is labelled
  `pylova`. `internal/nodeinfo` fetches `/.well-known/nodeinfo` and the
  linked document through the guarded client. It caches the result per host
  in the `instances` table (migration 042) and refreshes it once a day when
  that host's actors are materialized. If a fetch fails, the field keeps the
  last value or is omitted. A failed fetch never fails the profile write.
  The field is for display only.

Existing profiles pick the fields up through `POST /admin/users/refresh-profile`
(body exactly `{"all":true}`) and `POST /admin/communities/refresh-profile`.

## Fediverse addresses for native Coves users

A native Coves user federates as an actor on the user origin
(`AP_USER_ORIGIN`, for example `coves.social`). `DeriveLocalPart` in
`internal/personas/localpart.go` picks the local part of their fediverse
address from their atproto handle:

- A handle with exactly one label before the user origin host keeps only
  that label. `alice.coves.social` becomes `@alice@coves.social`.
- Any other handle is kept whole. `bretton.dev` becomes
  `@bretton.dev@coves.social`, and `alice.blog.coves.social` stays
  `alice.blog.coves.social`.
- The match is on a label boundary, so `evilcoves.social` is not treated as
  native. The bare origin host is refused as a user handle.
- The result is lowercased and cut to 251 characters.
- If the local part is taken, the next actor gets `-2`, `-3`, and so on, up
  to `-99`.

The local part is fixed when the actor is first created. A later handle
change updates the profile but not the address.

## Remaining rollout

Done:

- Coves main carries the origin lexicon fields, and Tidepool's vendored
  `lexicons/` match Coves main (`scripts/check-lexicons.sh`;
  `scripts/sync-lexicons.sh` re-syncs).
- `ap.tdpl.io` is delegated to Tidepool's DNS server.
- The rename job has run in production.

Still to do:

1. Run both refresh-profile walks now that the origin fields are live.
2. Remove the per-instance delegation code (`internal/delegation`,
   `POST /admin/dns/reconcile`, the per-instance DNS answers, and old-format
   minter handling) once the per-instance NS records are gone.

## Known open items

- A PLC `/log/last` GET that answers 400, 401, 403 or 3xx is treated as
  transient, and its body is dropped.
- If finishing a run fails 5 times (a database outage longer than about
  1.5 seconds), the active run row stays until restart, which resumes it.
- `SetPendingHandle` clears `pending_revert_submitted_at` even when it
  re-reserves the same handle, so a rare rollback can miss its `#identity`.
- Error counts in the progress JSON cover the whole table, not just the
  current run.
- No e2e test asserts `originSoftware`.
- `make e2e` can fail at stack start because a Postgres container passes its
  healthcheck while initdb's temporary server is up, then restarts. A retry
  passes.
