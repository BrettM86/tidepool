# Origin stats for bridged communities

Status: built 2026-12-15 on integration branch `prd/prd_community_stats`
(Tidepool half: PRD chunks 4–6 and the Tidepool e2e items); Coves chunks 1–3
(consumer, migration, views, sort, `pds2` CI trust) not built yet; lexicon
`social.coves.community.bridgedStats` merged in Coves bd6375d0. Direction
approved in the project thread 2026-12-14: a separate stats record written by
Tidepool only, with a write threshold that has a floor for small communities.
Backlog item: `claude-skills/issues/2026-12-13-bridged-community-subscriber-counts-missing.md`.

Covers two repos: Coves (lexicon, indexing, Popular sort) and Tidepool (read
the counts, write the record).

## Problem

Coves `communities.subscriber_count` counts Coves subscription records only:
110 across 13,660 bridged communities on 2026-12-14, the largest 14. Community
search's Popular sort (Coves `docs/PRD_SEARCH.md`, "Community search sort",
chunk 2b) therefore mostly ties. The home instance of each bridged community
knows its real size, and Tidepool never reads it.

## Outcome

1. A new record type `social.coves.community.bridgedStats`, key `self`, declares the
   counts a community's home platform reports that cannot be derived from
   atproto records.
2. Tidepool writes that record into the repo of every bridged community whose
   home instance reports counts through a read listed below, and rewrites it
   only under the write rule.
3. Coves indexes the record only for communities BridgeTrust admits, into new
   columns on `communities`.
4. Popular ordering uses `subscriber_count + bridged_subscriber_count`: the
   community list's `popular` sort, and community search's Popular sort and
   in-tier ordering once PRD_SEARCH chunk 2b has landed (prerequisite, below).
5. `communityView` and `communityViewDetailed` expose the origin counts as a
   separate `bridgedStats` object. `subscriberCount` keeps its meaning (Coves
   subscriptions).

Not in scope:

- Coves writing a stats record for the communities it hosts. Every count it
  could write is derivable from subscription and post records, and an AppView
  that indexed both would double count (decided 2026-12-14).
- Stats for Coves communities that Tidepool federates outward (fediverse
  followers of a coves.social Group).
- Showing the origin count in the frontend or mobile app. The field is
  exposed; using it is a later product decision (D1).
- A dedicated admin endpoint to force rewrites. An operator SQL update covers
  the repair case (Backfill and repair, below).

## Lexicon

`social.coves.community.bridgedStats`, `key: literal:self`, in Coves
`internal/atproto/lexicon/social/coves/community/bridgedStats.json`, synced to
Tidepool `lexicons/` with the manifest.

| Field | Type | Required | Meaning |
| --- | --- | --- | --- |
| `subscribers` | integer, 0 to 100,000,000 | yes | Subscriptions the home instance reports, all instances included |
| `posts` | integer, 0 to 100,000,000 | no | Posts in the community |
| `comments` | integer, 0 to 100,000,000 | no | Comments in the community |
| `activeUsersMonth` | integer, 0 to 100,000,000 | no | Users active in the last month |
| `asOf` | datetime | yes | When the bridge read these counts |

The maximum keeps every value inside a PostgreSQL INTEGER; the Popular sum
casts to BIGINT. It is separate from Coves `MaxBridgedCount` (1,000,000),
which is sized for votes on one post.

The record description states that the counts are asserted by the community's
host about a platform outside atproto, and that an AppView must only accept
them from a host it trusts.

## Tidepool

### Reading the counts

The follow-list sweep already fetches each followed instance's community list
every `FOLLOW_LIST_INTERVAL` (15m) and keeps only the actor id and NSFW flag
(`internal/ingest/instance_listing.go` `lemmyCommunityView`,
`instance_lemmy_v4.go`, `instance_piefed.go`, `instance_mbin.go`). The same
pages carry the counts. Paths are relative to one list item, per the pinned
fixtures in `internal/ap/testdata`:

| Software | Subscribers | Posts | Comments | Active month |
| --- | --- | --- | --- | --- |
| Lemmy 1.0 `/api/v4/community/list` | `community.subscribers` | `community.posts` | `community.comments` | `community.users_active_month` |
| Lemmy 0.19 `/api/v3/community/list` | `counts.subscribers` | `counts.posts` | `counts.comments` | `counts.users_active_month` |
| PieFed, PyLova `/api/alpha/community/list` | `counts.total_subscriptions_count` | `counts.post_count` | `counts.post_reply_count` | `counts.active_monthly` |
| Mbin `/api/magazines` | `subscriptionsCount` | `entryCount` | `entryCommentCount` | absent |

To confirm during the build, against the local e2e peers and with new pinned
fixtures:

- Lemmy 0.19: no community-list fixture is in the repo; capture one and
  confirm the paths.
- PieFed and PyLova: `counts.subscriptions_count` is local subscribers only;
  `counts.total_subscriptions_count` is expected to be the all-instance
  total. The e2e proves it on a PieFed-local community with a remote
  follower; if PieFed does not maintain the field for local communities,
  fall back to `subscriptions_count` and record that in this PRD.
- Mbin: `postCount` and `postCommentCount` count microblog posts, which
  Tidepool does not bridge as posts, so they are left out.

Use Lemmy's `subscribers`, not `subscribers_local`: the list is read from the
community's home instance, whose total includes followers from every
instance.

`CommunityListing` gains the counts per actor id. A count that is missing,
negative, above the lexicon maximum, or not an integer is absent for that
field; an entry with no usable subscriber count yields no observation. No new
requests are made for communities a listing returns.

A bridged community is not always in a listing: communities named one by one
on a host with no `instances` entry, Lemmy 0.19 communities in the gap the
listing cannot reach (found by the id walk or the post walk, 1,999 on
lemmy.world), and any community the listing stops returning. So a second
reader covers them: once a day, every bridged community with `consent_state =
'ok'`, a live profile, and no observation in the last 24 hours gets one
single-community read through the host gate (Lemmy `/api/v3/community` or the
v4 equivalent, PieFed `/api/alpha/community`, Mbin `/api/magazine/name/{name}`),
parsed with the same field rules. The returned community's actor id must
equal the stored Group id (same normalization as the listing's
`keepHostCommunities`); a mismatch, a failed read or an unsupported one yields
no observation and is tried again the next day.

Eligibility is deliberately the bridged profile, not the follow state: a
community Tidepool has unfollowed or that rejected the follow keeps its
profile in Coves and still ranks, so it keeps its stats.

### Storing observations

Migration 117, table `community_origin_stats`, one row per community DID:

- observed: `subscribers`, `posts`, `comments`, `active_users_month` (nullable
  except subscribers), `observed_at`;
- written: `written_subscribers`, `written_posts`, `written_comments`,
  `written_active_users_month`, `written_at`, all NULL until the first commit
  and after the record is deleted.

Both readers upsert the observed columns only. This is a table write, no
commit.

### Write rule

A stats writer sweep (interval `COMMUNITY_STATS_INTERVAL`, default 10m; up to
`COMMUNITY_STATS_BATCH`, default 500, commits a pass, rows with the oldest
`written_at` first and NULL first) commits the record for a community when
any holds. The whole rule is one SQL predicate over the table; comparisons
are null-safe and never involve `observed_at` or `asOf`.

The sweep's query selects only communities with `consent_state = 'ok'` and a
live profile mapping, so an ineligible row cannot hold a place in the batch.

1. `written_at` is NULL (no record exists).
2. The last write is at least 24 hours old and
   `|observed subscribers − written subscribers| ≥ max(5, 2% of written subscribers)`.
3. The last write is at least 7 days old and any observed count differs from
   its written count.

Rule 2's floor of 5 means a community under 250 subscribers needs five new
subscribers, not one, to trigger a write. Rule 3 lets posts, comments, active
users and small subscriber drifts through, but no more than once a week per
community. Seven days is the minimum age for rule 3, not a freshness
guarantee: a community whose counts do not change is never rewritten.

Worst cases: the first pass is one commit per community (13,660 today, about
4.5 hours at the defaults). After that the ceiling is one commit per
community per day, and the expected steady state is near one per active
community per week (under 2,000 a day). Repo writes do not touch PLC.

The thresholds are config with these defaults:
`COMMUNITY_STATS_MIN_DELTA=5`, `COMMUNITY_STATS_MIN_PERCENT=2`,
`COMMUNITY_STATS_MIN_AGE=24h`, `COMMUNITY_STATS_MAX_AGE=168h`.

### Writing and deleting the record

- The Group's `ap_objects` mapping belongs to the profile, and
  `commitRecordWith` requires a mapping per record, so the stats record does
  not go through it. A dedicated materializer operation validates the record
  against the lexicon and writes `social.coves.community.bridgedStats/self` with the
  repo's `PutRecordTx`, updating the `written_*` columns in the same
  transaction. `asOf` is the row's `observed_at`.
- The transaction's side effect takes `store.LockAccountTx` on the community
  DID (the lock the consent flip takes; order: commit lock, account lock,
  row), re-reads `consent_state` and the profile mapping, and returns a
  sentinel error that rolls the commit back when either fails. The writer
  counts that as a skip.
- A put identical to the record already in the repo is a repo no-op; the
  writer still records `written_*`, since the repo holds exactly that record.
- The actor scrub (`scrubActorRecords`, `internal/materialize/updates.go`)
  finds records by `ap_objects` mapping and would not find the stats record.
  Community scrubs delete `bridgedStats/self` explicitly with `ApplyOpsTx` (one
  delete op, side effect setting `written_*` to NULL); when the record is
  absent there is no commit and a plain UPDATE sets `written_*` to NULL. The
  delete runs after the profile mapping is no longer live, so the writer's
  recheck can no longer pass, and before the terminal consent state is
  committed, so a failure leaves the scrub retryable. It is part of every
  path that scrubs a community: `scrubActorRecords`, `SuppressActor`'s second
  scrub, `DeleteActor`, and the NoBridge retry in `actors.go` that calls
  `scrubListedRecords` directly. After `#nobridge` is
  withdrawn and the profile is bridged again, rule 1 writes a new record.
- The profile rebuild from the Group object does not touch the stats record.
- `reemit` lists every record in a repo and re-creates it from a snapshot,
  the stats record included, after the profile (`reemitCollectionRank`
  default). When reemit finishes a community repo it sets that row's
  `written_*` to NULL, whether or not the re-create succeeded, so rule 1
  writes the current observation over whatever the snapshot restored.
- A community that no reader can observe any more keeps its last record.
  Nothing expires a record by age.

## Coves

### Indexing

- Migration 122 adds to `communities`: `bridged_subscriber_count INTEGER NOT
  NULL DEFAULT 0`, `bridged_post_count INTEGER`, `bridged_comment_count
  INTEGER`, `bridged_active_users_month INTEGER`, `bridged_stats_as_of
  TIMESTAMPTZ`.
- `social.coves.community.bridgedStats` joins the community consumer's wanted
  collections. Create, update and delete go through the consumer's existing
  revision gate (`applyGated`, `rev_gate.go`), which orders events for the
  record across overlapping feeds; there is no separate `asOf` comparison.
- Any stats event, delete included, whose rkey is not `self` is logged and
  dropped before dispatch.
- A create or update is indexed when all hold: `subscribers` is present and
  `asOf` is present and parses; each count present is an integer within the
  lexicon range; the repo DID is an indexed
  community; and `BridgeTrust.TrustsCommunity` admits that community by its
  stored handle and PDS, the rule the consumer already uses to exempt bridged
  communities from the hosting-record gate.
  - Repo DID not yet an indexed community: return `ErrUnresolvedReference`,
    so the event is redriven as a subscription for a not-yet-indexed
    community is today.
  - Indexed but not trusted, or a malformed record: log and drop, leaving
    stored columns as they are.
- A delete sets `bridged_subscriber_count` to 0 and the other four columns to
  NULL. A delete for a DID with no `communities` row succeeds as a no-op.
- Deleting the community's profile already hard-deletes the `communities`
  row, origin columns included. When reemit re-creates the profile and then
  the stats record, the stats are indexed again.

Accepted limitation: a community that was trusted when its stats were indexed
and later stops being trusted (its identity moves off the bridge's PDS) keeps
its last counts. Moving a bridged community's identity needs the bridge's own
keys, so this is not reachable by a third party.

Trust assumption: Tidepool repeats what each community's home instance
reports. An instance can report any number up to the maximum for its own
communities and so lift them in Popular. Bridging a community from a host is
the act that extends that trust.

### Combining the counts

A Coves subscription to a bridged community sends no Follow to the home
instance (Tidepool's consumer handles no subscription records), so a Coves
subscription is never also counted upstream as a second subscription, and the
two counts are summed. The sum is a count of subscriptions, not of distinct
people: someone subscribed on both platforms counts twice, and the home
instance may count Tidepool's own Follow as one. If Tidepool later forwards
Coves subscriptions upstream, the sum must be revisited.

### Sort and views

- `community_repo.go` list sort `popular` (and its default) orders by
  `c.subscriber_count::bigint + c.bridged_subscriber_count`.
- Community search: today `social.coves.community.search` has no `sort`
  parameter and orders by relevance then `subscriber_count`. PRD_SEARCH chunk
  2b adds `sort` and the in-tier popularity ordering. This PRD changes the
  popularity term to the sum, wherever 2b has put it, so chunk 3 here lands
  after 2b.
- `social.coves.community.defs` `communityView` and `communityViewDetailed`
  gain optional `bridgedStats` `{subscribers, posts, comments,
  activeUsersMonth, asOf}`, present only when `bridged_stats_as_of` is set,
  through both Go conversion paths and the repository reads behind `get`,
  `list` and `search`. `subscriberCount` is unchanged. A community under an
  instance removal (`CommunityStatusRemoved`) has `bridgedStats` withheld with
  the rest of its profile.

## Backfill and repair

No Coves-side backfill. Rule 1 makes Tidepool's first writer passes commit a
record for every community with an observation, and Coves indexes them from
the firehose. Order of deploy:

1. Coves: lexicon, migration, consumer, list sort, views. Search sort after
   PRD_SEARCH 2b.
2. Tidepool: lexicon sync, then the readers, table and writer.

If Coves misses stats events, the repair is an operator SQL update on
Tidepool setting `written_*` to NULL for the affected rows; rule 1 then
rewrites each record with its current observation. The rewrite is a real
commit (and a firehose event) only if that observation's `observed_at` is
newer than the record's `asOf`; otherwise the put repeats the record's bytes,
makes no commit, and restores `written_*`. So confirm the observation is newer
before relying on the reset: the next listing sweep (every
`FOLLOW_LIST_INTERVAL`) or daily single-community read refreshes it first, and
a reset made after that refresh commits. No new tooling. Whole-repo reemit is not the stats repair:
it deletes the profile, and Coves hard-deletes the community row on a profile
delete. A community no reader can observe any more cannot be repaired this
way (its put would be identical); that is accepted.

## Tests

- Tidepool unit: count parsing per software from the pinned fixtures,
  including missing, negative, non-integer and over-maximum counts; the write
  rule at each boundary (first write; delta 4 and 5; 250 and 251
  subscribers; 24h and 7d ages; an optional count appearing or disappearing;
  unchanged rows not selected; more due rows than one batch); a
  single-community read that returns a different community is discarded; a
  write racing a consent flip is rolled back; an interrupted scrub retried;
  reemit of a community repo resets `written_*`.
- Tidepool e2e (real local peers, no mocks): a community on each local peer
  software gets a stats record whose subscribers match the peer; a new
  follower on the peer below the threshold produces no new commit; a
  community reachable only by the single-community read gets a record;
  `#nobridge` deletes the stats record (withdrawing it bringing the record
  back is deferred: withdrawing `#nobridge` never re-commits the profile today,
  a separate bug tracked in backlog
  `2026-12-14-nobridge-withdrawal-never-recommits-profile`, Bretton 2026-12-15); reemit of a community repo re-creates the
  record.
- Coves unit and integration: a stats record from a trusted bridge community
  is indexed; one from an untrusted community, or with a non-`self` rkey or
  an out-of-range count, is not; a stats event before its profile is
  redriven and indexed once the profile arrives; a record missing
  `subscribers` or with a missing or malformed `asOf` changes nothing; a
  delete for another rkey leaves the `self` counts; a delete with no
  community row is a no-op; a stale create after a
  delete and a stale delete after a re-create are ignored by the revision
  gate; a delete clears the columns; profile delete then re-create followed
  by the stats record restores the counts; list Popular orders by the sum;
  `get`, `list` and `search` return `bridgedStats`.
- Coves merge-gate items: the schema in `docs/LEXICON_PUBLISHING.md` and the
  lexicon validation fixtures (`tests/lexicon_publishing_runbook_test.go`);
  an ingestion contract in `tests/e2e` for the new wanted collection
  (`cmd/contract-manifest`, `docs/TEST_ARCHITECTURE.md` §3.4a: create
  visible, update visible, delete gone), on a community hosted on the
  CI-trusted `pds2` (D2), plus the untrusted-record rejection.
- Cross-repo e2e on the local dev stack: follower count on local Lemmy
  appears in Coves `community.get` `bridgedStats` and moves the community up
  `community.list?sort=popular`.

## Chunks

1. Coves: lexicon `bridgedStats.json`, `bridgedStats` on both view defs, publishing
   runbook and validation fixtures, migration 122.
1b. Coves: trust `pds2` in the CI stack and update the federation contracts
   (D2).
2. Coves: consumer indexing with the trust gate, redrive and revision gate;
   view output for get, list and search; the ingestion contract (it needs the
   serving endpoint, so both land in one chunk).
3. Coves: list Popular sort; search popularity term (after PRD_SEARCH 2b).
4. Tidepool: lexicon sync, count parsing in all four listers, new fixtures
   and the PieFed subscriber-field check.
5. Tidepool: migration 117, observation upsert from the sweep, daily
   single-community read.
6. Tidepool: stats writer with the write rule, scrub delete, reemit
   behaviour.
7. Cross-repo e2e.

Migration numbers 117 (Tidepool) and 122 (Coves) are the next free numbers on
2026-12-14; each chunk takes the next free number when it is built.

## Decisions

- Decided 2026-12-14: separate record, Tidepool the only writer.
- Decided 2026-12-14 (Bretton): the record is `social.coves.community.bridgedStats`,
  matching the `bridgedStats` field posts already carry, because only bridges
  write it and native Coves communities will not. The Coves view field is
  `bridgedStats` and the columns are `bridged_*`. Tidepool's own table keeps
  the name `community_origin_stats`.
- Decided 2026-12-14: thresholded writes with a floor for small communities;
  the exact numbers were left to this PRD (5, 2%, 24h, 7d).
- D2, decided 2026-12-14 (Bretton): trust `pds2` in the Coves CI stack
  (`TRUSTED_BRIDGE_PDS_HOSTS` in `.env.ci`), the unlock `TEST_ARCHITECTURE.md`
  names, and update the federation contracts that assert the empty list.
  This is its own chunk ahead of the consumer chunk.
- D1, decided 2026-12-14 (Bretton): ranking only in this PRD. A total
  subscriber figure in the UI is expected later; `bridgedStats.subscribers`
  beside `subscriberCount` already gives clients both parts, so no further
  API change is needed for it.

## Review record

Mini review 2026-12-14 (codex, Gemini, Opus).
Adopted: redrive for stats-before-profile, revision gate for ordering,
explicit scrub delete and `written_*` reset, dedicated write path, count
maximum, corrected fixture paths, coverage for communities outside listings,
full `written_*` columns, both view defs, PRD_SEARCH 2b as a prerequisite,
Coves merge-gate items. Dropped as scope: the admin rewrite endpoint.

Round 2 (codex, Gemini, Opus) on the revision. Adopted: reemit is not the stats
repair and resets `written_*`; account lock in the writer's recheck; scrub
delete primitive and ordering on every scrub path; `self` rkey and required
fields checked on every event; no-row delete; identity check on the
single-community read; BIGINT sum; trust wording. Raised as D2 (since decided): the Coves
ingestion contract topology. Not re-reviewed after these edits.

## Implementation notes (Tidepool half)

Built by /prd-loop on `prd/prd_community_stats` (base 63e85fc1), run order
01, 03, 02:

- 01 Read counts from community listings — 1be1baef
- 03 Stats writer, scrub delete, reemit reset — fe45499d
- 02 Daily single-community read — a6e387a7

Migrations (the PRD's single 117 is split so no chunk ships unused columns):

- 117 `community_origin_stats`
- 118 `written_*` columns and the batch-order index
- 119 `read_attempted_at`; `subscribers` and `observed_at` nullable for
  attempt-only rows

Settings and defaults: `COMMUNITY_STATS_INTERVAL=10m`,
`COMMUNITY_STATS_BATCH=500`, `COMMUNITY_STATS_MIN_DELTA=5`,
`COMMUNITY_STATS_MIN_PERCENT=2`, `COMMUNITY_STATS_MIN_AGE=24h`,
`COMMUNITY_STATS_MAX_AGE=168h`, `COMMUNITY_STATS_READ_INTERVAL=1h`. Not added
to `docker-compose.prod.yml` or `.env.prod.example` (deploy files are excluded
from unattended work); the defaults apply until the deploy adds them.

Behaviour of the landed code:

- One set of eligibility helpers is shared by the writer and the reader:
  `store.CommunityStatsEligibleTx` and the SQL fragments
  `liveCommunityProfilePredicate` and `communityStatsEligiblePredicate`.
- PieFed and PyLova counts come from `counts.total_subscriptions_count`; the
  e2e confirmed it counts a remote follower, so no fallback was needed.
- Malformed counts, or a malformed `counts` member, never fail a listing page;
  only that item's counts are skipped.
- The single-community reader rechecks each community before reading it, waits
  one interval before its first pass, and skips a host for the rest of a pass
  on a host-gate refusal, an answered 429 or 5xx, or a transport failure
  (timeout, refused connection, DNS or TLS error). Every read that was sent
  and failed is stored as an attempt, so the next pass starts the host with
  another community.

Deferred and still open:

- Withdrawing `#nobridge` does not re-commit the profile, so the stats record
  does not return after withdrawal (pre-existing bug; local branch
  `wip/nobridge-restore-profile` at 03b85798; backlog
  `2026-12-14-nobridge-withdrawal-never-recommits-profile`).
- Backlog `2026-12-14-scrub-record-delete-mapping-softdelete-not-atomic` and
  `2026-12-14-reemit-recreate-ignores-consent`.
- The nodeinfo lookup that picks a peer's API is not host-gated until
  host-gate stage two chunk 6.
- Review suggestions not taken: the 429 with an unreadable body edge, and
  `ReadOwed` not rechecking consent.
- The piefed and pylova e2e lanes seed listing observations from the test,
  because the http bridge cannot list https peers.

Lexicon drift: GitHub Coves main 3baaeab has search lexicons Tidepool main has
not synced, so the merge gate's drift step fails until main is synced (owner's
decision pending).
