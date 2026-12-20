# Peer support and interoperability

Detailed compatibility matrix, test coverage rules, known gaps, and
platform-specific behaviour for every fediverse peer Tidepool targets.

For the overview, see the [project README](../README.md). For how each peer's
end-to-end lane is wired, see [E2E.md](E2E.md).

## Support matrix

| Peer | Communities | Posts | Comments | Votes\* | Users | Moderation | Outbound |
|---|---|---|---|---|---|---|---|
| **Lemmy 0.19.20** | Tested | Tested | Tested | Tested | Tested | Tested | Posts, comments and edits tested; votes and author deletes unit-tested |
| **Lemmy 1.0.0-beta.3** | Known gap (`lemmy10-communities-private-content-bridged-publicly`, `lemmy10-consent-nobridge-in-group-description-missed`; attended) | Known gap (`lemmy10-fidelity-post-flairs-dropped`; attended) | Tested | Tested | Tested | Tested | Known gap (`lemmy10-outbound-private-community-rejects-public`; attended) |
| **PieFed 1.8.8** | Known gap (`piefed-backfill-null-author-dropped`; `http-bridge-instance-listing-https-peer`, dev http bridge only) | Tested | Tested | Tested | Tested | Tested | Tested |
| **PyLova 0.3.0** | Known gap (`http-bridge-instance-listing-https-peer`, dev http bridge only) | Unit-tested | Tested | Tested | Tested | Tested | Tested |
| **Mbin 1.11.0** | Tested | Known gap (`mbin-bare-create-page-dropped`, `mbin-bare-update-dropped`) | Known gap (`mbin-bare-create-comment-dropped`) | Known gap (`mbin-favourite-like-bare-dropped`, `mbin-boost-person-announce-skipped`) (pending Q1: `mbin-boosts-lost-in-mixed-communities`) | Unit-tested | Known gap (`mbin-mod-delete-same-host-treated-as-self-delete`, `mbin-mod-removal-cross-host-ignored`, `mbin-lock-bare-ignored`, `mbin-magazine-ban-bare-ignored`) | Tested |
| **Mastodon** | n/a | Untested | Untested | Untested | Untested | Untested | n/a |
| **Hosted Groups** (Coves communities served as Groups)† | | | | | | | |
| **Lemmy 0.19.20** | Tested | Tested | Tested | Tested | Tested | Tested | Tested |
| **Lemmy 1.0.0-beta.3** | Unit-tested | Unit-tested | Unit-tested | Unit-tested | Unit-tested | Unit-tested | Unit-tested |
| **PieFed 1.8.8** | Tested | Tested | Tested | Tested | Tested | Tested | Tested |
| **Mbin 1.11.0** | Unit-tested | Unit-tested | Unit-tested | Unit-tested | Unit-tested | Unit-tested | Unit-tested |

\* Inbound votes are bridged as tallies per post and comment. With
`BRIDGED_VOTE_RECORDS` on (default `off`), verified votes by bridged users who
already have a repo become per-voter `social.coves.feed.vote` records instead.

† Hosted Groups are public Coves communities that Tidepool serves as
ActivityPub Groups (behind `NATIVE_COMMUNITY_FEDERATION_ENABLED`; see
[PROTOCOL.md](PROTOCOL.md#hosted-community-groups)).
In this row group, Communities is finding, following and backfilling the
Group, WebFinger and profile edits; Posts, Comments and Votes cover both
native content announced by the Group and peer users' content delivered to
it and re-announced, with the author's delete however it arrives (to the
Group, to a shared inbox, or as an account deletion); Users is minting and counting remote followers;
Moderation is removals, restores, bans, unbans, admin removals, label
takedowns and (Lemmy 0.19 only) reports into Coves; Outbound is the
Group's delivery to followers on other instances. Lemmy 0.19.20 and PieFed
1.8.8 are the end-to-end peers; Lemmy 1.0.0-beta.3 and Mbin
1.11.0 are covered by fixture conformance only. On the PieFed lane two
hosted scenarios are `na`: the shared user and community name
(the scenario is scoped to Lemmy) and reports (run on the Lemmy 0.19 lane
only).
Group deletion has no e2e scenario because Coves has no community delete
endpoint; PieFed 1.8.8 ignores an announced `Delete{Group}` and keeps the
community until it refetches the Group and gets a 410. PyLova and Mastodon are not hosted
Group targets.

## How cell values are assigned

- **Tested**: covered by the e2e suite against a real instance at the pinned
  version. Every scenario mapped to the cell ran and passed in a lane run,
  every `na` entry cites upstream source or the scoping decision, and the cell
  also meets **Unit-tested**.
- **Unit-tested**: every conformance row listed for the cell exists and passes,
  driven by fixtures taken from the peer's source at the pinned tag
  (`TestPeerConformance` in `internal/{ingest,materialize,votes,outbound}`,
  fixtures in `internal/ap/testdata/<peer>-<version>/`). No unit test talks to
  a real peer.
- **Known gap (`id`)**: an open defect in the cell that loses content, votes or
  moderation, or ignores an opt-out. It overrides **Tested** and
  **Unit-tested**. A defect whose fix waits on a deferred question still
  counts. `attended` after the IDs means the fix changes consent, privacy or
  moderation authority and requires explicit design review. Documented behaviour
  with no fix planned (listed below) does not downgrade a cell.
- **(pending Q*n*)**: a gap whose only test pins the current behaviour while a
  product question is undecided. It may follow a **Known gap** value, as in the
  Mbin Votes cell. Q1 (how to authorize Mbin's Person-signed bare activities)
  is deferred. The other G5 Mbin gaps are **Known gap** because their tests
  record content lost today; `mbin-boosts-lost-in-mixed-communities` is
  `(pending Q1)` because its only test is a pin on the Q1 behaviour.
- **Untested**: nothing exercises it.
- **n/a**: the peer has no such feature.

## E2E lanes and `na` coverage

Five peers have e2e lanes in `docker-compose.e2e.yml`:

- **Lemmy 0.19.20** (default, `make e2e`): runs every run. The six Lemmy
  1.0-only scenarios (vote settings, unlisted follow, comment lock, warning,
  account deletion answer, inbound signature capture), five PieFed-only
  scenarios, four PyLova-only scenarios, and ten Mbin-only scenarios are `na`.
- **Lemmy 1.0.0-beta.3** (on demand, `PEER=lemmy10 make e2e`): two shared
  scenarios are `na` — the two-instance takedown (needs a second Lemmy 0.19
  instance) and the vote hammer (Lemmy 0.19 only, for cost) — plus
  the PieFed-, PyLova-, and Mbin-only scenarios. See
  [E2E.md — Lemmy 1.0 lane](E2E.md#lemmy-10-lane).
- **PieFed 1.8.8** (on demand, `PEER=piefed make e2e`): ten shared/Lemmy
  scenarios are `na` — Lemmy site ban and Lemmy purge (PieFed delivers neither;
  it has `site_ban_content_removal` instead), vote hammer, two-instance
  takedown, and the six Lemmy 1.0-only scenarios — plus PyLova- and Mbin-only
  scenarios. See
  [E2E.md — PieFed pins and `na` cells](E2E.md#piefed-pins-and-na-cells).
- **PyLova 0.3.0** (on demand, `PEER=pylova make e2e`): eleven shared/Lemmy/PieFed
  scenarios are `na` — Lemmy site ban and purge (PyLova's purge federates
  nothing; its site ban is a unit row), vote hammer, two-instance takedown, the
  six Lemmy 1.0-only scenarios, and PieFed's site ban (PyLova sends the site
  `Block` PieFed never delivers). The other four PieFed-only scenarios run on
  PyLova. See
  [E2E.md — PyLova pins and `na` cells](E2E.md#pylova-pins-and-na-cells).
- **Mbin 1.11.0** (on demand, `PEER=mbin make e2e`, runs with the bridge on
  https): 49 scenarios are `na` — 19 shared scenarios whose only path is bare
  activities by Mbin's own users (dropped until Q1 is decided), 8 identity
  scenarios that mint their user through such a post, Lemmy site ban and purge,
  pre-existing-posts backfill (Mbin's magazine outbox is always empty, so only
  pinned entries backfill, and Mbin vote seeding is unsupported), native
  account unban (Mbin does not act on `Undo{Delete}`), unplaced-images check
  (Mbin keeps no link URL or alt text for an image attachment), vote hammer,
  two-instance takedown, and the Lemmy 1.0-, PieFed-, and PyLova-only
  scenarios. See
  [E2E.md — Mbin pins and `na` cells](E2E.md#mbin-pins-and-na-cells).

The https bridge check is `na` on every lane run with the default http bridge
and runs under the [HTTPS bridge profile](E2E.md#https-bridge-profile).

## Platform-specific notes

### Lemmy 1.0

- **Communities**: for a host whose NodeInfo reports Lemmy 1.0 or later,
  Tidepool lists communities through `/api/v4/community/list` and walks recent
  posts through `/api/v4/post/list`, both paged by `page_cursor`. Lemmy 0.19
  hosts keep `/api/v3`. After migration 082 is deployed, an existing Lemmy 1.0
  host keeps the `/api/v3` listing (page 1 only) until its NodeInfo row
  refreshes (at most 24 hours); PieFed and Mbin hosts switch at once.
- **Votes**: Lemmy 1.0 votes use the same wire format as 0.19. A Lemmy 1.0
  community can refuse federated votes: Tidepool records the `vote_not_allowed`
  answer as a terminal refusal and never counts the vote as delivered; the
  Lemmy 1.0 lane checks this against a community whose post vote setting is
  `local`.
- **Signatures and account deletion**: Lemmy 1.0's `activitypub_federation` 0.7
  inbound signature headers and its deleted-account answer (`410` with a
  `Tombstone`) were captured on the `lemmy10` lane into fixtures in
  `internal/ap/testdata/lemmy-1.0.0-beta.3/`, so
  `lemmy10-protocol-signature-crate-0-7` is tested by both the lane and the
  capture rows.

### PieFed

- **Communities**: for a host whose NodeInfo reports `piefed`, Tidepool lists
  communities through `/api/alpha/community/list` and walks recent posts
  through `/api/alpha/post/list`.
- **Votes**: PieFed sends votes from the real user actor; votes a PieFed user
  marks private are not federated at all. A vote in a community local to the
  PieFed instance federates only inside the community's `Announce`, and PieFed
  answers `404` for the inner `Like`'s id, so origin fetch cannot verify it.
  Tidepool accepts such a vote as `community_vouched` instead (and with
  `BRIDGED_VOTE_RECORDS` on it becomes a `feed.vote` record like a verified
  one) only when all of these hold:
  1. the `Like` id answered `404` or `410` (not `401`/`403`, `400`, or a
     `Tombstone` body);
  2. the `Announce` was signed by the community, on the same host as the voter
     and the `Like` id;
  3. that host's NodeInfo software (stored name, or a discovery when none is
     stored) is `piefed`; and
  4. the voter's actor still resolves there.

  When no software name is known, the check answers `unavailable` and is
  retried until the vote leaves the verify window, then ends `expired` and
  never becomes a record. Any other answer keeps the usual verdict, so Lemmy
  and Mbin hosts, and PieFed votes in communities on other hosts, are
  unchanged.

### PyLova

- **Communities and votes**: PyLova 0.3.0 reports `piefed` in NodeInfo, so
  Tidepool lists and walks it through PieFed's `/api/alpha` endpoints. It keeps
  PieFed's vote federation, so a vote in a PyLova-local community is
  `community_vouched` under the same conditions as PieFed's.

### Mbin

- **Bare activities (Q1)**: content that Mbin users create on their own
  instance arrives as bare activities signed by the `Person`, with no community
  `Announce`. Tidepool drops it until Q1 is decided, which is why most Mbin
  cells are **Known gap**. Content an Mbin magazine relays in an `Announce`
  (from other instances) is bridged.
- **Communities**: for an Mbin host, Tidepool lists an instance's magazines
  through `/api/magazines` and walks its recent posts through `/api/entries`,
  paging to `pagination.maxPage`. Mbin caches the `/api/entries` count with no
  expiry while it is at most 1,000 (`mbin src/Pagination/NativeQueryAdapter.php:50-66`),
  so `maxPage` can be stale and a walk cannot reach entries past it
  (`mbin-entries-count-cached-forever`, upstream; Tidepool stops at `maxPage`).
- **E2E lane constraints**: the Mbin e2e lane (`PEER=mbin make e2e`) runs the
  bridge on https behind a TLS front because Mbin refuses http ids. All content
  on the lane is authored by Mbin bots (`Service` actors) because Mbin grants
  non-interactive API tokens only to `client_credentials` OAuth clients. On the
  lane, Mbin content bridges only through pinned-entry backfill; bare posts,
  comments, edits, votes, and moderation actions are run as pins of today's
  drop. Mbin bots cannot downvote (`mbin src/Service/VoteManager.php:48`), and
  Mbin does not federate local downvotes, so the lane exercises outbound
  `Dislike` only (a native downvote delivered to Mbin).

### Community origin counts

Each follow-list sweep stores the counts the community listing reports for
every bridged Group (table `community_origin_stats`, migration 117). Lemmy 1.0
(`/api/v4/community/list`) gives `community.subscribers`, `posts`, `comments`
and `users_active_month`; Lemmy 0.19 (`/api/v3/community/list`) gives
`counts.subscribers`, `posts`, `comments` and `users_active_month` (not
`subscribers_local`); PieFed and PyLova (`/api/alpha/community/list`) give
`counts.total_subscriptions_count`, `post_count`, `post_reply_count` and
`active_monthly`; Mbin (`/api/magazines`) gives `subscriptionsCount`,
`entryCount` and `entryCommentCount`, and no active users. A malformed,
negative, non-integer or above-100,000,000 count is absent, and a community
with no usable subscriber count gets no observation.

A bridged community no listing observed in the last 24 hours (one named on
its own on a host with no `instances` entry, a Lemmy 0.19 community the
listing cannot reach, or one the listing stopped returning) gets a daily
single-community read instead, over the API the host's software serves,
with the same count rules:

| Software | Request | Counts | Actor id |
|---|---|---|---|
| Lemmy 0.19 | `GET /api/v3/community?name={name}` | `community_view.counts.subscribers`, `posts`, `comments`, `users_active_month` | `community_view.community.actor_id` |
| Lemmy 1.0 | `GET /api/v4/community?name={name}` | `community_view.community.subscribers`, `posts`, `comments`, `users_active_month` (inline) | `community_view.community.ap_id` |
| PieFed, PyLova | `GET /api/alpha/community?name={name}` | `community_view.counts.total_subscriptions_count`, `post_count`, `post_reply_count`, `active_monthly` | `community_view.community.actor_id`, lowercased |
| Mbin | `GET /api/magazine/name/{name}` | `subscriptionsCount`, `entryCount`, `entryCommentCount`; no active users | `apProfileId`, else `{scheme}://{host}/m/{name}` |

`{name}` is the last path segment of the stored actor id. The answer is kept
only when its actor id is the stored one (host compared ignoring case; scheme,
port and path exactly); another community's answer is a failure. Software with
no single-community read is not asked. A read that failed (an error status, a
transport failure, a malformed body, another community's identity, no usable
subscriber count, unsupported software) is stored as an attempt in
`community_origin_stats.read_attempted_at` (migration 119), and the community
is retried the next day, across restarts; a successful read clears the
attempt. After a host-gate refusal, a 429, any 5xx, or a transport failure
(timeout, refused connection, DNS or TLS error), the rest of the pass skips
that host, once the attempt is stored for the one community it tried. A
host-gate refusal is not an attempt: it stores none, and the community stays
owed.

### Development http bridge and https peers

The instance lister reads every host over `BRIDGE_SCHEME`, whatever its
software. With `BRIDGE_SCHEME=http` (development and e2e only; production
refuses `BRIDGE_SCHEME=http`), an https host's actor ids come out wrong. An
https-only PieFed or PyLova host redirects to https, and every listed
`https://` actor id fails the lister's scheme match and is dropped, so an
`instances` entry follows nothing. An Mbin magazine's fallback actor id is
built over the bridge's scheme as `http://<host>/m/<name>`, which passes the
host check as a wrong id (`http-bridge-instance-listing-https-peer`, pinned on
the PieFed and PyLova lanes, which run on http; the Mbin lane runs on https).

### Provenance labels and mixed threads

`federatedFrom.platform` on posts and `originSoftware` on profiles are a
platform label derived from the origin host's NodeInfo: `software.name`,
lowercased (`lemmy`, `piefed`, `mbin`), except that PyLova — which reports
`software.name` `"piefed"` — is labelled `pylova` when its
`software.repository` names the PyLova project. Both fields are omitted when
the origin's NodeInfo was never read, and a failed refresh keeps the last
label. Comments carry no `federatedFrom`; only posts do. Threads that mix
authors from several platforms are covered by unit rows (`mixed/*`), not by
e2e.

### Outbound profile updates

Tidepool serves the current `Person` rather than sending `Update{Person}`,
which Lemmy rejects. A peer can keep an inactive author's cached profile
indefinitely. The following ages make an actor eligible for a refresh on
lookup; they do not schedule a daily or hourly fetch.

- Lemmy 0.19.20 and 1.0: 24 hours in release builds. A new post or comment
  dereferences its author (`activitypub_federation`, `fetch/object_id.rs`).
- PieFed 1.8.8 and PyLova 0.3.0: one day before `schedule_actor_refresh`
  queues an asynchronous lookup.
- Mbin 1.11.0: one hour before `findActorOrCreate` requests a refresh,
  subject to the instance's rate limiter.

`TestNativeAvatar_PersonIcon` checks the served `Person`, image bytes and
post author's avatar on first delivery across all five lanes. Mbin needs
`mediaType: image/webp` to recognize the extensionless avatar proxy URL.
On Lemmy 0.19.20 the test also ages the cached author and checks replacements
after a comment and a post.

Removing the picture drops `icon` from Tidepool's document. A peer may
retain its previous picture: Lemmy 0.19.20 kept the
old URL even after refetching a document without `icon`.

## Cosmetic gaps

No data is lost and no cell is downgraded:

- `piefed-hashtags-flair-mentions-dropped`
- `piefed-featured-pins-not-ingested`
- `piefed-host-header-without-port`
- `pylova-featured-and-mod-list-ignored`
- `pylova-persona-shown-as-did-handle`
- `lemmy10-moderation-featured-pins-not-bridged`

## Documented behaviour (no fix planned)

Pinned by conformance rows (or by the PieFed/PyLova e2e lanes for the 2100 ban
expiry and new-persona post cap) so upstream changes show up without
downgrading a cell:

- **Unsupported object types**: polls and events (`Question`, `Event`) from
  PieFed and PyLova, Lemmy 1.0 `Video`/`Event` pages, and Mbin microblog Notes
  are skipped by name with a logged reason (Q4).
- **Search preferences vs. opt-out**: `indexable`, `discoverable`, and
  `searchableBy` (and Lemmy 1.0 `discoverable:false`) are search preferences,
  not bridging opt-outs; only `#nobridge` / `#nobot` opt out.
- **PieFed**:
  - A `200` from the inbox is recorded as delivered even when PieFed drops a
    downvote, a new persona's 5th post, or a post it refuses
    (`piefed-dropped-deliveries-look-delivered`,
    `piefed-downvotes-silently-dropped-by-policy`,
    `piefed-new-persona-post-cap-silent-drop`).
  - Site bans arrive only as per-item deletes (`piefed-site-ban-never-delivered`).
  - A permanent ban is stored as a `2100-01-01` expiry, which PieFed sends for
    it (`piefed-permanent-ban-far-future-expiry`).
  - `Move` is skipped (`piefed-move-post-ignored`).
  - Outbound markdown follows PieFed's parser differences
    (`piefed-markdown-dialect-outbound`).
- **PyLova**:
  - Community deletion is not honoured (`pylova-community-delete-not-honoured`).
  - A permanent ban is stored as a `2100` expiry
    (`pylova-permanent-ban-as-2100-expiry`).
  - Soft-deleted objects still answer `200` (`pylova-deleted-objects-served-200`).
  - Silent rejections answer `200` (`pylova-outbound-200-for-silent-rejections`,
    `local_only` and banned halves).
  - Votes from 8-character personas are unscored
    (`pylova-outbound-votes-8char-personas-unscored`).
  - Downvotes are gated by community membership
    (`pylova-outbound-downvotes-gated-by-membership`).
  - A new persona's 5th post is dropped while the delivery is recorded as
    delivered (`pylova-new-persona-post-cap-silent-drop`).
- **Mbin**:
  - A deleted magazine is undetectable (`mbin-magazine-deletion-undetectable`).
  - Instance bans are ignored (`mbin-instance-ban-ignored`).
  - The inbox answers `200` to everything (`mbin-inbox-always-200`,
    `mbin-outbound-dislike-silently-dropped`,
    `mbin-outbound-like-becomes-favourite`).
  - Vote seeding is unsupported (`mbin-vote-seed-unsupported`).
  - Mbin refuses http ids, so a dev stack on http cannot federate with it and
    the Mbin e2e lane runs the bridge on https
    (`mbin-https-only-blocks-http-dev`). The Mbin lane also pins the instance
    ban, the `200` inbox, the dropped `Dislike`, and the `Like` counted as a
    favourite.
