# Tidepool

Tidepool is a two-way bridge between the threadiverse and
[Coves](https://github.com/BrettM86/coves), over ActivityPub and atproto.

Inbound, it follows Lemmy/PieFed/Mbin communities (FEP-1b12 group
federation), materializes their posts, comments, and profiles as
`social.coves.*` records in a virtual PDS it operates itself, and serves them
over `com.atproto.sync.*` so the Coves AppView indexes fediverse communities
exactly as it indexes native ones. Fediverse votes stay bridge-side as
aggregates behind one sanctioned XRPC, except that `BRIDGED_VOTE_RECORDS`
(default off) can write votes by bridged users who already have a repo as
`feed.vote` records in that repo.

Outbound, it consumes Jetstream so native Coves users can take part in
bridged communities: their posts, comments, votes, edits, and deletes are
delivered to the fediverse, where those users appear as
`@name@coves.social`. Federation is on by default and users can opt out.

Communities created natively on Coves do not federate yet. Native users can
only reach the fediverse through bridged communities. Making native
communities followable ActivityPub Groups is planned (Scope B in
[PLAN.md](PLAN.md)).

## Supported peers

| Peer | Communities | Posts | Comments | Votes\* | Users | Moderation | Outbound |
|---|---|---|---|---|---|---|---|
| **Lemmy 0.19.20** | Tested | Tested | Tested | Tested | Tested | Tested | Posts, comments and edits tested; votes and author deletes unit-tested |
| **Lemmy 1.0.0-beta.3** | Known gap (lemmy10-communities-private-content-bridged-publicly, lemmy10-consent-nobridge-in-group-description-missed; attended) | Known gap (lemmy10-fidelity-post-flairs-dropped; attended) | Tested | Tested | Tested | Tested | Known gap (lemmy10-outbound-private-community-rejects-public; attended) |
| **PieFed 1.8.8** | Known gap (piefed-backfill-null-author-dropped; http-bridge-instance-listing-https-peer, dev http bridge only) | Tested | Tested | Tested | Tested | Tested | Tested |
| **PyLova 0.3.0** | Known gap (http-bridge-instance-listing-https-peer, dev http bridge only) | Unit-tested | Tested | Tested | Tested | Tested | Tested |
| **Mbin 1.11.0** | Tested | Known gap (mbin-bare-create-page-dropped, mbin-bare-update-dropped) | Known gap (mbin-bare-create-comment-dropped) | Known gap (mbin-favourite-like-bare-dropped, mbin-boost-person-announce-skipped) (pending Q1: mbin-boosts-lost-in-mixed-communities) | Unit-tested | Known gap (mbin-mod-delete-same-host-treated-as-self-delete, mbin-mod-removal-cross-host-ignored, mbin-lock-bare-ignored, mbin-magazine-ban-bare-ignored) | Tested |
| **Mastodon** | n/a | Untested | Untested | Untested | Untested | Untested | n/a |

How the cells are set (rule in
[docs/PRD_PEER_INTEROP_TESTS.md](docs/PRD_PEER_INTEROP_TESTS.md) §5):

- **Tested**: covered by the e2e suite against a real instance at the pinned
  version: every scenario mapped to the cell ran and passed in a lane run,
  every `na` entry cites upstream source or the PRD decision that scopes
  the scenario out, and the cell also meets Unit-tested. Lemmy 0.19.20
  (every run), Lemmy 1.0.0-beta.3 (on demand, `PEER=lemmy10 make e2e`),
  PieFed 1.8.8 (on demand, `PEER=piefed make e2e`), PyLova 0.3.0 (on
  demand, `PEER=pylova make e2e`) and Mbin 1.11.0 (on demand,
  `PEER=mbin make e2e`, with the bridge on https) have e2e lanes. Two
  scenarios are `na` on the Lemmy 1.0 lane: the two-instance takedown (needs
  a second Lemmy 0.19, PRD §6 P6) and the vote hammer (Lemmy 0.19 only, for
  cost, PRD §3.6). The six Lemmy 1.0-only
  scenarios (vote settings, unlisted follow, comment lock, warning, account
  deletion answer, inbound signature capture) are `na` on the Lemmy 0.19
  lane, because 0.19.20 has no such API or wire shape or the capture proxy
  runs only on the 1.0 lane. On the PieFed lane ten scenarios are `na`: the
  Lemmy site ban and Lemmy purge (PieFed delivers neither to Tidepool; it has
  `site_ban_content_removal` instead), the vote hammer, the two-instance
  takedown, and the six Lemmy 1.0-only scenarios. The five PieFed-only
  scenarios (post cap, members-only downvotes, poll skip, site ban, link
  fetch) are `na` on both Lemmy lanes. On the PyLova lane eleven scenarios
  are `na`: the Lemmy site ban and Lemmy purge (PyLova's purge federates
  nothing; its site ban is a unit row), the vote hammer, the two-instance
  takedown, the six Lemmy 1.0-only scenarios, and the PieFed site ban (PyLova
  sends the site `Block` PieFed never delivers). The other four PieFed-only
  scenarios run on PyLova. The four PyLova-only scenarios (web-form
  moderator restore, 8-character persona vote, persona handle on the peer,
  community delete) are `na` on the Lemmy and PieFed lanes. On the Mbin
  lane 49 scenarios are `na`: 19 shared scenarios whose only path is posts,
  comments, edits, votes or moderation by Mbin's own users, which reach
  Tidepool as bare activities and are dropped until Q1 is decided (each
  names its gap and the Mbin scenario that pins the drop); 8 identity
  scenarios (renames, DNS handle, PLC budget, identity before first commit)
  that mint their user through such a post: the lane's actors exist only
  through pinned backfill, and running these through it is not in the
  approved map; the Lemmy site
  ban and Lemmy purge, which need such content too; the pre-existing-posts
  backfill (Mbin's magazine outbox is always empty, so only pinned entries
  backfill, and Mbin vote seeding is unsupported); the native account
  unban (Mbin does not act on `Undo{Delete}`); the unplaced-images check
  (Mbin keeps no link url or alt text for an image attachment); the vote
  hammer; the two-instance takedown; the six Lemmy 1.0-only, five
  PieFed-only and four PyLova-only scenarios. The ten Mbin-only scenarios
  are `na` on every other lane. The https
  bridge check is `na` on every lane run with the default http bridge and
  runs under the
  [https profile](docs/E2E.md#https-bridge-profile).
  [docs/E2E.md](docs/E2E.md#lemmy-10-lane),
  [docs/E2E.md](docs/E2E.md#piefed-pins-and-na-cells),
  [docs/E2E.md](docs/E2E.md#pylova-pins-and-na-cells) and
  [docs/E2E.md](docs/E2E.md#mbin-pins-and-na-cells) list every `na` cell
  with its reason.
- **Unit-tested**: every conformance row listed for the cell exists and
  passes, driven by fixtures taken from the peer's source at the pinned tag
  (`TestPeerConformance` in `internal/{ingest,materialize,votes,outbound}`,
  fixtures in `internal/ap/testdata/<peer>-<version>/`). No unit test talks
  to a real peer.
- **Known gap (id)**: an open defect in the cell that loses content, votes or
  moderation, or ignores an opt-out. It overrides Tested and Unit-tested. A
  defect whose fix waits on a deferred question still counts. "attended"
  after the IDs means the fix changes consent, privacy or moderation
  authority and is built with the maintainer, not by an unattended build
  loop. Documented behaviour with no fix planned (listed below) does not
  downgrade a cell.
- **(pending Q*n*)**: a gap whose only test pins the current behaviour while
  a product question is undecided. It may follow a Known gap value, as in
  the Mbin Votes cell. Q1 (how to authorize Mbin's Person-signed bare
  activities) is deferred. The other G5 Mbin gaps are Known gap because
  their tests record content lost today; mbin-boosts-lost-in-mixed-communities
  is "(pending Q1)" because its only test is a pin on the Q1 behaviour.
- **Untested**: nothing exercises it.

Mbin: content that Mbin users create on their own instance arrives as bare
activities signed by the Person, with no community `Announce`. Tidepool drops
it until Q1 is decided, which is why most Mbin cells are known gaps. Content
an Mbin magazine relays in an `Announce` (from other instances) is bridged.

The Mbin e2e lane (`PEER=mbin make e2e`, on demand) runs the bridge on https
behind a TLS front, because Mbin refuses http ids. All content on the lane
is authored by Mbin bots (`Service` actors): Mbin gives a non-interactive API
token only to a `client_credentials` OAuth client, and each such client is a
bot account. On the lane, Mbin content bridges only through the backfill of
a magazine's pinned entries; the bare posts, comments, edits, votes and
moderation actions are run as pins of today's drop. Mbin bots cannot
downvote (mbin src/Service/VoteManager.php:48), and Mbin does not federate
local downvotes, so the lane exercises outbound `Dislike` only: a native
downvote delivered to Mbin.

Mbin Communities: for an Mbin host, Tidepool lists an instance's magazines
through `/api/magazines` and walks its recent posts through `/api/entries`,
paging to `pagination.maxPage`. Mbin caches the `/api/entries` count with no
expiry while it is at most 1000 (mbin src/Pagination/NativeQueryAdapter.php:50-66),
so `maxPage` can be stale and a walk cannot reach entries past it
(mbin-entries-count-cached-forever, upstream; Tidepool stops at `maxPage`).

\* Inbound votes are bridged as tallies per post and comment. With
`BRIDGED_VOTE_RECORDS` on (default off), votes by bridged users who already
have a repo become per-voter `feed.vote` records instead. PieFed and PyLova
send votes from the real user actor; votes a PieFed user marks private are
not federated at all. Lemmy 1.0 votes use the same wire format as 0.19. A
Lemmy 1.0 community can refuse federated votes: Tidepool records the
`vote_not_allowed` answer as a terminal refusal and never counts the vote as
delivered; the Lemmy 1.0 lane checks this against a community whose post
vote setting is `local`.

Lemmy 1.0 Communities: for a host whose nodeinfo reports Lemmy 1.0 or
later, Tidepool lists communities through `/api/v4/community/list` and walks
recent posts through `/api/v4/post/list`, both paged by `page_cursor`. Lemmy
0.19 hosts keep `/api/v3`. After migration 082 is deployed, an existing Lemmy
1.0 host keeps the `/api/v3` listing (page 1 only) until its nodeinfo row
refreshes, at most 24 hours; PieFed and Mbin hosts switch at once.

PieFed Communities: for a host whose nodeinfo reports `piefed`, Tidepool
lists communities through `/api/alpha/community/list` and walks recent posts
through `/api/alpha/post/list`.

PieFed Votes: a vote in a community local to the PieFed instance federates
only inside the community's `Announce`, and PieFed answers 404 for the inner
`Like`'s id, so the origin fetch cannot verify it. Tidepool accepts such a
vote as `community_vouched` instead, and with `BRIDGED_VOTE_RECORDS` on it
becomes a `feed.vote` record like a verified one, only when all of these
hold: the `Like` id answered 404 or 410 (not 401/403, 400 or a `Tombstone`
body); the `Announce` was signed by the community, on the same host as the
voter and the `Like` id; that host's nodeinfo software (the stored name, or
a discovery when none is stored) is `piefed`; and the voter's actor still
resolves there. When no software name is known (nodeinfo not read, or
naming none), the check answers
`unavailable` and is retried until the vote leaves the verify window, then
ends `expired` and never becomes a record. Any other answer keeps the check's
usual verdict, so Lemmy and Mbin hosts, and PieFed votes in communities on
other hosts, are unchanged.

Instance listing on a development bridge: the bridge's lister reads every
host over `BRIDGE_SCHEME`, whatever its software. With `BRIDGE_SCHEME=http`
(development and e2e only; production refuses an http `BRIDGE_SCHEME`) an
https host's actor ids come out wrong. An https-only PieFed or PyLova host
redirects to https, and every listed `https://` actor id fails the lister's
scheme match and is dropped, so an `instances` entry follows nothing. An
Mbin magazine's fallback actor id is built over the bridge's scheme as
`http://<host>/m/<name>`, which passes the host check as a wrong id
(http-bridge-instance-listing-https-peer, pinned on the PieFed and PyLova
lanes, which run the bridge on http; the Mbin lane runs it on https).

PyLova Communities and Votes: PyLova 0.3.0 reports `piefed` in nodeinfo, so
Tidepool lists and walks it through PieFed's `/api/alpha` listings. It keeps
PieFed's vote federation, so a vote in a PyLova-local community is
`community_vouched` under the same conditions as PieFed's.

Lemmy 1.0's `activitypub_federation` 0.7 inbound signature headers and its
deleted-account answer (410 with a `Tombstone`) were captured on the lemmy10
lane into fixtures in `internal/ap/testdata/lemmy-1.0.0-beta.3/`, so
lemmy10-protocol-signature-crate-0-7 is now tested by the lane and the
capture rows.

Provenance labels: `federatedFrom.platform` on posts and `originSoftware` on
profiles are a platform label derived from the origin host's nodeinfo:
`software.name`, lowercased (`lemmy`, `piefed`, `mbin`), except that PyLova,
which reports `software.name` "piefed", is labelled `pylova` when its
`software.repository` names the PyLova project. They are left out when the origin's nodeinfo was never
read, and a failed refresh keeps the last label. Comments carry no
`federatedFrom`; only posts do. Threads that mix authors from several
platforms are covered by unit rows (`mixed/*`), not by e2e.

Cosmetic gaps (no data lost, no cell downgraded):
piefed-hashtags-flair-mentions-dropped, piefed-featured-pins-not-ingested,
piefed-host-header-without-port, pylova-featured-and-mod-list-ignored,
pylova-persona-shown-as-did-handle, lemmy10-moderation-featured-pins-not-bridged.

Documented behaviour with no fix planned, pinned by conformance rows (the
PieFed 2100 ban expiry by the PieFed e2e lane and the PyLova new-persona
post cap by the PyLova e2e lane instead) so a change shows up (the cell
keeps its value):

- Polls and events (`Question`, `Event`) from PieFed and PyLova, Lemmy 1.0
  `Video`/`Event` pages and Mbin microblog Notes are skipped by name with a
  logged reason (Q4).
- PieFed: a 200 from the inbox is recorded as delivered even when PieFed drops a downvote, a new
  persona's 5th post or a post it refuses (piefed-dropped-deliveries-look-delivered,
  piefed-downvotes-silently-dropped-by-policy, piefed-new-persona-post-cap-silent-drop);
  site bans arrive only as per-item deletes (piefed-site-ban-never-delivered);
  a permanent ban is stored as a 2100-01-01 expiry, which PieFed sends for
  it (piefed-permanent-ban-far-future-expiry);
  `Move` is skipped (piefed-move-post-ignored); outbound markdown follows
  PieFed's parser differences (piefed-markdown-dialect-outbound); vote
  seeding is Lemmy-only (piefed-vote-seed-friendly-ids-never-seeded).
- PyLova: community deletion is not honoured (pylova-community-delete-not-honoured);
  a permanent ban is stored as a 2100 expiry (pylova-permanent-ban-as-2100-expiry);
  soft-deleted objects still answer 200 (pylova-deleted-objects-served-200);
  silent rejections answer 200 (pylova-outbound-200-for-silent-rejections,
  local_only and banned halves); votes from 8-character personas are
  unscored (pylova-outbound-votes-8char-personas-unscored); downvotes are
  gated by community membership (pylova-outbound-downvotes-gated-by-membership);
  a new persona's 5th post is dropped while the delivery is recorded as
  delivered (pylova-new-persona-post-cap-silent-drop).
- Mbin: a deleted magazine is undetectable (mbin-magazine-deletion-undetectable);
  instance bans are ignored (mbin-instance-ban-ignored); the inbox answers
  200 to everything (mbin-inbox-always-200, mbin-outbound-dislike-silently-dropped,
  mbin-outbound-like-becomes-favourite); vote seeding is unsupported
  (mbin-vote-seed-unsupported); Mbin refuses http ids, so a dev stack on
  http cannot federate with it and the Mbin e2e lane runs the bridge on
  https (mbin-https-only-blocks-http-dev). The Mbin lane also pins the
  instance ban, the 200 inbox, the dropped `Dislike` and the `Like` counted
  as a favourite.
- `indexable`, `discoverable` and `searchableBy` (and Lemmy 1.0
  `discoverable:false`) are search preferences, not a bridging opt-out; only
  `#nobridge`/`#nobot` opt out.

Outbound profile changes are not sent: Lemmy rejects `Update{Person}`, so
peers pick up a native user's new name or avatar on their own actor refetch,
within about a day.

## How it works

**Inbound.** The bridge follows a community with a signed `Follow` from its
service actor, then receives the community's `Announce`s at its inbox.
Content is materialized only from the subscribed community's own `Announce`,
over a valid HTTP signature. Each fediverse author and community gets a
did:plc identity. Fediverse users who mark their profile `#nobridge` or
`#nobot` are never bridged.

**Votes.** The bridge keeps per-subject aggregates and folds the counts onto
post and comment records as a `bridgedStats` field, so they reach the AppView
on the same firehose. `social.coves.bridge.getVoteAggregates` serves the same
totals directly. With `BRIDGED_VOTE_RECORDS=up|both` (default off), a vote by
a bridged user who already has a repo is written as a
`social.coves.feed.vote` record in that repo and leaves the aggregate, so
Coves counts it natively (PLAN.md decision 21). A vote becomes a record only
after the bridge fetches its activity from the voter's own instance and it
matches; the `Announce` signs only the community. The one exception is a
`community_vouched` PieFed or PyLova vote (see PieFed Votes above): its
`Announce` is signed by a community on the voter's own host, and that host
could serve a forged `Like` to the fetch anyway, so the vouch adds no forgery
power. Votes older than
`BRIDGED_VOTE_VERIFY_WINDOW` (default 144h, under 168h) are not checked and
stay in the aggregate. Fetches are paced by `BRIDGED_VOTE_VERIFY_HOST_RPS`
(default 1) and `BRIDGED_VOTE_VERIFY_GLOBAL_RPS` (default 5), and each sweep
reads up to `BRIDGED_VOTE_VERIFY_BATCH` (default 300) unchecked or retryable
votes, about 48 per voter host and 240 in all per 1m sweep. Dry-run does not
verify, so it previews only votes already verified or vouched.

**Outbound.** With the consumer on, Tidepool reads native Coves activity from
Jetstream, translates it to ActivityPub, and queues deliveries to the
bridged communities' instances. Coves users get `Person` actors on a second
origin (`AP_USER_ORIGIN`, `coves.social` in production). Posts into a bridged
community are admitted by an acceptance engine that writes a
community-signed acceptance record. Users opt out with the
`social.coves.bridge.federation` record.

**Labels.** With `COVES_LABELER_DID` set, Tidepool follows the Coves
labeler's `subscribeLabels` stream, verifies every label against the
labeler's DID-document key, and stores it. A `!takedown` withholds the
images of a bridged record, account or community Tidepool hosts. On native
Coves content the bridge delivered it sends a `Delete` as the author and an
`Undo{Delete}` on negation, pauses a labeled account's persona and holds its
queued deliveries. A removed bridged community is unfollowed, refuses new
follows with 409, and after negation is reconciled against its origin, which
can delete records the origin answers 404 for. Withholds an author delete
kept stay after the negation. See "Coves instance takedowns" in
[docs/PROTOCOL.md](docs/PROTOCOL.md#coves-instance-takedowns).

**Handles.** Tidepool serves bridged handles from its own DNS server.

| Direction | From | To |
|---|---|---|
| Inbound user | `@alice@lemmy.world` | `alice.lemmy.world.ap.tdpl.io` |
| Inbound community | `!technology@lemmy.world` | `technology.lemmy.world.ap.tdpl.io` |
| Outbound user, Coves handle | `alice.coves.social` | `@alice@coves.social` |
| Outbound user, own domain | `bretton.dev` | `@bretton.dev@coves.social` |

A native user's fediverse address is fixed the first time they federate; a
later handle change does not change it. See [HANDLE_SCHEME.md](HANDLE_SCHEME.md)
for collisions and the full naming rules: a community label is bare unless it
would start with `c-` or `u-` (then `c-` goes in front), and a user whose label
a community holds gets `u-<label>`.

[PLAN.md](PLAN.md) has the architecture and the design decisions behind it.

## Quick start

Requires Go 1.27+, Docker, and (for `make db-migrate`) the `goose` CLI.

```sh
make dev-up      # start the dev postgres (localhost:5442)
make run         # run the bridge (migrations apply on start in dev)
make test        # start the test postgres (localhost:5443) and run the suite
make lint        # pinned golangci-lint, including the format check
```

Builds and tests use `-tags nodynamic` (the Makefile passes it). The tag keeps
AVIF decoding inside the WASM sandbox; the server refuses to start if a
system libavif was loaded.

Store tests need a real postgres and skip when `TIDEPOOL_TEST_DATABASE_URL`
is unset. Identity-minting tests need a local PLC directory (`make plc-up`,
port 3002; the first start builds did-method-plc and takes several minutes).
They refuse to run against a non-loopback directory, so tests never create
DIDs on the public `plc.directory`.

To try the DNS server locally, use a free port (5353 is usually taken by
mDNS). The dev handle zone is `ap.localhost`:

```sh
DNS_LISTEN=127.0.0.1:5300 DNS_PUBLIC_IPV4=127.0.0.1 make run
dig @127.0.0.1 -p 5300 TXT _atproto.<name>.<instance>.ap.localhost
```

## End-to-end tests

The e2e harness runs the bridge against a real Lemmy, a local PLC directory,
an indigo relay, a reference PDS, Jetstream, and a Coves AppView in compose.
The Lemmy instances sit on an internal network with no route out.
It never contacts public PLC, relays, or Lemmy instances.
The AppView is built from a Coves checkout at `../coves` (`COVES_SOURCE`
overrides the path).

```sh
make e2e        # build + start the stack, run tests/e2e, tear down
make e2e-up     # start and leave running (iterate with make e2e-test)
make e2e-test   # run the suite against the running stack
make e2e-logs   # tail everything
make e2e-down   # tear down (removes volumes)
```

The first run builds Lemmy from source in debug mode, which takes a while.
`PEER=lemmy10 make e2e` runs the same suite against Lemmy 1.0.0-beta.3
instead (on demand; a cold build took about 15 minutes),
`PEER=piefed make e2e` against PieFed v1.8.8 and `PEER=pylova make e2e`
against PyLova v0.3.0 (both on demand).
[docs/E2E.md](docs/E2E.md) describes the stack and what the suite covers.

## Operating

- [DEPLOY.md](DEPLOY.md): production runbook, including the outbound flag
  order, canary, rollback, KEK rotation, and backups.
- [docs/CONFIGURATION.md](docs/CONFIGURATION.md): every environment variable.
- [docs/ADMIN_API.md](docs/ADMIN_API.md): the admin routes and the
  declarative follow list (`communities.yaml`).
- [docs/PROTOCOL.md](docs/PROTOCOL.md): what the bridge serves and accepts:
  consent rules, the sync surface, rate limits, vote aggregates, and the
  Coves user origin.
- [SELF_HOSTED_RELAY.md](SELF_HOSTED_RELAY.md): the relay and Jetstream
  ingest path.
- [FOLLOWUPS.md](FOLLOWUPS.md): known open items.

## License

Tidepool is licensed under the [GNU Affero General Public License v3.0](LICENSE)
(AGPL-3.0), the same license as [Coves](https://github.com/BrettM86/coves).
