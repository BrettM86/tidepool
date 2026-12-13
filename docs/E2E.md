# End-to-end harness

The e2e suite runs the bridge against real services in one compose network
(`docker-compose.e2e.yml`). Nothing is mocked:

- Lemmy (a debug build) and pictrs federate with the bridge over plain HTTP.
- A did:plc directory (`plc`) backs DID minting and resolution.
- Tidepool reaches `plc` through `plc-fixture` (`e2e/plc-fixture`), a reverse
  proxy that forwards everything. The local PLC has no rate limit, so
  `plc_budget_test.go` uses the proxy's control port to answer POSTs 429 and
  list every POST. The relay and the PDS use `plc` directly.
- The relay production runs (indigo `cmd/relay` at the commit
  `docker-compose.prod.yml` builds) crawls the bridge. `e2e/relay/Dockerfile`
  builds it with production's steps plus an e2e-only patch to its host
  checks. See [How the relay is wired](#how-the-relay-is-wired).
- A reference PDS (`ghcr.io/bluesky-social/pds`, pinned by digest) hosts one
  native account.
- Jetstream decodes the relay's firehose. The tests read from it, and the
  bridge's own Jetstream consumer reads from it to deliver native posts to
  Lemmy.
- The Coves AppView (`coves-appview`, with its own `coves-appview-postgres`)
  indexes the same Jetstream and resolves DIDs through `plc`. Its image proxy
  is on; image tests read blobs through it. See
  [Coves AppView](#coves-appview).

```
┌────────────────┐   AP, plain HTTP ┌──────────────────────┐ mint DIDs  ┌─────┐
│ lemmy + pictrs │◀────────────────▶│       tidepool       │───────────▶│ plc │
│ (debug build)  │                  └──────────────────────┘            └─────┘
└────────────────┘                        │              ▲                 ▲
                                 firehose │              │ native          │
                                          ▼              │ records         │
┌────────────────┐     firehose     ┌────────────────┐   │   resolve DIDs  │
│ pds (reference)│─────────────────▶│  relay (prod)  │───┼─────────────────┘
└────────────────┘                  └────────────────┘   │
                                          │              │
                                 firehose │              │
                                          ▼              │
                                    ┌────────────────────┴─┐
                                    │      jetstream       │──────────▶ tests/e2e
                                    └──────────────────────┘
```

Supporting services:

- `dns` (CoreDNS) is the bridge's only upstream resolver. It serves the
  `.test` zone and answers every other name NXDOMAIN, so no query leaves the
  stack. Config is in `tests/e2e/dns/`.
- `handle-tls` (Caddy with its own local CA) serves
  `https://native-alice.pds.test/.well-known/atproto-did`, and the same for
  every other `<name>.pds.test` account the suite creates, so the bridge can
  verify native authors' handles. The bridge trusts only that CA. It also
  serves `piefed.test`, `pylova.test`, `mbin.test`, `fixtures.test`, the
  `*.coves-users.test` native-space handles and the host's peer API ports.
- `tidepool-tls` (Caddy, profile `https` only) terminates TLS for the bridge
  when it runs with `BRIDGE_SCHEME=https`. See
  [HTTPS bridge profile](#https-bridge-profile).
- Each service has its own Postgres, except the relay, which keeps sqlite in
  its container as production does. One-shot services `tidepool-migrate` and
  `pds-bootstrap` run before the services that need them.

## Running it

```sh
make e2e        # build + start the stack, run tests/e2e, tear down
make e2e-up     # start and leave running (iterate with make e2e-test)
make e2e-test   # run the suite against the running stack
make e2e-logs   # tail everything
make e2e-down   # tear down (removes volumes)
```

`make e2e-test` runs `go test -tags e2e,nodynamic -count=1 -parallel 8 -v
-timeout 45m ./tests/e2e/...`. The relay redials the bridge with a growing
backoff (2s, 4s, 6s...) after each restart, so scenarios restart Tidepool
only when the restart is what they test.

`make e2e` runs the same suite with `-json` instead of `-v` and writes the
stream to `E2E_JSON` (default `.e2e-last-run.json`, gitignored): every
test's log and its timing. `scripts/e2e-summary.sh` then prints build
errors, the logs of failed and unfinished tests, skips, the package result
and the 25 slowest tests. It needs `jq` on the host.

### Lane selection

`PEER=` on `make e2e`, `make e2e-up` and `make e2e-test` picks the peer lane:
it sets `COMPOSE_PROFILES` (the peer's compose profile) and
`TIDEPOOL_E2E_PEER` (the peer the suite talks to), overriding any values
inherited from the shell. It defaults to `lemmy019`. The known peers are
`E2E_KNOWN_PEERS` in the `Makefile` and `knownPeers()` in
`tests/e2e/peer_selection.go`, kept in agreement: `lemmy019` (Lemmy 0.19.20,
the default and the lane every run uses), `lemmy10` (Lemmy 1.0.0-beta.3,
run on demand; see [Lemmy 1.0 lane](#lemmy-10-lane)), `piefed` (PieFed
v1.8.8, run on demand; see [PieFed lane](#piefed-lane)), `pylova` (PyLova
v0.3.0, run on demand; see [PyLova lane](#pylova-lane)) and `mbin` (Mbin
1.11.0, run on demand with the bridge on https; see
[Mbin lane](#mbin-lane)). An unknown `PEER`
fails before Docker or Go runs, naming the bad
value and the known peers. When running `go test` by hand, set
`TIDEPOOL_E2E_PEER` yourself (unset means `lemmy019`); the suite's `TestMain`
rejects an unknown value before any test touches the stack. On the `piefed`,
`pylova` and `mbin` lanes also set `AP_USER_E2E_HOST=coves-users.test`, which
`PEER=piefed`, `PEER=pylova` and `PEER=mbin` export on the make targets (see
[PieFed lane](#piefed-lane)). `PEER=mbin` also sets
`COMPOSE_PROFILES=mbin,https` and `BRIDGE_E2E_SCHEME=https`; every other lane
gets `BRIDGE_E2E_SCHEME=http`.

Lanes run one at a time per machine: each starts the same loopback ports and
tears down with `-v`. To run several lanes in sequence, stopping at the first
failure:

```sh
for p in lemmy019 lemmy10 piefed pylova mbin; do PEER=$p make e2e || break; done
```

Against an already-running stack, start and test one lane at a time:

```sh
PEER=lemmy019 make e2e-up && PEER=lemmy019 make e2e-test; make e2e-down
```

Scenarios reach the peer through the `peer` interface in `tests/e2e/peer.go`;
`tests/e2e/peer_lemmy019.go` implements it for Lemmy 0.19 (API v3) and
`tests/e2e/peer_lemmy10.go` for Lemmy 1.0 (API v4),
`tests/e2e/peer_piefed.go` for PieFed and PyLova (`/api/alpha`) and
`tests/e2e/peer_mbin.go` for Mbin (`/api`, OAuth2 bearer tokens, plus its
console). Scenarios that are
Lemmy-specific by nature use the `lemmyPeer` interface (`h.lemmy(t)`), which
adds Lemmy-family operations such as site bans, purges and community bans;
the PieFed client implements it too. The Mbin client does not: Mbin
scenarios reach it through `h.mbin(t)`.

### Coverage table

`tests/e2e/coverage.go` is the scenario × peer table. Every top-level e2e
scenario first calls `peerRunsScenario(t)`, which looks the scenario up for the
lane's peer. A cell is `run`, or `coverageCell{na: "<reason> (<citation>)"}`: the
reason says why the scenario does not run on that peer and cites the upstream
source, or the PRD decision that scopes the scenario out. A Tidepool defect is
never `na`: the scenario runs and pins today's behaviour, naming the gap. On an
`na` cell the scenario logs the reason and returns. A scenario never calls `t.Skip`. A scenario or peer with no cell is a
test failure, so a new scenario or a new peer adds its cells to the table.

Host ports bind to loopback only:

| Port | Service |
|---|---|
| 127.0.0.1:8092 | Tidepool HTTP (admin API, XRPC, healthz) |
| 127.0.0.1:5380 | Tidepool DNS, UDP and TCP (`TIDEPOOL_E2E_DNS_PORT` overrides) |
| 127.0.0.1:8541 | Lemmy HTTP API, through handle-tls (reverse proxy) |
| 127.0.0.1:8542 | Second Lemmy (`lemmy2`) HTTP API, through handle-tls (`LEMMY2_E2E_PORT` overrides; `LEMMY2_E2E_URL` overrides the whole URL in the suite) |
| 127.0.0.1:8543 | Lemmy 1.0 (`lemmy10`) HTTP API, through handle-tls, on the `lemmy10` lane (`LEMMY10_E2E_PORT` overrides) |
| 127.0.0.1:8544 | PieFed (`piefed`) HTTPS API, through handle-tls with SNI and Host `piefed.test` and handle-tls's local CA, on the `piefed` lane (`PIEFED_E2E_PORT` overrides) |
| 127.0.0.1:8545 | PyLova (`pylova`) HTTPS API, through handle-tls with SNI and Host `pylova.test` and handle-tls's local CA, on the `pylova` lane (`PYLOVA_E2E_PORT` overrides) |
| 127.0.0.1:8546 | Mbin (`mbin`) HTTPS API, through handle-tls with SNI and Host `mbin.test` and handle-tls's local CA, on the `mbin` lane (`MBIN_E2E_PORT` overrides) |
| 127.0.0.1:8547 | Second PieFed (`piefed2`) HTTPS API, through handle-tls with SNI and Host `piefed2.test` and handle-tls's local CA, on the `piefed` lane (`PIEFED2_E2E_PORT` overrides) |
| 127.0.0.1:2480 | Relay XRPC and admin API |
| 127.0.0.1:3081 | Reference PDS (published on the `relay` service) |
| 127.0.0.1:6028 | Jetstream WebSocket |
| 127.0.0.1:3013 | PLC fixture control API (`PLC_FIXTURE_E2E_PORT` overrides) |
| 127.0.0.1:8093 | Coves AppView XRPC and image proxy (published on the `relay` service; `COVES_APPVIEW_E2E_PORT` overrides) |

The stack carries admin tokens and runs with `ALLOW_PRIVATE_FETCH=1`, so it
must not be reachable from the local network. The harness never contacts
`plc.directory`, public relays, or public Lemmy instances.

### Network isolation

The stack has two compose networks:

- `tidepool-e2e` (10.231.53.0/24) holds the bridge side: Tidepool, its
  database, PLC, the relay and reference PDS, Jetstream, `handle-tls` and
  `dns`.
- `tidepool-e2e-peers` (192.0.0.0/24) is `internal: true`, so its containers
  have no default route and cannot reach the public internet. The Lemmy 0.19
  peer (`lemmy`, `lemmy-postgres`, `pictrs`), the Lemmy 1.0 peer
  (`lemmy10`, `lemmy10-postgres`, `pictrs10`, `inbox-capture`), the
  PieFed peer (`piefed`, `piefed-postgres`, `piefed-redis`) and the PyLova
  peer (`pylova`, `pylova-postgres`, `pylova-redis`) are on this network
  only.

`tidepool`, `handle-tls` and `dns` are on both networks. Tidepool carries
the `coves-users` and `coves-users.test` aliases on both, so a peer fetches
native authors' actors directly. `handle-tls` carries `piefed.test`,
`pylova.test` and `fixtures.test` on both, and has the fixed address 10.231.53.44 on
`tidepool-e2e` (see [Native account handles](#native-account-handles)). Every peer service sets `dns: [192.0.0.53]`, the CoreDNS address on
the peers network: compose service names still resolve through Docker's
embedded DNS, and every other name goes to CoreDNS, which serves only
`.test` and answers NXDOMAIN for the rest. The host
reaches a peer only through a loopback port on `handle-tls`, which
reverse-proxies each port to one fixed upstream (`e2e/handle-tls/Caddyfile`;
8541 goes to `lemmy:80`, 8543 to `lemmy10:80`, 8544 to `piefed:5000`,
8545 to `pylova:5000`, 8547 to `piefed2:5000`). `egress_test.go` checks the block from inside the
lane's peer container (`lemmy`, `lemmy10`, `piefed` or `pylova`).

The peers subnet sits outside Symfony's private-network list
(`IpUtils::PRIVATE_SUBNETS` in symfony/http-foundation v8.1.8), which Mbin's
HTTP client refuses to fetch from, so a future Mbin peer can federate with
the others on that network. 192.0.0.0/24 is IANA special-purpose and not
globally reachable, so the route to it shadows no public address. The
compose file records where the list was read from.

The Lemmy 0.19 peer services carry the compose profile `lemmy019`, the
Lemmy 1.0 ones `lemmy10`, the PieFed ones `piefed`, and the PyLova ones
`pylova`. The Makefile's e2e
targets set `COMPOSE_PROFILES` from `PEER` (default `lemmy019`; see Lane
selection) and export it, so the suite's own `docker compose` calls see the
same profile. `make e2e-logs` and `make e2e-down` take `COMPOSE_PROFILES`
(default `lemmy019`). To drive the stack by hand, set
`COMPOSE_PROFILES=lemmy019` or pass `--profile lemmy019`; without it,
`docker compose` neither starts nor stops the Lemmy services.

### Why Lemmy is built from source

The first `make e2e` builds Lemmy from source in debug mode. This is a full
Rust compile, cached afterwards. Lemmy accepts `http://` federation URLs only
in debug builds (`cfg!(debug_assertions)` sets the AP crate's
`allow_http_urls`). Every published Lemmy image is a release build that
refuses plain HTTP, explicit ports, and private addresses. LemmyNet's own
`docker/federation` compose uses a debug build for the same reason. The
bridge runs with `BRIDGE_SCHEME=http` (dev-only) so its AP ids are plain HTTP
too, except under the [HTTPS bridge profile](#https-bridge-profile). The
header comments in `docker-compose.e2e.yml` and `e2e/lemmy/Dockerfile` have
the details.

### The second Lemmy instance

`lemmy2` (with `lemmy2-postgres` and `pictrs2`) runs the same image as
`lemmy` (`tidepool-e2e-lemmy`, one Rust build), configured by
`e2e/lemmy/lemmy2.hjson`: hostname `lemmy2`, plain HTTP, setup admin
`admin` / `lemmylemmy`. Its users follow communities hosted on `lemmy`, so
native content reaches it through the community's `Announce`; the native
takedown test checks that the author's `Delete` and `Undo{Delete}` arrive
there too. Compose DNS resolves `lemmy`, `lemmy2` and `coves-users` both
ways on the stack network. The suite sets each instance's federation
allowlist on first use: `lemmy` allows `tidepool`, `coves-users` and
`lemmy2`; `lemmy2` allows `lemmy`, `tidepool` and `coves-users`.

### Lemmy 1.0 lane

`PEER=lemmy10 make e2e` runs the suite against Lemmy 1.0.0-beta.3. It runs
on demand, not on every run (Q8); in CI it is the `e2e-lemmy10` job, which
is `workflow_dispatch` only. The default `make e2e` stays on `lemmy019`.

The compose profile `lemmy10` starts `lemmy10`, `lemmy10-postgres`,
`pictrs10` and `inbox-capture`, all on `tidepool-e2e-peers` only. The host
reaches the API through handle-tls on `127.0.0.1:${LEMMY10_E2E_PORT:-8543}`,
and the AP host is `lemmy10`. `e2e/lemmy10/` builds Lemmy
`1.0.0-beta.3` (commit `dff7956`, fetched by SHA) in debug mode, for the same plain-HTTP reason as 0.19. A
cold build took about 15 minutes on the development machine; warm runs reuse
the cargo cache mount (id `lemmy10-target`).

The seeder is `tests/e2e/peer_lemmy10.go`, over `/api/v4`. Site setup opens
registration, relaxes rate limits, sets `image_mode` to
`store_link_previews`, and allowlists `tidepool` and `coves-users` through
`POST /api/v4/admin/instance/allow`. The `image_mode` change is needed
because Lemmy 1.0's default, `ProxyAllImages`, rewrites federated image URLs
to its own proxy; 0.19's default is `StoreLinkPreviews`.

`inbox-capture` (`e2e/inbox-capture`) is a byte-preserving reverse proxy
between `lemmy10` and Tidepool. `lemmy10`'s `extra_hosts` point `tidepool`
and `coves-users` at its fixed address, 192.0.0.60, so every request Lemmy
1.0 sends to Tidepool passes through it. It prints one JSON line per POST:
the headers, the body in base64, and the status Tidepool answered. That is
how the inbound signatures from `activitypub_federation` 0.7 were captured:
a captured POST verifies against its original bytes, which a re-serialized
body would not. The captures, with the signer's actor document and the
deleted-account answer, are in `internal/ap/testdata/lemmy-1.0.0-beta.3/`
(`capture_inbound_accept_follow.jsonl`,
`capture_inbound_announce_create_page.jsonl`, the signer's
`capture_actor_group_signer.json`, and `actor_tombstone_deleted_person.json`;
see its `MANIFEST.md`). Lemmy 1.0 sends `Announce{Page}` alongside
`Announce{Create{Page}}`, as 0.19.20 does.

`na` cells on the `lemmy10` lane (reasons from `tests/e2e/coverage.go`):

- `TestNativeTakedown_RemovalAndRestoreReachBothLemmyInstances`: needs
  `lemmy2`, a second Lemmy 0.19 instance; the lemmy019+lemmy10 pair is
  declined (PRD §6 P6).
- `TestVoteHammer_ConcurrentVotersExactAggregates`: PRD §3.6 keeps
  `votes_hammer_test.go` on Lemmy 0.19 only, for cost.

The instance listing and post walk scenarios run on `lemmy10` in full,
through `/api/v4`, which Tidepool picks for a host whose nodeinfo reports
Lemmy 1.0 or later:

- `TestFollowList_InstanceEntryFollowsEveryLocalCommunity` fills the first
  `sort=old` page of `/api/v4/community/list` to 50 communities, creates one
  past it, and checks that a lister capped at two pages a read reads page 2
  by the `page_cursor` page 1 gave, that each later read resumes at the
  cursor the previous one left, and that the reads together list every
  community once (`requireLemmy10CommunityListPages`). The rest of the
  scenario then runs as on `lemmy019`, and during the outage the running
  bridge's `community listing failed` and `post walk failed` lines must name
  `/api/v4/community/list` and `/api/v4/post/list`: the dial error of the
  stopped container carries the request URL, so a bridge that read Lemmy
  1.0 over `/api/v3` fails the scenario.
- `TestPostWalk_FindsCommunitiesOfLocalPosts` walks `/api/v4/post/list` by
  `page_cursor` past page 1. There is no hidden-community step, since Lemmy
  1.0.0-beta.3 has no working community hide route, and the featured post keeps its date order
  (lemmy-1.0 crates/db_views/post/src/impls.rs:577-584), so it sits below the
  mark and its community is not returned.

The Lemmy-1.0-only scenarios (see
[Lemmy 1.0 only](#lemmy-10-only-lemmy10_testgo)) are `na` on `lemmy019`
(reasons from `tests/e2e/coverage.go`):

- `TestLemmy10_VoteSettingsLocal`: Lemmy 0.19.20's `CreateCommunity` has no
  post vote settings (lemmy crates/api_common/src/community.rs:42-59).
- `TestLemmy10_UnlistedFollowAcceptedOnFirstAnnounce`: Lemmy 0.19.20's
  `CommunityVisibility` is Public or LocalOnly, with no Unlisted (lemmy
  crates/db_schema/src/lib.rs:242-248).
- `TestLemmy10_LockNote`: Lemmy 0.19.20 has no comment lock; its
  `/api/v3/comment` scope has no `/lock` route (lemmy
  src/api_routes_http.rs:235-251).
- `TestLemmy10_WarnArrives`: Lemmy 0.19.20 has no warning; its
  `/api/v3/post` scope has no `/warn` route (lemmy
  src/api_routes_http.rs:207-224).
- `TestLemmy10_AccountDeletion`: it asserts the committed Lemmy 1.0
  deleted-actor answer. Lemmy 0.19.20 answers a deleted person from its own
  handler (lemmy crates/apub/src/http/person.rs:38-44), and
  `TestDeleteActor_ScrubsAndTombstones` covers 0.19 account deletion.
- `TestLemmy10_InboundSignatureHeaders`: inbox-capture runs on the `lemmy10`
  lane only (`docker-compose.e2e.yml`); Lemmy 0.19.20's inbound signatures
  are verified by every `lemmy019` scenario that ingests.

### PieFed lane

`PEER=piefed make e2e` runs the suite against PieFed v1.8.8. It runs on
demand, not on every run (Q8); in CI it is the `e2e-piefed` job, which is
`workflow_dispatch` only. `PEER=piefed` also exports
`AP_USER_E2E_HOST=coves-users.test` (see below).

The compose profile `piefed` starts `piefed`, `piefed-postgres` (postgres:17)
and `piefed-redis` (redis:6.2, upstream's pairing), all on
`tidepool-e2e-peers` only. `e2e/piefed/Dockerfile` builds PieFed
`v1.8.8` from commit `c30e4e5`, fetched by SHA rather than by tag, and follows
upstream's Dockerfile. The AP host is `piefed.test`, over HTTPS:
`handle-tls` terminates the TLS (alias `piefed.test` on both networks) and
proxies to `piefed:5000`.

PieFed runs the Flask development server in debug mode (`FLASK_DEBUG=1`,
`FLASK_ENV=development`, no gunicorn, no celery worker). The lane needs debug
mode for three things: it turns off PieFed's block on fetching private
addresses (piefed app/utils.py `is_invalid_get_request_uri`), it sends
federation inline instead of through celery (piefed
app/activitypub/signature.py:85), and it enables the alpha API (piefed
app/api/alpha/routes.py:48). Other settings in `docker-compose.e2e.yml`:

- `RATELIMIT_ENABLED=false`: the alpha API's own limits (community create
  10 a day, post create 3 a minute; piefed app/api/alpha/routes.py:270,
  :658) would throttle the suite.
- `SSL_CERT_FILE` and `REQUESTS_CA_BUNDLE` name a bundle of the system roots
  plus handle-tls's root, which `e2e/piefed/entrypoint.sh` writes from the
  `handle-tls-ca` volume before the app is imported. PieFed's HTTPX client is
  built at import (piefed app/__init__.py:63), so the bundle must exist first.
  PieFed then trusts `fixtures.test`, `coves-appview.test` and the bridge's
  HTTPS hosts.
- The compose command replaces upstream's entrypoint steps. It never runs
  `flask populate_community_search`, which fetches a community list from the
  internet (piefed entrypoint.sh:8); `compose_network_test.go` asserts that
  absence. `flask init-db` drops every table first (piefed app/cli.py:134),
  so it runs only when `e2e_piefed.py initialized` finds no Site row, and a
  restarted container keeps its data. init-db's block-list downloads (piefed
  app/utils.py:1678-1698) get NXDOMAIN from CoreDNS, a bare except swallows
  the error, and they are skipped.
- `init-db --interactive no` creates no admin, so `e2e_piefed.py admin`
  creates the lane's admin as user id 1: username `e2eadmin`, password
  `piefed-e2e-admin-pass`.

Native authors are served as `coves-users.test` on this lane, not
`coves-users`. PieFed's `/api/alpha` validates every listed comment's
`ap_id` as a URL with a top-level domain (marshmallow `fields.Url`, piefed
app/api/alpha/schema.py:555), so one native comment under
`http://coves-users/...` fails the whole comment list with a 400. The
Makefile exports `AP_USER_E2E_HOST=coves-users.test` for `PEER=piefed`;
compose builds `AP_USER_ORIGIN` from it and the suite's `apUserHost` reads
it. Tidepool carries both aliases on both networks.

PieFed refuses a post from a remote account younger than a day that already
has more than 3 posts (piefed app/utils.py:2105, app/models.py:1465-1466),
and still answers 200. A native persona is minted on the peer by its first
delivered post, so every outbound scenario that runs on the piefed lane
writes from fresh native accounts (`newNativeAccount` in `helpers.go`) and at
most 4 posts from each. `TestNativeFacets_LemmyStoresRenderedMarkdown` splits
its cases across accounts in groups of 4. Lemmy-only scenarios
(`lemmy10_test.go`, `native_takedown_test.go`) still post as the bootstrap
account native-alice; Lemmy has no post cap.

The seeder is `tests/e2e/peer_piefed.go`, over `/api/alpha` as the admin
(`POST /api/alpha/user/login`). What `/api/alpha` cannot do goes through
`e2e/piefed/e2e_piefed.py`, run with `docker compose exec -T piefed python
/app/e2e_piefed.py <command>`:

- `site`: NSFW and downvotes enabled, NSFW shown to the admin.
- `user NAME PASSWORD`: a verified local user (the alpha register route is
  a stub, piefed app/api/alpha/utils/user.py:1038).
- `downvote-mode COMMUNITY_ID MODE`: a community's `downvote_accept_mode`,
  which the alpha community schema omits.
- `remote-followers COMMUNITY_ID`: how many accounts of other instances are
  members.
- `delete-user NAME`: deletes an account as the web route does, federating
  the `Delete` (piefed app/user/routes.py:1183).
- `purge-post POST_ID`: purges a post as the web purge does.
- `unban-community COMMUNITY_ID USER_ID MOD_NAME`: lifts a community ban as
  the web unban does (piefed app/community/routes.py:1715-1736). The API
  unban deletes the ban and then fails before it federates the `Undo`
  (piefed app/api/alpha/utils/community.py:367, :382-383).

The host reaches the API at `https://piefed.test:8544` dialled at
`127.0.0.1:${PIEFED_E2E_PORT:-8544}`, so SNI and Host are `piefed.test`,
which Flask's `SERVER_NAME` needs. The client trusts handle-tls's root,
which the suite reads with `docker compose exec -T handle-tls cat
/handle-tls-ca/root.crt` (`handleTLSRootCAs` in `helpers.go`).

The lane also runs `piefed2` (with `piefed2-postgres` and `piefed2-redis`),
a second PieFed from the same image, start command and seeder, with its own
server name, secret, database and Redis, federating as `https://piefed2.test`: the PieFed counterpart of `lemmy2`,
which the hosted-community relay scenarios use as the second follower. The
host reaches its API at `https://piefed2.test:8547` dialled at
`127.0.0.1:${PIEFED2_E2E_PORT:-8547}` with its own client and admin token
(`piefed2Admin` in `peer_piefed.go`).

#### `fixtures.test`

`handle-tls` serves `e2e/fixtures/` as `https://fixtures.test` (mounted at
`/srv/fixtures`): `/p.png`, and one OpenGraph page (`page.html`) answered for
`/page` and every path under `/page/`. On the non-Lemmy lanes the suite's
link and image URLs are on this host (`fixtureURL` in `helpers.go`); the
Lemmy lanes keep `https://example.com`: their peers do not fetch body links.
PieFed drops the query before it fetches a link preview (piefed
app/utils.py:2558-2560), so a scenario makes its fetch unique by path, not
query. Each request is logged as one JSON line, so `docker compose logs
handle-tls` shows which fixture URLs a peer fetched.

#### Native account handles

Every account the suite creates on the reference PDS has a handle
`<name>.pds.test`, on every lane. The bridge verifies each handle at
`https://<handle>/.well-known/atproto-did`. handle-tls has a `*.pds.test`
site (one wildcard certificate from its local CA) that proxies to the PDS,
and CoreDNS answers `*.pds` in the `.test` zone with handle-tls's fixed
address 10.231.53.44 on `tidepool-e2e` (`tests/e2e/dns/test.zone`). The
`_atproto` TXT lookup gets an answer with no TXT record, so the bridge falls
back to the well-known. `native-alice.pds.test` keeps its compose alias.

Hosted community accounts get `<name>.coves-appview.test` handles (the
PDS's third handle domain). Tidepool verifies that handle the same way
before it mints a Group from the community's profile record, so CoreDNS
answers `*.coves-appview` too and handle-tls has a `*.coves-appview.test`
site. The apex `coves-appview.test` stays a compose alias of handle-tls.

#### PieFed pins and `na` cells

Tidepool lists a host whose nodeinfo reports `piefed` through
`/api/alpha/community/list` and `/api/alpha/post/list`.
`TestPostWalk_FindsCommunitiesOfLocalPosts` runs on `piefed` in full.
`TestFollowList_InstanceEntryFollowsEveryLocalCommunity` and
`TestCommunityRemoval_RemovedCommunityIsUnfollowedThroughAWholeInstanceSweep`
check that a direct lister over https lists a new community and walks its
post (`requireDirectListingFinds`), then pin
http-bridge-instance-listing-https-peer (`pinHTTPBridgeInstanceListing`):
this lane runs the bridge on http (`BRIDGE_E2E_SCHEME=http`), the running
bridge's lister reaches PieFed over `BRIDGE_SCHEME` (cmd/tidepool/main.go),
handle-tls redirects it to https, and every `https://` actor id fails the
lister's exact scheme match (`actorIDOnHost`), so an `instances` entry
follows nothing. The pin also requires the `community listing dropped a
result from another host` and `post walk dropped a community from another
host` Warns for the listed actor and no `nodeinfo: discovery failed`,
`community listing failed` or `post walk failed` line for the host. The
cause is not specific to PieFed: the lister reads every host over
`BRIDGE_SCHEME`, so on an http bridge an Mbin magazine's fallback actor id
(`mbinMagazineRef.actorID`) is built as `http://mbin.test/m/<name>` and
passes the host check as a wrong id. Production refuses an http
`BRIDGE_SCHEME`, so the gap is dev and e2e only. The post walk has no
hidden-community step, since PieFed 1.8.8 has no working community hide route, and
`ignore_sticky=true` keeps the featured post in date order (piefed
app/api/alpha/utils/post.py:456-458), so its community is not returned.

These scenarios run on `piefed` as P pins, each asserting today's
behaviour and naming its gap:

- `TestModeration_CommunityBanAndUnbanWriteBanRecords` pins
  piefed-permanent-ban-far-future-expiry. PieFed federates a permanent ban
  with `endTime`/`expires` 2100-01-01 (piefed app/shared/tasks/blocks.py:97-98,
  :125-126), and Tidepool copies it into the ban record's `expiresAt`. The
  unban half is unchanged.
- `TestBackfill_PreexistingPosts` pins
  piefed-vote-seed-friendly-ids-never-seeded (Q12: no). Vote counts are
  seeded from Lemmy hosts only (`internal/votes/seed.go:188-191`), so the
  post's aggregate is 0 up / 0 down after the backfill.
- `TestPiefed_PostCapNewPersona` pins
  piefed-new-persona-post-cap-silent-drop,
  `TestPiefed_DownvoteMembersMode` pins
  piefed-downvotes-silently-dropped-by-policy,
  `TestPiefed_QuestionPostSkip` pins
  piefed-question-event-posts-and-their-threads-dropped (Q4), and
  `TestPiefed_SiteBanContentRemoval` pins piefed-site-ban-never-delivered;
  see [PieFed only](#piefed-only-piefed_testgo).

Other per-lane expectations on `piefed`: `TestPost_ActorProfileThenPost`
expects `federatedFrom.platform` and `originSoftware` `piefed`, and
`TestNativeImage_UnplacedImagesFederate` checks only the `thumbnail_url`,
because PieFed's API Post has no `url_content_type` (piefed
app/api/alpha/schema.py:393-420). Tidepool records every successful
delivery as 202, whatever 2xx the peer answered
(`internal/outbound/worker.go:603`); PieFed answers 200.

`na` cells on the `piefed` lane (reasons from `tests/e2e/coverage.go`):

- `TestUpstreamSiteBan_RemovesBridgedContent`: PRD §3.6 keeps
  `upstream_ban_test.go` on Lemmy 0.19 and 1.0. PieFed gets
  `site_ban_content_removal`, because it delivers a site ban only to the
  software names it recognises (piefed app/shared/tasks/blocks.py:157-163).
- `TestLemmyPostPurge_RemovesBridgedPost`: PieFed's purge federates nothing.
  The API purge is unimplemented (piefed app/api/alpha/routes.py:1765) and
  the web purge deletes an already-deleted post locally with no activity
  (piefed app/post/routes.py:1226-1240). PRD §2(a) Purges keeps this e2e for
  Lemmy; PieFed purges arrive as `Delete`s.
- `TestVoteHammer_ConcurrentVotersExactAggregates`: PRD §3.6 keeps
  `votes_hammer_test.go` on Lemmy 0.19 only, for cost.
- `TestNativeTakedown_RemovalAndRestoreReachBothLemmyInstances`: needs
  `lemmy2`, a second Lemmy 0.19 instance; the lemmy019+piefed pair is
  declined (PRD §3.4, §6 P6).
- `TestLemmy10_VoteSettingsLocal`: PRD §3.6 Lemmy 1.0-specific
  (`vote_settings_local`); it drives Lemmy 1.0's post_upvotes/post_downvotes
  community settings (lemmy-1.0 crates/db_views/community/src/api.rs:111-112).
  PieFed's members-only downvotes are `downvote_members_mode`.
- `TestLemmy10_UnlistedFollowAcceptedOnFirstAnnounce`: PRD §3.6 Lemmy
  1.0-specific (`unlisted_follow`); it drives Lemmy 1.0's Unlisted
  `CommunityVisibility` (lemmy-1.0 crates/db_schema_file/src/enums.rs:120-143).
- `TestLemmy10_LockNote`: PRD §3.6 Lemmy 1.0-specific (`lock_note`); it
  drives Lemmy 1.0's `/api/v4` comment lock. PieFed's comment-subtree lock
  is unit row G7 (PRD §2(a) Locks).
- `TestLemmy10_WarnArrives`: PRD §3.6 Lemmy 1.0-specific (`warn_arrives`);
  it drives Lemmy 1.0's `/api/v4` post warn.
- `TestLemmy10_AccountDeletion`: it asserts the committed Lemmy 1.0
  deleted-actor answer
  (`internal/ap/testdata/lemmy-1.0.0-beta.3/actor_tombstone_deleted_person.json`),
  PRD §3.6 Lemmy 1.0-specific; `TestDeleteActor_ScrubsAndTombstones` covers
  PieFed account deletion.
- `TestLemmy10_InboundSignatureHeaders`: inbox-capture runs on the `lemmy10`
  lane only (`docker-compose.e2e.yml`), PRD §3.6 Lemmy 1.0-specific;
  PieFed's inbound signatures are verified by every `piefed` scenario that
  ingests.

The PieFed-only scenarios are `na` on `lemmy019` and `lemmy10` (reasons from
`tests/e2e/coverage.go`):

- `TestPiefed_PostCapNewPersona`: PRD §3.6 PieFed-specific
  (`post_cap_new_persona`); the new-account post cap is PieFed's
  `can_create_post` rule (piefed app/utils.py:2105, app/models.py:1465-1466).
- `TestPiefed_DownvoteMembersMode`: PRD §3.6 PieFed-specific
  (`downvote_members_mode`); it drives PieFed's community
  `downvote_accept_mode` (piefed app/models.py:616, app/utils.py:2043-2048).
  On `lemmy10`, Lemmy 1.0's vote settings are `TestLemmy10_VoteSettingsLocal`.
- `TestPiefed_QuestionPostSkip`: PRD §3.6 PieFed-specific
  (`question_post_skip`); it needs a poll post, which PieFed federates as a
  `Question` (piefed app/activitypub/util.py:184-186).
- `TestPiefed_SiteBanContentRemoval`: PRD §3.6 PieFed-specific
  (`site_ban_content_removal`); it pins PieFed's site-ban shape, per-item
  `Delete`s with no `Block` to Tidepool (piefed app/user/utils.py:37-40,
  app/shared/tasks/blocks.py:157-163). Lemmy's site ban is
  `TestUpstreamSiteBan_RemovesBridgedContent`.
- `TestPiefed_LinkPostFetchesFixtureHost`: PRD §3.1 fixture hosts and
  §3.4; `fixtures.test` serves the non-Lemmy lanes only, no Lemmy lane pairs
  with a PieFed peer, and the Lemmy lanes' fixture URLs are on `example.com`
  (`fixtureURL`). It asserts PieFed's
  OpenGraph fetch of a remote link post (piefed app/models.py:2107-2109).

### PyLova lane

`PEER=pylova make e2e` runs the suite against PyLova v0.3.0, a fork of
PieFed 1.7. It runs on demand, not on every run (Q8); in CI it is the
`e2e-pylova` job, which is `workflow_dispatch` only. `PEER=pylova` also
exports `AP_USER_E2E_HOST=coves-users.test`, as `PEER=piefed` does (see
[PieFed lane](#piefed-lane)). Tear the stack down with
`COMPOSE_PROFILES=pylova make e2e-down`: `make e2e-down` ignores `PEER` and
defaults to `lemmy019`.

The compose profile `pylova` starts `pylova`, `pylova-postgres`
(postgres:17) and `pylova-redis` (redis:6.2, upstream's pairing), all on
`tidepool-e2e-peers` only. `pylova-postgres` keeps its data in the named
volume `pylova-pgdata`, not upstream's `./pgdata` bind mount (pylova
compose.yaml:44), so `make e2e-down` removes it with `-v`.
`e2e/pylova/Dockerfile` builds PyLova v0.3.0 from commit
`e8a7b77`, fetched by SHA (upstream later re-pointed the `v0.3.0` tag to
`56716d5`), and follows upstream's builder recipe on python:3.13-alpine. Its build context is `e2e/`, so the image
copies the piefed lane's seeder `e2e/piefed/e2e_piefed.py` and
`e2e/piefed/entrypoint.sh` unchanged: every model and function the script
uses exists in PyLova with the same meaning. The AP host is `pylova.test`,
over HTTPS: `handle-tls` terminates the TLS (alias `pylova.test` on both
networks) and proxies to `pylova:5000`. The host reaches the API at
`https://pylova.test:8545` dialled at `127.0.0.1:${PYLOVA_E2E_PORT:-8545}`,
as on the piefed lane.

PyLova runs under gunicorn, upstream's server (pylova entrypoint.sh:17),
with `FLASK_DEBUG=1` and no `FLASK_ENV`. Flask 3 sets `app.debug` from
`FLASK_DEBUG` alone, under gunicorn too, and debug mode does on this lane
what it does on the piefed lane: it turns off the block on fetching private
addresses (pylova app/utils.py:4485), sends federation inline instead of
through celery (pylova app/activitypub/signature.py:85) and enables the
alpha API (pylova app/api/alpha/routes.py:46-47). No celery worker runs.
Other settings:

- Rate limits: PyLova has no `RATELIMIT_ENABLED` setting (pylova config.py
  has no such key), and its Flask-Limiter limits are per client address
  (pylova app/__init__.py:59; X-Forwarded-For first, :42-46). The
  whole suite comes from a handful of addresses, so community create (10 a day, pylova app/api/alpha/routes.py:269), post
  create (3 a minute, :631) and comment create (3 a minute, :876) would
  throttle the suite. gunicorn serves `e2e_wsgi:app` instead of upstream's
  `pyfedi:app`: `e2e/pylova/e2e_wsgi.py` imports PyLova's own app unchanged
  and sets its one `Limiter` instance's `enabled` to false, which
  Flask-Limiter checks before it applies any limit. gunicorn runs with
  upstream's `gunicorn.conf.py` and `--preload`, so that runs once in the
  master before the workers fork. No PyLova source is edited.
- The compose service sets `entrypoint` to the lane's own
  (`e2e/piefed/entrypoint.sh` under tini), so it never depends on the image
  for that. Upstream's entrypoint runs `flask populate_community_search`
  (pylova entrypoint.sh:9), which fetches a community list from the internet
  (pylova app/cli.py:1066); `compose_network_test.go` asserts that neither
  PieFed-family service runs it. The command is the piefed lane's database
  setup (init-db only on an empty database, then `e2e_piefed.py admin`).
  init-db also tries two block-list downloads (pylova app/cli.py:158-169,
  app/utils.py:1448-1468: gist.githubusercontent.com and
  peertube_isolation.frama.io); they get NXDOMAIN from CoreDNS, a bare except
  swallows the error, and the block lists stay empty.
- `LOG_ACTIVITYPUB_TO_DB=1`: PyLova writes its outcome of each incoming
  activity to `activity_pub_log` only with this set (pylova config.py:78),
  and the PieFed-family scenarios read it (`e2e_piefed.py activity-log`).
- The CA bundle (`PIEFED_CA_BUNDLE`, `SSL_CERT_FILE`, `REQUESTS_CA_BUNDLE`)
  is the piefed lane's.

Native authors are served as `coves-users.test` on this lane, for the
piefed lane's reason: PyLova's `/api/alpha` also validates a comment's
`ap_id` as a URL with a top-level domain (pylova
app/api/alpha/schema.py:529-530).

`.coves-users.test` is also a native handle space. The reference PDS
serves it as a second handle domain (`PDS_SERVICE_HANDLE_DOMAINS:
.pds.test,.coves-users.test`), so an account `<label>.coves-users.test`
gets the persona local part `<label>` itself
(`internal/personas/localpart.go`); a `.pds.test` handle's local part is
longer. `TestPylova_Vote8CharPersona` needs a persona whose local part is
exactly 8 characters (`newNativeSpaceAccount` in `helpers.go`). handle-tls
has a `*.coves-users.test` site that proxies its well-known to the PDS,
CoreDNS answers `*.coves-users` in the `.test` zone with handle-tls's
address (`tests/e2e/dns/test.zone`), and the Coves AppView's
`HANDLE_WELL_KNOWN_HOSTS` maps `.coves-users.test` to the PDS. The apex
`coves-users.test` stays Tidepool's compose alias.

The seeder is `tests/e2e/peer_piefed.go` (`pylovaLane`), the PieFed client
with PyLova's host and service. The commands `e2e_piefed.py` adds for the
PyLova-only scenarios:

- `mod-remove-post POST_ID MOD_NAME` and `mod-restore-post POST_ID
  MOD_NAME`: the calls PyLova's web form routes make as the logged-in
  moderator, `mod_remove_post` and `mod_restore_post` with `SRC_WEB` and an
  empty reason (pylova app/post/routes.py:1160-1186, :1192-1203). The web
  routes need a browser session and a CSRF form.
- `remote-identity PROFILE_ID`: a remote account's `user_name` and `ap_id`
  in one read; `/api/alpha` exposes `user_name` but not `ap_id` (pylova
  app/api/alpha/views.py:323-329).
- `post-vote POST_ID PROFILE_ID`: a remote account's `PostVote` effect on a
  post (pylova app/models.py:3393-3398).
- `post-score POST_ID`: `post.score`, the ranking score a vote's effect
  moves (pylova app/models.py:1628); the API's `counts.score` is `up_votes -
  down_votes` instead (pylova app/api/alpha/views.py:107).

The community delete goes through `POST /api/alpha/community/delete`
(pylova app/api/alpha/routes.py:301), the only delete that federates.

#### PyLova pins and `na` cells

PyLova shares PieFed's mechanism for each PieFed pin, so the
PieFed-family branches (`isPiefedFamily` in
`piefed_test.go`) run the same pin on `pylova` and name the PyLova gap.
PyLova reports `piefed` in nodeinfo, so Tidepool lists it through
`/api/alpha`, and the instance listing, community removal sweep and post
walk scenarios run on `pylova` as on `piefed`: the post walk in full, the
other two as the direct-lister check and the
http-bridge-instance-listing-https-peer pin. These scenarios run on
`pylova` as P pins:

- `TestModeration_CommunityBanAndUnbanWriteBanRecords` pins
  pylova-permanent-ban-as-2100-expiry: PyLova federates a permanent ban with
  a 2100-01-01 expiry (pylova app/shared/tasks/blocks.py:97-98, :126-127),
  which Tidepool copies into the ban record's `expiresAt`.
- `TestBackfill_PreexistingPosts` pins pylova-vote-seeding-noop-or-error:
  vote counts are seeded from Lemmy hosts only
  (`internal/votes/seed.go:188-191`), so the post's aggregate is 0 up / 0
  down after the backfill.
- The PieFed-only scenarios that run on `pylova` name the PyLova gap:
  `TestPiefed_PostCapNewPersona` pins
  pylova-new-persona-post-cap-silent-drop (pylova app/utils.py:1853,
  app/models.py:1425-1426), `TestPiefed_DownvoteMembersMode` pins
  pylova-outbound-downvotes-gated-by-membership (pylova
  app/utils.py:1800-1802), and `TestPiefed_QuestionPostSkip` pins
  pylova-question-event-posts-dropped (Q4).
- `TestPylova_Vote8CharPersona`, `TestPylova_PersonaHandleOnPeer` and
  `TestPylova_DeleteCommunity` pin pylova-outbound-votes-8char-personas-unscored,
  pylova-persona-shown-as-did-handle and pylova-community-delete-not-honoured;
  see [PyLova only](#pylova-only-pylova_testgo).

Other per-lane expectations on `pylova`: `TestPost_ActorProfileThenPost`
expects `federatedFrom.platform` and `originSoftware` `pylova` (PyLova's
nodeinfo names `software.name` "piefed" with a PyLova repository),
`TestNativeImage_UnplacedImagesFederate` checks only the `thumbnail_url`
(PyLova's API Post has no `url_content_type`, pylova
app/api/alpha/schema.py:387-406), and
`TestCommunity_PostIntoRestrictedRefused` covers the restricted half of
pylova-outbound-200-for-silent-rejections (G10).

`na` cells on the `pylova` lane (reasons from `tests/e2e/coverage.go`):

- `TestUpstreamSiteBan_RemovesBridgedContent`: PRD §3.6 keeps
  `upstream_ban_test.go` on Lemmy 0.19 and 1.0. PyLova's site ban, a
  `Block` sent to every non-mastodon instance with a 2100-01-01 expiry
  (pylova app/shared/tasks/blocks.py:98, :157-163), is unit row
  `pylova/mod/ban_2100`.
- `TestLemmyPostPurge_RemovesBridgedPost`: PyLova's purge federates
  nothing. The API purge is unimplemented (pylova
  app/api/alpha/routes.py:1657) and the web purge deletes an already-deleted
  post locally with no activity (pylova app/post/routes.py:1206-1216). PRD
  §2(a) Purges keeps this e2e for Lemmy; PyLova purges arrive as `Delete`s.
- `TestVoteHammer_ConcurrentVotersExactAggregates`: PRD §3.6 keeps
  `votes_hammer_test.go` on Lemmy 0.19 only, for cost.
- `TestNativeTakedown_RemovalAndRestoreReachBothLemmyInstances`: needs
  `lemmy2`, a second Lemmy 0.19 instance; the lemmy019+pylova pair is
  declined (PRD §3.4, §6 P6).
- `TestLemmy10_VoteSettingsLocal`: PRD §3.6 Lemmy 1.0-specific
  (`vote_settings_local`); it drives Lemmy 1.0's post_upvotes/post_downvotes
  community settings (lemmy-1.0 crates/db_views/community/src/api.rs:111-112).
  PyLova's members-only downvotes are `downvote_accept_mode` (pylova
  app/utils.py:1797), run by `TestPiefed_DownvoteMembersMode`.
- `TestLemmy10_UnlistedFollowAcceptedOnFirstAnnounce`: PRD §3.6 Lemmy
  1.0-specific (`unlisted_follow`); it drives Lemmy 1.0's Unlisted
  `CommunityVisibility` (lemmy-1.0 crates/db_schema_file/src/enums.rs:120-143).
- `TestLemmy10_LockNote`: PRD §3.6 Lemmy 1.0-specific (`lock_note`); it
  drives Lemmy 1.0's `/api/v4` comment lock. PyLova shares PieFed's
  comment-subtree lock, unit row G7 (PRD §2(a) Locks).
- `TestLemmy10_WarnArrives`: PRD §3.6 Lemmy 1.0-specific (`warn_arrives`);
  it drives Lemmy 1.0's `/api/v4` post warn.
- `TestLemmy10_AccountDeletion`: it asserts the committed Lemmy 1.0
  deleted-actor answer
  (`internal/ap/testdata/lemmy-1.0.0-beta.3/actor_tombstone_deleted_person.json`),
  PRD §3.6 Lemmy 1.0-specific; `TestDeleteActor_ScrubsAndTombstones` covers
  PyLova account deletion.
- `TestLemmy10_InboundSignatureHeaders`: inbox-capture runs on the `lemmy10`
  lane only (`docker-compose.e2e.yml`), PRD §3.6 Lemmy 1.0-specific;
  PyLova's inbound signatures are verified by every `pylova` scenario that
  ingests.
- `TestPiefed_SiteBanContentRemoval`: PRD §3.6 PieFed-specific
  (`site_ban_content_removal`); it pins PieFed's never-delivered site-ban
  shape, while PyLova sends the site `Block` to every non-mastodon instance
  (pylova app/shared/tasks/blocks.py:157-163); PyLova's site ban is unit row
  `pylova/mod/ban_2100`.

The other four PieFed-only scenarios run on `pylova`. The four PyLova-only
scenarios are `na` on `lemmy019`, `lemmy10` and `piefed`, each citing the
PyLova rule it drives (`tests/e2e/coverage.go`):

- `TestPylova_ModRestoreWebForm`: PRD §3.6 PyLova-specific
  (`mod_restore_web_form`); PyLova's web-form moderator removal and restore
  federate a `Delete` and an `Undo{Delete}` with no summary (pylova
  app/post/routes.py:1160-1203, app/shared/tasks/deletes.py:157-158, :160-172).
- `TestPylova_Vote8CharPersona`: PRD §3.6 PyLova-specific
  (`vote_8char_persona`); PyLova gives a zero-effect vote to a remote
  account whose user_name is exactly 8 characters and that never posted
  (pylova app/models.py:1248-1252, :2606).
- `TestPylova_PersonaHandleOnPeer`: PRD §3.6 PyLova-specific
  (`persona_handle_on_peer`); PyLova stores a remote account's `ap_id` as
  the actor id's last path segment @ its host (pylova
  app/activitypub/util.py:1063-1072).
- `TestPylova_DeleteCommunity`: PRD §3.6 PyLova-specific
  (`delete_community`); PyLova's API community delete federates
  `Announce{Delete{group}}` (pylova app/api/alpha/routes.py:301,
  app/shared/community.py:438, app/shared/tasks/deletes.py:88-99).

### HTTPS bridge profile

Mbin accepts only https keyIds, ids and WebFinger, so its lane needs the
bridge on https. The compose profile `https`, together with the host variable
`BRIDGE_E2E_SCHEME=https` (default `http`), provides that. The variable sets
the bridge's `BRIDGE_SCHEME` and the scheme of `AP_USER_ORIGIN`, so minted DID
documents name `https://tidepool` as the PDS endpoint and native authors'
actors live under `https://coves-users` (or `https://coves-users.test`). The
profile adds one service:

- `tidepool-tls` (caddy:2.11-alpine, config `e2e/tidepool-tls/Caddyfile`)
  runs in tidepool's network namespace (`network_mode: "service:tidepool"`)
  and listens on :443 there, so `https://tidepool`, `https://coves-users` and
  `https://coves-users.test` answer on both networks wherever those names
  already resolve. Port 443 is not published to the host. It proxies to the
  bridge on `127.0.0.1:80` and leaves the Host header as the client sent it,
  because Tidepool picks the bridge or the user-origin surface by Host. It
  runs with `auto_https disable_redirects`: the bridge already holds :80 in
  that namespace. Its healthcheck fetches `https://tidepool/healthz` through
  the front with certificate verification off;
  `TestHTTPSBridge_TLSFrontChainsToHandleTLSRootAndIDsAreHTTPS` (below)
  checks the chain.

Trust chain:

1. `handle-tls` creates its local CA (Caddy CA id `local`) in the named
   volume `handle-tls-pki`, mounted at `/data/caddy/pki`. The CA survives
   container recreation and `down` without `-v`; only `down -v` resets it.
2. `tidepool-tls` mounts the same volume and signs its leaf certificates
   with that CA. It starts only after `handle-tls` is healthy, so the CA
   already exists and the two never create competing authorities.
3. `handle-tls` copies the root to `root.crt` in the `handle-tls-ca` volume.
   The bridge and the relay (`SSL_CERT_FILE`, `SSL_CERT_DIR`), the reference
   PDS (`NODE_EXTRA_CA_CERTS`, read once at startup), `coves-appview`
   (`SSL_CERT_FILE`, `SSL_CERT_DIR`; its image proxy fetches `getBlob` from
   the DID-document endpoint) and the host client
   (`docker compose cp handle-tls:/handle-tls-ca/root.crt`) trust it. The
   relay, the PDS and the AppView wait for `handle-tls` to be healthy;
   `handle-tls` does not wait for `pds`, which would be a cycle. `handle-tls`
   copies the root only once the root and the intermediate pair all exist,
   since `tidepool-tls` signs with them as soon as `handle-tls` is healthy.

A long-lived stack started before this revision needs `make e2e-down` before
first use: its `handle-tls` anonymous `/data` volume keeps leaf certificates
signed by the old CA, while the new `handle-tls-pki` volume generates a new
root that the consumers trust.

The relay's crawl of the bridge stays `ws://` under this profile. The bridge
announces the bare name `tidepool`, which the patched `ParseHostname` reads
as a plain-http host, and the relay subscribes over ws for a non-SSL host.
The relay matches an account to its host by the hostname in the DID
document, ignoring the scheme, so `https://tidepool` there still matches.
The relay's CA trust covers its `getRepoStatus` calls to `https://tidepool`
when it checks an account's upstream status.

The relay trust is configured while crawl stays `ws://`; the https bridge
endpoint is exercised by the Mbin lane.

`TestHTTPSBridge_TLSFrontChainsToHandleTLSRootAndIDsAreHTTPS`
(`tests/e2e/https_bridge_test.go`) checks the profile itself. It reads the
`tidepool-tls` leaf (`/data/caddy/certificates/local/tidepool/tidepool.crt`),
verifies it with `x509.Verify` against the `handle-tls` root for DNS name
`tidepool`, and asserts that the bridge service actor (`GET /actor`) has id
`https://tidepool/actor`. It is gated by the bridge-scheme table in
`tests/e2e/coverage.go`: it runs when `BRIDGE_E2E_SCHEME=https`. Its `na`
cell:

- `TestHTTPSBridge_TLSFrontChainsToHandleTLSRootAndIDsAreHTTPS`: `na` on
  every peer lane run with the default http bridge (`BRIDGE_E2E_SCHEME`
  unset or `http`), because there is no TLS front and the ids are http. It
  reports PASS with the reason logged, never a skip.

The untagged `TestComposeHTTPSBridge_TLSFrontAndTrustWiring`
(`tests/e2e/compose_https_test.go`) pins the wiring statically: the
`tidepool-tls` profile and pki mount, the consumers' trust variables and
`handle-tls-ca` mounts, and `${BRIDGE_E2E_SCHEME:-http}` on `BRIDGE_SCHEME`
and `AP_USER_ORIGIN`.

The peer-free check runs the tests that touch no peer against the profile,
holding the shared e2e lock and tearing down with the same environment
(without the profile, `down` does not stop `tidepool-tls`):

```sh
flock -w 5400 ~/.cache/tidepool-e2e.lock sh -c '
  COMPOSE_PROFILES=https BRIDGE_E2E_SCHEME=https \
    docker compose -f docker-compose.e2e.yml up -d --build --wait &&
  COMPOSE_PROFILES=https BRIDGE_E2E_SCHEME=https \
    go test -tags e2e,nodynamic -count=1 -v ./tests/e2e \
    -run "^(TestRelay_BridgeCrawledBySelfAnnouncement|TestNativePDS_RecordTransitsRelayToJetstream|TestComposeOneShots_AwaitedToCompletionByDefaultService|TestHTTPSBridge_TLSFrontChainsToHandleTLSRootAndIDsAreHTTPS)$"
  status=$?
  COMPOSE_PROFILES=https BRIDGE_E2E_SCHEME=https \
    docker compose -f docker-compose.e2e.yml down -v
  exit $status'
```

The items this section left for the Mbin lane, the first peer that reaches
an https bridge, are covered there (see [Mbin lane](#mbin-lane)):

- Host passthrough through `tidepool-tls`:
  `TestMbin_SubscribeAcceptedThroughHTTPSFront` checks that Mbin's Accept,
  signed with an https keyId and delivered through the front, is processed
  with no signature or Host refusal in its window, and on the `mbin` lane
  `TestZZ_SuiteEndSweep` checks that Tidepool's whole log since the
  container started has no inbox signature or signer refusal. No production
  change was needed.
- The minted repo of a community bridged over the https bridge:
  `TestRelay_RepoCrawledAndServed` runs on the `mbin` lane, and
  `TestMbin_SubscribeAcceptedThroughHTTPSFront` checks that the relay serves
  the subscribed magazine's repo (`getLatestCommit`). The DID documents name
  `https://tidepool` as the PDS endpoint. The relay's crawl of the bridge
  itself still runs over `ws://`, as described above; no lane crawls over
  `wss://`.
- `restartTidepool` (`tests/e2e/helpers.go`) restarts `tidepool-tls` after
  `tidepool` when the `https` profile is active, and the follow list's
  `recreateTidepool` (`tests/e2e/follow_list_test.go`) force-recreates it;
  both then wait until `https://tidepool/healthz` answers through the front
  again (`awaitTidepoolTLSServing`).
- `PEER=mbin` in the `Makefile` sets `COMPOSE_PROFILES=mbin,https` and
  `BRIDGE_E2E_SCHEME=https`, over any inherited values.

### Mbin lane

`PEER=mbin make e2e` runs the suite against Mbin 1.11.0 with the bridge on
https. It runs on demand, not on every run (Q8); in CI it is the `e2e-mbin`
job, which is `workflow_dispatch` only. `PEER=mbin` exports
`COMPOSE_PROFILES=mbin,https`, `TIDEPOOL_E2E_PEER=mbin`,
`BRIDGE_E2E_SCHEME=https` and `AP_USER_E2E_HOST=coves-users.test`, over any
inherited values: Mbin refuses http ActivityPub ids
(mbin-https-only-blocks-http-dev), so the bridge runs behind `tidepool-tls`
(see [HTTPS bridge profile](#https-bridge-profile)). Tear the stack down
with `COMPOSE_PROFILES=mbin,https make e2e-down`: `make e2e-down` ignores
`PEER`, and without the `https` profile `down` does not stop `tidepool-tls`.
To run one scenario by hand against a running lane:

```sh
TIDEPOOL_E2E_PEER=mbin COMPOSE_PROFILES=mbin,https BRIDGE_E2E_SCHEME=https \
  AP_USER_E2E_HOST=coves-users.test \
  go test -tags e2e,nodynamic -count=1 -v -timeout 60m -run '^TestMbin_LikeIsFavourite$' ./tests/e2e/
```

The compose profile `mbin` starts six services, upstream's own topology
(mbin compose.yaml), all on `tidepool-e2e-peers` only with CoreDNS as their
resolver and no published ports:

- `mbin-postgres` (postgres:18.1-trixie): Mbin's database, in the named
  volume `mbin-pgdata` instead of upstream's `./storage/postgres` bind
  mount, so `make e2e-down` removes it with `-v`.
- `mbin-valkey` (valkey/valkey:8.1-trixie): Mbin's cache, which holds its
  actor, object and WebFinger lookups for an hour, and its session store.
- `mbin-rabbitmq` (rabbitmq:3.13-management-alpine): the messenger broker.
  Every federation step (inbox, outbox, deliver, resolve) is a messenger
  message on an AMQP transport (mbin config/packages/messenger.yaml). It has
  a fixed hostname because RabbitMQ names its node after it.
- `mbin-amqproxy` (cloudamqp/amqproxy:v3.0.1): pools the php workers'
  short-lived AMQP connections, as upstream does. Its image has no shell to
  probe with, so it has no healthcheck; the messenger fails loudly if it
  cannot connect.
- `mbin`: Mbin's php app (FrankenPHP) from the digest-pinned upstream image
  `ghcr.io/mbinorg/mbin@sha256:52d3f0ec16f631352d681c457705e7a78c447097da1357fd921b1cc8b3cbdcfc` (labelled 9597a5d, which
  differs from the v1.11.0 tag in 13 SCSS, twig and test files only). Its
  healthcheck fetches `/nodeinfo/2.1` with `Host: mbin.test`.
- `mbin-messenger`: the same image running upstream's consumer command over
  every transport (mbin compose.yaml:35) without the hourly time limit. It
  runs upstream's entrypoint too (cache clear and migrations), so it waits
  for `mbin` to be healthy instead of racing its migrations.

The AP host is `mbin.test`, over HTTPS: `handle-tls` terminates the TLS
(alias `mbin.test` on both networks) and proxies to `mbin:80`. The host
reaches the API at `https://mbin.test:8546` dialled at
`127.0.0.1:${MBIN_E2E_PORT:-8546}`, as on the piefed lane. Mbin's outbound
HTTP client refuses private addresses (mbin
src/Factory/WwwHttpClientFactory.php:27-35, :74-78); the peers network is
192.0.0.0/24, which that check lets through (checked in the image, PHP
8.5.12), so the lane needs no change to that client.

Settings and lane inputs (`docker-compose.e2e.yml`, `e2e/mbin/`):

- CA trust: `e2e/mbin/entrypoint.sh` wraps upstream's entrypoint in `mbin`
  and `mbin-messenger`. It runs as root, before upstream's entrypoint drops
  to `MBIN_USER` with gosu, copies handle-tls's root from the read-only
  `handle-tls-ca` volume into `/usr/local/share/ca-certificates` and runs
  `update-ca-certificates`. Mbin's HTTP client is symfony's
  CurlHttpClient, and libcurl reads the system bundle, so Mbin then trusts
  `https://tidepool`, `https://coves-users.test` and `fixtures.test`. The
  wrapper also creates `/app/public/media` owned by `MBIN_USER`: upstream
  mounts a volume there and the lane does not, and `/app/public` is root's.
  Then it execs upstream's entrypoint with the command unchanged.
- Rate limits: `e2e/mbin/rate_limiter.yaml` is bind-mounted over
  `/app/config/packages/rate_limiter.yaml`. Mbin's limits apply to every
  account with no admin or bot bypass, and the suite comes from one address
  (handle-tls): two OAuth clients every six hours (each lane user is one
  client), two API entries every six minutes, three magazines every six
  hours. The file keeps every key of the image's file with its policy and
  interval and raises only the abuse limits (each line notes the prod
  value). `ap_update_actor`, Mbin's per-actor dedupe of remote actor
  refetches (mbin src/Service/ActivityPubManager.php:271-276), stays at
  prod because it is federation behaviour under test. `api_magazine` is
  added because upstream references it without defining it (mbin
  src/Controller/Api/Magazine/Admin/MagazineCreateApi.php:57). This is
  configuration only. Mbin's HTTP client factory, which a test-only
  bind mount could replace to lift the private-network block, is left as
  upstream ships it, by decision: the lane works with the block in place.
- `SERVER_NAME=":80"`: plain http on :80; handle-tls terminates TLS in
  front.
- `TRUSTED_PROXIES=192.0.0.0/24`: handle-tls's peers-network address is
  dynamic inside that range. Symfony then takes the scheme from
  `X-Forwarded-Proto`, so the ids Mbin mints in a web request are
  `https://mbin.test` (mbin config/packages/framework.yaml:7-14). CLI and
  worker contexts force `https://KBIN_DOMAIN` (mbin config/services.yaml:81-82).
- Host: Mbin refuses any Host but `KBIN_DOMAIN` (mbin
  src/EventSubscriber/RouterContextHostSubscriber.php:55-70) and answers
  WebFinger only for `mbin.test`. Both handle-tls sites for Mbin set
  `header_up Host mbin.test`, and `X-Forwarded-Host` is not a trusted
  header, so the Host stays `mbin.test`.
- `MERCURE_EXTRA_DIRECTIVES=protocol_version_compatibility 8`: the image's
  FrankenPHP Mercure module refuses upstream's Caddyfile (`publisher_jwt`
  and `subscriber_jwt` keys) unless compatibility mode is named, and the
  php app exits at startup without it.
- OAuth keys: `OAUTH_PRIVATE_KEY` and `OAUTH_PUBLIC_KEY` name the
  unencrypted test key pair the image ships for Mbin's own test suite
  (`config/oauth2/tests/{private,public}.pem`, mbin .env.test). The lane's
  tokens need no secrecy.
- `KBIN_ADMIN_ONLY_OAUTH_CLIENTS=false`: the suite creates its bots' OAuth
  clients without an admin token. `KBIN_CAPTCHA_ENABLED=false`,
  `MBIN_NEW_USERS_NEED_APPROVAL=false`, `MBIN_USE_FEDERATION_ALLOW_LIST=false`.
- `MBIN_DOWNVOTES_MODE=enabled`. A settings row in Mbin's database
  overrides it (mbin src/Service/SettingsManager.php:102, :222-225).
- `PHP_LOG_LEVEL=warning`, so federation failures reach the log.
- `MAILER_DSN=null://null`, `LOCK_DSN=flock`.

First-run setup (`setupMbinSite` in `tests/e2e/peer_mbin.go`, idempotent):
the instance admin (`mbin:user:create … --admin`; an existing one is kept);
when the `site` row has no private key, `mbin:ap:keys:update`, without which
Mbin signs nothing, followed by `cache:pool:clear cache.app`, because Mbin
caches the instance keys for a day, a missing key included (mbin
docs/02-admin/FAQ.md); the `random` magazine (mbin
docs/02-admin/04-running-mbin/01-first_setup.md); and the lane admin bot
`e2eadm<suffix>` with the admin scope, made an administrator with
`mbin:user:admin`. The console runs in `mbin` as `-u 1000:1000`: a root run
would leave root-owned cache files the php app cannot write.

Accounts: Mbin issues API tokens to regular users only through interactive
OAuth flows, so the only non-interactive token is `client_credentials`,
which belongs to a bot. Each Mbin "user" a scenario creates is its own OAuth
client (`POST /api/client` with the `client_credentials` grant), whose bot
user Mbin creates with it (mbin
src/Controller/Api/OAuth2/CreateClientApi.php:122-139) and the suite
verifies with `mbin:user:verify <bot> -a` (Mbin refuses an unverified user,
mbin src/Security/UserChecker.php:57-60). A bot federates as an actor of
type `Service`. So all content on this lane is authored by Mbin bots
(`Service` actors), not `Person`s. Magazines are created with
`mbin:magazine:create <name> -o <bot> -t <title> [--restricted]`. Every
scenario uses fresh Mbin bots and magazines, and fresh native accounts for
each outbound scenario.

Downvotes: Mbin refuses any downvote by a bot ("Bots are not allowed to
vote on items!", mbin src/Service/VoteManager.php:48), and Mbin does not
federate local downvotes at all. So the lane never sends a downvote from
Mbin to Tidepool. It exercises outbound `Dislike` only: a native downvote
delivered to Mbin (`TestMbin_DislikeWhenDisabled`).

Other client details:

- A local entry's API `apId` is null; the client uses its federated Page id
  `https://mbin.test/m/<magazine>/t/<id>`, and a comment's
  `https://mbin.test/m/<magazine>/t/<entry>/-/comment/<id>`. A local
  author's `apProfileId` is null; its actor is `https://mbin.test/u/<name>`.
  A magazine's id is `https://mbin.test/m/<name>`.
- A magazine's remote subscribers are read from `magazine_subscription` in
  `mbin-postgres`, which the API does not list.
- `SetDownvoteMode` writes the mode through `PUT /api/instance/settings`.
  Mbin's `SettingsManager` reads the settings rows once per process (mbin
  src/Service/SettingsManager.php:22, :55), so it restarts `mbin` and then
  `mbin-messenger`, waits for each to be healthy and reads the mode back.
- Account deletion (`DeleteUserNow`) works around an Mbin defect. Every API
  call logs an `oauth2_client_access` row (mbin
  src/Controller/Api/BaseApi.php:190-198) whose foreign key to
  `oauth2_client` has no `ON DELETE CASCADE` (mbin
  migrations/Version20230719060447.php:60). Deleting a user whose client
  ever made an API call then fails with SQLSTATE 23503 at
  DeleteUserHandler.php:94, and the deletion is retried and fails forever.
  No API removes those rows (`DELETE /api/client` only deactivates the
  client, mbin src/Controller/Api/OAuth2/DeleteClientApi.php), so the
  client deletes them in `mbin-postgres` and then runs
  `mbin:user:delete <bot>`; the bot makes no API call after that.

#### Mbin pins and `na` cells

Mbin's own users' posts, comments, edits, votes and moderation reach
Tidepool as bare activities signed by the author or moderator, with no
`Announce` from the magazine, and Tidepool drops them
(`internal/ingest/handler.go:571-576`). Accepting them is G5, deferred by
PRD §7 Q1. On this lane the only content that bridges from Mbin is a
magazine's pinned entries, which Tidepool backfills from the featured
collection on accept (Mbin's magazine outbox is always empty). The
`TestMbin_*` scenarios pin the drops; see
[Mbin only](#mbin-only-mbin_testgo).

Tidepool lists an Mbin host through `/api/magazines` and walks it through
`/api/entries`, paging to `pagination.maxPage`. On `mbin`:

- `TestFollowList_InstanceEntryFollowsEveryLocalCommunity` runs
  `followMbinInstanceEntry`: the direct listing finds a new magazine and its
  entry (`requireDirectListingFinds`), then an `instances` entry follows that
  magazine, an adult magazine (`isAdult`, set through the owner's magazine
  update; `/api/magazines` hides adult magazines unless the lister sends
  `hide_adult=show`, mbin src/Controller/Api/Magazine/MagazineRetrieveApi.php:234)
  and one created after the first sweeps, leaves out the excluded one,
  refuses one whose description holds `#nobridge`, and logs no listing or
  post walk failure. With Mbin's php app stopped (`docker compose stop
  mbin`; handle-tls then answers with an error) a sweep unfollows nothing
  and logs a `post walk failed` line, and following resumes when it
  returns. Every step of the scenario runs on `mbin`.
- `TestCommunityRemoval_RemovedCommunityIsUnfollowedThroughAWholeInstanceSweep`
  runs without the image step: an Mbin image entry federates as a bare
  `Create`, which Tidepool drops (mbin-bare-create-page-dropped), and Mbin
  has no standalone upload (`peer_mbin.go` `UploadImage`).
- `TestPostWalk_FindsCommunitiesOfLocalPosts` runs `mbinPostWalk`: a walk
  from no mark succeeds with every `/api/entries` request answered 200 and
  finds a new entry's magazine, and a walk from its mark finds a newer
  entry's magazine in one request. It does not require a second page: Mbin
  caches the `/api/entries` count with no expiry while it is at most 1000
  (mbin src/Pagination/NativeQueryAdapter.php:50-66), so after an earlier
  request in the suite `maxPage` is stale and a page past it answers 500
  (src/Pagination/Pagerfanta.php:197-224); Tidepool stops at `maxPage`
  (mbin-entries-count-cached-forever, upstream). The unit rows cover paging
  to `maxPage`.

These shared scenarios run on `mbin` as P pins:

- `TestModeration_PeerModRemovesNativePost` pins
  mbin-mod-removal-cross-host-ignored: the magazine moderator's trash of a
  native entry arrives as a bare `Delete{Tombstone}` signed by the
  moderator (mbin src/Service/ActivityPub/Wrapper/DeleteWrapper.php:32-62),
  Tidepool skips it as cross-authority
  (`internal/ingest/consent.go:992`), the native post's acceptance stays and
  no removal record is written.

`TestCommunity_PostIntoRestrictedRefused` runs on a magazine created
`--restricted` and covers mbin-posting-restricted-ignored (G10, fixed): the
native post is refused (decision `posting-restricted`) and never appears in
the magazine.

`na` cells on the `mbin` lane (reasons from `tests/e2e/coverage.go`), 49 in
all. Twenty-three share one of five reasons:

- Mbin users' posts (`mbinUserPostsNA`): needs live posts by Mbin users,
  which Mbin federates as a bare `Create` from the author with no
  `Announce` (mbin src/MessageHandler/ActivityPub/Outbox/CreateHandler.php:56-76);
  dropped as gap mbin-bare-create-page-dropped (PRD §7 Q1, G5), pinned by
  `TestMbin_ServiceAuthorPostDropped`. Seven scenarios:
  `TestPost_ActorProfileThenPost`, `TestRestart_ReplayIsIdempotent`,
  `TestBurst_ConcurrentIngestionExactlyOnce`,
  `TestUnsubscribe_StopsBridging`, `TestImagePost_EmbedImagesAndNSFWLabel`,
  `TestBlobWithhold_OperatorWithholdSurvivesEditAndLifts` and
  `TestLabels_InstanceRemovalWithholdsTheBridgedImageUntilTheRestore`.
- Mbin users' identities (`mbinUserIdentityNA`): mints its bridged Mbin user
  through a live post by that user, dropped as gap
  mbin-bare-create-page-dropped (PRD §7 Q1, G5), pinned by
  `TestMbin_ServiceAuthorPostDropped`. The lane's actors exist only through
  pinned backfill (`TestMbin_AccountDeletionTombstone`,
  `TestMbin_NobridgeOnBackfill`), and running these scenarios through it is
  not in the approved map. Eight scenarios:
  `TestRename_OldFormatUserAndCommunityAcrossLiveIdentityStreams`,
  `TestRename_RollbackRestoresOldHandle`,
  `TestRename_RecoversAfterPLCAcceptedBeforeFinalization`,
  `TestRename_FetchesMissingUsernameFromLiveLemmyActor`,
  `TestRename_ResumesAfterRestartMidRun`, `TestDNS_BridgedHandleAndTombstone`,
  `TestPLCBudget_RateLimitPausesMintsAndRenames` and
  `TestBridgeIdentityPrecedesFirstCommit`.
- Mbin users' comments (`mbinUserCommentsNA`): needs a post and comments by
  Mbin users, which Mbin federates as bare `Create`s from the author (mbin
  src/MessageHandler/ActivityPub/Outbox/CreateHandler.php:56-76); dropped as
  gaps mbin-bare-create-page-dropped and mbin-bare-create-comment-dropped
  (PRD §7 Q1, G5), pinned by `TestMbin_CommentAndVotesOnNativePostDropped`.
  One scenario: `TestComments_StrongRefsResolve`.
- Mbin users' votes (`mbinUserVotesNA`): needs votes by Mbin users, which
  Mbin federates as a bare `Like` for a favourite and a Person-signed
  `Announce` for a boost, and never federates a downvote (mbin
  src/MessageHandler/ActivityPub/Outbox/LikeHandler.php:54-80,
  AnnounceHandler.php:61-113, src/EventSubscriber/VoteHandleSubscriber.php:47,
  :60); dropped as gaps mbin-favourite-like-bare-dropped
  and mbin-boost-person-announce-skipped (PRD §7 Q1, G5), pinned by
  `TestMbin_CommentAndVotesOnNativePostDropped`. Two scenarios:
  `TestVotes_SideChannelOnly` and `TestVotes_RepoVoterBecomesRecord`.
- Mbin moderation (`mbinUserModerationNA`): needs a bridged Mbin user's
  content and an Mbin moderator's action on it, which Mbin federates bare
  from the moderator (mbin src/Service/ActivityPub/Wrapper/DeleteWrapper.php:39-62,
  src/MessageHandler/ActivityPub/Outbox/LockHandler.php:52-90,
  BlockHandler.php:50-96); dropped as gaps mbin-bare-create-page-dropped and
  mbin-mod-delete-same-host-treated-as-self-delete (PRD §7 Q1, G5), pinned
  by `TestMbin_BareModerationIgnored`. Five scenarios:
  `TestModeration_RemoveRestoreAndSelfDelete`,
  `TestModeration_RemovalWithholdsTheImageUntilTheRestore`,
  `TestModeration_CommentRemoveAndRestoreWriteRemovalRecords`,
  `TestCommunityRestore_ReconcilesKeptObjectsWithLemmy` and
  `TestCovesModeration_RemovalAndBanRecordsReachCovesViews`.

The other twenty-six:

- `TestUpdateAndDelete`: needs a live post and comment by an Mbin user and
  their edits, which Mbin federates as bare `Create`s and `Update`s from the
  author (mbin src/MessageHandler/ActivityPub/Outbox/CreateHandler.php:56-76,
  UpdateHandler.php:57-120); dropped as gaps mbin-bare-create-page-dropped
  and mbin-bare-update-dropped (PRD §7 Q1, G5), pinned by
  `TestMbin_ServiceAuthorPostDropped`.
- `TestBackfill_PreexistingPosts`: backfills an Mbin user's unpinned
  history, but Mbin's magazine outbox is always empty (mbin
  src/Controller/ActivityPub/Magazine/MagazineOutboxController.php:15-17)
  and only pinned entries are reachable through the featured collection,
  which `TestMbin_BackfillOnAcceptPinnedEntries` runs; its pre-subscribe
  votes need vote seeding from Mbin, gap mbin-vote-seed-unsupported (G9b,
  PRD §7 Q12).
- `TestConsent_NobridgeLifecycle`: drives `#nobridge` through live posts by
  Mbin users, which Mbin federates as bare `Create`s (mbin
  src/MessageHandler/ActivityPub/Outbox/CreateHandler.php:56-76); dropped as
  gap mbin-bare-create-page-dropped (PRD §7 Q1, G5). The Mbin consent path
  is the backfill one, `TestMbin_NobridgeOnBackfill`.
- `TestDeleteActor_ScrubsAndTombstones`: needs a live post and comment by
  the Mbin user, which Mbin federates as bare `Create`s (mbin
  src/MessageHandler/ActivityPub/Outbox/CreateHandler.php:56-76); dropped as
  gaps mbin-bare-create-page-dropped and mbin-bare-create-comment-dropped
  (PRD §7 Q1, G5). Mbin account deletion of a bridged (pinned) author is
  `TestMbin_AccountDeletionTombstone`.
- `TestUpstreamSiteBan_RemovesBridgedContent`: PRD §3.6 keeps
  `upstream_ban_test.go` on Lemmy 0.19 and 1.0; the banned author's post and
  comment would be Mbin users' content, which Mbin federates as bare
  `Create`s (mbin src/MessageHandler/ActivityPub/Outbox/CreateHandler.php:56-76),
  gap mbin-bare-create-page-dropped (PRD §7 Q1, G5), pinned by
  `TestMbin_ServiceAuthorPostDropped`. An Mbin site ban of a bridged user is
  gap mbin-instance-ban-ignored.
- `TestLemmyPostPurge_RemovesBridgedPost`: PRD §2(a) Purges keeps this e2e
  for Lemmy; its purged post would be an Mbin user's, which Mbin federates
  as a bare `Create` (mbin
  src/MessageHandler/ActivityPub/Outbox/CreateHandler.php:56-76), gap
  mbin-bare-create-page-dropped (PRD §7 Q1, G5), pinned by
  `TestMbin_ServiceAuthorPostDropped`.
- `TestVoteHammer_ConcurrentVotersExactAggregates`: PRD §3.6 keeps
  `votes_hammer_test.go` on Lemmy 0.19 only, for cost.
- `TestModeration_CommunityBanAndUnbanWriteBanRecords`: needs a bridged Mbin
  user's post and a moderator's magazine ban, which Mbin federates as a bare
  `Block` from the moderator (mbin
  src/MessageHandler/ActivityPub/Outbox/BlockHandler.php:50-96); dropped as
  gaps mbin-bare-create-page-dropped and mbin-magazine-ban-bare-ignored
  (PRD §7 Q1, G5), pinned by `TestMbin_BareModerationIgnored`.
- `TestNativeAccountBan_UnbanRestoresThePostAndLeavesTheRemovedCommentDeleted`:
  the unban restores a native post and comment by `Undo{Delete}`, which Mbin
  does not act on: its inbox dispatches `Undo` only for `Follow`,
  `Announce`, `Like`, `Dislike`, `Block` and `Lock` (mbin
  src/MessageHandler/ActivityPub/Inbox/ActivityHandler.php:246-273).
- `TestNativeImage_UnplacedImagesFederate`: asserts Lemmy's stored image
  post url, alt_text and url metadata; Mbin downloads an image attachment
  into its own storage as the entry's image and takes the entry url only
  from `Link` attachments (mbin src/Service/ActivityPub/Page.php:94-96,
  :136-149), so it keeps no such fields.
- `TestNativeTakedown_RemovalAndRestoreReachBothLemmyInstances`: needs
  `lemmy2`, a second Lemmy 0.19 instance; the lemmy019+mbin pair is
  declined (PRD §3.4, §6 P6).
- `TestLemmy10_VoteSettingsLocal`: PRD §3.6 Lemmy 1.0-specific
  (`vote_settings_local`); it drives Lemmy 1.0's post_upvotes/post_downvotes
  community settings (lemmy-1.0 crates/db_views/community/src/api.rs:111-112).
  Mbin's downvote mode is instance-wide, run by
  `TestMbin_DislikeWhenDisabled`.
- `TestLemmy10_UnlistedFollowAcceptedOnFirstAnnounce`: PRD §3.6 Lemmy
  1.0-specific (`unlisted_follow`); it drives Lemmy 1.0's Unlisted
  `CommunityVisibility` (lemmy-1.0 crates/db_schema_file/src/enums.rs:120-143).
- `TestLemmy10_LockNote`: PRD §3.6 Lemmy 1.0-specific (`lock_note`); it
  drives Lemmy 1.0's `/api/v4` comment lock. Mbin's entry lock arrives
  bare, `TestMbin_BareModerationIgnored`.
- `TestLemmy10_WarnArrives`: PRD §3.6 Lemmy 1.0-specific (`warn_arrives`);
  it drives Lemmy 1.0's `/api/v4` post warn.
- `TestLemmy10_AccountDeletion`: it asserts the committed Lemmy 1.0
  deleted-actor answer
  (`internal/ap/testdata/lemmy-1.0.0-beta.3/actor_tombstone_deleted_person.json`),
  PRD §3.6 Lemmy 1.0-specific; `TestMbin_AccountDeletionTombstone` covers
  Mbin account deletion.
- `TestLemmy10_InboundSignatureHeaders`: inbox-capture runs on the `lemmy10`
  lane only (`docker-compose.e2e.yml`), PRD §3.6 Lemmy 1.0-specific; Mbin's
  inbound signatures are checked by `TestMbin_SubscribeAcceptedThroughHTTPSFront`
  and the `mbin` lane's `TestZZ_SuiteEndSweep`.
- `TestPiefed_PostCapNewPersona`: PRD §3.6 PieFed-specific
  (`post_cap_new_persona`); the new-account post cap is PieFed's
  `can_create_post` rule (piefed app/utils.py:2105, app/models.py:1465-1466).
- `TestPiefed_DownvoteMembersMode`: PRD §3.6 PieFed-specific
  (`downvote_members_mode`); it drives PieFed's community
  `downvote_accept_mode` (piefed app/models.py:616, app/utils.py:2043-2048).
- `TestPiefed_QuestionPostSkip`: PRD §3.6 PieFed-specific
  (`question_post_skip`); it needs a poll post, which PieFed federates as a
  `Question` (piefed app/activitypub/util.py:184-186).
- `TestPiefed_SiteBanContentRemoval`: PRD §3.6 PieFed-specific
  (`site_ban_content_removal`); it pins PieFed's site-ban shape, per-item
  `Delete`s with no `Block` to Tidepool (piefed app/user/utils.py:37-40,
  app/shared/tasks/blocks.py:157-163). An Mbin site ban is gap
  mbin-instance-ban-ignored.
- `TestPiefed_LinkPostFetchesFixtureHost`: PRD §3.6 PieFed-specific
  (`link_post_fetches_fixture_host`); it asserts PieFed's OpenGraph fetch of
  a remote link post (piefed app/models.py:2107-2109).
- `TestPylova_ModRestoreWebForm`, `TestPylova_Vote8CharPersona`,
  `TestPylova_PersonaHandleOnPeer` and `TestPylova_DeleteCommunity`: PRD
  §3.6 PyLova-specific, with the same reasons as on the `lemmy019`,
  `lemmy10` and `piefed` lanes (see
  [PyLova pins and `na` cells](#pylova-pins-and-na-cells)).

The ten Mbin-only scenarios are `na` on `lemmy019`, `lemmy10`, `piefed`
and `pylova`, each citing the Mbin rule it drives (`tests/e2e/coverage.go`):
`TestMbin_SubscribeAcceptedThroughHTTPSFront` (Mbin's immediate `Accept`,
mbin src/MessageHandler/ActivityPub/Inbox/FollowHandler.php:51-64,
:109-114), `TestMbin_BackfillOnAcceptPinnedEntries` (empty magazine outbox,
MagazineOutboxController.php:15-17), `TestMbin_AccountDeletionTombstone`
(410 after `mbin:user:delete`, src/Controller/ActivityPub/User/UserController.php:33-37,
src/MessageHandler/DeleteUserHandler.php:100-113),
`TestMbin_NativePostReadBack` (Mbin's entry API,
config/mbin_routes/entry_api.yaml), `TestMbin_ServiceAuthorPostDropped`
(bare `Create` and `Update` of a bot's entry, Outbox/CreateHandler.php:56-76,
UpdateHandler.php:57-120), `TestMbin_NobridgeOnBackfill` (backfilled
pinned entries), `TestMbin_LikeIsFavourite` (inbound `Like` is a favourite,
Inbox/LikeHandler.php:71), `TestMbin_DislikeWhenDisabled` (inbound
`Dislike` dropped while downvotes are disabled, Inbox/DislikeHandler.php:58)
`TestMbin_CommentAndVotesOnNativePostDropped` (bare `Create{Note}`,
bare `Like` and Person `Announce`, Outbox/CreateHandler.php:56-76,
LikeHandler.php:54-80, AnnounceHandler.php:61-113) and
`TestMbin_BareModerationIgnored` (bare `Lock`, `Block` and `Delete`,
Outbox/LockHandler.php:52-90, BlockHandler.php:50-96,
src/Service/ActivityPub/Wrapper/DeleteWrapper.php:39-62).

## How the relay is wired

Every event the tests read has passed through the relay. The relay resolves
each repo's DID against the local PLC, validates every commit, and drops any
commit whose rev is not newer than the one it stored.

- The relay is production's: indigo `cmd/relay` at the commit
  `docker-compose.prod.yml` builds, built by `e2e/relay/Dockerfile` with the
  steps of indigo's own `cmd/relay/Dockerfile`. Its state is sqlite and the
  disk event persister under `/data/relay`, as in production.
- `e2e/relay/e2e-host-checks.patch` is applied before the build and changes
  two things. The host checker (the `describeServer` check behind every
  `requestCrawl`, admin included, and `getRepoStatus` lookups) uses the stock
  transport instead of `ssrf.PublicOnlyTransport`, so it can reach private
  and loopback addresses on any port. `ParseHostname` accepts a single-label
  name such as `tidepool`, and reads a bare one as http, as it already does
  for `localhost:<port>`. Ingest is production's code unchanged.
- The bridge announces itself to the relay on startup through the production
  `RequestCrawlAll` code path (`RELAY_HOSTS=http://relay:2470` plus the
  dev-only `ALLOW_DEV_REQUEST_CRAWL=1`). It retries, because the relay calls
  back into the bridge's `describeServer` to validate the hostname.
  `RELAY_ALLOW_INSECURE_HOSTS` lets the public `requestCrawl` accept the
  plain-http host, and the default new-hosts-per-day limit of 50 admits it,
  so no admin bootstrap runs first. `relay_test.go` asserts it landed.
- The public `requestCrawl` refuses `localhost:` hosts, so `pds-bootstrap`
  announces the reference PDS through the admin `/admin/pds/requestCrawl`
  (HTTP Basic, user `admin`, password `RELAY_ADMIN_PASSWORD`).
- The relay skips handle verification, so it makes no handle lookups.
- `RELAY_TRUSTED_DOMAINS=tidepool,localhost:3001` exempts both repo hosts
  from the baseline event-rate limits, as production does for its hosts.
- For debugging, the `direct` compose profile starts `jetstream-direct` (host
  port 6038), which reads the bridge's firehose without the relay. The tests
  do not use it.

## Why a reference PDS

Every other repo on the firehose is written by the bridge and checked by
test code written against the same reading of the atproto spec. A misreading
shared by both would pass. The reference PDS is a repo host this
project did not write, so it cannot share that misreading.

The `pds` container runs in the relay's network namespace
(`network_mode: "service:relay"`). `@atproto/pds` builds its public URL from
`PDS_HOSTNAME`: `localhost` becomes `http://localhost:$PDS_PORT` and any other
hostname becomes `https://`, which this plain-HTTP harness cannot serve.
The relay refuses an account whose DID document names a host other than the
one its events arrive from, and `localhost:<port>` is the only host form with
a port it accepts. Sharing the namespace makes `http://localhost:3001` correct
for both. As a result:

- The PDS's host port is published on the `relay` service, because a service
  using another container's network cannot publish its own ports.
- The host port is 3081, because the Coves dev stack already uses 3001.

The `pds-bootstrap` one-shot first calls the relay's admin `requestCrawl` for
`localhost:3001` and waits until the relay's `/admin/pds/list` shows an active
connection to it. The relay subscribes without a cursor and sees only events
emitted after it connects, so accounts are created after that. It then
creates `native-alice.pds.test` with the public `createAccount` (invites are
off, no admin API), treats an already-taken handle as success, and waits for
`createSession` to return 200.

## Coves AppView

`coves-appview` is built from a Coves checkout at `../coves` (next to this
repo). Set `COVES_SOURCE` to build from another path; CI checks Coves `main`
out to `coves-src/` in the workspace and sets it there. The build defaults to
`GOARCH=amd64`; on an arm64 host set `COVES_E2E_GOARCH=arm64` for a native
build instead of an emulated one.

It indexes every record on the stack's Jetstream (`JETSTREAM_FEEDS=self=ws://jetstream:6018`):
bridged communities and posts from Tidepool, and native records from the
reference PDS. It resolves DIDs through `plc` and verifies `.ap.tidepool`
handles against the bridge and `.pds.test` handles against the PDS. It runs
in dev mode (`IS_DEV_ENV=true`) with its own Postgres; migrations run at boot.

The image proxy is on and serves `/img/<preset>/plain/<did>/<cid>` only for a
blob that an indexed record references; any other CID is a 404. Its
in-network origin is `http://relay:8081`, and the host reaches it at
`http://localhost:8093` (`COVES_APPVIEW_E2E_URL` overrides that in tests).
The AppView refuses a post whose community it has not indexed, so image tests
first poll `social.coves.community.get` until the community is there.

Like `pds`, it runs in the relay's network namespace. The PDS's DID documents
name `http://localhost:3001`, and the proxy fetches blobs from that endpoint,
so it has to reach the PDS there. Recreating `relay` drops the AppView's
networking along with the PDS's; recreate both with it.

### Instance admin and OAuth sign-in

`pds-bootstrap` creates a second account on the reference PDS,
`coves-admin.pds.test` (password `coves-admin-e2e-pass`), the AppView's
instance admin. The PDS mints a new `did:plc` for it on every stack, so the
DID is not in the compose file. `pds-bootstrap` reads it from the
createSession answer and writes it to `/coves-admin/admin.did` on the
`coves-admin` volume. `coves-appview` waits for `pds-bootstrap` to exit
successfully, mounts that volume read-only, and its command exports the
file's contents as `MODERATION_ADMINS` before it execs the server. It exits
at once if the file is missing or empty. `TestComposeCovesAppView_ModerationAdminFromBootstrappedAccount`
checks this wiring without Docker.

Tests act as Coves users through the AppView's real OAuth web sign-in
(`tests/e2e/coves_signin.go`, ported from Coves' `tests/testkit/signin.go`).
It starts at `/oauth/login`, signs in and consents through the PDS's
authorization-server UI API, hands the code to `/oauth/callback`, and returns
the sealed `coves_session`, sent as `Authorization: Bearer` on XRPC calls.
It follows no redirect on its own and scrubs every password, token, code,
state and cookie value from its errors. The PDS's issuer is
`http://localhost:3001`, true only in the relay's namespace; from the host it
is `127.0.0.1:3081`. The helper's `DialOverrides` sends the connection there
while URL, Host and Origin keep `localhost:3001`, which the authorization
server checks requests against.

For the sign-in, the AppView is built with `BUILD_TAGS=dev` (Coves' localhost
OAuth resolvers live behind that tag) and runs with
`APPVIEW_PUBLIC_URL=http://127.0.0.1:8093`. In dev mode `/oauth/login`
redirects any other Host to that one, and the loopback OAuth client's
`redirect_uri` is built from it. The login limiter allows 10 requests a
minute per client IP; each sign-in spends two or three. The AppView also
limits every client IP to 100 requests a minute. It takes the client IP from
`X-Real-IP`, which Caddy sets in production, so each sign-in and each
scenario's harness sends its own address from 198.18.0.0/16
(`tests/e2e/appview_client_address.go`) and parallel scenarios neither pace
their sign-ins nor share one budget.

### Labels

The AppView publishes labels under `INSTANCE_DID=did:web:coves-appview.test`,
a stack hostname, so nothing resolves the public `did:web:coves.social`.
`LABEL_SIGNING_KEY` is a fixed test-only K-256 key, and
`INSTANCE_ATPROTO_PUBLIC_KEY` is the public half of a second test key; Coves
refuses to start when the two match. With the key set, the AppView serves
`/.well-known/did.json` with `#atproto_label` and `#atproto_labeler`.

Tidepool follows it with `COVES_LABELER_DID=did:web:coves-appview.test`.
`handle-tls` has the network alias `coves-appview.test` and a site block
(`tls internal`, `reverse_proxy relay:8081`), so Tidepool reads the DID
document over HTTPS with the local CA it already trusts. When the server
account below exists, that site serves the account's document from the
`server-did-document` volume instead of the AppView's own.

### Server account and hosting records

A Coves with community hosting records (Coves 94f5ee2e and later) writes a
`social.coves.community.hosting` record into its server account's repo for
each community it creates, and indexes a native community only when its
`hostedBy` repo holds that record. That repo is the instance DID itself,
`did:web:coves-appview.test`, as in Coves CI and production.

The one-shot `coves-server-account` creates it. It is built from the same
Coves checkout as `coves-appview` (the Dockerfile's `builder` stage; the
module cache makes the build offline) and runs Coves's own
`cmd/provision-server-account`, in the relay's namespace so that `PDS_URL`
and the document's `#atproto_pds` are both `http://localhost:3001`. The
command writes the did:web document to the `server-did-document` volume,
creates the account `coves-server.pds.test` (password
`coves-server-e2e-pass`) on the reference PDS, re-renders the document with
the key the PDS holds and activates the account; a re-run prints `exists`.
The document also lists the `#atproto_label` key and `#atproto_labeler`
endpoint the AppView's own document lists, so the label consumer is
unaffected. The PDS, the relay, the AppView and Tidepool all read it at
`https://coves-appview.test/.well-known/did.json`.

`coves-appview` waits for the one-shot and sets `SERVER_HANDLE` and
`SERVER_REPO_PASSWORD` to that account. With a Coves checkout that has no
`cmd/provision-server-account` (older than hosting records), the one-shot
exits 0 without writing a document, `handle-tls` keeps proxying the
AppView's document, and the AppView's command unsets both variables, so
that Coves runs as before.

The firehose listener (`vetEvent`) accepts the server account's
`social.coves.feed.generator` records (the AppView publishes its built-in
feeds there at startup) and hosting records only from
`did:web:coves-appview.test`. They are lexicon-validated like every other
record. `TestComposeCovesAppView_ServerAccountUnderInstanceDID` checks the
wiring without Docker.

`coves-appview` also sets `TRUSTED_BRIDGE_PDS_HOSTS` to
`${BRIDGE_E2E_SCHEME:-http}://tidepool`, the PDS endpoint the bridge's
minted DID documents name, as production sets `https://tdpl.io`. Coves's
trust rule also needs the community's handle under the registrable domain
of that host. Since Coves 2a32a2b4 a single-label host such as `tidepool`
is its own zone, so bridged communities' `*.tidepool` handles pass the rule.
Coves 94f5ee2e up to 2a32a2b4 derives no registrable domain for it and
indexes no bridged community, so the suite needs Coves 2a32a2b4 or later.
The hosting-record path does not apply here: a bridged community's
`hostedBy` is `did:web:tidepool`, which Coves's resolver refuses ("did:web
identifier not a simple hostname"), and the bridge publishes no hosting
records.

Coves publishes `APPVIEW_PUBLIC_URL` as the `#atproto_labeler` endpoint, and
that has to stay `http://127.0.0.1:8093` for the OAuth sign-in above. Inside
Tidepool's container that address is nothing, so `coves-appview-forwarder`
(Caddy, `network_mode: service:tidepool`) listens on
`127.0.0.1:${COVES_APPVIEW_E2E_PORT:-8093}` in Tidepool's namespace and
proxies to `relay:8081`, websockets included. Recreating or restarting
`tidepool` drops the forwarder's networking; the test helpers that do either
restart the forwarder after it. `TestComposeLabels_TidepoolReachesTheStackLabeler`
checks this wiring without Docker.

The forwarder also listens on `127.0.0.1:3001` and proxies to `relay:3001`.
The stack's DID documents name the PDS as `http://localhost:3001`, which is
the relay's namespace, and Tidepool confirms each `#account` status with
`getRepoStatus` at that endpoint. The http read is allowed only because
`ALLOW_PRIVATE_FETCH` is on (development); the terminal `deleted`
confirmation stays https-only. The forwarder's healthcheck probes both
forwards.

## Event ordering through the relay

The relay indexes its inbound firehose with a parallel scheduler keyed by
repo DID. Order within one repo survives the relay. Order across repos does not.

A post is a `community.postv2` in the author's repo plus a
`community.acceptance` in the community's repo. Those two events can arrive
in either order. An AppView can see the acceptance before the post, or the
post before it is visible in the community. The same holds for an author's
`actor.profile` and their content. Any AppView reading through a relay must
handle both orders (see [FOLLOWUPS.md](FOLLOWUPS.md)).

Older `community.post` records, written before posts moved to author repos,
live only in the community's repo, so they have no cross-repo pair to
reorder. Those records still exist and are not migrated.

## What the suite covers

The suite is `tests/e2e/`, build tag `e2e`. Shared helpers are in
`helpers.go`.

### Lemmy to Coves (`bridge_test.go`)

- Subscribing to a community emits `community.profile` on the firehose.
- A link post emits the author's `actor.profile`, a `community.postv2` in the
  author's repo, and a `community.acceptance` in the community's repo. The
  shared URL crosses as `embed.external`.
- Comment threads land in the authors' repos with strongRefs that resolve.
- Lemmy edits and deletes arrive as update and delete ops.
- Votes on posts and comments (upvote, flip, retract) reach
  `getVoteAggregates` and the `bridgedStats` field, and never appear as
  records.
- Pre-subscribe backfill brings in every post and its author's profile, and
  seeds Lemmy's existing vote counts into the aggregates.
- A container restart mid-test replays with deterministic rkeys and emits
  nothing new. The test confirms the forced backfill redo finished (via the
  admin API's `last_backfill_at`) before asserting that. A post created
  during recovery is delivered exactly once, through the relay, which
  reconnects to the restarted bridge with its stored cursor.
- A concurrent-ingestion burst is accounted for per (DID, collection/rkey).

### Lifecycle and consent (`lifecycle_test.go`)

- `#nobridge`: a marked user's posts never materialize and no DID is minted.
  Removing the marker resumes bridging on the next post. Adding it back
  deletes every record they authored while the repo stays active. The bridge
  learns of bio changes through the `PROFILE_REFRESH_TTL` re-fetch, because
  Lemmy 0.19 never federates `Update{Person}` on bio edits.
- `Delete(Actor)`: the author's post, comment, profile and the post's
  acceptance are deleted, and the repo is tombstoned for good.
  `getRepoStatus` and `listRepos` report `active:false` with status
  `deleted`, the handle stops resolving, and content endpoints refuse. The
  `#account{active:false, status:"deleted"}` frame appears on the bridge's
  firehose, and the repo disappears from the relay's `listRepos`.
- Unsubscribe: `DELETE /admin/communities` sends `Undo{Follow}`. New posts in
  that community produce nothing, while a still-subscribed control community
  keeps flowing.
- A community profile edit federates as `Announce{Update{Group}}` and becomes
  a `community.profile` update on rkey `self`.

### Other Lemmy-side scenarios

- `media_test.go`: an image post uploaded to pictrs. The bridge fetches and
  stores the blob, `embed.images` and the `nsfw` self-label cross the wire,
  and `getBlob` serves the image.
- `moderation_test.go`: a moderator removal with a reason, a restore, and an
  author's own delete. A removal replaces the acceptance with a removal record
  in the community's repo in one commit. A restore writes a fresh acceptance
  pinned to the post's current CID. An author delete removes the acceptance
  and writes no removal. Both the firehose and the final repo state are
  checked.
- `upstream_ban_test.go`: a Lemmy site ban with "remove content" (a direct
  `Block` with `removeData`) takes down the user's bridged post and comment.
  A Lemmy post purge (an announced moderator `Delete`) withdraws the
  acceptance and writes a removal record, while the author's `postv2` stays.
- `native_moderation_test.go`: `TestModeration_PeerModRemovesNativePost`.
  A native Coves post accepted into a peer community is removed by the
  peer's community moderator with a reason. Tidepool withdraws the
  acceptance: a removal record with the moderator's reason replaces it.
  It runs on every lane.
- `posting_restricted_test.go`: `TestCommunity_PostIntoRestrictedRefused`
  (`post_into_restricted`). A peer community created restricted to its
  moderators publishes `postingRestrictedToMods` on its Group. A native post
  into it from an account that is not a moderator is refused by Tidepool
  (admission `rejected` with `posting-restricted`) and never reaches the
  peer, while the same account's post into an unrestricted community of the
  same peer reads back first. It runs on every lane; on PieFed it covers
  piefed-posting-restricted-community-silent-drop (G10), where PieFed would
  drop such a post silently (piefed app/utils.py:2114), and on PyLova the
  restricted half of pylova-outbound-200-for-silent-rejections (G10, pylova
  app/utils.py:1862-1863).
- `votes_hammer_test.go`: ten real voters vote, flip and clear in parallel
  bursts, and the final aggregates are exact.

### Lemmy 1.0 only (`lemmy10_test.go`)

These run on the `lemmy10` lane only.

- `TestLemmy10_VoteSettingsLocal`: a native vote on a post in a community
  whose post vote setting is `local`. Lemmy's score is unchanged, the
  `outbound_votes` row is refused, the delivery's `last_error_class` is
  `vote_not_allowed`, and no tally Tidepool serves counts the vote.
- `TestLemmy10_UnlistedFollowAcceptedOnFirstAnnounce`: Lemmy 1.0 sends no
  `Accept` for a follow of an unlisted community. The follow stays pending
  until the first `Announce` from the community accepts it.
- `TestLemmy10_LockNote`: a Lemmy moderator locks a comment. A native reply
  under the locked comment is refused as parent-locked; a native reply
  outside the locked subtree is delivered.
- `TestLemmy10_WarnArrives`: a `Warn` reaches the persona's inbox and is
  skipped as an unsupported type; the native post stays accepted.
- `TestLemmy10_AccountDeletion`: a deleted Lemmy 1.0 person's actor URL
  answers 410 with a bare `Tombstone`, as `application/activity+json`. The
  body equals the committed capture with its normalized `id` replaced by the
  live actor's.
- `TestLemmy10_InboundSignatureHeaders`: Lemmy 1.0 signs
  `(request-target) content-type date digest host` with a `SHA-256=`
  `Digest`, and Tidepool answers 2xx.

### PieFed only (`piefed_test.go`)

These run on the `piefed` lane, and all but
`TestPiefed_SiteBanContentRemoval` on the `pylova` lane too, where each pin
names the PyLova gap (see [PyLova pins and `na` cells](#pylova-pins-and-na-cells)).
The first four are P pins.

- `TestPiefed_PostCapNewPersona`: one fresh native persona posts 5 times
  into a PieFed community. Posts 1-4 read back through `/api/alpha`; the 5th
  is absent on PieFed while Tidepool records its `Create` delivered (202)
  and its admission accepted (piefed-new-persona-post-cap-silent-drop).
- `TestPiefed_DownvoteMembersMode`: in a community whose downvotes are
  limited to members (`downvote_accept_mode` 2, set through the seeder), a
  native persona that never joined downvotes a bridged PieFed post. PieFed's
  score stays 1 while Tidepool's outbound vote and its delivery are
  delivered (piefed-downvotes-silently-dropped-by-policy). Control: the same
  persona's downvote in a mode-0 community brings that post's score from 1
  to 0.
- `TestPiefed_QuestionPostSkip`: a PieFed poll post federates as a
  `Question`. Tidepool logs the named skip `unsupported content type
  Question` and bridges nothing for it, while the plain post the same user
  writes next in the same community is bridged
  (piefed-question-event-posts-and-their-threads-dropped, Q4).
- `TestPiefed_SiteBanContentRemoval`: a PieFed admin site-bans a local user
  with `purge_content`. PieFed federates a `Delete` of each post and
  comment, announced by the community, and no site `Block` reaches
  Tidepool. Each of the user's bridged items is removed from the bridge,
  and no `social.coves.moderation.ban` record or `community_bans` row is
  written (piefed-site-ban-never-delivered).
- `TestPiefed_LinkPostFetchesFixtureHost`: a native link post whose URL is a
  unique path on `fixtures.test`, with no thumbnail, reaches PieFed with
  that URL, and handle-tls's `fixtures.test` access log shows PieFed's GET
  of that path (its OpenGraph fetch, piefed app/models.py:2017, :2107-2109).
  It does not assert that no other host was fetched; that is
  `TestEgress_PeerContainerHasNoRouteOut`.

Outbound scenarios read the peer back through its API on every lane; on
`piefed` and `pylova` that is `/api/alpha` (`peer_piefed.go`), on `mbin`
Mbin's `/api` (`peer_mbin.go`).

### PyLova only (`pylova_test.go`)

These run on the `pylova` lane only. All but the first are P pins.

- `TestPylova_ModRestoreWebForm`: a PyLova community moderator removes a
  bridged PyLova post through the web form path and restores it the same
  way. Tidepool's stored inbound activities show the `Delete` and the
  `Undo{Delete}` with no summary. The `Delete` writes a removal record and
  withdraws the acceptance while the author's post stays; the `Undo` lifts
  the removal and re-pins an acceptance on the post's current version
  (pylova-mod-restore-without-summary-leaves-removal, G8, fixed).
- `TestPylova_Vote8CharPersona`: a native persona whose handle is
  `<8 characters>.coves-users.test` and that never posts upvotes a bridged
  PyLova post. PyLova stores its `PostVote` with effect 0 and leaves
  `post.score` at 1, while Tidepool records the outbound vote and its
  delivery delivered (pylova-outbound-votes-8char-personas-unscored).
  Control: a persona with a longer local part upvotes the same post, and
  PyLova stores effect 1 and `post.score` 2.
- `TestPylova_PersonaHandleOnPeer`: after a native persona's first post
  reaches PyLova, PyLova stores its `ap_id` as
  `did:plc:...@coves-users.test` while its `user_name` is the persona's
  local part (pylova-persona-shown-as-did-handle).
- `TestPylova_DeleteCommunity`: PyLova's admin deletes a local community
  Tidepool follows, and PyLova federates `Announce{Delete{group}}`. Tidepool
  refuses it as a content delete of a community profile and logs the Warn
  `content delete targets an actor profile; refused`; the community stays
  followed (accepted), and its `community.profile` record, the bridged post
  and its acceptance stay (pylova-community-delete-not-honoured).

### Mbin only (`mbin_test.go`)

These run on the `mbin` lane only, the bridge on https. Every Mbin account
is a bot (`Service` actor) and every scenario uses fresh bots, magazines and
native accounts (see [Mbin lane](#mbin-lane)).

- `TestMbin_SubscribeAcceptedThroughHTTPSFront`: the bridge follows a fresh
  magazine and Mbin answers at once with an `Accept` from the magazine,
  signed with an https keyId and delivered through `tidepool-tls`. The
  follow reads accepted; Mbin stores the bridge's https service actor as the
  magazine's subscriber; every inbox event from an `mbin.test` actor in the
  window is processed without error; no inbox signature or signer refusal
  is logged in the window; and the relay serves the community's minted
  repo.
- `TestMbin_BackfillOnAcceptPinnedEntries`: a magazine holds a pinned bot
  entry and an unpinned one before the bridge subscribes. On accept the
  pinned entry bridges as a `postv2` with its literal title,
  `federatedFrom` platform `mbin` and instance `mbin.test`, and its author's
  ap id; the author's `actor.profile` and the `community.profile` name
  `originSoftware` `mbin`; the backfill is stamped complete; the unpinned
  entry never bridges (mbin-backfill-empty-outbox, G6, fixed).
- `TestMbin_NobridgeOnBackfill`: an Mbin user whose bio carries `#nobridge`
  and a control user each have a pinned entry. After the backfill the
  control user's entry and profile bridge; the opted-out user's entry never
  does, no DID is minted, and its predicted handle answers 400
  `HandleNotFound`. The control user then adds `#nobridge`; Mbin sends
  `Update{Person}` only to the user's followers, so the operator's user
  refresh-profile walk picks it up and Tidepool writes delete commits of the
  bridged `postv2` and `actor.profile`, while the repo stays active.
- `TestMbin_AccountDeletionTombstone`: the author of a bridged (pinned)
  entry is deleted with `mbin:user:delete`. Mbin answers its actor URL with
  410 and a `Tombstone` and sends `Delete{Person}`; Tidepool scrubs as for
  any deleted actor: delete commits of the post, its acceptance and the
  `actor.profile`, the `#account` frame `active:false` status `deleted`, the
  repo deactivated, and the handle no longer resolving.
- `TestMbin_NativePostReadBack`: a fresh native account posts into a
  subscribed magazine. Mbin stores the entry in that magazine with the
  post's literal title and markdown body, attributed to a remote user whose
  ap id is the persona's `https://coves-users.test/ap/actor/<did>`.
- `TestMbin_ServiceAuthorPostDropped`: a bot's entry reaches Tidepool as a
  bare `Create{Page}` with no `Announce` from the magazine. Tidepool records
  the inbox event as processed, logs "dropping bare content" for it,
  `ContentBareDropped` rises, and no `postv2` carries its title. The bot's
  edit of its bridged (pinned) entry arrives as a bare `Update`, dropped the
  same way, and the record keeps its title (mbin-bare-create-page-dropped,
  mbin-bare-update-dropped; G5, Q1).
- `TestMbin_LikeIsFavourite`: a native upvote on a native post Mbin accepted
  reaches Mbin as a `Like`, which Mbin counts as a favourite: favourites 1,
  upvotes (Mbin's boosts) 0. Tidepool's vote delivery reads delivered
  (mbin-outbound-like-becomes-favourite).
- `TestMbin_DislikeWhenDisabled`: with Mbin's downvote mode set to disabled
  (restored to enabled afterwards), a native downvote is delivered and
  Tidepool records it delivered, because Mbin's inbox answers every delivery
  200; Mbin drops the `Dislike` and the entry's downvotes stay 0. A later
  native upvote, counted as a favourite, shows Mbin's FIFO inbox queue has
  handled the downvote first (mbin-outbound-dislike-silently-dropped,
  mbin-inbox-always-200). This is the lane's only downvote: Mbin bots cannot
  downvote (mbin src/Service/VoteManager.php:48), so no downvote travels
  from Mbin to Tidepool.
- `TestMbin_CommentAndVotesOnNativePostDropped`: on a native post Mbin
  accepted, a bot's comment arrives as a bare `Create{Note}` (dropped,
  `ContentBareDropped` rises, no comment record;
  mbin-bare-create-comment-dropped), its favourite as a bare `Like`
  (`VoteBareDropped` rises, aggregates stay 0/0;
  mbin-favourite-like-bare-dropped) and its upvote as an `Announce` from the
  bot (skipped, aggregates stay 0/0; mbin-boost-person-announce-skipped).
- `TestMbin_BareModerationIgnored`: on a bridged (pinned) bot entry, the
  moderator's lock arrives as a bare `Lock` and no lock is recorded
  (mbin-lock-bare-ignored); the magazine ban of the author arrives as a bare
  `Block` and no `community_bans` row is written
  (mbin-magazine-ban-bare-ignored); the admin's site ban of the author
  arrives as a `Block` targeting the instance, is skipped, and the bridged
  entry and its acceptance stay (mbin-instance-ban-ignored); the
  moderator's trash arrives as a bare `Delete{Tombstone}` from the same
  host, and Tidepool treats it as the author's own delete: the post record
  is deleted and no removal record is written
  (mbin-mod-delete-same-host-treated-as-self-delete).

Shared scenarios with an Mbin branch: `TestModeration_PeerModRemovesNativePost`
and the instance listing and post walk pins (see
[Mbin pins and `na` cells](#mbin-pins-and-na-cells)), and
`TestCommunity_PostIntoRestrictedRefused` on a magazine created
`--restricted`.

### Native account ban (`native_account_ban_test.go`)

A fresh native account's post and comment reach Lemmy, and the instance admin removes
the comment with `removeContent`. The admin bans her with `banAccount`: both
show deleted on Lemmy. She deactivates and reactivates her account on the
stack PDS during the ban, and the test waits for Tidepool to apply each
`#account` event; Lemmy still shows both deleted. In one run the admin
unbans her with `unbanAccount` first: the post is restored and the comment
stays deleted until `restoreContent`. In the other run the comment is
restored first and stays deleted until the unban. Each run uses its own post
and comment.

### Native takedown (`native_takedown_test.go`)

A `lemmy2` user follows the community, then `native-alice`'s post and two
comments reach `lemmy` and, through the community's `Announce`, `lemmy2`. A
Lemmy moderator removes the second comment. The instance admin removes the
post and both comments with `removeContent`: `lemmy` shows all three
deleted by their creator, `lemmy2` the post and first comment, and a fetch
of the removed post's object id answers 410. The admin restores all three:
the same items show undeleted, and the moderator's removal of the second
comment on `lemmy` stays. `lemmy2` is read through the local copies saved when the content
first arrived, so a refetch from Tidepool cannot stand in for the
`Announce`.

### Community removal (`community_removal_test.go`)

Tidepool follows a bridged community through a whole-instance entry of the
follow list, and one of its posts carries an image. The instance admin
removes the community: the `!takedown` label on its bare DID is stored,
Lemmy shows Tidepool no longer following it, a later sweep of the same
instance entry does not follow it again, and Tidepool's `getBlob` refuses
the image. The restore runs as cleanup only; the restore reconcile is
covered by unit tests.

### Labels (`labels_test.go`)

The instance admin removes a bridged post with an image on the stack
AppView. The `!takedown` label reaches Tidepool from the AppView's `did:web`
labeler, and `getBlob` answers 404 `BlobNotFound` for the image. The restore
negates the label and `getBlob` serves the same bytes again. Each run uses
image bytes of its own, so a withhold left by a failed run cannot reach it.

### Follow list (`follow_list_test.go`)

`docker-compose.e2e.yml` does not set `FOLLOW_LIST_PATH`. The file is
authoritative, so `restartTidepool`'s startup sweep would unfollow every
community other scenarios subscribed through `/admin`.

A scenario that needs the follow list calls `installFollowList`. It writes a
file naming every tracked community into a temporary directory, then recreates
only the `tidepool` service with `tests/e2e/docker-compose.follow-list.yml`
layered on top. That override mounts the directory, sets `FOLLOW_LIST_PATH`, and
takes `FOLLOW_LIST_INTERVAL` from the scenario. Cleanup recreates the base
service. The mount is a directory, not a file, because the helper replaces the
file by atomic rename and a single-file mount would keep the old inode.

- `TestFollowList_HostSwitchParksDeliveriesWithoutRestart` adds the Lemmy host
  to `outbound_disabled_hosts` and calls `POST /admin/communities/reconcile`. A
  native post's delivery stays `pending` and parked. Removing the host and
  calling reconcile again sends the post to Lemmy, on the same container. The
  interval is an hour, so only the reconcile calls can have applied the changes.
- `TestFollowList_InstanceEntryFollowsEveryLocalCommunity` first checks the pinned
  Lemmy's `page` and `limit` limits, which the listing unit tests' fixture copies.
  An `instances` entry for the Lemmy host then follows a plain, an NSFW and a later
  community, skips an excluded one and refuses a `#nobridge` one. With Lemmy
  stopped a sweep unfollows nothing, and following resumes when it returns.
  On `lemmy10` it also checks `page_cursor` paging past the first page of
  `/api/v4/community/list` (see [Lemmy 1.0 lane](#lemmy-10-lane)). On
  `piefed` and `pylova` it checks the direct lister and pins
  http-bridge-instance-listing-https-peer (see
  [PieFed pins and `na` cells](#piefed-pins-and-na-cells)). On `mbin` it
  runs every step through `/api/magazines`, with an adult magazine as the
  NSFW one (see [Mbin pins and `na` cells](#mbin-pins-and-na-cells)).

### Identity and DNS

- `identity_test.go`: a new bridged actor's `#identity` frame comes before
  its first `#commit` on the bridge's firehose.
- `dns_test.go`: the bridge's DNS server answers `_atproto.<handle>` TXT with
  the actor's DID and an A record with `DNS_PUBLIC_IPV4`, and the TXT answer
  goes away after the actor is tombstoned.
- `rename_test.go`: `POST /admin/handles/migrate` moves old-format handles
  (`<name>.lemmy.tidepool`) to the current scheme for a user and a community.
  The tests cover `#identity` frames on the bridge, relay and Jetstream
  streams, the old handle no longer resolving, rollback, recovery after PLC
  accepted an update that was not finalized, fetching a missing username from
  the live Lemmy actor, and resuming after a restart mid-run.

### Relay (`relay_test.go`)

- The bridge's own `requestCrawl` registers it in the relay's PDS registry
  with a live subscription.
- Bridged repos appear in the relay's `listRepos` and are served by its
  `getLatestCommit`.

### Native Coves content (`native_pds_test.go`, `native_facets_test.go`, `native_edit_test.go`, `native_image_posts_test.go`)

- `native_pds_test.go` is a smoke test of the wire. It logs in to the
  reference PDS, writes one `community.postv2` into the native account's
  repo, and follows it through the relay to Jetstream (with the CID the PDS
  assigned) and into the relay's `getLatestCommit`.
- `native_facets_test.go` covers the outbound path. A `postv2` with richtext
  facets, written to the reference PDS and targeting a bridged community,
  crosses the relay and Jetstream. The bridge's consumer and acceptance
  engine admit it, and it is delivered to Lemmy as `Create{Page}`. The test
  asserts the markdown Lemmy stored as the post body against literal
  expected strings: spoilers, a code block in a spoiler, headings and
  spoilers inside quotes, an escaped `!` before a link, bold, and plain
  links.
- `native_edit_test.go` covers edits. A native post and a native comment are
  written on the PDS, federate to Lemmy, and are then edited on the PDS;
  Lemmy shows the new body for both.
- `native_image_posts_test.go` covers gallery images that no `#image` facet
  places. Each case waits for the AppView to index the community and uploads
  fresh PNGs to the reference PDS. A single-image post reaches Lemmy with
  `url` set to the proxy URL, its `alt_text`, an `image/*`
  `url_content_type` and a `thumbnail_url` (on `piefed` and `pylova`, a
  `thumbnail_url` only: their API has no `url_content_type`), and the image is not
  repeated in the body. A three-image gallery uses the first as the URL and the body is
  the text followed by the other two as markdown images. Images beside an
  external link use the link as the URL and put both images in the body. A
  comment with an image, and an image-only reply with empty content, show
  the image in the Lemmy comment. A text post edited to add an image keeps
  its Lemmy post and gains the image as its URL and alt text.

No e2e test covers native votes or deletes reaching Lemmy, apart from the
refused vote in `TestLemmy10_VoteSettingsLocal`. On `piefed` and `pylova`,
`TestPiefed_DownvoteMembersMode` sends native downvotes, and on `pylova`
`TestPylova_Vote8CharPersona` sends native upvotes. Native votes and
deletes are otherwise covered by unit tests in `internal/outbound`,
`internal/consume` and `internal/accept`.

### Coves AppView image proxy (`coves_appview_test.go`)

The test bridges a community and waits for the AppView to index it. It
uploads a PNG to the reference PDS and writes a `postv2` that embeds it, then
expects `HEAD` and `GET` of the blob's proxy URL to return 200 with an
`image/*` type. A second blob, embedded only in a post to a community the
AppView never indexed, exists on the PDS but returns 404 from the proxy.

### Coves moderation views (`coves_moderation_records_test.go`)

The removal and ban records Tidepool writes for a Lemmy moderator reach
Coves' served views through the relay and Jetstream. A Lemmy moderator
removes a bridged comment: `getComments` shows it as a community-removed
placeholder, and after the restore as live with its original text. The
signed-in instance admin gets 200 from `social.coves.moderation.getSubjectState`
for the comment, where a fresh native account (the native author) gets 403.
The moderator then bans the native author's persona from the community: `social.coves.community.get`
shows her the ban, and `social.coves.community.post.create` refuses her with
403 `Banned`. After the unban she can post again. Both users sign in through
the OAuth helper above.

### Suite-end sweep (`zz_sweep_test.go`)

The last test replays the whole Jetstream history from cursor 1 on a fresh
unfiltered listener. It re-checks every retained event: collection allowlist,
lexicon validation, and per-DID rev order. A replay floor (more than 30 commit
events, at least one post create of either collection, and at least one
delete) makes a truncated replay fail. A zero or negative cursor live-tails instead of
replaying; see `newListener` in `helpers.go`. The test is the last to start
(alphabetical ordering within one `go test` run), then waits for every
scenario marked `parallel` to finish, so it needs `-parallel 2` or more and
fails at `-parallel 1`. Running it alone with `-run` checks only what is still
in Jetstream's 24-hour store.

Scenarios run 8 at a time (`-parallel 8` in the Makefile) once the serial ones
finish. The rule for when a new scenario may call `parallel(t)` is on
`parallel` in `helpers.go`.

### Not run

Mixed-era dispatch (a pre-postv2 legacy post keeping v1 semantics) has no e2e
scenario: the stack cannot produce a legacy post without writing to the
database directly. Unit tests in `internal/materialize`, `internal/ingest` and
`internal/votes` cover it.

### Compose check without Docker

`compose_oneshots_test.go` has no build tag and runs in a plain
`go test ./...`. It checks that every one-shot service in
`docker-compose.e2e.yml` has a dependent with
`condition: service_completed_successfully`, so `docker compose up --wait`
does not fail when a one-shot has already exited.
`compose_coves_appview_test.go` (also untagged) checks that
`coves-appview` and `coves-appview-postgres` are default-enabled, have
healthchecks, are not one-shots, and that the AppView depends on `plc`,
`jetstream`, `pds` and its Postgres.

### Checks on every event

- Every negative assertion ("nothing bridged") is paired with a positive
  control in the same window, never a bare sleep.
- Every create and update read from Jetstream has passed the relay's
  signature check and is validated against the vendored Coves lexicons.
- Any collection outside the `expectedCollections` allowlist in `helpers.go`
  fails the suite immediately, in any repo. Votes must never become records.

The allowlist does not know which repo a record came from. It fails closed
on a collection outside the list: a vote record written into the native repo
fails its own test and the sweep. It fails open on one inside it: an
`actor.profile` in the native repo passes, indistinguishable from one the
bridge wrote. Scoping the allowlist by repo class is tracked in
[FOLLOWUPS.md](FOLLOWUPS.md). Keep this in mind before extending the
native-PDS tests.

### Vendored lexicons

- `scripts/sync-lexicons.sh` copies the lexicons from a Coves checkout.
- `scripts/check-lexicons.sh` (`make check-lexicons`) verifies the committed
  manifest and byte-compares against the current Coves checkout. CI clones
  the Coves repository for this. Locally it uses `../coves` by default.

## Manual Jetstream check

The harness covers Jetstream automatically. For an ad-hoc check against a
dev bridge, point the bridge at internal/repo's test database and use the repo
tests to write commits (run these from the repo root):

```sh
make test-db-up      # test postgres on :5443
TEST_DB='postgres://tidepool_test:tidepool_test@localhost:5443/tidepool_test?sslmode=disable'

# the repo tests write to their package's own database (internal/testutil):
# TEST_DB's name, _p, and the FNV-1a hash of the package directory. The first
# test run creates it:
TIDEPOOL_TEST_DATABASE_URL="$TEST_DB" go test -tags nodynamic -run TestPutRecord -count=1 ./internal/repo/
REPO_DB=tidepool_test_p$(python3 -c 'import sys
h = 0x811c9dc5
for b in sys.argv[1].encode(): h = (h ^ b) * 0x01000193 % 2**32
print(f"{h:08x}")' "$PWD/internal/repo")

# serve the repo tests' database (leave running):
DATABASE_URL="${TEST_DB%/*}/$REPO_DB?sslmode=disable" make run

make jetstream-up    # Jetstream container → ws://host.docker.internal:8091

# watch Jetstream re-emit our records as JSON:
websocat 'ws://localhost:6018/subscribe?wantedCollections=social.coves.*'

# in another shell, generate commits (any repo test that writes):
TIDEPOOL_TEST_DATABASE_URL="$TEST_DB" go test -tags nodynamic -run TestPutRecord -count=1 ./internal/repo/
```

Each commit appears on the socket as JSON with the repo DID, collection,
rkey and record body. `make jetstream-down` stops it. Tests truncate the repo
tables when they start, so Jetstream cursors do not survive a rerun.
