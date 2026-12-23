# Tidepool

Tidepool is an open-source, two-way federation bridge between the threadiverse
and [Coves](https://coves.social), connecting
[ActivityPub](https://www.w3.org/TR/activitypub/) (FEP-1b12) and the
[atproto](https://atproto.com).

Inbound, Tidepool follows fediverse communities and serves them as a virtual
AT Protocol Personal Data Server (PDS) so the Coves AppView indexes them just
like native communities. Outbound, it consumes Jetstream so native Coves users
can post, comment, share images, and vote in bridged communities as
`@example@piefed.lemmy`. Tidepool is under active development.

Public communities created natively on Coves and hosted by the configured
Coves instance federate as followable ActivityPub Groups
(`!name@coves.social`) when `NATIVE_COMMUNITY_FEDERATION_ENABLED` is on. It
is off by default; with it off, native users reach the fediverse only
through bridged communities. See
[docs/PROTOCOL.md](docs/PROTOCOL.md#hosted-community-groups) for the
protocol and [docs/DEPLOY.md](docs/DEPLOY.md#native-community-federation)
to turn it on.

## Features

- **Virtual PDS for bridged communities** — Follows Lemmy, PieFed, PyLova, and
  Mbin communities (FEP-1b12 `Follow` / `Announce`), mints `did:plc` identities,
  materializes communities, profiles, posts, and comments as `social.coves.*`
  records, and serves `com.atproto.sync.*` (`subscribeRepos`, `getRepo`,
  `getBlob`, etc.) for relays and Jetstream.
- **Two-way native participation** — Consumes Jetstream so native Coves users
  can post, comment, embed images, edit, delete, and vote in bridged
  communities under a dedicated user origin (`AP_USER_ORIGIN`, e.g.,
  `coves.social`). Posts go through a community-signed acceptance engine.
- **Votes and aggregates** — Bridges fediverse votes as per-subject aggregates
  folded onto post and comment records (`bridgedStats`) and exposed via
  `social.coves.bridge.getVoteAggregates`, with optional origin-verified
  `social.coves.feed.vote` records (`BRIDGED_VOTE_RECORDS`).
- **Consent and moderation** — Enforces `#nobridge` / `#nobot` opt-outs on
  inbound actors and `social.coves.bridge.federation` opt-outs/erasures on
  native accounts. Propagates upstream removals, restores, thread locks, and
  bans, and follows Coves' signed `!takedown` label stream (`COVES_LABELER_DID`)
  to withhold bridged media, unfollow removed communities, and retract native
  deliveries.
- **Built-in DNS handle server** — Serves `_atproto` TXT records directly for
  bridged handles under `ap.<BRIDGE_HOSTNAME>` (`alice.lemmy.world.ap.tdpl.io`),
  with community-first naming and collision handling.


## How it works

```text
Threadiverse Peers                Tidepool                          AT Protocol / Coves
┌────────────────────┐  AP       ┌────────────────────────┐  sync  ┌───────────────────────┐
│ Lemmy / PieFed /   │◀─────────▶│ Inbox + AP User Origin │───────▶│ Internal Relay +      │
│ PyLova / Mbin      │ (signed)  │ Materializer + Virtual │        │ Jetstream*            │
└────────────────────┘           │ PDS + Acceptance +     │        └───────────┬───────────┘
                                 │ Outbound Queue + DNS   │                    │ JSON
                                 └───────────▲────────────┘                    ▼
                                             │ Jetstream           ┌───────────────────────┐
                                 ┌───────────┴────────────┐  JSON  │ Coves AppView         │
                                 │ Relay + Jetstream      │───────▶│ + PostgreSQL          │
                                 └────────────────────────┘        └───────────────────────┘
```

\* Tidepool's virtual PDS (`com.atproto.sync.*`) routes to Coves through a
self-hosted internal relay and Jetstream because Bluesky's public `bsky.network`
relay currently rate-limits PDS hosts (100-account cap and stream throttling).
See [docs/SELF_HOSTED_RELAY.md](docs/SELF_HOSTED_RELAY.md).

Bridged actors and native Coves users map cleanly across both protocols:

| Direction | From | To |
| --- | --- | --- |
| Inbound user | `@alice@lemmy.world` | `alice.lemmy.world.ap.tdpl.io` |
| Inbound community | `!technology@lemmy.world` | `technology.lemmy.world.ap.tdpl.io` |
| Outbound user (Coves handle) | `alice.coves.social` | `@alice@coves.social` |
| Outbound user (custom domain) | `bretton.dev` | `@bretton.dev@coves.social` |

A native user's fediverse address is fixed the first time they federate; a later
handle change updates their profile without changing their address. See
[docs/PLAN.md](docs/PLAN.md), [docs/PROTOCOL.md](docs/PROTOCOL.md), and
[docs/HANDLE_SCHEME.md](docs/HANDLE_SCHEME.md) for full details.

## Supported peers

| Peer | Status | Notes |
| --- | --- | --- |
| **Lemmy 0.19.20** | Full (default e2e lane) | Inbound and outbound covered end-to-end; outbound votes and author deletes unit-tested |
| **Lemmy 1.0.0-beta.3** | Partial (on-demand e2e lane) | Comments, votes, users, and moderation tested; open gaps on private communities, `#nobridge` in group descriptions, and post flairs |
| **PieFed 1.8.8** | Mostly full (on-demand e2e lane) | Posts, comments, votes (`community_vouched`), users, moderation, and outbound tested; open gap on null-author backfill |
| **PyLova 0.3.0** | Mostly full (on-demand e2e lane) | Comments, votes, users, moderation, and outbound tested; posts unit-tested |
| **Mbin 1.11.0** | Partial (on-demand https e2e lane) | Magazine listing, relayed `Announce`s, and outbound tested; local Person-signed bare activities dropped pending Q1 |
| **Mastodon** | Untested | Not a threadiverse group peer; not tested |
| **Hosted Groups** (Coves communities served as Groups) | Lemmy 0.19.20 and PieFed 1.8.8 tested end-to-end; Lemmy 1.0.0-beta.3 and Mbin 1.11.0 unit-tested | Behind `NATIVE_COMMUNITY_FEDERATION_ENABLED` (off by default) |

See [docs/PEER_SUPPORT.md](docs/PEER_SUPPORT.md) for the full cell-by-cell
conformance matrix, gap IDs, platform quirks, and documented non-fixes.

## Repositories

| Repository | Purpose |
| --- | --- |
| [coves](https://tangled.org/bretton.dev/coves) | Go AppView, `social.coves.*` lexicons|
| [coves-frontend](https://tangled.org/bretton.dev/coves-frontend) | SvelteKit web client |
| [coves-mobile](https://tangled.org/bretton.dev/coves-mobile) | Flutter mobile client |
| **tidepool** (this repository) | ActivityPub ↔ atproto federation bridge |

Tidepool source is hosted on [Tangled](https://tangled.org/bretton.dev/tidepool)
and mirrored on [GitHub](https://github.com/BrettM86/tidepool).

## Repository layout

| Path | Contents |
| --- | --- |
| `cmd/tidepool/` | Bridge server entrypoint and CLI subcommands (`migrate`, `rotate-kek`, `migrate-blobs`, `reseed-counts`) |
| `internal/ap/`, `internal/apobject/` | ActivityPub vocabulary, HTTP signature verification, SSRF-guarded client, and outbound object rendering |
| `internal/ingest/`, `internal/materialize/` | Inbox queue, FEP-1b12 dispatcher, backfills, instance listing, consent enforcement, and `social.coves.*` record materializer |
| `internal/repo/`, `internal/sync/`, `internal/blobstore/` | Virtual PDS MST commits, CAR/firehose serving (`subscribeRepos`), Postgres/S3 blob storage, and blob withholding |
| `internal/identity/`, `internal/dns/`, `internal/handlemigration/` | `did:plc` minter, KEK key sealing, built-in `_atproto` DNS server, and handle rename runner |
| `internal/consume/`, `internal/accept/`, `internal/outbound/`, `internal/personas/` | Jetstream consumer, community acceptance engine, delivery queue/workers, and native user AP origin |
| `internal/votes/`, `internal/labels/`, `internal/store/`, `internal/db/` | Vote aggregates and records, Coves label consumer, PostgreSQL stores, and Goose migrations |
| `lexicons/` | Vendored `social.coves.*` schemas (synced from Coves) and Tidepool-owned `social.coves.bridge.*` schemas |
| `tests/e2e/`, `e2e/` | Multi-peer end-to-end test suite and Docker Compose peer fixtures |
| `docs/`, `scripts/` | Architecture, protocol contracts, configuration, runbooks, lexicon sync, and backup/restore scripts |

## Getting started

> **Warning: Please do not run Tidepool in production against public AT Protocol relays or `plc.directory` alongside the main bridge.**
> Because Tidepool writes `social.coves.*` records directly to the AT Protocol firehose and the Coves AppView indexes records from the firehose, running a second live instance for the same fediverse communities will mint duplicate `did:plc` identities and duplicate Coves communities, posts, and comments. Keep development and testing on the local stack (`make dev-up`, `make plc-up`, and `make e2e`), which stays isolated from public PLC, relays, and live fediverse instances.
>
> If you wish to add a federated instance or community to the main bridge, see [communities.yaml](communities.yaml) and [submit a request on the Tangled issue tracker](https://tangled.org/bretton.dev/tidepool/issues).

### Prerequisites

- Git, Make, Docker, and the Go toolchain specified in [go.mod](go.mod)
- `goose` CLI (only needed for manual `make db-migrate` / `make db-migrate-down`)

### Run the tests

`make test` starts local test Postgres (`localhost:5443`) and test MinIO
(`127.0.0.1:9010`) automatically, applies migrations in-process, and runs the
suite with `-tags nodynamic`:

```sh
git clone https://tangled.org/bretton.dev/tidepool
cd tidepool
make test
```

Identity-minting tests need a local PLC directory (`make plc-up`, port `3002`;
the first run compiles `did-method-plc`). They refuse non-loopback directories so
tests never touch public `plc.directory`.

### Run locally

Start the dev Postgres (`localhost:5442`) and run the bridge (migrations apply
automatically in development):

```sh
make dev-up
make run
```

To try the built-in DNS server locally (dev handle zone `ap.localhost`), pick a
free port:

```sh
DNS_LISTEN=127.0.0.1:5300 DNS_PUBLIC_IPV4=127.0.0.1 make run
dig @127.0.0.1 -p 5300 TXT _atproto.<name>.<instance>.ap.localhost
```

Tests require `-tags nodynamic` (passed automatically by the
[Makefile](Makefile)): they encode AVIF fixtures with `gen2brain/avif`, which
would otherwise load a system `libavif`, and they refuse to run if it does. The
server decodes AVIF with its own embedded WASM build and does not need the tag.

### Common commands

Run `make help` for the full list.

| Command | Purpose |
| --- | --- |
| `make dev-up` / `make dev-down` | Start or stop local dev Postgres (and optional PLC / Jetstream) |
| `make run` / `make build` | Run or build `./tidepool` with `-tags nodynamic` |
| `make test` | Start test Postgres + MinIO and run unit/integration tests |
| `make lint` | Format check (`fmt-check`) and pinned `golangci-lint` |
| `make check-lexicons` | Verify vendored lexicons match `lexicons/MANIFEST.sha256` (and `../coves` when present) |
| `make e2e` | Build and run the full Docker Compose e2e suite (default `PEER=lemmy019`) |

### End-to-end tests

The e2e harness runs Tidepool in an isolated Docker Compose stack alongside a
real fediverse peer, local PLC directory, indigo relay, reference PDS,
Jetstream, and Coves AppView. Peers sit on an internal network with no route
out, so nothing contacts public PLC, relays, or live instances. The AppView
builds from `../coves` (override with `COVES_SOURCE`).

```sh
make e2e        # build + start stack, run tests/e2e, tear down
make e2e-up     # start stack and leave running (iterate with make e2e-test)
make e2e-test   # run the suite against the running stack
make e2e-logs   # tail stack logs
make e2e-down   # tear down stack and remove volumes
```

Select another peer lane on demand with `PEER=lemmy10`, `PEER=piefed`,
`PEER=pylova`, or `PEER=mbin` (for example, `PEER=piefed make e2e`). See
[docs/E2E.md](docs/E2E.md) for stack details, build times, and lane coverage.

## Self-hosting and documentation

See the [changelog](CHANGELOG.md) and [release guide](RELEASING.md) for
bridge milestones and upgrade notes.

Production deploys via [docker-compose.prod.yml](docker-compose.prod.yml) and an
`.env` derived from [.env.prod.example](.env.prod.example), with a declarative
follow list ([communities.yaml](communities.yaml)) and a self-hosted relay and
Jetstream.

Browse the full [documentation index](docs/README.md), including:

- [Architecture and decisions](docs/PLAN.md) — system design and numbered architectural decisions
- [Protocol surfaces](docs/PROTOCOL.md) — ActivityPub/sync endpoints, consent policy, rate limits, votes, outbound federation, and takedown labels
- [Handle scheme and DNS](docs/HANDLE_SCHEME.md) — bridged handles, built-in DNS, origin fields, and handle migrations
- [Peer support matrix](docs/PEER_SUPPORT.md) — full multi-peer conformance table and platform notes
- [Configuration](docs/CONFIGURATION.md) — every environment variable and production safety rule
- [Admin API](docs/ADMIN_API.md) — operator routes, repair tools, and `communities.yaml`
- [Production deployment](docs/DEPLOY.md) — runbook, Caddy routing, staged rollout, rollback, `BRIDGE_KEK` rotation, S3 blobs, and backups
- [Self-hosted relay](docs/SELF_HOSTED_RELAY.md) — relay and Jetstream ingest setup

## Contributing, community, and security

- **Contributing**: Read [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request.
- **Issues**: Report bugs or propose changes on the [Tangled issue tracker](https://tangled.org/bretton.dev/tidepool/issues).
- **Community**: Questions, feedback, and meta discussion happen in [c/coves](https://coves.social/c/coves).
- **Security**: Report suspected vulnerabilities privately using [SECURITY.md](SECURITY.md) — do not open public issues for security bugs.

## License

Tidepool is licensed under the GNU Affero General Public License, version 3
([AGPL-3.0](LICENSE)), the same license as [Coves](https://tangled.org/bretton.dev/coves).
