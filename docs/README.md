# Documentation

Implementation notes, protocol contracts, and operator runbooks for Tidepool.
Each doc holds what the code cannot tell you: invariants, design decisions,
wire contracts, and procedures. If the code and a doc disagree, the code is
right and the doc needs fixing.

Start with the [project README](../README.md) and
[CONTRIBUTING.md](../CONTRIBUTING.md).

## Architecture and protocol

- [PLAN.md](PLAN.md): architecture diagrams and numbered design decisions.
- [PROTOCOL.md](PROTOCOL.md): ActivityPub inbox/user-origin surfaces, consent
  rules (`#nobridge`/`#nobot`), sync firehose, rate limits, vote aggregates and
  vote records, outbound federation, and Coves takedown labels.
- [HANDLE_SCHEME.md](HANDLE_SCHEME.md): bridged atproto handle naming under
  `ap.<BRIDGE_HOSTNAME>`, built-in DNS serving, origin profile fields, native
  fediverse addresses, and the handle rename job.
- [PEER_SUPPORT.md](PEER_SUPPORT.md): full multi-peer support matrix (Lemmy
  0.19, Lemmy 1.0 beta, PieFed, PyLova, Mbin, Mastodon), open gap IDs,
  platform-specific behaviour, and documented non-fixes.
- [Vendored lexicons](../lexicons/README.md): synced `social.coves.*` schemas,
  Tidepool-owned `social.coves.bridge.*` lexicons, and bridge record conventions.

## Operating

- [DEPLOY.md](DEPLOY.md): production runbook, including outbound flag topology,
  Caddy routing, staged rollout, rollback, `BRIDGE_KEK` rotation, S3 blob
  storage, and backups.
- [CONFIGURATION.md](CONFIGURATION.md): every environment variable, default,
  and production safety rule.
- [ADMIN_API.md](ADMIN_API.md): `/admin` routes, repair tools, and the
  declarative follow list ([communities.yaml](../communities.yaml)).
- [SELF_HOSTED_RELAY.md](SELF_HOSTED_RELAY.md): self-hosted indigo relay and
  Jetstream ingest path.

## Testing and backlog

- [E2E.md](E2E.md): isolated Docker Compose e2e harness, peer lanes, and
  scenario coverage.
- [FOLLOWUPS.md](FOLLOWUPS.md): known open work, accepted limits, and
  operational caveats.
- [SECURITY.md](../SECURITY.md): reporting a vulnerability.
