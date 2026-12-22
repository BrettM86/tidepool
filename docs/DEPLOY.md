# Deploying Tidepool v2

The production runbook for outbound federation: native Coves users posting,
commenting and voting into bridged Lemmy communities. It runs on top of the
inbound bridge. The outbound path is fully built (Jetstream consumer, delivery
workers, acceptance engine, moderation, erasure) and is gated by
`CONSUMER_ENABLED` and `OUTBOUND_WORKERS`.

Communities created natively on Coves do not federate yet. That is planned
work ("Scope B"); nothing in this runbook turns it on.

This document describes only what is in the code. Where a lever does not
exist, [Not implemented](#6-not-implemented) says so. Claims cite the file and
symbol they come from; if you change the code, change the citation.

Related: [`SELF_HOSTED_RELAY.md`](SELF_HOSTED_RELAY.md) (relay and Jetstream
ingest), [`CONFIGURATION.md`](CONFIGURATION.md) (every config
variable), [`ADMIN_API.md`](ADMIN_API.md) (every admin route).

---

## 1. Read this before deploying HEAD

A HEAD deploy onto a pre-v2 `/opt/tidepool/.env` does not start. It exits in
`config.Load` with:

```
config: AP_USER_ORIGIN is required in production
```

`AP_USER_ORIGIN` is read through `stringVar`, which uses a dev default in
development and returns an error in production (`internal/config/config.go`).
The pre-v2 env file has no such variable.

Do not fix this by adding a default. The origin is baked into every
`actor_id` this deployment mints, and serving derives every URL from the
stored `actor_id`, never from config (`internal/personas/serving.go`). A wrong
value cannot be repaired by restarting: it leaves federated identities
pointing at the wrong place permanently. Boot also refuses an origin that:

- is not `https` in production;
- has a host equal to `BRIDGE_HOSTNAME` or a subdomain of it, which would
  shadow the bridged-handle namespace;
- has a path, query, fragment or userinfo (`personas.CanonicalizeOrigin`,
  `internal/personas/origin.go`). `https://coves.social/` has the path `/`
  and fails boot. Write it with no trailing slash.

`docker-compose.prod.yml` interpolates `${AP_USER_ORIGIN:?…}`, so an unset or
empty value fails at `docker compose` time, before any container starts. The
compose file has no default on purpose: a fork of it with a default would mint
permanent identities under someone else's domain.

### Minimum `.env` delta

Every other v2 variable has a safe default. See `.env.prod.example` for the
full annotated set.

```sh
# required; the rest of the v2 knobs default safely
AP_USER_ORIGIN=https://coves.social
```

### Deploy command

**Plan for downtime.** Compose can remove the old container before migration
finishes. `service_completed_successfully` gates only the replacement's
start. A failed migration can leave the bridge offline. Production never
migrates on server start; outside Compose, run `tidepool migrate` first.

Before upgrading, check the migration notes, backup and [image rollback](#image-rollback)
requirements. Record the running container's image ID and revision (older
images may lack the label). Keep the image locally; do not prune it.

```sh
docker inspect -f '{{.Image}} {{index .Config.Labels "org.opencontainers.image.revision"}}' tidepool-prod
```

Serialize builds and deploys. Always name the service. Never run a bare `up -d`:

```sh
cd /opt/tidepool && git pull --ff-only && bash scripts/build-prod.sh &&
  docker compose -f docker-compose.prod.yml up -d --no-build tidepool
```

The script builds a Git archive of HEAD, not the working directory, and
checks that `tidepool:<full Git SHA>` and `tidepool:prod` identify the same
local image and revision. Rebuilding the same revision can replace both tags.
Compose neither builds nor pulls the bridge or migration image. Do not override
the pull policy. For config-only recreates below, check that `docker image
inspect -f '{{.Id}}' tidepool:prod` still matches the running image ID first:
even a failed deploy can leave the alias pointing at a new build.

Confirm `running healthy` and match the container's image ID and revision
to the build output before treating the revision as live:

```sh
docker inspect -f '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}} {{.Image}} {{index .Config.Labels "org.opencontainers.image.revision"}}' tidepool-prod
```

Confirm the boot got past config:

```sh
docker logs --tail 50 tidepool-prod | grep -E 'listening|config:'
curl -sf localhost:8091/xrpc/_health
```

### Image rollback

On failure, check `docker compose -f docker-compose.prod.yml ps -a`,
`docker logs tidepool-prod-migrate` and the health endpoint. Do not assume
the old server is still running. Check which migrations committed and whether
a non-transactional file partially applied (see [085–114](#migrations-085-to-114)).
Prefer fixing forward and retrying the targeted `up` with the corrected image
or configuration. For federation incidents use [outbound controls](#outbound-rollback)
or [native community controls](#native-community-rollback) first.

Only revert an image if the old migrator and server support the actual schema,
current Compose file, `.env`, blob storage mode and queued federation work.
An image change cannot undo deliveries, minted identities or database writes.
If compatibility is unknown, stop and escalate. Do not run down migrations.

From `/opt/tidepool`, set `PREVIOUS_IMAGE_ID` to the recorded `sha256:…` ID,
not a mutable tag. Reuse the local image without pulling or rebuilding:

```sh
docker image tag "${PREVIOUS_IMAGE_ID:?set the recorded image ID}" tidepool:prod &&
  docker compose -f docker-compose.prod.yml up -d --no-build tidepool
```

Repeat the [deploy checks](#deploy-command) against the recorded ID and revision.

---

## 2. The v2 flag topology

All of v2 is off by default and turns on in this order. Config is read once,
in `run()` (`cmd/tidepool/main.go`), and there is no reload signal. Changing
any value means editing `.env` and recreating the service.

```
CONSUMER_ENABLED=false                    ← default: nothing v2 runs.
        │
        │  true: the Jetstream consumer dials JETSTREAM_URL (required when on).
        │      The enqueuer persists outbound intent; the acceptance engine
        │      admits postv2 and writes community-signed acceptances; opt-out
        │      deleteRemote and confirmed account deletions purge at peers.
        │      /admin/admissions* and /admin/actors/purge start working.
        ▼
OUTBOUND_WORKERS=0                        ← intent accumulates, nothing is POSTed.
        │
        │  >0: delivery workers drain the queue onto the wire.
        ▼
OUTBOUND_DISABLED / _ACTORS / OUTBOUND_DRY_RUN
                                          ← per-scope parking, checked per delivery.
```

Operators most often get these points wrong:

**There is no `OUTBOUND_ENABLED`.** Delivery runs only when
`OUTBOUND_WORKERS > 0` and `CONSUMER_ENABLED=true`. `outbound.NewWorker` is
called only inside `if cfg.OutboundWorkers > 0` in `startConsumer`, and
`startConsumer` runs only under `if cfg.ConsumerEnabled` (`cmd/tidepool/main.go`).
`OUTBOUND_WORKERS` defaults to 0 and is read with `intVarNonNegative`, so 0 is
a legal value.

**Consumer on with workers at 0 is a staging step.** With the consumer
running, the enqueuer writes `outbound_activities` and `outbound_deliveries`
inside the consumer's gate transaction, so no intent past the gate is dropped.
Raising `OUTBOUND_WORKERS` later drains everything that accumulated, at once.
Plan for that burst.

**A kill switch parks deliveries and costs no retries.** A blocked delivery
stays `pending` and resumes when the switch clears. `park` never poisons and
never cancels (`internal/outbound/worker.go`, `internal/outbound/switches.go`).
`OUTBOUND_DRY_RUN` parks the same way, before any signing or POST.

Why it costs no retries: `ClaimNext` increments `attempts` on every claim
(`internal/store/outbound_deliveries.go`). `park` and `parkCausal` settle
through `ReleaseParked`, which differs from `Release` only by setting
`attempts = GREATEST(attempts - 1, 0)` under the same claim fence. A
claim-and-park cycle leaves `attempts` unchanged. An hour-long global kill
switch spends nothing, and the first failure after it clears is a retry, not a
poison. `DefaultMaxDeliveryAttempts = 8` counts only attempts a delivery
actually made.

⚠️ **A held switch is a continuous write load.** The worker re-claims and
re-parks each parked ordering-key head every `parkDelay` (5 seconds). That is
one claim plus one `UPDATE` per parked head every 5 seconds, for as long as the
switch is held. This is why [outbound rollback](#outbound-rollback) prefers `OUTBOUND_WORKERS=0`
for stopping everything. The reason is cost, not safety.

`POST /admin/outbound/redrive` repairs poisoned deliveries, not parked ones.
`RedrivePoisoned` matches only `state = 'poisoned'` and resets those rows to
`pending` with `attempts = 0`. A parked delivery is already `pending`, so a
redrive does not reach it and it does not need one.

The scoped switches match as below. `OUTBOUND_DISABLED_ACTORS` is read from
the environment (`internal/config/config.go`, `parseSet`). The host and
community sets are read from `communities.yaml` (`ingest.ParseFollowList`) at
boot and at each sweep. A file that fails to parse after a good boot keeps the
last good sets.

| Switch | Matching |
|---|---|
| `outbound_disabled_hosts` in `communities.yaml` | inbox host, lowercased on load and compared case-insensitively, so case mistakes still block |
| `outbound_disabled_communities` in `communities.yaml` | community ActivityPub id, such as `https://lemmy.world/c/comicstrips`. Exact and case-sensitive, compared against the delivery's ordering key |
| `OUTBOUND_DISABLED_ACTORS` | actor DID, exact and case-sensitive |
| `outbound_disabled_communities`, hosted Group rows | the Group's actor id, `https://coves.social/ap/actor/<community DID>`, compared against the row's `kill_switch_community`, not its ordering key (`<Group actor id> <inbox>`) |

**Moderation exception.** An actor switch never stops that actor's
moderation work in a hosted Group. A moderation Announce (a removal,
restore, ban, unban or roster change) whose moderator is blocked only by
`OUTBOUND_DISABLED_ACTORS` goes out as the service Person
`@moderation@coves.social` instead. An admin actor cancel
(`POST /admin/outbound/cancel {"actor"}`) of a moderator while no service
Person exists parks that moderator's moderation Announces as
`awaiting_service_person` until `@moderation` exists. Host, community and
global switches still park moderation Announces.

None of these has an allowlist form. See [Staged rollout](#5-staged-rollout)
for how that shapes a canary.

**Every switch, including `OUTBOUND_DISABLED` and `OUTBOUND_DRY_RUN`, does
nothing while `OUTBOUND_WORKERS=0`.** `run()` builds `ConfigSwitches` through
`newOutboundSwitches` whenever the bridge starts, before the consumer, but only
the delivery worker reads a switch, so with no worker no switch does anything.
Setting `OUTBOUND_DISABLED=true` with workers at 0 adds no protection. It is
also why `OUTBOUND_WORKERS=0` costs nothing: no worker exists to claim, park or
write. With `FOLLOW_LIST_PATH` set, `newOutboundSwitches` parses
`communities.yaml` at boot, and a file that fails to parse stops boot, even
with workers at 0. The host and community sets come from that file and reload
at each sweep. A file that breaks after a good boot keeps the last good sets.

### Confirming a switch engaged

`internal/outbound/metrics.go` publishes five counters on `/admin/metrics`:

| Metric | Increments when |
|---|---|
| `tidepool_outbound_delivered` | a delivery reached the peer, including Lemmy's duplicate acknowledgement |
| `tidepool_outbound_poisoned` | a delivery hit a terminal failure |
| `tidepool_outbound_cancelled` | the worker cancelled a claimed delivery because of consent state (its only increment site) |
| `tidepool_outbound_parked` | a kill switch, dry run, causal wait, or media wait deferred a delivery |
| `tidepool_outbound_media_budget_exhausted` | the media gate delivered a Create/Update with an image the Coves proxy still did not serve after the 2-minute wait budget |

`tidepool_outbound_parked` is the only positive sign that a kill switch
engaged. `by_state` reads `pending` for a parked delivery and for one waiting
its turn, so the queue view cannot tell them apart. Read the counter as a rate.
It climbs steadily while a switch is held because each head is re-parked every
5 seconds. That climb is write load, not retries.

Two caveats:

- `parkCausal` also increments `parked`. A nonzero `parked` with no switch set
  means causal waits.
- The media gate increments `parked` too. Before the first delivery of a
  Create or Update carrying image URLs under `COVES_MEDIA_BASE_URL`, the worker
  HEADs each URL (redirects are not followed). While any answers non-2xx, the
  delivery is parked with `last_error_class = 'media_pending'` and probed again
  every 10 seconds. After 2 minutes from the delivery's creation it is
  delivered anyway and `media_budget_exhausted` counts it. A rising
  `media_budget_exhausted` means the AppView is slow to index blobs or the
  proxy is down.
- `cancelled` rises on its own during rollout. The worker cancels a claimed
  delivery when the actor is disabled, delivery-paused or opted out
  (`consentBlocked` in `internal/outbound/worker.go`). `POST
  /admin/outbound/cancel` does not touch this counter; its effect shows only in
  `by_state`.

---

## 3. The admin surface at incident time

The full route table with request bodies is in
[ADMIN_API.md](ADMIN_API.md). Every route requires
`Authorization: Bearer $ADMIN_TOKEN` (`Admin.Routes` in
`internal/ingest/follow.go`, `Admin.Routes` in `internal/accept/admin.go`).
Production publishes `127.0.0.1:8091` on the host, so run admin calls there.
The Coves Caddy answers 404 for `/admin*` on every public Tidepool hostname
(`tidepool_no_public_admin` in the Coves `Caddyfile`).

Responses that look like faults but are not:

**`POST /admin/communities/reconcile` returns 501 when `FOLLOW_LIST_PATH` is
unset.** The follow reconciler exists only when the path is configured.
Production sets `FOLLOW_LIST_PATH=/repo/communities.yaml`, so a 501 there means
the environment changed.

**`/admin/admissions` and `/admin/admissions/readmit` return 404 when the
consumer is off.** They are registered inside the `if cfg.ConsumerEnabled`
block because a forced re-admit needs the acceptance engine. Every other
`/admin` route is registered regardless.

**`POST /admin/actors/purge` returns 501 when the consumer is off.** The
purger is created by `startConsumer`.

**`POST /admin/outbound/redrive` refuses an unscoped redrive.** With no
`activity`, no `community` and no explicit `{"all":true}`, it returns 400, so a
malformed body cannot replay every poisoned delivery at once.
`POST /admin/outbound/cancel` requires exactly one of `actor` or `community`.

**`GET /admin/outbound` answers with the consumer off.** The deliveries store
is wired unconditionally, so an empty `by_state` map is the real queue state.

**`GET /admin/outbound` returns only `by_state` counts.** It returns no rows,
ids or reasons (`handleOutboundInspect`). No admin route exposes
`last_error_class` or `response_excerpt`, so diagnosing a poisoned delivery
means psql on the host. The query is in [Step 3](#step-3-widen).

```sh
T="Authorization: Bearer $ADMIN_TOKEN"
curl -s -H "$T" localhost:8091/admin/outbound            # queue depth by state
curl -s -H "$T" localhost:8091/admin/divergence          # one sweep, synchronously
curl -s -H "$T" localhost:8091/admin/metrics             # tidepool_* expvars
curl -s -H "$T" 'localhost:8091/admin/admissions?status=rejected'
```

### Purging a native actor (spammer)

`POST /admin/actors/purge` (`internal/ingest/admin_actor_purge.go`):

- sends `Delete{Person, removeData:true}` for the Coves user's persona to every
  inbox that received its content;
- undoes its standing votes;
- tombstones the actor. The actor document answers 410 from then on, and the
  actor can never be re-enabled.

⚠️ **This is irreversible.** Peers that honour the Delete drop the content and
cannot restore it. A disabled or paused actor still gets the Delete delivered.

The body is `{"did":"did:...","dryRun":true|false}`; `dryRun` is required.
The route answers 404 if no native actor has that DID, 422 for a community
(`group`) actor, and 501 when the consumer is off. Removing the content on the
Coves side is a separate step (`social.coves.moderation.removeContent`).

Use `scripts/purge-actor.sh` on the host. It is in `/opt/tidepool/scripts`
once you have pulled the deploy that added it; otherwise `scp` it to the host
and `ssh` in. It reads `ADMIN_TOKEN` from `/opt/tidepool/.env` (override with
`COMPOSE_DIR`) and never echoes it or puts it in argv. Run the dry run first,
check `inboxes` and `standingVotes` in the answer, then execute:

```sh
/opt/tidepool/scripts/purge-actor.sh did:plc:...            # dry run: changes nothing
/opt/tidepool/scripts/purge-actor.sh did:plc:... --execute  # the purge
```

A real run pauses and disables the actor before it reads the purge targets.
Content admitted while the purge prepares is therefore not delivered after the
Delete; retractions still go out. The `inboxes` and `standingVotes` counts in a
real run's answer are that pre-purge snapshot. The response deadline is
extended to 10 minutes for large purges.

The log line WARN `purge committed with no federation preference to mark` is
expected on an operator purge, because the user never wrote a deleteRemote
preference.

A failed or interrupted run is safe to repeat; the purge is idempotent. Run
one purge per actor at a time: two simultaneous runs can each send an Undo for
the same standing vote. A sequential rerun is safe.

---

## 4. coves.social Caddy (a Coves-repo change)

This repository has no Caddyfile. TLS for `tdpl.io` and `coves.social`
terminates in the Coves Caddy (`coves-prod-caddy`), which reaches this stack
over the shared external `coves-prod-network`. The routes below live in the
Coves repo's `Caddyfile` and deploy from the Coves side.

Production Caddy serves these routes today, and production runs with
`CONSUMER_ENABLED=true`. The steps in this section and in section 5 are for a
fresh deploy or a re-rollout. After a Caddy change, check that the running
Caddy has the routes with the `grep` in the inode section below.

### Why Caddy routes these paths

`AP_USER_ORIGIN=https://coves.social` puts native users' ActivityPub surface
on the Coves hostname, served by Tidepool. Tidepool's Host router sends
`Host: coves.social` to the persona surface and `tdpl.io` to the bridge, and
answers 421 for an unrecognized Host (`internal/personas/hostrouter.go`).
Caddy must send the ActivityPub paths on `coves.social` to Tidepool. Without
them, `GET /.well-known/webfinger` returns a 404 from the static
`/.well-known/*` file server, and `/nodeinfo/2.0` and `/ap/*` go to the web
stack.

The apex needs an `Accept`-based split, and only the edge can do it. Tidepool
does no content negotiation (`handleInstanceActor` in
`internal/personas/instance.go`): a peer sending `ld+json`, `activity+json` or
no `Accept` header must get the instance actor. Peers fetch `GET /` to find
the instance actor; browsers fetch `GET /` to get the web app.

### ⚠️ The Caddyfile inode trap

**Edit the Caddyfile in place. Never replace the file.** The production Caddy
bind-mounts the Caddyfile as a single file, and Docker pins a single-file mount
to the inode present when the container started. Anything that replaces the
file (`git checkout`, `mv`, `sed -i`, most editors' atomic save, `scp` of a new
file) leaves the container serving the old contents while `cat` on the host
shows the new ones. This has happened on this project before, and it is why
Tidepool's own `communities.yaml` is a directory mount
(`docker-compose.prod.yml`).

Safe edits: `nano`, `vim` with `backupcopy=yes`, `cat > file`, `tee`. After
any edit, confirm the container sees it, then validate and reload:

```sh
docker exec coves-prod-caddy cat /etc/caddy/Caddyfile | grep -c '/ap/'
docker exec coves-prod-caddy caddy validate --config /etc/caddy/Caddyfile \
  --adapter caddyfile
docker exec coves-prod-caddy caddy reload --config /etc/caddy/Caddyfile \
  --adapter caddyfile
```

If the container's copy does not show your change, the inode moved. Recreate
the Caddy container from `/opt/coves`:
`docker compose -f docker-compose.prod.yml up -d --force-recreate caddy`.

### The routes

All of these sit inside the one existing `coves.social { … }` site block. Do
not add a second block for the same hostname. `handle` blocks with a single
path are sorted by specificity, so `/.well-known/webfinger` wins over the
`/.well-known/*` static block.

```caddyfile
coves.social {
    # No `header_up Host` on these proxies. Caddy forwards the original Host by
    # default, and Tidepool's Host router needs it. Rewriting Host to the
    # upstream address makes every one of these requests return 421.
    handle /.well-known/webfinger {
        reverse_proxy tidepool:80 {
            header_up X-Real-IP {remote_host}
        }
    }
    handle /.well-known/nodeinfo {
        reverse_proxy tidepool:80 {
            header_up X-Real-IP {remote_host}
        }
    }
    handle /nodeinfo/2.0 {
        reverse_proxy tidepool:80 {
            header_up X-Real-IP {remote_host}
        }
    }
    # /ap/actor/{did}, /ap/actor/{did}/outbox, /ap/object/*, /ap/activity/*,
    # and POST /ap/inbox (the shared inbox for this origin).
    handle /ap/* {
        reverse_proxy tidepool:80 {
            header_up X-Real-IP {remote_host}
        }
    }

    # Apex. `handle /` matches only the bare "/". Requests that explicitly
    # accept text/html go to the web app; everything else, including a request
    # with no Accept header, goes to Tidepool's instance actor. A positive
    # match on the ActivityPub types cannot catch the no-Accept case.
    handle / {
        @html header Accept *text/html*
        # Same upstream options as the frontend catch-all in the block.
        reverse_proxy @html coves-prod-frontend:3000 {
            header_up X-Real-IP {remote_host}
            header_up X-Forwarded-For {remote_host}
            header_up X-Forwarded-Proto {scheme}
            header_up X-Forwarded-Host {host}
        }
        reverse_proxy tidepool:80 {
            header_up X-Real-IP {remote_host}
        }
    }

    # … /.well-known/* static, /img/* redirect, @appview allowlist,
    #   frontend catch-all, headers, CSP, encode …
}
```

One visible consequence: a bare `curl https://coves.social/` (which sends
`Accept: */*`) gets the instance actor JSON. Browsers always send `text/html`
and are unaffected.

### Verify from outside

```sh
# instance actor (Application), not the web app
curl -s -H 'Accept: application/activity+json' https://coves.social/ | jq '.type,.id'
# expect: "Application"  "https://coves.social/"

# the ActivityStreams ld+json spelling must reach the same document
curl -s -H 'Accept: application/ld+json; profile="https://www.w3.org/ns/activitystreams"' \
  https://coves.social/ | jq '.type'

# a browser must still get the web app
curl -sI -H 'Accept: text/html' https://coves.social/ | head -1

# a peer sending no Accept header must still get the instance actor
curl -s -H 'Accept:' https://coves.social/ | jq '.type'
# expect: "Application"

curl -s 'https://coves.social/.well-known/webfinger?resource=acct:alice@coves.social' | jq .
curl -s https://coves.social/.well-known/nodeinfo | jq .
curl -s https://coves.social/nodeinfo/2.0 | jq '.software.name'   # "coves"
```

A 421 from any of these means something rewrote the `Host` header. A 404 on
webfinger for a user who has never federated is correct: actors are minted on
their first federating interaction.

### Unchanged by v2

`tdpl.io`, the per-instance wildcard blocks and the on-demand catch-all. The
`on_demand_tls ask` gate still points at
`http://tidepool:80/.well-known/tidepool-tls-ask`. That URL names the
container, so the request arrives with `Host: tidepool`, which the host router
recognizes as neither surface. The gate works only because the router serves
`identity.TLSAskPath` regardless of Host (`HostAgnosticPaths` in
`internal/personas/hostrouter.go`). If that exemption is removed, the gate
returns 421 and Caddy denies every new handle certificate and renewal.

---

## 5. Staged rollout

Each step is a separate `.env` edit plus
`docker compose -f docker-compose.prod.yml up -d tidepool`, because config is
read once at boot.

### Step 0: Caddy first

Do [section 4](#4-covessocial-caddy-a-coves-repo-change) before enabling the
consumer. When a native actor federates, Lemmy fetches its webfinger, its actor
document and the origin apex, all on `coves.social`. If Caddy does not yet
route those to Tidepool, Lemmy gets the web app or a 404 and caches the
failure.

### Image proxy

With the consumer on, Tidepool refuses to boot without `COVES_MEDIA_BASE_URL`.
`docker-compose.prod.yml` defaults it to `https://img.coves.social`, the Coves
AppView's `IMAGE_PROXY_BASE_URL`; set it in `.env` only to point elsewhere.
Before the first native image post federates, check that the proxy answers
`HEAD` through Cloudflare with an image type, because Lemmy and PieFed classify
a post from that one response:

```sh
curl -sI https://img.coves.social/img/content_full/plain/<did>/<cid> | grep -iE '^(HTTP|content-type)'
```

For native avatars, use a public Coves profile with a picture. Check that
the Person returns an `Image` and its URL serves nonempty image bytes through
the public proxy. Use the user's DID in place of `<did>`:

```sh
avatar=$(curl -fsS -H 'Accept: application/activity+json' 'https://coves.social/ap/actor/<did>' | jq -er '.icon | select(.type == "Image") | .url') &&
  curl -fsSL -o /dev/null -w '%{http_code} %{content_type} %{size_download}\n' "$avatar"
```

### Step 1: consumer on, delivery off

```
CONSUMER_ENABLED=true
OUTBOUND_WORKERS=0
```

Nothing reaches any peer. Watch for a day:

```sh
curl -s -H "$T" localhost:8091/admin/metrics | jq '{
  cursor_age: .tidepool_consumer_cursor_age_seconds,
  last_event_age: .tidepool_consumer_last_event_age_seconds,
  connected: .tidepool_consumer_connected,
  dead_letters: .tidepool_consumer_dead_letters,
  reconnects: .tidepool_consumer_reconnects
}'
curl -s -H "$T" localhost:8091/admin/outbound          # intent accumulating
curl -s -H "$T" 'localhost:8091/admin/admissions?status=rejected' | jq
```

`tidepool_consumer_cursor_age_seconds` and
`tidepool_consumer_last_event_age_seconds` show a stalled consumer. When the
consumer stalls, the process stays up and the healthcheck stays green while
events stop arriving. A climbing `tidepool_consumer_dead_letters` means events
are failing and waiting for the dead-letter redriver; they are not lost.

How to read these keys:

- The `tidepool_consumer_*` gauges exist only while the consumer runs.
  `consume.PublishMetrics` is called inside `startConsumer`. Missing gauges
  mean the consumer is off. The exception is
  `tidepool_consumer_unclaimed_skips`, which is registered at startup and is
  always present.
- `tidepool_consumer_dead_letters: -1` means the dead-letter table could not
  be read (`deadLetterDepthUnavailable` in `internal/consume/metrics.go`). It is
  not a count.
- The `tidepool_divergence_*` gauges are registered at package init, so they
  are always present. They read `-1` (`divergenceUnswept` in
  `internal/ingest/divergence.go`) until the startup sweep completes, and for
  any class a failed sweep never wrote. `-1` means never measured; `0` means
  measured and nothing diverging. Do not alert on both as healthy.
- The four `tidepool_outbound_*` counters are registered at package init and
  stay at 0 while `OUTBOUND_WORKERS=0`. All four at 0 is correct at this step.

Check the rejections before letting anything out. A misconfigured
`ADMISSION_MAX_PER_AUTHOR_PER_COMMUNITY` (default 50), a stale community
mapping, or an unexpected consent state all show up here as `decisionCode`s
while nothing has reached a peer.

Translation happens at enqueue time, inside the consumer's gate transaction,
and the worker POSTs the stored payload unchanged. This step is where you check
translator output: read `outbound_activities.payload` in psql.

### Step 2: one community

There is no allowlist, so a one-community canary is a denylist of every other
community the bridge follows. Use the AP ids, exact case, not the `!name@host`
form `communities.yaml` uses. The `community` field of the list response is
the AP group id. Build the list from it rather than typing ids by hand:

```sh
curl -s -H "$T" localhost:8091/admin/communities | jq -r '.communities[].community'

# every community except the canary, as YAML list items for
# outbound_disabled_communities in communities.yaml:
CANARY=https://lemmy.world/c/comicstrips
curl -s -H "$T" localhost:8091/admin/communities \
  | jq -r --arg c "$CANARY" '[.communities[].community | select(. != $c)] | map("  - \"" + . + "\"") | .[]'
```

Paste the output under `outbound_disabled_communities:` in `communities.yaml`,
then set this in `.env`:

```
OUTBOUND_WORKERS=1
```

⚠️ **Adding a community to `communities.yaml` later does not add it to this
denylist.** The reconciler subscribes it and it starts federating on the next
sweep. Whenever the follow list grows during a canary, extend
`outbound_disabled_communities` in the same commit. An `instances` entry added
during a canary follows every community on that host, and none of them is in
this list.

**`OUTBOUND_DRY_RUN=true` does not test the translator.** The worker claims a
delivery, logs it, and parks before signing or POSTing. The payload was already
translated and stored at enqueue time, so the translator has run on everything
since `CONSUMER_ENABLED=true`, dry run or not. Check translator output in
Step 1. Dry run also carries the write load of any park (see
[section 2](#2-the-v2-flag-topology)), costs no retries, and needs no redrive
afterwards.

### Announcement throttling

`PLC_WRITES_PER_MINUTE` paces PLC mints (default 5 a minute). While
`PLC_UPDATES_PER_MINUTE` is unset, the rename job shares that budget and a PLC
429 on any write pauses all of them for Retry-After or an hour. Set, the rename
job gets a separate budget at that pace, and a 429 pauses only its own kind.
It does not limit outbound delivery.

`internal/outbound` limits delivery only per host: `OUTBOUND_HOST_CONCURRENCY`
and `OUTBOUND_HOST_RATE` cap and pace the POSTs to one host (see
[PROTOCOL.md](PROTOCOL.md#group-fan-out-pacing)). Nothing limits the total
rate across hosts. The only levers on total outbound volume are:

- `OUTBOUND_WORKERS`, which sets worker concurrency, not a rate. Idle workers
  poll every second (`outboundWorkerIdle`); with a full queue they run flat out.
- The scoped kill switches, which decide which communities, actors and hosts
  may deliver at all.

`OUTBOUND_WORKERS=1` plus a one-community scope is the throttle.

### Step 3: widen

Remove entries from `outbound_disabled_communities` one at a time, and raise
`OUTBOUND_WORKERS` as the queue requires. Before each widening:

```sh
# poison depth
curl -s -H "$T" localhost:8091/admin/outbound | jq .by_state

# echo suppression: bridge-origin content must never re-materialize
curl -s -H "$T" localhost:8091/admin/metrics | jq '{
  mapped_object: .tidepool_echo_drops_mapped_object,
  local_activity: .tidepool_echo_drops_local_activity,
  local_actor: .tidepool_echo_drops_local_actor,
  ancestor: .tidepool_echo_drops_ancestor_short_circuit
}'

# the reconciliation report
curl -s -H "$T" localhost:8091/admin/divergence | jq '{counts, truncated}'
```

What to look for:

- **`by_state.poisoned` climbing**: deliveries are exhausting their retries.
  Find the cause, fix it, then `redrive` scoped to the affected community.
  The reason is only in the database:

  ```sh
  docker exec -i tidepool-prod-postgres psql -U tidepool -d tidepool -c "
    SELECT ordering_key, last_error_class, last_status_code, attempts,
           left(response_excerpt, 200) AS excerpt, updated_at
      FROM outbound_deliveries
     WHERE state = 'poisoned'
     ORDER BY updated_at DESC LIMIT 50;"
  ```

  `attempts` counts claims that were tried, since a park returns its claim's
  increment. A poisoned row should read about 8. A higher number means claims
  that never settled (a lapsed lease or a crashed worker), not extra peer
  rejections.

  **`last_error_class = 'kek_misconfigured'` with `attempts = 1` is a
  configuration incident.** The actor's sealed signing key did not open under
  the configured `BRIDGE_KEK`, so the worker poisons on the first attempt
  (`store.PoisonClassKEKMisconfigured`). Retrying cannot help. Expect it in
  bulk, and expect actors minted after the wrong key was configured to work,
  because their keys are sealed under it. Fix `BRIDGE_KEK` (see the
  [rotation runbook](#runbook-rotating-bridge_kek)), restart, then `redrive`.
- **Echo drop counters rising steadily**: healthy. This is our own content
  coming back from Lemmy and being refused. A counter at 0 while native content
  is flowing is the alarm: classification is not firing and re-materialization
  is possible.
- **`tidepool_divergence_*` gauges**: the read-only reconciliation sweep.
  Watch `acceptance_undelivered_stale` (a delivery pending longer than
  `DIVERGENCE_ACCEPTANCE_STALE_AFTER`, default 12h),
  `acceptance_undelivered_poisoned` and `vote_recast_undelivered`. Also watch
  `tidepool_divergence_sweep_failures` and
  `tidepool_divergence_sweep_age_seconds`. A failed sweep publishes nothing and
  the gauges keep their previous values, so a growing sweep age with quiet
  gauges is a silent failure. The sweep only reports; it never repairs.

### Outbound rollback

Roll back with kill switches, not by un-deploying. The steps are in escalation
order. Step 1 is a `communities.yaml` edit plus
`POST /admin/communities/reconcile`, with no restart. Each step from 2 on is
one `.env` edit plus `up -d tidepool`:

1. **Add `"<the bad one>"` to `outbound_disabled_communities`** in
   `communities.yaml`, keeping any canary entries already there: the key is
   replaced whole, so dropping them starts delivery to every community they
   held back. Use the exact AP id from `GET /admin/communities`
   (`.communities[].community`); a well-formed id that differs (a trailing
   slash, other case) is accepted and never matches. This parks one community.
   The switch applies when the reconcile starts, even if the response takes
   minutes. A 500 starting `reconcile failed: follow list` means the file did
   not parse and the switch did not change: fix the file (or restore the last
   good copy, keeping the canary entries and the new block) before any
   `up -d tidepool`, because a file
   that does not parse also stops the next boot. Confirm with
   `last_error_class = 'switch_parked'` on that community's
   `outbound_deliveries` rows (`ordering_key` is the community AP id) and a
   rising `tidepool_outbound_parked` (see
   [Confirming a switch engaged](#confirming-a-switch-engaged)).
   Everything else keeps flowing. The parked deliveries keep their retry budget
   and resume when you clear the entry, with no redrive needed. Use this first
   because it is the narrowest. Its only cost is the 5-second re-claim and
   re-park cycle on that community's head delivery.
2. **`OUTBOUND_WORKERS=0`** stops the delivery workers. This is the main stop
   button. The consumer keeps running and recording intent; nothing reaches any
   peer. With no worker, nothing is claimed, no `attempts` are spent and no rows
   are written. It costs nothing and loses nothing.
3. **`OUTBOUND_DISABLED=true`** parks everything outbound. Nothing reaches any
   peer, and deliveries keep their retries, so it is safe to hold. It ranks
   below (2) on cost, not risk: the workers keep running, so every ordering
   key's head is re-claimed and re-parked every 5 seconds, against a database
   you may want quiet during an incident. Its advantage over (2) is that each
   parked row records a `last_error_class` and `response_excerpt` saying why it
   is held; a stopped worker records nothing.
4. **`CONSUMER_ENABLED=false`** stops consuming, and intent stops being
   recorded. The consumer resumes from its stored cursor when re-enabled, so
   this is recoverable. It also removes `/admin/admissions`, your triage view,
   when you most need it. Prefer steps 1 to 3.

Do not roll back by cancelling deliveries. `POST /admin/outbound/cancel` is
for consent withdrawal and community removal, and a cancelled delivery cannot
be resumed the way a parked one can.

Consider [image rollback](#image-rollback) only for a code defect. For a
federation problem the kill switches act faster and raise no schema-version
question.

### Stopping an instance onboarding

An `instances` entry in `communities.yaml` follows every local community on its
host, at most 20 new ones a sweep. There are two ways to stop it:

- **Remove the host's `instances` entry** and run
  `POST /admin/communities/reconcile`, or wait for the next sweep. Every
  community on that host that `communities` does not name is unfollowed.
  What is already bridged is kept.
- **Lower `PLC_WRITES_PER_MINUTE`** in `.env` and run `up -d tidepool`. The host
  stays followed, and new communities arrive at a slower pace. The minimum is
  1; 0 fails boot. This slows every mint, not only this host's onboarding,
  and handle updates too while `PLC_UPDATES_PER_MINUTE` is unset. During a
  PLC incident, lower both `PLC_WRITES_PER_MINUTE` and
  `PLC_UPDATES_PER_MINUTE` (or stop the rename run). A restart ends any
  active PLC 429 pause; during a 429, use the first way instead.

### Native community federation

`NATIVE_COMMUNITY_FEDERATION_ENABLED` serves public communities hosted by
`COVES_INSTANCE_DID` as ActivityPub Groups. It is off by default. The protocol
is in [PROTOCOL.md](PROTOCOL.md#hosted-community-groups); every variable is
in [CONFIGURATION.md](CONFIGURATION.md).

#### Prerequisites

Before turning it on:

1. coves.social runs Coves 2a32a2b4 or later: removal, ban and role
   records carry their moderator, the AppView polls votes for
   `HOSTED_COMMUNITY_VOTE_BRIDGE_HOST`, the labeler's `createReport` accepts
   ordinary reports, and the AppView indexes hosting records and trusts
   handles under the bridge host. `COVES_LABELER_DID` is set (it is in
   compose).
2. The consumer and delivery run: `CONSUMER_ENABLED=true` (with
   `JETSTREAM_URL` and `COVES_MEDIA_BASE_URL`) and `OUTBOUND_WORKERS` of
   at least 1. Without either, boot logs a WARN and nothing is sent.
   Compose defaults workers to 0.
3. `COVES_APPVIEW_URL` (https) and `COVES_INSTANCE_DID` are set in
   `/opt/tidepool/.env`. With the switch on, boot fails without them.
4. The name `moderation` is free on coves.social. This must return no
   row; if it returns one, start logs an ERROR and runs without the
   service Person, and label-driven removals, restores and unbans have no
   actor:

   ```sh
   docker exec tidepool-prod-postgres psql -U tidepool -d tidepool -c \
     "SELECT did FROM ap_actors WHERE normalized_origin = 'coves.social' AND kind = 'person' AND local_part = 'moderation' AND did <> 'did:tidepool:moderation';"
   ```

#### Migrations 085 to 114

The deploy that brings this code runs migrations 085–114 (there is no 107
or 112). Allow a maintenance window for the [deploy command](#deploy-command):
the bridge may be offline throughout these migrations. The new server starts
only after all pending migrations complete.

1. 085–106, 109, 111, 113 and 114 are transactional. Those that alter an
   existing table set `SET LOCAL lock_timeout = '5s'` and take only brief
   catalog locks: no table rewrite, CHECKs on the outbound tables added
   `NOT VALID`, no backfill. 085 rebuilds the `ap_actors` unique constraint
   (on origin, kind and local part) under `ACCESS EXCLUSIVE`; `ap_actors` is
   small. New tables are empty at deploy.
2. 108 and 110 are `-- +goose NO TRANSACTION`. 108 builds five indexes on
   `outbound_activities`, `outbound_votes` and `outbound_deliveries` with
   `CREATE INDEX CONCURRENTLY IF NOT EXISTS`, then validates four
   constraints, each in its own transaction (`SHARE UPDATE EXCLUSIVE`:
   reads and writes continue). 110 adds a nullable column under a 5-second
   `lock_timeout`, then builds four partial indexes concurrently. Each can
   take minutes on a large queue, and waits for transactions open when it
   starts.

If a lock timeout fails a transactional file, the migrate container exits
non-zero and that file rolls back. Earlier files remain committed. Check
availability and resolve the lock before retrying the targeted `up` with
the same image; migration resumes at that file.

If 108 or 110 fails part way, a concurrent build may leave an `INVALID`
index that `IF NOT EXISTS` would skip. Before rerunning, list the invalid
indexes on the tables those two files index and drop each one:

```sh
docker exec tidepool-prod-postgres psql -U tidepool -d tidepool -c \
  "SELECT indexrelid::regclass FROM pg_index WHERE NOT indisvalid
   AND indrelid::regclass::text IN ('outbound_activities', 'outbound_votes', 'outbound_deliveries');"
docker exec tidepool-prod-postgres psql -U tidepool -d tidepool -c \
  "DROP INDEX CONCURRENTLY <name>;"
```

The rest of either file is safe to rerun. Both end with a check that raises
while any of their indexes is `INVALID`, so a rerun over one fails instead
of recording the file applied.

#### Turn it on

1. Set `NATIVE_COMMUNITY_FEDERATION_ENABLED=true` in `/opt/tidepool/.env`.
2. Recreate the service: `docker compose -f docker-compose.prod.yml up -d tidepool`.
3. Check the boot: `docker logs --tail 100 tidepool-prod | grep -E 'config:|NATIVE_COMMUNITY_FEDERATION_ENABLED|moderation'`
   shows no `config:` error, no WARN about the consumer or workers, and
   no service Person name clash.
4. Check one hosted community: `curl -s 'https://coves.social/.well-known/webfinger?resource=acct:<name>@coves.social'`
   lists the Group, and its actor document answers with `"type":"Group"`.
   The start reconcile mints Groups in the background after boot, so
   run the `curl` only after this query returns a row for the
   community, which means its Group is minted (a `hosted community
   reconcile failed` log line names a community the reconcile missed;
   the running process retries it):

   ```sh
   docker exec tidepool-prod-postgres psql -U tidepool -d tidepool -c \
     "SELECT did FROM ap_actors WHERE normalized_origin = 'coves.social' AND kind = 'group' AND local_part = '<name>';"
   ```

#### Emergency stops

Prefer these to turning the switch off: while the switch is off, inbound
Follows, posts and the host probe stop, and hosted Groups are not served.

| Stop | What it does |
|---|---|
| Group actor id in `outbound_disabled_communities` (see the [switch table](#2-the-v2-flag-topology)) | Parks that Group's deliveries, attempt-neutral. Nothing is lost. Applies at the next sweep or `POST /admin/communities/reconcile`, with no restart |
| `outbound_disabled_hosts` | Parks every delivery to that inbox host, Group rows included |
| `OUTBOUND_DISABLED_ACTORS` | Parks that actor's deliveries; its moderation Announces still go out as the service Person (the moderation exception above), or, with no service Person, are recorded owed and not sent |
| `OUTBOUND_DISABLED=true` | Parks all delivery without stopping workers. Follows of hosted Groups are still admitted; their Accepts queue and go out in order when the switch clears. The host probe does not run |
| `OUTBOUND_WORKERS=0` | Stops the workers. Group deliveries, Accepts included, queue and drain when workers return. Follows are still admitted. The switch can stay on; boot logs a WARN |
| `CONSUMER_ENABLED=false` | No worker, host probe or record fan-out runs. Follows of hosted Groups wait in the inbox queue, attempt-neutral, and are admitted once the consumer is back. Boot logs a WARN |
| `POST /admin/blocked-hosts` | Refuses Follows from a host, cancels pending Group-signed deliveries to it (`host_blocked`) and removes its followers. Not undone by unblocking; see [ADMIN_API.md](ADMIN_API.md) |
| `NATIVE_COMMUNITY_FEDERATION_ENABLED=false` | Stops serving hosted Groups and the service Person, inbound Follows and posts, and the host probe. Removals, author deletes, vote withdrawals and takedowns are recorded unsent and sent once it is back on; native creates, edits, acceptances and ban or roster records consumed meanwhile are skipped and not replayed (docs/CONFIGURATION.md) |

Each `.env` stop is one edit plus `up -d tidepool`.

#### Dead follower hosts

Hosts that stop answering are handled with no operator action:

- A follower host whose Group deliveries have failed for 72 hours of
  accumulated failing time (at most 2 hours counted per gap between
  failures) is dropped `dead`, and its deliveries are held.
- A dead host with held deliveries is probed by nodeinfo 72 hours, 1 week,
  2 weeks and 1 month after its drop, then monthly. The probe sends no POST
  and never probes a blocked or `gone` host.
- Held posts, comments, votes, edits and Accepts are cancelled
  `host_dropped_stale` once held 30 days, counted from the host's last
  accepted delivery when that is later, and only after a delivery failure
  or failed probe at or after those 30 days confirms the host still dead.
  Time the bridge was stopped never cancels one.
- Removals and restores, author deletes, bans and unbans, roster changes
  and a deleted Group's `Delete{Group}` never expire.
- An accepted delivery, a verified inbound activity or an answered probe
  restores the host and releases its held deliveries in order. There is no
  manual re-enable. A 410 from a shared inbox drops the host `gone`, which
  nothing restores.

The gauges `tidepool_outbound_hosts_in_outage`, `tidepool_outbound_hosts_dead`,
`tidepool_outbound_hosts_gone` and `tidepool_outbound_held_deliveries` are in
`/admin/metrics` and refresh on each probe pass. See
[PROTOCOL.md](PROTOCOL.md#dead-follower-shedding).

#### Native community rollback

Prefer reversible delivery holds in [emergency stops](#emergency-stops).
Disabling federation entirely skips some events that are not replayed.

1. To stop federating entirely, set
   `NATIVE_COMMUNITY_FEDERATION_ENABLED=false` and run `up -d tidepool`.
   The service Person's row and key are kept, and turning the switch on
   again serves the same actors and keys.
2. Do not roll back the schema. The down migrations drop the federation
   tables and their data.
3. Do not assume [image rollback](#image-rollback) to a pre-federation
   build is safe: it does not know
   hosted Group deliveries, and it does not recognise the renamed
   `ap_actors` constraint, so a persona mint whose local part collides
   keeps failing instead of taking `name-2` until the new image is back.

---

## 6. Not implemented

Everything here is an operational gap, except two entries that are now built
and kept as runbooks: `BRIDGE_KEK` rotation and backup and restore. Their
headings say BUILT.

### Key rotation: `BRIDGE_KEK` (BUILT) and per-actor RSA keys (not built)

`BRIDGE_KEK` rotation exists: a dual-read custodian plus a `rotate-kek`
re-seal walk (`identity.Reseal` in `internal/identity/reseal.go`). Per-actor
RSA key rotation and rotation of the plaintext service-actor key do not exist;
see the end of this entry.

The KEK seals three columns, and the walk covers all three:

1. **`bridged_actors.signing_key`**: the escrowed secp256k1 atproto repo
   signing key of every bridged (Lemmy-origin) identity
   (`internal/db/migrations/002_create_bridged_actors.sql`;
   `Custodian.EncryptActorKey` and `DecryptActorKey` in
   `internal/identity/keys.go`). About 950 rows.
2. **`service_keys.key_material`, row `plc-rotation`**: the PLC escrow
   rotation key (`RotationKeyName`, `LoadOrCreateRotationKey` in
   `internal/identity/keys.go`). It is the one key that can recover the DIDs,
   and the boot canary in step 2 of the runbook opens it. The sibling
   `service-actor` row is plaintext PKCS#8 PEM and is not KEK-sealed
   (`internal/db/migrations/013_rename_service_key_column.sql`).
3. **`ap_actors.rsa_key_sealed`**: every native Coves user's ActivityPub RSA
   signing key, sealed under its own AAD prefix
   (`internal/db/migrations/017_ap_actors.sql`; `actorRSAKeyAADPrefix` in
   `internal/identity/keys.go`; `EncryptActorRSAKey` in
   `internal/identity/actor_rsa.go`). Written at mint time through the same
   `identity.Custodian` that `run()` hands to `personas.New`.

Any hand-rolled rotation must also cover (3). Skipping it leaves every native
user unable to sign an outbound activity.

`LoadOrCreateRotationKey` is not KEK rotation. It loads or generates the
did:plc escrow key, which is sealed under the KEK. KEK rotation lives in
`internal/identity/reseal.go`.

#### Why there is no key-version column

The design needs no schema change and no stored key selector. AES-GCM
authentication tells you which key sealed a blob: opening under the wrong key
fails the tag check (a false match has odds of about 2⁻¹²⁸). So the code tries
the keys. A stored column could be wrong (written by a crashed half-rotation,
restored from a mismatched backup); the ciphertext cannot.
`NewCustodianWithPrevious` (`internal/identity/keys.go`) tries both keys on
read. `identity.Reseal` classifies each blob the same way:

- opens under current: already moved, left alone;
- opens under previous: re-sealed and written back;
- opens under neither: reported and never written.

`ap_actors.rsa_key_version` is not a KEK selector. It versions the actor's RSA
key, a different rotation that is not built. The one-byte prefix on every
ciphertext is the envelope format version, not a key id.

#### Runbook: rotating `BRIDGE_KEK`

Keep the old key everywhere it is stored until step 6.

1. **Put both keys in `/opt/tidepool/.env`**: the new one as current, the old
   one as previous. Generate the new one with `openssl rand -hex 32`.

   ```sh
   BRIDGE_KEK=<new key>
   BRIDGE_KEK_PREVIOUS=<the key that is in there right now>
   ```

   `docker-compose.prod.yml` forwards both to the `tidepool` service.
   `BRIDGE_KEK_PREVIOUS` is empty in steady state, and empty means unset.

2. **Restart the bridge.**

   ```sh
   docker compose -f docker-compose.prod.yml up -d tidepool
   ```

   It must come up clean. The boot canary opens the `plc-rotation` key before
   serving traffic, and at this point that key opens only under the previous
   KEK. A clean boot proves the dual read works. A failed boot means one of the
   two values is wrong; fix it now, before anything has been rewritten.

3. **Run the walk.**

   ```sh
   docker compose -f docker-compose.prod.yml run --rm tidepool rotate-kek
   ```

   Do not use the `tidepool-migrate` service. It carries only `DATABASE_URL`,
   so `rotate-kek` there fails for lack of a KEK.

4. **Read the inventory.** One line per table:

   ```
   level=INFO msg="kek re-seal table" table=bridged_actors resealed=948 already_current=0 skipped=3 failed=0
   level=INFO msg="kek re-seal table" table=ap_actors resealed=112 already_current=0 skipped=0 failed=0
   level=INFO msg="kek re-seal table" table=service_keys resealed=1 already_current=0 skipped=0 failed=0
   ```

   Each row that could not be moved gets an ERROR line naming the table, the
   row and the reason:

   ```
   level=ERROR msg="kek re-seal failure" table=ap_actors id=did:plc:7iza… reason=malformed
   ```

   `skipped` is usually a bridged actor with no escrowed key
   (`signing_key IS NULL`), which is normal. On any table, a row deleted
   between the walk's read and its write-back is also skipped. So a nonzero
   `skipped` on `ap_actors` or `service_keys` means a row disappeared
   mid-walk (a deleted actor), not a NULL key. The plaintext `service-actor`
   row is never read or counted.

5. **Re-run until a zero run**: every table reports `resealed=0 failed=0` and
   the command exits 0. Only the zero run proves nothing is still sealed under
   the old key. The first run's counts do not, because rows written during it
   are not in them.

6. **Only then remove `BRIDGE_KEK_PREVIOUS`** from `/opt/tidepool/.env` and
   restart:

   ```sh
   docker compose -f docker-compose.prod.yml up -d tidepool
   ```

   The boot canary now runs on the new key alone. If it fails, put the old key
   back immediately and go to step 3. The data is still intact, because the
   walk never overwrites what it cannot open.

**Warnings**

- **Do not start a second rotation before the first has had its zero run.** The
  tool moves blobs from one previous key to one current key. If you introduce a
  third key while blobs are still under the first, those blobs open under
  neither key. `rotate-kek` reports them `wrong-key` and exits non-zero after
  finishing its inventory. Nothing in this repository can recover them without
  the missing key.
- **`reason=wrong-key`: check key history first.** The blob is well formed but
  failed authentication under both keys you supplied. Usually that is a
  key-history problem: look at an older `.env`, a restored volume, or another
  deployment. Less often it is corruption that kept the envelope intact, or a
  blob copied into a row with a different AAD; GCM cannot tell these apart.
  Check integrity second. Do not rotate again; that only adds a key to the
  search.
- **`reason=malformed` is data corruption.** The blob is truncated or has an
  unknown version byte, so no KEK is involved. Restore that row from backup.
  Rotating again cannot help and hides the evidence.
- ⚠️ **`reason=missing` on `service_keys`/`plc-rotation` is the most dangerous
  result.** The row is gone on a database that still holds bridged identities,
  so the key every one of those DIDs names as its rotation authority is absent.
  This is almost always a restore that missed `service_keys`. **Stop. Do not
  restart the bridge.** `LoadOrCreateRotationKey` creates a key when none
  exists, and the next boot would mint a replacement, after which those DIDs
  can never be recovered. Restore `service_keys` from a backup that has the row
  (the restore drill checks for it), then continue.
- **`reason=contended`** means another writer kept changing the row. Nothing is
  wrong. Re-run `rotate-kek`.
- **A failed walk exits non-zero and still finishes the inventory**, so one
  pass shows how much is affected. Use the exit code only to refuse:
  - Non-zero: do not unset `BRIDGE_KEK_PREVIOUS`. Something is still unmoved
    or unreadable, and retiring the old key makes it unrecoverable.
  - Zero: unset it only on the zero run, where every table reported
    `resealed=0 failed=0`. A first run that exits zero with `resealed=948` is
    progress. It does not prove nothing was written under the old key while the
    walk ran; that is why step 5 asks for another run.
  - An aborted walk still logs an inventory, but it covers only the rows it
    reached. Never treat its `resealed=0` as a zero run. The ERROR line tells
    you the run failed.

  A script may use the exit code to refuse retiring the key. Permitting it
  needs the zero-run counts as well.

#### Not built: per-actor RSA rotation

Rotating one actor's RSA key is not defined. It would mean republishing
`publicKey` in the actor document and having every peer that cached it
re-fetch, and the code has no way to publish two keys during an overlap.
`ap_actors.rsa_key_version` exists for this rotation
(`internal/db/migrations/017_ap_actors.sql`); the code stores it but nothing
acts on it.

The bridge's own service-actor RSA key is stored as plaintext PKCS#8 PEM
(`service_keys`, row `service-actor`), outside the KEK. Rotating it is a
separate procedure that is not built, and the KEK walk does not touch it.

⚠️ **Back up `BRIDGE_KEK` somewhere that survives losing the server.** It can
now be rotated, but losing it with no previous key to fall back on is still
unrecoverable.

### Backup and restore (BUILT)

A nightly `pg_dump` plus a restore drill in a throwaway container. Both
scripts have been run end to end (backup, archive check, restore, inventory
gates).

**`scripts/pg-backup.sh`** runs from a host systemd timer. It:

- dumps in custom format into the `./backups` mount from the compose file;
- checks the archive with a full `pg_restore -f /dev/null` read before giving
  it its final name (`--list` reads only the table of contents and would pass a
  truncated dump);
- sets the dump to mode 600;
- deletes completed dumps older than `RETENTION_DAYS` (default 14).

A failed run keeps only its most recent partial file, as
`backups/tidepool-last-failed.dump.partial`, so retries overwrite it instead
of piling up ~2GB files. Partials are not aged out, and the script warns about
any older than a day.

The production host has no cron daemon, so the script runs from the units in
`scripts/systemd/`: daily at 02:17 UTC, as root, with output in the journal. A
failed run retries every 5 minutes, up to 4 starts in 2 hours, which covers a
catch-up run at boot that fires before the containers are up. The unit runs a
root-owned copy at `/usr/local/sbin/tidepool-pg-backup`, because a checkout
writable by a non-root user should not supply code that runs as root.

Install from `/opt/tidepool`. Re-run the `install` line after any change to
`scripts/pg-backup.sh`:

    sudo install -m 755 scripts/pg-backup.sh /usr/local/sbin/tidepool-pg-backup
    sudo cp scripts/systemd/tidepool-pg-backup.{service,timer} /etc/systemd/system/
    sudo systemctl daemon-reload
    sudo systemctl enable --now tidepool-pg-backup.timer
    sudo systemctl start tidepool-pg-backup.service    # first backup now
    journalctl -u tidepool-pg-backup.service            # its output

⚠️ **Run `chmod 700 /opt/tidepool/backups` once, by hand.** The script sets
modes only on files it creates. Every dump contains the plaintext service-actor
PEM and every sealed blob in the database.

**`scripts/pg-restore-drill.sh`** restores the newest dump (or `$1`) into a
throwaway `postgres:16` container (no published ports, `--network none`,
reached only by `docker exec`), prints the row inventory, exits non-zero on any
gap, and removes the container. It never touches the production container,
volume or network. It fails when:

- **The migration version is behind** the `internal/db/migrations/*.sql` in
  the checkout the script sits in. A dump that restores cleanly but predates
  migrations the running code needs fails as stale. Run from outside the repo,
  this check falls back to a warning plus an any-nonzero check.
- **An irreplaceable table is missing** (and `service_keys` must be
  non-empty): `bridged_actors`, `service_keys`, `ap_actors`, `blocks`,
  `repo_state`, `blobs`, and the in-flight federation tables
  `outbound_deliveries`, `outbound_activities`, `outbound_objects`,
  `outbound_votes`, `admissions`.
- **The `plc-rotation` row is not present exactly once with non-empty
  material** while `bridged_actors` is non-empty. A missing row is the
  dangerous case: the bridge boots and mints a replacement key (see
  `reason=missing` above). If `bridged_actors` is also empty, a missing row is
  allowed with a printed note; that is a fresh-install dump.
- **A sealed blob is zero-length** in `bridged_actors.signing_key` or
  `ap_actors.rsa_key_sealed`. Zero-length ciphertext is corruption. NULL is a
  legitimate actor without a key.

With the default schedule you can lose up to 24 hours of database state. The
drill checks that data is present, not that the KEK is right: sealed columns
are checked present and non-zero-length, never opened, because the drill must
not need the KEK. The full proof is drill plus boot canary: restore, point a
bridge at it with the real `BRIDGE_KEK`, and a wrong pairing fails at startup
(the same canary as step 2 of the KEK runbook). This holds even when the
restore lost the `plc-rotation` row: the canary then checks the KEK against the
actor keys that are present (`ap_actors.rsa_key_sealed`,
`bridged_actors.signing_key`) and refuses to mint a replacement rotation key
over a populated database it cannot read. Only a database with no sealed
material at all (a fresh install) may mint on an unproven key.

**Retention can outlive your last drilled dump.** Retention keeps any dump
that passed `pg-backup.sh`'s full read. A dump that reads cleanly but would
fail the drill keeps refreshing the 14-day window while the last drilled dump
ages out. Nothing runs the drill automatically. **Run it after the first
backup, after any restore, and quarterly.**

⚠️ **`BRIDGE_KEK` and `.env` are not in any database backup.** Keep an offsite
copy of `.env` (a password manager or sealed storage, not this server), and
run `touch backups/.env-backed-up` after each copy. `pg-backup.sh` warns on
every run where `.env` is newer than that marker, so an edited or rotated KEK
that was never copied offsite shows up in the backup's journal output.

Remaining limits: dumps live on the host they protect (`./backups` is not
replicated offsite; copying it with the same routine as `.env` is the next
step), and there is no WAL archiving or point-in-time recovery.

With `BLOB_STORE=s3` the dumps hold blob metadata but no blob bytes. The
bucket is the only copy, and a restore needs the extra steps in
[Blob object storage](#blob-object-storage-built), "Restoring a dump in s3
mode".

What is at risk, most irreplaceable first:

1. **`BRIDGE_KEK`**: lives in `/opt/tidepool/.env`, not in Postgres, and no
   database backup covers it. Losing it is unrecoverable.
2. **`bridged_actors`, `service_keys`, `ap_actors`**: the sealed signing keys
   for bridged identities, the PLC escrow key, and every native Coves user.
   Losing these loses the identities even if the KEK survives. `ap_actors` is
   the whole native-user population and is easy to leave out of an older
   backup scope.
3. **Repo blocks and commits**: the atproto repos. They can be rebuilt only by
   re-bridging, which mints new DIDs; the old at-uris do not come back.
4. **`outbound_*`, `admissions`**: in-flight federation state. Losing it
   double-sends or drops deliveries.

### Blob object storage (BUILT)

`BLOB_STORE` picks where blob bytes (avatars, banners, post images, link
thumbs) live. `postgres`, the default, keeps them in `blobs.bytes`. `s3`
writes new bytes to an S3 bucket and keeps one `blobs` row per blob with
`bytes` NULL. Rows that still hold bytes are served from Postgres until
`tidepool migrate-blobs` copies them. The configuration variables are in
[`CONFIGURATION.md`](CONFIGURATION.md).

⚠️ **There is no rollback to postgres mode after the first s3-mode write.**
Postgres mode refuses to start while any row has NULL `bytes`
(`blob_bytes_in_object_store`) or `blob_object_deletes` has rows
(`blob_object_deletes_pending`), and nothing copies bytes back from the
bucket.

⚠️ **A restart during a bucket outage keeps the whole bridge down.** s3-mode
startup sends one HEAD for the bucket and exits if the bucket is unreachable
or the credentials are wrong. While the process runs, a bucket outage parks
inbox events and fails backfill items and profile refreshes for retry, so no
post or profile is bridged without its images. Avoid restarting or
recreating `tidepool` while your object storage provider is down.

#### Prerequisites

1. A dedicated S3-compatible bucket (e.g., endpoint `https://s3.example.com`).
   Do not share the Coves PDS bucket or a backups bucket with lifecycle expiry.
2. Versioning **disabled** and **no Object Lock**. With versioning on, a
   delete only adds a delete marker and the bytes stay, so operator
   `delete-bytes` would not remove them. Verify versioning and Object Lock are
   disabled in your provider's control panel or CLI.
3. A dedicated S3 user/credential scoped to this bucket only, with no policy or
   ACL rights:

   ```json
   {
     "Statement": [
       {
         "Sid": "TidepoolBlobObjects",
         "Effect": "Allow",
         "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
         "Resource": ["arn:aws:s3:::<BUCKET>/blobs/*"]
       },
       {
         "Sid": "TidepoolBlobBucket",
         "Effect": "Allow",
         "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
         "Resource": ["arn:aws:s3:::<BUCKET>"]
       }
     ]
   }
   ```

   Objects are keyed `blobs/<did>/<cid>`. The startup check needs
   `s3:ListBucket`; reads, writes and deletes need only the `blobs/*` grant.
4. The bucket refuses anonymous requests. Both virtual-host URLs must
   answer 403:

   ```sh
   curl -s -o /dev/null -w '%{http_code}\n' https://<BUCKET>.<S3_ENDPOINT_HOST>/
   curl -s -o /dev/null -w '%{http_code}\n' https://<BUCKET>.<S3_ENDPOINT_HOST>/blobs/<DID>/<CID>
   ```

   Repeat the second check against a real object key after the switch and
   expect 403.

Keep the access key and secret only in `/opt/tidepool/.env` and its offsite
copy. Never commit them; this repo is mirrored publicly.

#### Switching to s3 mode

Run from `/opt/tidepool`. Allow for downtime during the deploy and recreate
in steps 1 and 3, and a short stall during `VACUUM FULL` in step 7.

1. **Deploy the release in postgres mode first**, with the usual
   [deploy command](#deploy-command) and no `BLOB_*` lines in `.env`. Migration
   068 makes `blobs.bytes` nullable and creates `blob_object_deletes`; nothing
   else changes. The startup log shows `msg="blob store" mode=postgres`.
2. **Add the variables** to `/opt/tidepool/.env` (the block in
   `.env.prod.example`), then take the offsite `.env` copy and
   `touch backups/.env-backed-up`:

   ```sh
   BLOB_STORE=s3
   BLOB_S3_ENDPOINT=https://s3.example.com
   BLOB_S3_REGION=<REGION>
   BLOB_S3_BUCKET=<BUCKET>
   BLOB_S3_ACCESS_KEY_ID=<ACCESS_KEY_ID>
   BLOB_S3_SECRET_ACCESS_KEY=<SECRET_ACCESS_KEY>
   ```

   A partial set fails startup naming every missing variable.
3. **Recreate only the `tidepool` service.** From here there is no rollback
   to postgres mode.

   ```sh
   docker compose -f docker-compose.prod.yml up -d tidepool
   ```

4. **Verify:**
   - The startup log has
     `msg="blob store" mode=s3 endpoint=<S3_ENDPOINT_HOST> bucket=<BUCKET>`
     and no `blob store: s3 bucket check` error:

     ```sh
     docker logs tidepool-prod 2>&1 | grep 'msg="blob store'
     ```

   - A blob stored after the switch, from a new image post, has NULL bytes:

     ```sh
     docker exec -i tidepool-prod-postgres psql -U tidepool -d tidepool -c "
       SELECT did, cid, size, bytes IS NULL AS in_bucket, created_at
         FROM blobs ORDER BY created_at DESC LIMIT 10;"
     ```

   - getBlob serves that row (expect `200` and its image type):

     ```sh
     curl -s -o /dev/null -w '%{http_code} %{content_type}\n' \
       "https://tdpl.io/xrpc/com.atproto.sync.getBlob?did=<DID>&cid=<CID>"
     ```

   - The object delete queue drains. Every s3-mode PutBlob writes a queue row
     ahead of its upload, and the one-minute sweeper drops it once the blob
     row exists, so rows come and go. None should be older than a few
     minutes, `attempts` should stay 0, and the log should have no
     `code=blob_object_delete_failed` or `code=blob_object_put_failed`:

     ```sh
     docker exec -i tidepool-prod-postgres psql -U tidepool -d tidepool -c "
       SELECT count(*), min(queued_at), max(attempts), max(last_error)
         FROM blob_object_deletes;"
     ```

     A row older than an hour logs `code=blob_object_delete_stuck` at every
     sweep.
5. **Copy the old bytes to the bucket.** `docker compose run` inherits the
   `tidepool` service's environment, so the command sees the same
   `DATABASE_URL` and `BLOB_*` values. It refuses to run unless
   `BLOB_STORE=s3` and does the same bucket check as startup. Compose first
   runs the `tidepool-migrate` one-shot, as on every deploy.

   ```sh
   docker compose -f docker-compose.prod.yml run --rm tidepool migrate-blobs
   ```

   `--concurrency N` sets the parallel uploads (default 4). The run ends with
   `msg="blob migration summary" copied=… skipped=… mismatched=… failed=…`
   and exits non-zero when any row failed. It is safe to stop and re-run, so
   re-run it until it reports `failed=0`. About 30k rows at 4 uploads should
   take well under an hour.
6. **Handle the mismatched rows.** A row whose bytes do not hash to its CID
   is not copied, is counted as `mismatched`, and is logged as
   `code=blob_cid_mismatch did=… cid=…`. Its bytes are already corrupt in
   Postgres. Check that the rows still holding bytes are exactly those:

   ```sh
   docker exec -i tidepool-prod-postgres psql -U tidepool -d tidepool -c "
     SELECT count(*) FROM blobs WHERE bytes IS NOT NULL;"
   ```

   The count must equal the last run's `mismatched`. Delete each listed row
   by hand. It has no bucket object, so no queue row is needed; getBlob then
   answers 404 for it until the record is re-materialized.

   ```sh
   docker exec -i tidepool-prod-postgres psql -U tidepool -d tidepool -c "
     DELETE FROM blobs WHERE did = '<DID>' AND cid = '<CID>' AND bytes IS NOT NULL;"
   ```

   Spot-check getBlob, with the `curl` from step 4, on a sample of old
   (migrated) and new CIDs. The next nightly dump no longer carries the
   bytes.
7. **Return the space to the OS:**

   ```sh
   docker exec -i tidepool-prod-postgres psql -U tidepool -d tidepool -c "VACUUM FULL blobs;"
   ```

   `VACUUM FULL` rewrites the table under an exclusive lock. The table is
   small by then, so it takes seconds, but while it runs every getBlob,
   PutBlob and blob delete waits on it, so image serving and ingest stall.

#### Restoring a dump in s3 mode

The bucket is the only copy of the bytes. A restore brings back rows, not
objects, and the bucket keeps no deleted versions.

- **Rows for blobs deleted after the dump point at missing objects.** getBlob
  answers 500 for them and logs `code=blob_object_missing`. Re-materializing
  the record (a profile refresh, or a community backfill for posts)
  re-uploads the object and repairs the row.
- **Re-apply every operator withhold and `delete-bytes` recorded since the
  dump before the bridge serves traffic.** They are not in the restored
  database, and the bytes of anything withheld but not deleted at the dump
  are servable again until withheld. Find them in the admin API log lines
  since the dump time. The admin API answers on the host-local
  `localhost:8091` without going through Caddy (see `ADMIN_API.md`,
  "Blob withholds"), so they can be re-applied before `tdpl.io` traffic
  reaches the restored bridge.

### A divergence off switch

There is none. The reconciliation sweep is wired outside every flag in
`run()`, and `DivergenceReconciler.Run` sweeps once immediately, before its
first tick (`internal/ingest/divergence.go`). `DIVERGENCE_INTERVAL=0` does not
disable it: `durationVar` rejects zero and negative values and the process
refuses to start.

The only lever is a long interval. `DIVERGENCE_INTERVAL=8760h` quiets the
background pass. The startup sweep still runs once per boot, and
`GET /admin/divergence` still works.

The sweep writes nothing, to peers or to our own tables, so running it always
is safe. If a sweep is implicated in an incident (lock pressure, or a long
scan: two of its legs scan `outbound_activities` in full, per `FOLLOWUPS.md`),
raise the interval and restart.

### Re-seeding vote counts (`reseed-counts`)

`tidepool reseed-counts` re-seeds the vote counts of posts already bridged
from communities on the named hosts. For each post it asks the community's
host for the counts (`FetchPostCounts`, the same request the backfill makes)
and writes them with `SeedAggregates`. It walks live bridged posts (no
comments) whose community's AP id is on a named host, lowest `ap_objects.id`
first, and writes only `vote_aggregates`. A named host whose nodeinfo
software is not PieFed/PyLova (`piefed`) or Lemmy, or could not be read, is
refused before any counts request; the run reports it as an error and still
walks the other hosts. The running server's stats refresher then puts
the new counts on the records. It paces itself at `--rps` requests a second
per host (default 1), walks hosts in parallel, and does not share the
server's limiter, so the server's own traffic to a host adds to it.

```sh
# Look first: fetches and prints "<id> <ap id> up=N down=N", writes no vote
# counts (the nodeinfo cache may still record the host's software in `instances`).
docker compose -f docker-compose.prod.yml run --rm tidepool reseed-counts --host quokk.au --dry-run
# Real run; --host repeats.
docker compose -f docker-compose.prod.yml run --rm tidepool reseed-counts --host piefed.social --host feddit.online
```

Progress is logged every 500 posts. The run ends with
`msg="reseed-counts summary" seeded=… missed=… failed=… last_id=…` and exits
non-zero when any post failed, a host was refused, or the run was
interrupted. A miss (the host answers that it no longer has the post) leaves
the old aggregate alone. Running it twice is safe. `--after-id N` with the
summary's `last_id` resumes past the posts already completed and never past a
failed or interrupted one, so it also retries the failures. A wrong baseline
is corrected by re-running.

### Periodic vote re-seed

Nothing re-seeds vote aggregates on a schedule. `SeedPostCounts` is called on
the community-backfill path (`internal/ingest/backfill.go`); the manual
`reseed-counts` command above fetches and seeds the same counts.

Baseline-only voters can drift when a later flip or clear has no per-voter
baseline row to retract. `FOLLOWUPS.md` (*Votes*) says a re-seed heals the
aggregate, but for a quiet community that is never backfilled again, no re-seed
ever runs. The drift is permanent and nothing reports it: the divergence sweep
compares atproto state with outbound state, not vote aggregates with the origin
instance.

The targeted manual fix is `tidepool reseed-counts --host <host>` (above),
which re-seeds every bridged post of that host's communities and does nothing
else. The alternative is a backfill of the affected community
(`POST /admin/communities/backfill`), which re-seeds as a side effect and also
does other work.

---

## 7. Support matrix

Tidepool has unit conformance suites and Docker Compose e2e lanes for five
threadiverse peers:

| Peer | E2E lane | Summary |
|---|---|---|
| **Lemmy 0.19.20** | Default (`make e2e`) | Full inbound and outbound coverage (outbound votes and author deletes unit-tested) |
| **Lemmy 1.0.0-beta.3** | On demand (`PEER=lemmy10 make e2e`) | Comments, votes, users, and moderation tested; open gaps on private communities, `#nobridge` in group descriptions, and post flairs |
| **PieFed 1.8.8** | On demand (`PEER=piefed make e2e`) | Posts, comments, votes (`community_vouched`), users, moderation, and outbound tested; open gap on null-author backfill |
| **PyLova 0.3.0** | On demand (`PEER=pylova make e2e`) | Comments, votes, users, moderation, and outbound tested; posts unit-tested |
| **Mbin 1.11.0** | On demand, https (`PEER=mbin make e2e`) | Magazine listing, relayed `Announce`s, and outbound tested; local Person-signed bare activities dropped pending Q1 |
| **Mastodon** | None | Incidental (`security/v1` context published); not a target and not tested |

See [`PEER_SUPPORT.md`](PEER_SUPPORT.md) for the authoritative
cell-by-cell conformance matrix, open gap IDs, and platform quirks, and
[`E2E.md`](E2E.md) for how each lane runs.

---

## 8. Known operational gaps

These limit what the runbook above can promise:

- **Per-IP rate limits need `TRUSTED_PROXY_CIDRS` behind Caddy.** Unset, every
  in-process limiter keys on `RemoteAddr`, so behind the proxy every request
  has Caddy's container IP and the per-IP limits act as global limits. Set it
  in `.env` to the coves-prod-network subnet so the limiters key on Caddy's
  `X-Real-IP`; the startup log line reports `count=1`.
- **The e2e harness never runs with `ENVIRONMENT=production`.** It runs in
  development mode (migrations on start, HTTP, private fetch, strict lexicon
  validation; `docker-compose.e2e.yml`). The production-only refusals
  (`BRIDGE_SCHEME=http`, `ALLOW_PRIVATE_FETCH`, `AP_HOST_FALLTHROUGH_DEV`, and
  the `AP_USER_ORIGIN` https rule) have unit tests only.
- **Production lexicon validation logs and writes instead of failing.** Strict
  validation is on only in development (`StrictValidation:
  cfg.IsDevelopment()` in `run()`). Wait until
  `tidepool_lexicon_validation_failures` stays at 0 in production before
  making it strict.
