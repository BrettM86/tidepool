# PRD: one per-host gate for every request Tidepool sends

Status: revision 3, 2026-12-12, after two mini review rounds (revision 1 and 2 were both rated needs-work; revision 3 has their corrections and has not been re-reviewed). Written against `main` at 348a94f. All decisions D1 to D9 are confirmed by Bretton (2026-12-12). Stage one (chunks 1 to 4) is approved to build.

## Problem

Several separate pieces each decide "may I send to this host now?", and each keeps its own state. Most limiter, backoff and rate bugs since November sat where two of them meet.

| Piece | Where | State | Survives restart |
|---|---|---|---|
| Per-host request bucket (5 a second, burst 10), one per `ap.Client`; `WaitForHost` lends it to listing and seeding | `internal/ap/client.go` | memory, per client | no |
| Follow-list rate overrides, one shared bucket per host (burst 1), token reservation | `internal/ap/host_limits.go` | memory | no |
| Group delivery pacer (2 in flight, 10 a second, staggered park slots), 429 hold | `internal/outbound/host_pacer.go` | memory | no |
| Client retry loop on 429 and 5xx (fixed backoff; it does not read `Retry-After`) | `internal/ap/client.go` `get`, `FetchMedia`, `sendActivityWith` | per call | no |
| `Retry-After` parsing, growing hold for a 429 without one | `ap.Client.SendActivityAs`, `internal/outbound/worker.go` | memory + delivery row | partly |
| Delivery host state: outage, dead, gone, counted failures, probes at 72h/1w/2w/monthly | `internal/store/host_contacts.go`, `group_delivery_state.go`, `instances` row | database | yes |
| Inbound host-gone verdicts: defer on first failure; the streak start is only logged; clearing a streak makes the host's deferred items due | `internal/store/instances.go`, `internal/ingest/host_health_fetcher.go` | database | yes |
| Per-walk unreachable-host cache and per-walk host verdicts | `ap.WithUnreachableHostCache`, `walkHosts` in `internal/ingest/backfill.go` | per walk | no |
| Deferred backfill items: steps 1h to 90d (`deferredRetrySteps` in `internal/ingest/backfill.go`), 20 due per host per sweep (`internal/store/deferred_backfill_items.go`) | both | database | yes |
| Community backfill retry backoff (1h doubling to 24h), restart seeding (d3ac563) | `internal/ingest/backfill.go` | memory | no |
| Vote origin verifier: its own per-host bucket (1 a second), a global bucket (5 a second), per-host backoff 30s doubling to 15m, a second `ap.Client` | `internal/votes/origin.go`, `cmd/tidepool/main.go` | memory | no |
| Vote-verify candidates: at most 60 per host per sweep | `internal/votes/records.go` | SQL batch slicing | n/a |
| Instance id walk spacing (1 second) | `internal/ingest/instance_listing.go` | per walk | no |

Requests to remote fediverse hosts that go through none of the buckets (each builds its own `ap.NewGuardedHTTPClient` in `cmd/tidepool/main.go`): four nodeinfo caches (materializer, vote origin, seeder, lister) and the follower-host probe. Link previews also bypass them; their targets are mostly not fediverse hosts.

Incidents:

- 2026-11-12 and 2026-12-11: a restart lost the in-memory backfill backoff and the "more than 20 unfinished" limit held all new follows for hours (stopgap d3ac563).
- 2026-11-13: one unreachable host stalled a community's inbox queue about 15 minutes per event (fixed 6c515b2 by deferring the event's content out of the queue).
- 2026-11-11 to 11-14: infosec.pub and fedia.io banned production by request volume.
- 2026-12-11: four review findings where the rate overrides met the delivery pacer: a worker asleep in the client limiter while holding a pacer slot and a claim; turns one side spent that the other did not see; a reservation spent late; a poll that missed its turn.

## Outcomes

1. Every HTTP request to a remote fediverse host takes its turn from one gate. A build-time test stops new bypasses.
2. One place holds each host's pacing, 429 holds and fetch reachability, and every kind of work reads it. The Group delivery state machine keeps its own clocks, unchanged (D1).
3. Nothing sleeps through a hold (a 429 hold, an unreachable host) while holding a worker, a queue claim, a backfill slot or an in-flight slot: it is told when to come back and parks where it already waits. The delivery worker never sleeps longer than one pace interval. Fetch callers still wait out ordinary pacing, bounded by their context as today (a walk of a host held to 0.5 a second runs slowly; that is what the override is for).
4. Deliveries are never delayed by fetch or background volume to the same host, and inbound fetches never by background volume.
5. 429 holds, fetch reachability backoff and community backfill retry state are stored, so a restart resumes them and nothing comes due in a herd.
6. Work waiting on an unreachable or rate-limited host never counts against, or occupies capacity needed by, other hosts.
7. Everything `docs/PROTOCOL.md` documents for Group deliveries ("Group fan-out pacing", "Group delivery retry, outage and settle", "Dead-follower shedding", per-line ordering) behaves exactly as today, and its tests pass unchanged. So do the follow-list `requests_per_second` overrides.

## Design

### The gate

New package `internal/hostgate`. One `Gate` per process, built in `main`.

```go
// Never blocks.
Acquire(host string, class Class, callerKey string, now time.Time) (Turn, Decision)
//   Decision.Go          -> send, then Turn.Done
//   Decision.RetryAt(t)  -> park until t; Reason is paced, rate_limited or unreachable

// Waits out pacing only (reason paced), bounded by ctx as the client limiter is today.
// For any other reason it returns *RetryAtError (errors.As) at once, carrying the time and reason.
Wait(ctx context.Context, host string, class Class) (Turn, error)

// Reports how the request ended. started is the turn's own start time.
Turn.Done(ctx context.Context, outcome Outcome) error
```

`hostgate` is a leaf package: it imports nothing from `internal/ap`; the egress-guarded transport and URL check are passed in. Host key: the lowercased hostname with a trailing dot stripped. Stored state and follow-list overrides key on that bare hostname (as `instances.host` does); in-memory pacing keys also keep a non-default port, so test peers on one address stay separate. `*RetryAtError` carries the host, the time and the reason.

Classes, highest first: `Delivery` (Group deliveries, legacy bridged deliveries, the service actor's Follow and Undo), `Verification` (fetches made inside an inbox POST: key resolution, the tombstoned self-delete confirmation), `InboundFetch` (fetches made while processing a queued inbox event), `Background` (backfill, deferred retries, listing, id walks, vote seeding, vote verify, nodeinfo, link previews, probes). The class travels in the request context (`hostgate.WithClass`); a request with none is `Background`. `ap.Client`'s request de-duplication keys on the class too, so a `Verification` fetch never joins a `Background` call that was refused. `Verification` shares `InboundFetch`'s budget and reserved in-flight slot.

**Budgets per host.** These keep today's numbers:

- No override: `Delivery` has its own schedule, `OUTBOUND_HOST_RATE` (10 a second, no burst). `InboundFetch` and `Background` share one bucket, 5 a second, burst 10.
- With a follow-list override: one schedule for all classes at the override rate, burst 1, as today.
- In flight: `Delivery` at most `OUTBOUND_HOST_CONCURRENCY` (2). Fetch classes at most 2 more (D3), of which one is reserved for `InboundFetch`: `Background` may hold at most 1 while the other is free for inbound.

**Priority without a queue.** Callers park in their own stores, so the gate cannot see waiting work. It sees reservations instead. A refusal with reason `paced` hands the caller a reserved slot on the host's schedule (each parked caller one interval after the last, as `hostPacer.park` does today), and a later `Acquire` by the same caller key at or after that time is served first. A lower class is refused while a higher class holds a reservation that is due within one interval. A reservation lapses if not used within one interval or two seconds, whichever is longer, after its time (today's `reservedTokenGrace`). Reservations are in memory: after a restart the first callers are served in arrival order, which is today's behaviour.

`Background` starvation guard (D5): on a host with an override, when the gate has refused `Background` for longer than a minute, the next free slot that no reservation claims goes to `Background` even if a higher class asks for it, at most one slot in ten.

**Short waits.** The outbound worker uses `Acquire`, and when the answer is `paced` no further than one interval away and no other loop is waiting on that host it sleeps that interval and asks again (today's `hostPacer.acquire` wait), so a single host still gets 10 POSTs a second from one loop.

### Outcomes and holds

`Turn.Done` takes one of: `Success`, `RateLimited(retryAfter)`, `Unreachable` (connection refused or reset, DNS failure for the host, TLS failure, timeout), `Answered` (any other HTTP answer, 410 and 5xx included), `Local` (egress-guard refusal, a cancelled context, signing or encoding errors: these move nothing).

- **429 holds, one per direction, as today.** A 429 to a fetch holds the fetch classes: `fetch_rate_limited_until` on the host's `instances` row is the `Retry-After` value capped at 1 hour, or with no header 1 minute doubling per consecutive fetch 429 up to 1 hour. A 429 to a delivery holds deliveries only (Lemmy limits its API and inbox separately): `delivery_rate_limited_until` is what `hostPacer.holdUntil` holds in memory today, now stored; the delivery's own retry time stays what `docs/PROTOCOL.md` says (the longer of `Retry-After` and the worker's growing backoff, from the row's consecutive-429 count via `ReleaseRateLimited`). A row the gate refuses without a POST is released with `ReleaseParked`, never `ReleaseRateLimited`. A `Done` whose turn started before a hold was set cannot clear it.
- **Fetch reachability** (D7). Three consecutive `Unreachable` outcomes on fetch-class turns spanning at least one minute, with no fetch success between, mark the host `unreachable` for fetches. Stored: `fetch_unreachable_since`, step, `fetch_next_test_at`. Test steps 1m, 5m, 15m, 1h, then hourly, each jittered up to 20%. While unreachable, one fetch turn per step goes out as the test; other `Background` and `InboundFetch` turns get `RetryAt` the next test. A fetch `Success` or `Answered` resets the count and clears the state; a `Local` outcome on a test turn does not advance the step; a `Done` from a turn that started before the host recovered cannot mark it again. This state only saves requests to a host already known to be down. It replaces the per-walk unreachable cache and `walkHosts`, and nothing else: `ap.Client` still returns `errors.HostGoneError` on the first connection failure, callers still defer on it at once, and `HostGoneStreaks` with `host_health_fetcher.go` (which make a recovered host's deferred items due) stay as they are. Fetch reachability never touches the delivery clocks and delivery outcomes never touch it.
- **Signature verification is never gated on reachability.** A `Verification` fetch always gets a turn subject only to pacing and the fetch 429 hold, and counts as a reachability test. A host that is talking to us can always be verified.
- **Delivery state is unchanged** (D1). `store.HostContacts`, `NextGroupState`, `SettleGroupFailure`, the counted-failure rule, the 2-hour outage gap, the probe schedule, hold expiry and restores stay as they are, in their own transactions under the host contact lock. The gate knows nothing of dead, gone or blocked: the worker's claim-time check (`holdIfHostDropped`, Group deliveries only) and `blocked_hosts` stay where they are. Legacy deliveries keep their attempt cap. The worker alone decides that a 410 is a shared-inbox gone (`HostDropReasonGone`); a 410 to the gate is just `Answered`.
- `ap.Client`'s non-connection host-gone reasons (edge status 521 to 530, parked redirect, redirect to root, too many redirects) are `Answered` to the gate.
- The gate may create an `instances` row for a fediverse host that has none (as `RecordHostGone` does today, discovery columns left NULL). Link-preview hosts never get a row: that client asks for in-memory pacing only.

### Parked work

- **Group and legacy deliveries:** the `outbound_deliveries` row, as today: `ReleaseParked` with its next attempt at the `RetryAt` time, no attempt used.
- **Follow and Undo from the service actor:** they are rare and several paths send them best-effort with no retry (an Undo on unsubscribe is only logged when it fails). They use `Wait` and additionally wait out a delivery 429 hold when it ends inside their context's deadline; otherwise the send fails as a failed send does today. `FollowRetrier` does not spend one of its five attempts on a typed `RetryAt` error.
- **Queued inbox events:** a fetch never returns `paced` to the queue (it waited). On `rate_limited` or `unreachable`, a content event defers to `backfill_deferred_items` (the 6c515b2 path) due at the `RetryAt` time, so the community's line is not blocked. An event with no content to defer (a vote, an Undo, a Delete) is released until the `RetryAt` time without using an attempt; its line waits, as it does today when a peer answers such an event's fetch with 429 or does not answer. The typed error is handled on its own, not through `isThrottled`: that helper also stops the follow reconciler's whole sweep (it means the PLC budget), and a refusal from one host must only skip that host.
- **Backfill walks:** fetches use `Wait`. A typed `RetryAt` from the community's own host before any item is collected ends the walk unstamped with the community's next retry at that time. One from the community's host after items were collected materializes what was collected and ends the walk unstamped the same way. One from any other host for a single item defers that item, due at the `RetryAt` time, and the walk goes on. A walk ended by `RetryAt` does not count as an unfinished walk. Vote seeding runs only inside a walk (`Backfill.seedCounts`): it waits out pacing as today, and on `rate_limited` or `unreachable` that post's seed is skipped and logged at Warn, as a failed seed is today. There is no later seed pass.
- **Community backfill retry:** `backfill_unfinished_walks` and `backfill_next_retry_at` on the `communities` row replace the in-memory map and the d3ac563 seeding. New retry times are jittered up to 20%. The migration sets a jittered `backfill_next_retry_at` for every accepted community that is unfinished and was followed more than an hour ago, as the d3ac563 seeding does, so the first deploy does not bring them all due. A stamped backfill and a new follow reset both columns. The "more than 20 unfinished" limit counts a community only when its retry is due, its host is not `unreachable`, and it has fewer than 3 consecutive unfinished walks (the d3ac563 rule, now on the stored count).
- **Sweeps** (listing, id walks, vote verify, deferred retries, probes): skip a host whose answer is `RetryAt` and take it up on the next sweep. The follower-host probe treats a typed `RetryAt` as "not probed": it must not call `RecordProbe(..., false)`, which would confirm a host dead. The id walk's 1-second spacing and the origin verifier's 1-a-second per-host rate (`BRIDGED_VOTE_VERIFY_HOST_RPS`) and global rate stay as caller-side limits on top of the gate turn, so neither gets faster; the verifier's own per-host backoff is removed in favour of fetch reachability; the 60-per-host candidate cap stays.

### HTTP clients

`gate.HTTPClient(class, timeout, redirectPolicy)` returns a new `*http.Client` whose transport is the one shared egress-guarded transport wrapped to take a turn per request and per redirect hop: it runs the guard's URL check first, then `Wait`, and reports `Local` for guard refusals and cancelled contexts. `ap.Client` takes its own turns (it knows the class and handles redirects itself), so it is given the shared guarded transport unwrapped: one layer takes turns, never two. `ap.Client.WaitForHost` and `ap.PacedRedirectClient` stay as a pacing-only shim over the gate until chunk 6 moves the lister and seeder to `gate.HTTPClient` and deletes both. Callers that move to `gate.HTTPClient`: the four nodeinfo caches, the follower-host probe, the lister, the seeder, link previews. Link-preview hosts and any host with no `instances` row get pacing in memory only; no row is created for them by the gate.

Out of scope and on the allowlist as they are: PLC, the Coves AppView and its image proxy (the delivery media probe only ever asks our own proxy), S3, the Cloudflare API, relays, Coves reports, the label resolver, and the atproto clients that reach user PDS hosts (`consume.HandleResolver`, `fanout.NewPDSRecordFetcher`, `hostedcommunities.Reconciler`). A test fails when a `NewGuardedHTTPClient` call appears outside that list.

## What is removed

`ap.Client`'s per-client buckets and its in-call sleep on 429 (5xx retry for request-scoped GETs stays), `HostLimits`, `outbound/host_pacer.go`, the per-walk unreachable cache and `walkHosts` verdicts, the in-memory backfill backoff and its restart seeding, the origin verifier's per-host backoff and its second client's bucket, `WaitForHost` and `PacedRedirectClient`.

## Build order (chunks for `/prd-loop`)

Each chunk leaves `main` building and its gates green.

1. **Gate core.** Package, classes, budgets, in-flight caps, reservations and staggered slots, 429 hold, reachability rule, typed `RetryAtError`, `Done` ordering by start time, all against an in-memory state store interface. Unit tests with a fake clock. Nothing wired.
2. **Stored state.** One migration: `instances.fetch_rate_limited_until`, `fetch_rate_limited_streak`, `delivery_rate_limited_until`, `fetch_unreachable_since`, `fetch_unreachable_step`, `fetch_next_test_at`; `communities.backfill_unfinished_walks`, `backfill_next_retry_at`. The Postgres state store and loading state at start. Integration tests. Nothing wired.
3. **Fetch path.** `ap.Client` GETs, `FetchMedia` and `SendActivity` take turns with `Wait` (ctx-bounded, as `waitForHost` is today), with the class from the context; the inbox handler sets `Verification` and the queue `InboundFetch`. `SendActivityAs` takes a `Delivery` turn here until chunk 4 moves that to the worker. `ap.Client` returns the typed error for `rate_limited`; reachability is not enforced until chunk 5, so `unreachable` cannot occur yet. The queue's defer and park handling for the typed error lands here. Other callers (admin subscribe, the follow retrier, the lister, the origin verifier) treat the typed error as the failed request they already handle. `WaitForHost` delegates to the gate. Follow-list overrides load into the gate, and `HostLimits` becomes a thin adapter over it so the outbound pacer keeps compiling and behaving. Remove the client buckets.
4. **Delivery path.** The outbound worker takes turns from the gate for Group and legacy deliveries (reservations, staggered parks, the short wait); remove `host_pacer.go` and `HostLimits`. A legacy delivery refused before sending is parked without using an attempt; a legacy delivery that itself gets a 429 keeps `releaseOrPoison` as `docs/PROTOCOL.md` says. The delivery hold for a 429 with no `Retry-After` uses the worker's `BackoffBase`, and a worker built without a gate (tests) makes its own from `HostConcurrency`, `HostRate`, `BackoffBase` and `Now`. The outage, settle and shedding tests pass unchanged; `host_pacing_test.go` passes with at most constructor changes; `host_pacing_override_test.go` is ported from `HostLimits` to the gate one for one.
5. **Reachability and backfill.** Enforce fetch reachability; replace the per-walk unreachable cache and `walkHosts` with it; port their tests. Persist community retry; delete the in-memory backoff and the seeding; move the follow limit to the stored rule.
6. **Remaining callers.** Nodeinfo caches, follower-host probe, lister and id walk, seeder, link previews and the origin verifier through `gate.HTTPClient` or the gate; remove the verifier's backoff, `WaitForHost` and `PacedRedirectClient`; the allowlist test.
7. **Metrics and docs.** Expvar gauges on the existing metrics output: `tidepool_hosts_rate_limited`, `tidepool_hosts_fetch_unreachable`, `tidepool_hostgate_refusals` by reason and class. `DeliveryHealth` and `tidepool_outbound_held_deliveries` stay. Update `docs/PROTOCOL.md`, `docs/CONFIGURATION.md`, `docs/ADMIN_API.md`.

## Not in scope

- Any change to the Group delivery state machine or to which failures count against a follower host.
- Limits on requests to our own infrastructure or to atproto PDS hosts.
- Inbound rate limiting of requests peers send us (`internal/ratelimit`).
- Running more than one Tidepool process (the gate keeps tokens and reservations in memory).
- Which hosts are bridged, and their configured rates.

## Scope proposals (not approved, not built)

- **Removals ahead of other deliveries.** Failure prevented: a removal waiting behind a long fan-out to the same host. It needs `ClaimNextAt` to order by priority across lines (a Delete still cannot pass an earlier Create on its own line). Smaller alternative: none inside the gate. Added work: about one chunk.
- **Admin endpoint for host state.** Failure prevented: none; it is visibility. Smaller alternative: the gauges in chunk 7. Added work: about half a chunk.
- **Per-address budget.** Dropped (D2).

## Decisions

- **D1 (reversed by the review, confirmed).** Revision 1 proposed one outage clock for both directions, fed only by connection failures and ended by any success. Both reviewers showed it breaks delivery shedding: a host that answers our fetches but refuses or fails every inbox POST would never go dead, and its deliveries would retry forever (`docs/PROTOCOL.md` counts 5xx and 4xx inbox answers as host failures and says nodeinfo answers never move the delivery clocks). Now: the delivery state machine is unchanged, and fetches get their own reachability state. Two clocks on one row, one gate in front of both.
- **D2.** No per-address budget: the 2026-12-11 capture showed 13% of new IPv4 connections to 172.64.80.1 stalling with no relation to our traffic (r = 0.02).
- **D3.** Fetch classes may hold 2 connections per host beyond deliveries' 2; one of the two is reserved for inbound fetches (added by the review).
- **D4.** Stopgap merged as d3ac563; chunk 5 replaces it and keeps its 3-unfinished-walks rule.
- **D5.** Background starvation guard, as specified above.
- **D6.** Migration numbers are taken at build time. Next free on 2026-12-12 is 115.
- **D7 (new, confirmed).** A host becomes unreachable for fetches after 3 consecutive connection failures over at least a minute, not after one. Reason: the capture measured 13% of new connections to four large Cloudflare-fronted hosts stalling; a single-failure rule would throttle them constantly.
- **D9 (new, confirmed). Build in two stages.** Chunks 1 to 4 (the gate for pacing and 429 holds, fetches and deliveries) are the part that caused the 2026-12-11 bugs; build and deploy those first. Chunks 5 to 7 (reachability, stored backfill retry, the remaining callers) follow after stage one has run in production. Reason: two review rounds kept finding carefully tuned behaviour at every seam, so smaller steps are safer than one large change.
- **D8 (new, confirmed).** "Removals first" from the original proposal is not built here; it is the first scope proposal above. Deliveries as a whole still go ahead of fetches and background work.

## Tests

Test-first, local fixtures only. Gate rules are unit-owned with a fake clock: budgets, in-flight caps and the inbound reservation, reservation order and lapse, staggered parks, the two 429 holds and their ordering rule, the reachability threshold and steps, jitter bounds. Store transitions are integration-owned. Each entry path gets one wiring test proving it takes a turn with the right class. The existing delivery pacing, outage, settle and shedding tests and the rate-override tests are the regression net and pass unchanged; the host-gone and deferred-item tests pass unchanged, and the per-walk cache and backfill-retry tests are ported one for one in chunk 5. One e2e scenario: a peer answers 429 with `Retry-After`, Tidepool restarts during the hold, and no fetch goes to that peer until the hold ends.

## Implementation notes (stage one)

Stage one (build-order chunks 1 to 4) landed on branch `prd/prd_host_gate`:

- 01 Gate core (budgets, caps, turn ledger, 429 holds) — 1bbc162
- 02 Stored 429 holds so a restart resumes them — 23098ba
- 03 Fetch path: every fetch and Follow/Undo takes a turn from one process gate — 0409ce0
- 04 Delivery path: deliveries take their turn from the gate; old pacer removed — 0be1c86

### Decisions made during the build

- **D5 removed (confirmed by the owner on 2026-12-13).** Nine review rounds of chunk 01 found ordering defects in the starvation guard each round, so the build removed it: background work has strict priority and gets a token only when no higher class under its cap is due. The guard version is local tag `hostgate-guard-version` (fdde4e8), not pushed.
- **Turn allocation is a per-class claim ledger.** Claims hold places in line, never tokens. A claim owns a slot or token only inside its due window (RetryAt minus one interval). Line order is class, then RetryAt. Each cap group has its own park cursor, and Background parks after every group on a shared override schedule. Refusals take no token. Claims of a class under a hold are left out of the line. A refused newcomer is placed after the due live claims ahead of it. The rules are in the turn-allocation comment in `internal/hostgate/acquire.go`.
- **Bare-IRI Announce under a hold.** It parks attempt-neutrally when the hold ends within `INGEST_PARK_DELAY`, otherwise it defers.
- **Inbox rotation.** A re-resolved inbox on the same pacing host waits in place for its token for up to 10s; past that, the 404/410 counts as the attempt. A re-resolved inbox on a different host parks attempt-neutrally.
- **Re-subscribe under a delivery hold** keeps its new `follow_activity_id` after the failed send, as any failed send does today.
- **Follow retrier refund.** An attempt refused before any Follow or Undo was sent is refunded through `store.Communities.RefundClaimedFollowAttempt`, fenced on `follow_requested_at`.
- **Migration.** `116_instance_rate_limit_holds.sql` (built as 115; renumbered when inline images took 115 on main) adds `fetch_rate_limited_until`, `delivery_rate_limited_until` and `fetch_rate_limited_streak` to `instances`.

### Facts for stage two

- `Acquire(host, class, callerKey, now)`: a caller reuses its callerKey across retries to keep its place; an empty callerKey is a newcomer every time.
- `Wait` past the context deadline returns an error wrapping `context.DeadlineExceeded`, not `*RetryAtError`; `ap.Client` maps it to `ap.ErrRateLimitWait`.
- `Done(ctx, outcome)` saves with `context.WithoutCancel`. `Done` on a nil `*Turn`, or with a zero or unknown Outcome, returns an error.
- `(*hostgate.Gate).Held(host, class)` returns the hold as a `*RetryAtError`, or nil.
- `hostgate.PacingKey(host)` gives the pacing key, which keeps a non-default port; holds are stored under the bare hostname. `RetryAtError.Host` is the pacing key.
- `hostgate.MinimumPerHostRPS` (0.1) and `hostgate.MaximumPerHostRPS` (5.0) bound follow-list overrides.
- `store.NewHostGateStates(db)` implements `hostgate.StateStore`; wire it as `hostgate.Options{Store: store.NewHostGateStates(db)}`. `SaveHold` stores the later of the stored and new times; a save that may not create the row returns (false, nil) when the row is missing.
- An answered 429 returns `ap.HTTPError` 429 and `*hostgate.RetryAtError` together; a refusal before sending returns `*hostgate.RetryAtError` alone.
- `Background` is limited to 1 request in flight per host.
- `make e2e` cannot run from a worktree outside `~/Code`: the compose build reads the sibling `coves` checkout.

### Deferred and still open

- Chunk-03 review suggestion: the deferred-item replies-hold test reaches only one of its three branches.
- Skipped review suggestions: an empty-`inboxHost` guard in the worker, and a wiring test for `HostRates`.
- The local PLC on localhost:3002 was down for every gate in the build, so the 4 PLC identity tests (TestMintedIdentityEndToEnd, TestMintActor_AgainstRealPLC, TestMintActor_HandleCollisionSuffixes, TestUpdateHandle_AgainstRealPLC) skipped throughout.

Stage two (PRD chunks 5 to 7) is not built.
