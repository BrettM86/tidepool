# Admin API

Every route needs `Authorization: Bearer $ADMIN_TOKEN`. A missing or wrong
token gets 401. The routes are served on the bridge's own `Host`. Production
publishes `127.0.0.1:8091` on the host for admin calls, so they do not go
through Caddy.

Request bodies are JSON. Successful responses are JSON unless the row says
otherwise. Most errors are plain text; the admissions routes return JSON
errors.

## Routes

### Communities and profiles

| Route | What it does | Body and answers |
|---|---|---|
| `POST /admin/communities` | Subscribes to a community: WebFinger, fetch the Group, materialize it, send a signed `Follow`. | `{"community":"!name@instance"}` or a Group URL. **202** with state `pending`; **200** if already accepted; **404** community not found; **422** the community cannot be bridged (for example `#nobridge`) or has no inbox; **409** the community is removed by a Coves community `!takedown`; **502** the remote failed. A `rejected` or `gave_up` community is subscribed again: a `gave_up` one whose `Follow` went out gets `Undo{Follow}` first, its retry budget restarts at attempt 1 and its provenance becomes manual. When that `Follow` cannot be delivered the answer is **502** and the community stays `pending` at attempt 1, as a failed re-subscribe of a `pending` community does: the retrier follows it up and moves it to `gave_up` again if the peer stays unreachable, and the follow-list sweep does not subscribe it again. |
| `DELETE /admin/communities` | Unsubscribes: sends `Undo{Follow}` and clears the follow state. Records stay; new content stops. | Same body. **200**; **404** not bridged. Local state is cleared even when the remote cannot be reached. During a Coves community removal it also records that the community was not followed, so the removal's negation does not follow it again. |
| `GET /admin/communities` | Lists `accepted`, `pending`, `rejected` (the community answered `Reject`) and `gave_up` (the final retried `Follow` went unanswered) subscriptions. | **200** `{"communities":[…]}`. |
| `POST /admin/communities/backfill` | Queues an outbox backfill in the background. At most 4 run at once. A community already queued or walking is not queued again. | `{"community":…}`. **202**; **404** not bridged; **409** the community is removed by a Coves community `!takedown` (nothing is queued). |
| `POST /admin/communities/refresh-profile` | Re-materializes `community.profile` without waiting for `PROFILE_REFRESH_TTL`. Use it to add new record fields to communities that are not posting. | `{"community":…}` runs now: **200**, **404** not bridged, **422**, **502**. `{"all":true}` walks every bridged community in the background: **202** `{"communities":N}`, **409** while a community walk runs. Sending both keys is **400**. |
| `POST /admin/users/refresh-profile` | Re-materializes `actor.profile` for every bridged person. Use it to add new record fields such as `origin`, `originUsername`, `originUrl`. | Body must be exactly `{"all":true}`; anything else, including unknown keys or trailing data, is **400**. **202** `{"users":N}`; **409** while a user walk runs. |
| `POST /admin/communities/reconcile` | Runs one follow-list sweep now and answers when it ends. A sweep can take minutes (see [Pacing](#pacing)), so the response's write deadline is 10 minutes, and that includes any wait behind a running sweep. A client that drops does not cancel the sweep. A sweep that outlasts the deadline still finishes, and the client gets no result. | **200** `{"subscribed":[…],"unsubscribed":[…],"failed":[…],"suppressed":[…],"nsfw_skipped":{…}}`. `suppressed` holds the actor ids of removed communities the sweep did not follow. `nsfw_skipped` maps each `skip_nsfw` host to the number of its communities the sweep left out or refused as NSFW, and is `{}` when there are none. `subscribed` and `failed` hold follow-list entries, and actor ids for listed communities. `unsubscribed` and a failed unfollow in `failed` hold group ids. A listed community left for a later sweep appears nowhere in the response. **500** `reconcile failed: …`. A parse failure or a failed read of the subscription table makes no subscription changes, but the outbound sets may already be applied. A sweep ended by shutdown keeps the changes it made. A failed community listing is not a 500. **501** `FOLLOW_LIST_PATH` is unset. |

Both refresh walks go one item at a time with a pause between them. The
community walk and the user walk can run at the same time. Progress and a final
`done`/`failed`/`skipped` summary go to the log. Shutdown stops a walk at its
next item.

The user walk re-checks consent for each user. A user who still has
`#nobridge` stays without a profile and counts as skipped. A user who removed
it is bridged again. A user who added it since is scrubbed. Tombstoned users
are never fetched.

### Repair and cleanup

| Route | What it does | Body and answers |
|---|---|---|
| `POST /admin/reemit` | Re-emits a repo's records on the firehose as delete-then-create pairs with identical values, so at-uris and CIDs do not change. Fixes the relay cold-start gap. | `{"did":"did:plc:…"}` for one repo; `{}` or an empty body for every active repo. Tombstoned repos are skipped. **200** `{repos, failed, result:[{did, records, reemitted, skipped_banned, skipped_unknown_community, error?}]}`; `records` is every record in the repo, `reemitted` the ones deleted and recreated, `skipped_banned` the comments left alone because their author is banned in their community, `skipped_unknown_community` the comments left alone because their community cannot be determined. |
| `POST /admin/objects/sweep-deleted` | Deletes bridged objects whose origin now serves a tombstone. | `{"ap_ids":[…]}`, at most 200 ids (**400** above that). **200** `{requested, swept, deleted, failed, truncated, result:[{ap_id, outcome}]}`. Safe to re-run. |
| `POST /admin/inbox/replay-bans` | Re-decides every recorded upstream ban that carried `removeData` and removes the bridged author's content it covers. Cleans up bans received before Tidepool acted on `removeData`. | `{"dry_run":true}` or `{"dry_run":false}`. An empty body or `{}` is **400**. **200** `{dry_run, bans:[{activity_id, subject, scope, community, removed, error?}], removed_total}`. |
| `POST /admin/moderation/backfill-removal-withholds` | Withholds the blobs of content a community removed before removals withheld blobs. Walks every `social.coves.community.removal` record in every community repo Tidepool holds (posts and comments); each subject whose record is in a Tidepool-hosted repo gets one `community-removal` withhold, under the removal record's code, per blob CID its current record references that has none. A subject not hosted here (a native Coves post or comment) is skipped and counted. Bytes are kept. Run it once after deploying the release that added community-removal withholds; it is idempotent, so a second run adds nothing. | `{"dry_run":true}` reports what it would add and writes nothing; `{"dry_run":false}` writes. An empty body or `{}` is **400**. **200** `{dry_run, added:[{subject, community, cids}], already_withheld, skipped_unhosted, failed}`: `added` lists each subject that got (or would get) a new row with the CIDs added, `already_withheld` counts hosted subjects that needed none, `skipped_unhosted` counts removal records whose subject Tidepool does not host, `failed` counts removal records (and community repos) that could not be processed; each is logged and the walk goes on. A deleted (tombstoned) community's removals are still back-filled. |
| `POST /admin/moderation/backfill-ban-records` | Publishes a `social.coves.moderation.ban` record into the community repo, at the digest rkey of the subject DID, for every community ban in force now that was accepted before community bans became ban records. Native personas come from the `community_bans` rows in force (permanent, or `expires_at` after now); the record's `createdAt` is the row's `banned_at`. Bridged persons hold no row, so their bans are rebuilt by replaying the recorded announced `Block` and `Undo{Block}` inbox events in inbox id order, each judged at its own `received_at`: a `Block` in force at receipt replaces the standing ban, a `Block` already over at receipt replaces nothing, and an `Undo{Block}` lifts the standing ban unless the stale-unban rule keeps it (the standing ban is in force and outlives the expiry the Undo names). The final standing ban is published only if it is in force now; its `createdAt` is the deciding event's `received_at`. A later poisoned or unparseable ban event for the same community and subject, or one still pending in the inbox queue, makes that ban undecidable: it is reported, not published. Live moderation keeps running during the back-fill, so a record is written only where none stands (a standing record is the live path's, and is never overwritten) and only create-only, so a record written live between the read and the write is kept. Right before each write the source is read again: a native ban no longer in force in `community_bans` is not published, and a bridged ban with a ban event received after the run read the history is reported undecidable. A live unban landing in the moment between that re-read and the write can still leave a record; running the back-fill while no moderation arrives closes that gap. `replay-bans` is unchanged by it. Run it once, after Coves deploys ban-record indexing; it is idempotent, so a second run publishes nothing. | `{"dry_run":true}` reports what it would publish and writes nothing; `{"dry_run":false}` writes. An empty body or `{}` is **400**. **200** `{dry_run, published:[{community, subject}], already_published, undecidable:[{community, subject, activity_id}], skipped_unminted, failed}`: `published` lists each (community DID, subject DID) whose record was written (or would be), `already_published` counts bans in force whose record already stands, whatever it says, `undecidable` names each bridged ban left unpublished with the inbox event that makes it undecidable, `skipped_unminted` counts (community, actor) pairs whose recorded ban names a Lemmy user Tidepool never minted, and `failed` counts bans whose record could not be read or written; each is logged and the run goes on. Bans not in force now appear nowhere. |
| `POST /admin/media/backfill-aspect-ratios` | Gives every live bridged post image without an `aspectRatio` the width and height of its stored bytes, so Coves clients size the frame before the image loads. Bytes come from Tidepool's own blob store; nothing is fetched upstream and no PLC write is made. Each changed post gets one new version (Coves marks it edited), and a postv2's acceptance is repinned to it. An image whose bytes are withheld, missing or unreadable is left without one. Run it once after deploying the release that records ratios on new posts, then once more: it is idempotent, and every run also re-points each postv2's acceptance at the post's current version, so the second run updates nothing and heals a pin left behind by a run cut short or a live edit that landed mid-run. A run cut short by the client disconnecting can simply be run again. | `{"dry_run":true}` reports what it would change and writes nothing; `{"dry_run":false}` writes. An empty body or `{}` is **400**. **200** `{dry_run, updated, images_set, already_set, unreadable_images, without_image_embed, gone, failed}`: `updated` counts posts that got (or would get) a new version (a post whose acceptance repin then failed is also counted in `failed`), `images_set` the images given a ratio, `already_set` the images that had one, `unreadable_images` the images left without one (bytes withheld, missing or unreadable, or no blob ref), `without_image_embed` the posts with no images embed, `gone` the posts deleted while the run walked them or whose repo is frozen (posts deleted before the run are not walked), and `failed` the posts that could not be processed; each is logged and the walk goes on. |
| `POST /admin/media/backfill-shared-removal-blobs` | Stores the image bytes of live bridged posts that a community removal of another post by the same author refused. Before a community-removal withhold followed live posts, removing one post refused the store of the same image (same CID) for every other post of its author, so those posts reference an image with no stored bytes and getBlob answers not-found. Run `POST /admin/moderation/backfill-removal-withholds` first. The run first rebuilds every hosted repo's record blob reference index (bookkeeping only; a dry run does it too); each repo is rebuilt under its global commit lock, so run it in a quiet window. It then selects the live fediverse posts whose record references a CID with no stored bytes under its owner that only other subjects' community-removal withholds name (the post itself not removed, no operator or label withhold). Not in a dry run, it re-fetches each selected post's object (refusing an answer whose id is not the post's or whose `attributedTo` is on another authority), re-fetches its media and stores only the post's missing CIDs; it never changes a record. Run it once after deploying the release whose community-removal withholds follow live posts: a dry run first, then a real run, then a dry run that should report `affected` 0 or only posts the real run reported `unrecovered`, `gone` or `failed`. `scripts/count-shared-removal-blob-gaps.sql` counts the same posts from psql once any run has rebuilt the index. A run cut short can simply be run again. The run stops on a cancelled request (no answer is written), and with **500** on a failed repo listing, gap read or mapping read, or a byte-store outage. | `{"dry_run":true}` reports what it would do and stores no bytes; `{"dry_run":false}` stores. An empty body or `{}` is **400**. **200** `{dry_run, indexed_repos, index_failed, affected, recovered, unrecovered, gone, failed}`: `indexed_repos` counts the repos whose index was rebuilt, `index_failed` the repos whose index could not be rebuilt (each logged with its DID), `affected` the selected posts, `recovered` those whose missing bytes are all stored after the re-fetch, `unrecovered` those still missing a blob (the image origin failed or the image changed; each is logged with its `at_uri`, `ap_id` and missing CIDs and stays a candidate), `gone` those whose object the origin answers deleted or unavailable, and `failed` those that could not be processed (including an object refused for its authority); each is logged and the run goes on. |
| `POST /admin/actors/purge` | Purges a native Coves person actor: sends `Delete{Person, removeData:true}` to every inbox its content reached, undoes its standing votes, and tombstones the actor so it answers 410 from then on. | `{"did":"did:…","dryRun":true}` or `false`. **200** `{did, actorId, kind, enabled, deliveryPaused, tombstoned, inboxes, standingVotes, dryRun}`; **400** missing `dryRun` or a missing or invalid `did`; **404** no native actor for that DID; **422** the actor is not a person; **501** `CONSUMER_ENABLED` is off. |

Re-emit: records committed before a relay first subscribed are never emitted
again on their own, so a Jetstream-fed AppView cannot index them. If a record
is deleted and then fails to recreate, it is gone from the repo. The response
marks it `RECORD DROPPED` and the log line `reemit: recreate failed after
delete` carries the details for manual recovery.

Re-emit skips a comment whose author (the repo's DID) has a
`social.coves.moderation.ban` record in force (permanent, or `expiresAt` after
now) in the comment's community, and counts it in `skipped_banned`. Coves
records a permanent `community_ban` hide on every comment it indexes while a
ban stands, including a comment re-created after a delete, and that hide
survives the unban and any restore. Re-emitting would hide the author's
earlier comments in that community for good. The comment's community comes
from its stored mapping (`ap_objects.community_did`), so a comment under a
native Coves postv2 in a repo Tidepool does not host, or under a deleted root,
still resolves. With no stored community it comes from the thread root: a
legacy post's repo, or a postv2's `community` field. A comment whose community
cannot be determined is not re-emitted, because no ban can be ruled out for
it, and is counted in `skipped_unknown_community`. If the mapping or the ban
record cannot be read, the repo stops there with `error` set, and its
remaining records are not re-emitted.

Delete sweep:

- Each id is fetched again from its origin. A redirect to another origin
  refuses the fetch.
- An object is deleted only when the origin answers HTTP 410 or serves an
  ActivityPub `Tombstone`.
- Lemmy also answers 410 for a comment its moderators removed. A fediverse
  comment whose community holds a removal record for it, before or after the
  fetch, reports `removed-by-moderator` and is left alone, so the moderators
  can still restore it. A fediverse comment whose community cannot be
  determined reports `error` and is left alone. Native comments are excluded:
  Tidepool's own serving never answers 410 for a Lemmy removal.
- Live objects, unknown ids, actor profiles and 404s are reported and left
  alone. A 404 also covers the 401 or 403 that a secure-mode instance returns
  for objects it will not show, so it means "not visible", not "deleted".
- `"truncated":true` (`swept` below `requested`) means the client hung up
  mid-batch. The remaining ids were never checked. Run them again.

Ban replay:

- Bans that ran out of retries (poisoned) are included. An Announce received
  only as an id is not replayed.
- A dry run lists each ban that would remove something, with the at-uris it
  would remove, and changes nothing.
- A real run cannot be undone. Running it again removes nothing new.
- A ban that fails to be decided, selected or removed is reported with an
  `error` field and logged at error level, and the run continues. A removal
  that failed partway may already have removed some records that its entry
  does not list. The next run removes the rest.
- `removed_total` counts only bans that completed.
- Each applied ban is logged as `ban replay applied a ban` with its inbox
  `activity` id and inner `block` id.

Actor purge:

- Use it for spammers. They never write the `deleteRemote` opt-out or delete
  their account, so the automatic purge never runs for them.
- `dryRun` is camelCase here; replay-bans uses `dry_run`. It is required, so a
  forgotten flag never purges.
- A dry run changes nothing and reports what a real run would reach.
- A real run cannot be undone. It first pauses and disables the actor, then
  reads its inboxes and votes, then queues the Deletes and Undos. The counts in
  the answer are taken before the purge. Running it again sends nothing new to
  inboxes already reached.
- The Deletes and Undos are outbound deliveries, sent by the outbound workers.
- Community actors cannot be purged here.
- Wrapper script: `scripts/purge-actor.sh <did> [--execute]`, dry run by
  default. Runbook: [DEPLOY.md](DEPLOY.md) §3.

`POST /admin/dns/reconcile`, `POST /admin/inbox/replay-bans`,
`POST /admin/moderation/backfill-removal-withholds`,
`POST /admin/moderation/backfill-ban-records`,
`POST /admin/media/backfill-aspect-ratios`,
`POST /admin/media/backfill-shared-removal-blobs` and
`POST /admin/actors/purge` extend their own write deadline to 10 minutes, past
the server's 30-second write timeout, so a long run still returns its result.

### DNS and handles

| Route | What it does | Body and answers |
|---|---|---|
| `POST /admin/dns/reconcile` | Runs one NS delegation pass now and returns its result. Waits behind a pass that is already running. | **200** with the result; **500** `{error, result}` when the pass fails, including when it stops at `DELEGATION_MAX_NS_RECORDS` (a normal state); **501** `CLOUDFLARE_API_TOKEN` is unset. The result is also logged as `delegation pass finished` with the created and pending labels. |
| `POST /admin/handles/migrate` | Starts a paced background handle rename. Forward by default; `{"rollback":true}` rolls back. `{"mode":"community-bare"}` moves persons off communities' bare labels and then `c-` communities to their bare label; add `"rollback":true` to reverse it, or `"dry_run":true` to list the planned renames. | Optional `"dids":["did:plc:…"]` limits the run; without it, every remaining candidate for that mode is included. **202** accepted; **200** for a dry run, `{persons:[{did, handle, target}], groups:[{did, handle, target, displaces?}], person_count, group_count}` with no writes: `displaces` is the DID of the person the community's rename moves off its bare label first, omitted when none; a community the run would leave at `c-` with `handle_invalid` (its bare label held by another community, a deleted person, a person's pending handle only, or a person with another rename pending) is not listed; each person's `u-` target is computed on its own, so two listed persons whose targets compete for the same `u-` label can end with different suffixes in the run. **409** when another run is active (a dry run is answered even then); **400** a body that is not one JSON object, unknown keys, trailing data, a null or wrongly typed `rollback`, `mode` or `dry_run`, an unknown `mode`, `dry_run` without `"mode":"community-bare"` (or with `rollback`), or an empty `dids` list. |
| `GET /admin/handles/migrate` | Reports migration progress. | **200** `{running, mode, started_at, did_limited, remaining, rollback_remaining, pending, migrated, errors, community_bare}`. `mode` is `forward`, `rollback`, `community-bare`, `community-bare-rollback`, or null when idle. `errors` counts failures by code. `community_bare` is `{persons_remaining, groups_remaining, rollback_remaining}`. |

Pending handle reservations survive failed PLC updates. A run interrupted by
shutdown resumes in its original mode at the next boot. The pace is
`PLC_WRITES_PER_MINUTE`, shared with DID mints, unless
`PLC_UPDATES_PER_MINUTE` is set, which gives updates a separate budget; see
[HANDLE_SCHEME.md](HANDLE_SCHEME.md).

### Outbound delivery and admissions

| Route | What it does | Body and answers |
|---|---|---|
| `GET /admin/outbound` | Counts deliveries by state (`pending`, `poisoned`, `cancelled`, and so on). | **200** `{"by_state":{…}}`. Answers even with the consumer off and no workers; an empty queue then is accurate. |
| `POST /admin/outbound/redrive` | Moves poisoned deliveries back to pending. | `{"activity":"…"}`, `{"community":"…"}` (a community AP id, or a hosted Group's actor id for its Group-signed deliveries), or `{"all":true}`. **200** `{"redriven":N,"superseded":M}`. **400** with no filter: an unscoped redrive is refused. |
| `POST /admin/outbound/cancel` | Cancels an actor's or a community's pending deliveries, for consent withdrawal or community removal. | Exactly one of `{"actor":"did:…"}` or `{"community":"https://…"}` (a hosted Group's actor id matches its Group-signed deliveries), otherwise **400**. **200** `{"cancelled":N}`, and for an actor `"rebuilt":M`. An actor cancel leaves the actor's moderation Announces (removal, ban, roster) pending and first rebuilds them for the service Person (`@moderation`), so they still reach peers but never as that actor. Only Announces pending at the time of the call are rebuilt; rows held for refusal settlement are not. With no service Person minted nothing is rebuilt: the moderation Announces' pending deliveries, claimed ones included, are marked `awaiting_service_person` (their `reroute_reason`, which no retry or park rewrites; only the rebuild for the service Person clears it), and the worker never sends them as that actor. At each claim, and again just before the POST for a row a worker already held when the cancel ran, it sends them as the service Person once that Person exists, and until then (or while a dry run is on) parks them (`last_error_class` `awaiting_service_person`), so they hold their Group's queue to that inbox. A POST already on the wire when the cancel commits is not recalled. The actor's other work is still cancelled, and the answer adds `"service_person_absent":true` and `"awaiting_service_person":K`, the deliveries marked. |
| `GET /admin/admissions` | Lists acceptance decisions. | Optional `?status=` and `?community=`. **200** `{"admissions":[{post, community, status, decisionCode, evaluatedCid}]}`. **404** when `CONSUMER_ENABLED` is off. |
| `POST /admin/admissions/readmit` | Runs admission again for one rejected post. | `{"post":"at://…"}`. **200** `{post, status, decisionCode, enqueued}`, also when the post is still rejected; **404** no admission for that post, or `CONSUMER_ENABLED` is off; **422** no stored record snapshot to re-run from. |

Cancel is terminal: a cancelled delivery is never claimed again, and
`redrive` revives only `poisoned` rows. That includes a Group delivery of an
owed kind the worker cancelled `host_refused` (a live follower host refused
it for `MaxAttempts` counted failures, or answered the dedupe body after
refusing it; see
[PROTOCOL.md](PROTOCOL.md#group-delivery-retry-outage-and-settle)): no redrive and no owed
retry sends it again. A legacy bridged delivery is poisoned when a retryable
failure finds it at its attempt cap (8). A legacy delivery whose stored inbox
answers 404 or 410 re-resolves the inbox once and POSTs again; when that POST
fails, even with a 429, it is poisoned `inbox_gone` at once (a vote `Undo` is
retried on a transport failure, 401, 408, 429 or 5xx instead). The 429 still
holds deliveries to that host, so redrive such a delivery after the hold ends
(see [PROTOCOL.md](PROTOCOL.md#group-fan-out-pacing)). Redrive also skips a poisoned vote Undo
once the user has a newer vote on the same post (a vote flip) that the peer
holds or can still receive (delivered, or a delivery of it still pending), and
counts it in `superseded`. Lemmy matches an Undo of a vote by actor and post,
so sending the old Undo would remove the newer vote on the peer. The skipped
Undo stays `poisoned`; it is not owed, because the newer vote replaces the old
one on the peer. If the newer vote's deliveries were all cancelled or poisoned,
it will never reach the peer, so the old Undo is redriven. A poisoned Like or
Dislike is skipped and counted in `superseded` the same way unless the user's
vote row is still live under that very activity: once the vote was flipped,
re-cast, deleted or is being withdrawn, sending the old vote would overwrite
the newer state on the peer. A delivery that a worker is already
sending can still reach the peer. To pause delivery and resume it later, use the
kill switches in [CONFIGURATION.md](CONFIGURATION.md#outbound-federation).

A community cancel of a hosted Group (its actor id) cancels every pending
Group-signed delivery of the Group, its removals and restores, author
`Delete`s, bans and unbans, roster `Add`s and `Remove`s and `Delete{Group}`
included. They are cancelled with no class and recorded owed nowhere, so
neither the owed-transition retry nor any replay sends them again: peers keep
what those deliveries would have removed. Only `pending` rows are cancelled, and
not those held for settlement: rows `held` at the time of the call (on a
dropped host or behind a takedown, for example) stay held and go out when
their hold is released, a Restore of their host for one. To pause a hosted Group and send
its queue later, list its actor id under `outbound_disabled_communities` in
the [follow list](#declarative-follow-list-follow_list_path) instead; its
deliveries wait parked and go out in order once the entry is removed.

The admissions routes exist only when `CONSUMER_ENABLED` is on, so a 404 from
`GET /admin/admissions` means the consumer is off.

### Blocked hosts and Group followers

The block list keeps a remote host from following hosted Groups. A host is
stored as a bare hostname: lowercased, with any `:port` and trailing dot
removed. An internationalized name is stored in its ASCII (punycode) form and
an IPv6 literal in its canonical compressed form, so `bücher.example` and
`xn--bcher-kva.example`, or `[2001:db8:0::1]` and `2001:db8::1`, name the same
block. The match is exact: blocking `bad.example` does not block
`sub.bad.example`. A `Follow` or `Undo{Follow}` of a served hosted Group
signed from a blocked host, or from a host with no such canonical form, gets
**403** at the inbox and counts in `tidepool_inbox_blocked_host_refusals`. A
`Follow` still waiting in the inbox queue when the block commits records no
follower and sends no `Accept`. The block cancels every pending Group-signed
delivery to an inbox on the host (an `Accept` or a fan-out `Announce`) with
class `host_blocked`, and removes the host's follower rows, so the host gets no
further fan-out. Every other delivery from that host is handled as before.
Changes apply at once, with no restart.

| Route | What it does | Body and answers |
|---|---|---|
| `GET /admin/blocked-hosts` | Lists the blocked hosts, ordered by host. | **200** `{"blocked_hosts":[{host, reason, created_by, created_at}]}`. |
| `POST /admin/blocked-hosts` | Blocks a host, cancels pending Group-signed deliveries to it and removes its followers from every hosted Group. Their subscription records are deleted by the next subscription sweep. | `{"host":"bad.example","reason":"…","created_by":"…"}`; `created_by` defaults to `admin`. **201** `{"host":"bad.example","removed_followers":N}`. **400** not a bare hostname or IP literal (a scheme, path, `@` or space); **409** already blocked. |
| `DELETE /admin/blocked-hosts/{host}` | Unblocks a host. Removed followers are not restored. | **204**; **404** host not blocked. |
| `GET /admin/groups/{did}/followers` | Lists a hosted Group's followers with each one's subscription state: `pending`, `subscribed` or `consent_withheld` (see [PROTOCOL.md](PROTOCOL.md#follows-of-hosted-groups)). A follower being removed is not listed. | **200** `{"followers":[{actor_id, inbox, state, subscription_state, follower_did, created_at}]}`; `follower_did` (the follower's Tidepool DID) only once its subscription record is written. |
| `DELETE /admin/groups/{did}/followers?actor=<actor id>` | Removes one follower from a hosted Group and deletes its subscription record (the subscription sweep retries a deletion that fails). | **204**; **400** no `actor`; **404** no such follower. |

### Blob withholds

A withheld CID is neither stored nor served for any owner DID:
`com.atproto.sync.getBlob` answers 404 `BlobNotFound`, exactly as for a CID
never stored, and the materializer keeps the blob ref in rebuilt records
without storing bytes. `cid` takes any multibase spelling of the CID; every
answer uses canonical CIDv1 base32. `actor` is the operator's label for the
audit trail; each action records its own and never overwrites another's.

| Route | What it does | Body and answers |
|---|---|---|
| `POST /admin/blobs/withhold` | Places an operator withhold on a CID. Idempotent: while one is active, the call changes nothing and returns the existing state. | `{"cid","reason_code","actor"}` plus optional `"moderation_action_id"` and `"csam_case_id"`. `reason_code` is `illegal-content`, `csam` or `operator-discretion`. **200** state; **400** unparseable cid, other reason code, or empty actor. |
| `POST /admin/blobs/lift` | Lifts the active operator withhold. The row is kept with `lifted_at` and `lifted_by`. | `{"cid","actor"}`. **200** state; **404** no active operator withhold; **400** unparseable cid. |
| `POST /admin/blobs/delete-bytes` | Deletes the CID's stored bytes for every owner DID. The withhold stays active. A repeat call keeps the first `deleted_at` and `bytes_deleted_by`. | `{"cid","actor","confirm":true}`. **200** state; **404** no active operator withhold; **400** unparseable cid or `confirm` absent or false. |
| `GET /admin/blobs?cid=` | Inspects one CID. | **200** state; **400** unparseable cid. |
| `GET /admin/blobs/withholds` | Lists the active operator withholds. | **200** `{"withholds":[…]}`. |

The state is `{cid, withholds, bytes_deleted, stored_owners,
pending_object_deletes}`. `withholds`
holds every row for the CID, active and lifted, each with `source`, `scope`,
`reason_code`, the actor labels and `created_at`, `lifted_at`, `deleted_at`.
A row without `lifted_at` is active. `stored_owners` counts the DIDs still
holding the bytes. `pending_object_deletes` counts the CID's rows in the
bucket object delete queue (always 0 in postgres mode). A recent upload leaves
a row until the next sweep, so a non-zero count on inspect can be normal;
`delete-bytes` processes every row for the CID before answering, so a non-zero
count in its answer means a bucket delete failed and the sweeper retries it
every minute.

Automatic deletes (site bans, `Delete{Actor}`, nobridge scrubs) keep the
bytes of a CID under an active operator withhold, so `delete-bytes` is the
only way they are removed.

Operator procedure for illegal media:

1. Withhold the CID first. Serving stops at once for every owner.
2. For apparent CSAM, preserve the material outside Tidepool as your legal
   process requires before going further. The withhold makes `getBlob` refuse
   the bytes and no admin route returns them, so export them from the
   database on the host, using the canonical CID from the withhold answer.
   First count the stored rows:

   ```sh
   docker exec -i tidepool-prod-postgres psql -U tidepool -d tidepool -XAt \
     -c "SELECT count(*) FROM blobs WHERE cid='<canonical cid>'"
   ```

   This command must exit 0. A count of 0 means no bytes are stored for that
   CID, so there is nothing to preserve. Otherwise export the bytes in bash,
   with `pipefail` so a failed `docker exec` or `psql` fails the pipeline:

   ```bash
   set -o pipefail
   docker exec -i tidepool-prod-postgres psql -U tidepool -d tidepool -XAt \
     -c "SELECT encode(bytes,'base64') FROM blobs WHERE cid='<canonical cid>' LIMIT 1" \
     | base64 -d > evidence.bin \
     && test -s evidence.bin && echo "evidence saved"
   ```

   Go on to step 3 only when this prints `evidence saved`. If the pipeline
   exits non-zero or `evidence.bin` is empty, stop and do not run
   `delete-bytes`. `blobs` holds one row per owner DID with identical bytes,
   so `LIMIT 1` is enough. Do not use `COPY ... (FORMAT binary)`: its output
   carries a header and field framing, not the raw bytes.
3. Delete the bytes with `"confirm":true`. This removes the rows, but the
   bytes can remain in dead tuples until `VACUUM` reclaims them, in the WAL,
   and in database backups and dumps taken before the delete.

Lifting restores serving only while the bytes are still stored. After
`delete-bytes`, a lift lets the CID be stored again the next time its media
is fetched. Never lift a `csam` or `illegal-content` withhold after
`delete-bytes`: the next fetch stores the material again.

### Reports

| Route | What it does | Body and answers |
|---|---|---|
| `GET /admin/divergence` | Runs one reconciliation sweep and returns the report. Read only. | **200** report; **500** when any part of the sweep fails, with no partial report. Details go to the log. |
| `GET /admin/metrics` | Tidepool's expvar counters (keys starting `tidepool`). Go's `cmdline` and `memstats` are left out. | **200** JSON object. |

`tidepool_lexicon_validation_failures` above zero in production means
materialized records failed lexicon validation and were written anyway.
Investigate.

`POST /admin/communities/backfill`, `/admin/reemit`,
`/admin/objects/sweep-deleted`, `/admin/inbox/replay-bans`,
`/admin/moderation/backfill-removal-withholds`,
`/admin/moderation/backfill-ban-records`, `/admin/divergence` and the `/admin/outbound*` routes answer 501 when their
component is not built. The `tidepool` server builds all of them, so a 501
from one of these is a bug.

## Subscribing to communities

```sh
# Follow: WebFinger, fetch Group, materialize the community, send a signed Follow.
curl -X POST localhost:8091/admin/communities \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"community":"!technology@lemmy.world"}'

# List subscriptions.
curl localhost:8091/admin/communities \
  -H "Authorization: Bearer dev-admin-token"

# Backfill on demand.
curl -X POST localhost:8091/admin/communities/backfill \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"community":"!technology@lemmy.world"}'

# Re-materialize every community profile (202; 409 if a walk is running).
curl -X POST localhost:8091/admin/communities/refresh-profile \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"all":true}'

# Re-materialize every user profile (202; 409 if a walk is running).
curl -X POST localhost:8091/admin/users/refresh-profile \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"all":true}'

# Unfollow (Undo{Follow}).
curl -X DELETE localhost:8091/admin/communities \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"community":"!technology@lemmy.world"}'
```

A new subscription is `pending` until the community's `Accept` reaches
`/inbox`. The `Accept` sets it to `accepted` and queues an outbox backfill.

Lemmy often skips the `Accept` for the first `Follow` from a new peer. The
bridge retries a subscription still `pending` after 2 minutes. The budget is 5
attempts: the subscribe's own `Follow` is the first, and each retry claim uses
one, with one exception: a claim that sent nothing gives its attempt back and
the next claim repeats the same step. That is a claim whose Group fetch was
answered 429 or refused by a host hold, or whose `Follow` or `Undo{Follow}` a
host hold refused before it was sent. An unsent `Undo`'s refund also puts the
outstanding `Follow` id back, so a delayed `Accept` or `Reject` of that
`Follow` still matches. A `Follow` or `Undo` the peer answered 429 was sent
and uses its attempt. Claims alternate `Undo{Follow}` and a `Follow` with a fresh activity id,
so the schedule is Follow, Undo, Follow, Undo, Follow. The last attempt always
follows. PieFed and PyLova do not re-Accept a member's `Follow`, so the `Undo`
goes first, on its own claim. Only an `Accept` for the outstanding `Follow`'s
id counts. Subscribing an already pending community sends `Undo`, waits 3
seconds, then sends a fresh `Follow`. Every subscribe restarts the budget at
attempt 1. When the final `Follow` is still unanswered 2 minutes after it went
out, the row moves to `gave_up` and an error is logged; an `Accept` of that
final `Follow` still sets it to `accepted`. A `Reject` of the outstanding
`Follow` sets the row to `rejected`, and a later `Accept` is ignored. A
`Reject` naming no `Follow` id, or refusing something other than a `Follow`,
is skipped. Neither the retrier, the follow-list sweep nor a removal's
negation follows a `rejected` or `gave_up` community again: subscribing it
restarts the full retry schedule at attempt 1 (a `gave_up` community gets
`Undo` first, as a `pending` one does). Subscribe, unsubscribe and a retry
step on the same community wait for each other.

## Repair examples

```sh
# Re-emit one repo's records (omit "did" or send {} to re-emit every active repo).
curl -X POST localhost:8091/admin/reemit \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"did":"did:plc:aaa..."}'

# Delete objects whose origin now serves a tombstone (at most 200 ids).
curl -X POST localhost:8091/admin/objects/sweep-deleted \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"ap_ids":["https://lemmy.world/post/123"]}'

# Purge a native actor: dry run first, then dryRun:false.
curl -X POST localhost:8091/admin/actors/purge \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"did":"did:plc:aaa...","dryRun":true}'

# Redrive poisoned deliveries for one community.
curl -X POST localhost:8091/admin/outbound/redrive \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"community":"https://lemmy.world/c/comicstrips"}'

# Block a host (removes its followers from every hosted Group), list, unblock.
curl -X POST localhost:8091/admin/blocked-hosts \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"host":"bad.example","reason":"spam","created_by":"ops"}'
curl localhost:8091/admin/blocked-hosts \
  -H "Authorization: Bearer dev-admin-token"
curl -X DELETE localhost:8091/admin/blocked-hosts/bad.example \
  -H "Authorization: Bearer dev-admin-token"

# List a hosted Group's followers and remove one.
curl localhost:8091/admin/groups/did:plc:aaa.../followers \
  -H "Authorization: Bearer dev-admin-token"
curl -X DELETE "localhost:8091/admin/groups/did:plc:aaa.../followers?actor=https%3A%2F%2Flemmy.world%2Fu%2Falice" \
  -H "Authorization: Bearer dev-admin-token"

# Community-bare handles: dry run, run, then progress.
curl -X POST localhost:8091/admin/handles/migrate \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"mode":"community-bare","dry_run":true}'
curl -X POST localhost:8091/admin/handles/migrate \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"mode":"community-bare"}'
curl localhost:8091/admin/handles/migrate \
  -H "Authorization: Bearer dev-admin-token"

# Reverse a community-bare run.
curl -X POST localhost:8091/admin/handles/migrate \
  -H "Authorization: Bearer dev-admin-token" \
  -d '{"mode":"community-bare","rollback":true}'

# Counters.
curl localhost:8091/admin/metrics \
  -H "Authorization: Bearer dev-admin-token"
```

## Declarative follow list (`FOLLOW_LIST_PATH`)

Set `FOLLOW_LIST_PATH` to a YAML file in the repo that names every community
the bridge should follow (see [communities.yaml](../communities.yaml)):

```yaml
communities:
  - "!comicstrips@lemmy.world"   # quote every entry; a bare ! is a YAML tag
  - "https://lemmy.ml/c/linux"   # Group URLs work too
outbound_disabled_hosts:         # optional
  - "example.com"
outbound_disabled_communities:   # optional
  - "https://lemmy.world/c/comicstrips"
```

An optional `instances` key names a whole Lemmy instance. See
[Instance entries](#instance-entries).

A reconciler makes the subscription table match the file at startup and every
`FOLLOW_LIST_INTERVAL`. `POST /admin/communities/reconcile` runs a pass now and
reports what changed.

The file is authoritative.

- Communities in the file but not subscribed are subscribed.
- Subscriptions neither named in `communities` nor covered by an `instances`
  entry are unfollowed (`Undo{Follow}`, records kept). This includes communities
  added by hand with `POST /admin/communities`.
- A community's `#nobridge` still overrides the file.

The two `outbound_disabled_*` keys are outbound kill switches. A delivery to a
listed inbox host, or for a listed community, is parked: it stays `pending` and
resumes when the entry is removed.

- `outbound_disabled_hosts` entries are bare hostnames, with no scheme, port or
  path. They are lowercased on load and match the inbox host case-insensitively.
- `outbound_disabled_communities` entries are http(s) community ActivityPub ids,
  for example `https://lemmy.world/c/comicstrips`. Matching is exact and
  case-sensitive.
- Every sweep applies the file's two sets, and a key left out empties its set.
  `POST /admin/communities/reconcile` applies them at once, even while another
  sweep is running. No restart is needed.

Each sweep also re-triggers the backfill of every accepted community the file
wants whose `last_backfill_at` is unset, once its backoff has passed.

- The backoff is 1 hour from the end of the walk. It doubles with each further
  unfinished walk and caps at 24 hours.
- A failed walk, a truncated walk and a group with no outbox all leave
  `last_backfill_at` unset and share the backoff. A group with no outbox is
  walked again every 24 hours for as long as the file wants it.
- A clean completion sets `last_backfill_at` and clears the backoff.
- A queued walk from an `Accept` or a sweep re-reads its community when a slot
  comes free, and is dropped if the community is no longer accepted or was
  backfilled within the last hour.
- The backoff is in memory. After a restart, an unfinished community followed
  at least an hour ago gets its backoff rebuilt from the age of its
  `followed_at`, with the retry at a random point inside that backoff. One
  followed more recently, or with no `followed_at`, is walked at once.
- An `Accept` and `POST /admin/communities/backfill` ignore the backoff. Their
  walks still update it.
- A sweep that stops on a parse or list failure retries nothing. With
  `FOLLOW_LIST_PATH` unset there are no sweeps, so nothing retries.

Safety rails against a bad deploy:

- A missing or malformed file stops startup. So does an unknown key or an invalid
  switch or `instances` entry.
- A file that breaks after startup makes the reconciler skip sweeps and keeps the
  last good switch sets, so an entry the parser rejects cannot lift a kill
  switch. It never unfollows everything. A well-formed misspelling is accepted
  and replaces the old entry.
- An entry that stops resolving is compared against the table offline, so a
  resolver or remote-instance outage cannot make a wanted community look
  removed.
- Only an explicit `communities: []` with no `instances` entries unfollows
  everything.

Git history is the moderation audit log. Additions and removals arrive as
reviewed PRs (requests come in as GitHub issues), and each entry has a comment
giving its reason.

### Instance entries

An `instances` entry follows every local community of one Lemmy instance,
including communities created later, and NSFW communities unless the entry sets
`skip_nsfw: true`:

```yaml
communities:
  - "!comicstrips@lemmy.world"
instances:
  - host: "lemmy.world"
    exclude:                     # optional
      - "!news@lemmy.world"
      - "https://lemmy.world/c/pics"
  - host: "lemmy.ml"
    skip_nsfw: true              # optional, default false
```

- `communities` is still required. A file with only instance entries writes
  `communities: []`.
- `host` is a bare lowercase hostname, with no scheme, port or path. A dotless
  host such as `lemmy` is valid. A host may appear once in the file.
- `exclude` entries take the same two forms as `communities`, and each must be
  on that `host`. A handle matches the instance and the last path segment of the
  community id, case-insensitively. A URL matches the community id,
  case-insensitively.
- An entry in both `communities` and `exclude` stays followed.
- `instances:` with nothing under it is an error. Remove the key or write
  `instances: []`.
- `exclude:` with nothing under it is an error. Remove the key or write
  `exclude: []`.
- `skip_nsfw` takes `true` or `false`, and a missing key is `false`. Any other
  value, including a null, `"yes"` or `1`, is an error naming the host.
- `requests_per_second` is optional: a YAML number from 0.1 to 5 (5 is the
  default per-host pace). Any other value, including a quoted `"1"`, a null,
  `0` or `0.05`, is an error naming the host. The host is matched on the exact
  hostname, case-insensitively: an override on `example.com` does not cover
  `www.example.com`. By default one process-wide gate, shared by both of
  Tidepool's ActivityPub clients and the outbound worker, paces a host's fetches at 5 requests a
  second with bursts of 10. An override replaces that bucket with one shared
  schedule at the set rate with a burst of 1: one request at a time, spaced
  1/`requests_per_second` seconds apart. These requests wait on it: object,
  key and media fetches through the two ActivityPub clients, the service
  actor's `Follow` and `Undo{Follow}`, community listings, post walks, the id
  walk and vote seeding. The outbound worker's deliveries share the schedule
  and normally park on it: a delivery with no slot goes back to the queue
  labelled `host_paced`, without using an attempt, until its slot. Two waits
  are bounded exceptions: a delivery whose slot is at most one delivery pace
  interval away waits in place when the host's schedule is no slower than
  the delivery pace, no other delivery is already waiting on the host, and
  its claim's lease allows, and a legacy
  delivery's second POST to the same host after a 404 or 410 waits up to 10
  seconds (see [PROTOCOL.md](PROTOCOL.md#group-fan-out-pacing)). Nodeinfo discovery (cached) and link previews are not paced.
  Each sweep applies the file's values with no restart; removing the key
  returns the host to the default.
- With `skip_nsfw: true`, a community whose `community.nsfw` is set in the
  listing or in a post walk is not tried: it gets no Group fetch and no batch
  slot. Each sweep counts it once in `nsfw_skipped` for its host.
- With `skip_nsfw: true`, every listed or post-discovered add first fetches the
  Group, and refuses one with `sensitive: true` before a DID is minted. The
  refusal logs `subscribe refused` with the community id and the reason
  `community is NSFW-flagged`, counts in `nsfw_skipped`, not `failed`, takes a
  batch slot, and is not tried again for 24 hours.
- An NSFW community named in `communities` is followed: explicit entries win
  over `skip_nsfw`. A manual `POST /admin/communities` of an NSFW community on
  a `skip_nsfw` host is followed, but the next sweep unfollows it; only a
  `communities` entry keeps it.

On a `skip_nsfw` host, a followed community that turns NSFW (an `Update{Group}`
or the profile TTL refresh sets `sensitive: true`) and is wanted only by that
instance entry is unfollowed at the next sweep (`Undo{Follow}`), logged with
its community id. Its bridged records are kept. If it switches back, a later
sweep adds it again. A community named under `communities` stays followed.

Each sweep reads each host at `/api/v3/community/list` with `type_=Local`. The
scheme is `BRIDGE_SCHEME`, and the URL has no port, so the host must serve Lemmy's
API on the scheme's default port. A result is dropped and logged if its `actor_id`
is on another host, uses another scheme, or has user info, a query or a fragment.

Each sweep also reads each host's recent local posts at `/api/v3/post/list` with
`type_=Local`, `sort=New` and `show_nsfw=true`, and takes each post's community
as a candidate. This finds communities the listing does not reach. The same
`actor_id` checks apply.

### Removing an instance entry

Removing an `instances` entry unfollows that host's communities at the next
sweep (`Undo{Follow}`, records kept), unless `communities` names them. Adding a
community to `exclude` unfollows it the same way. Unfollows have no limit.

### Listing failures

A sweep picks what to unfollow from the file and the subscription table before
it reads any listing, and listing can only add to the desired set. A failed or
short listing unfollows nothing. A community that is no longer listed stays
followed.

- A failed read logs `community listing failed`. The sweep carries on and adds
  what the read returned before the failure. The failure is not in the response.
- A 200 with no `communities` array, a result with no `published` time, or a page
  of more than 50 results counts as a failed read.
- The next read starts at the failed page. If the read's first request failed,
  it starts at oldest-first page 1, so a page that always fails cannot hold a
  host in place.
- A failed post read logs `post walk failed` with the `host`. The sweep carries
  on and takes the communities of the pages read before the failed one. A 200
  with no `posts` array, a post with no `id` or `published` time, a page of more
  posts than were asked for, or a full page with no `next_page` counts as a
  failed read.
- A failed post walk keeps its mark, so the next walk reads the same posts
  again.

### Pacing

A sweep works in this order:

1. Unfollows.
2. Entries in `communities` that are not tracked, with no add limit.
3. Listed and post-discovered communities that are not tracked, not excluded,
   not skipped and, on a `skip_nsfw` host, not flagged NSFW (see
   [Instance entries](#instance-entries)), at most 20 a sweep. Post-discovered
   communities come first, then the rest, each lowest actor id first across all
   hosts.
   Candidates are this sweep's listing results plus every community a post walk
   has found. A post-discovered community stays a candidate across sweeps until
   it is added, tracked by other means, named in `communities`, excluded, its
   host is removed from `instances`, or, on a `skip_nsfw` host, it is flagged
   NSFW. A community tried and refused or failed
   uses a slot, as an added one does.

Adds wait for the rate, `PLC_WRITES_PER_MINUTE`. At the default of 5 a minute, 20
mints take about 4 minutes.

No listed or post-discovered community is added in these two cases:

- The PLC budget is paused. A pause that starts mid-batch stops the adds, even
  for an add waiting on its token, and that add makes no PLC POST. Entries in
  `communities` stop too: the rest go to `failed` untried and the next sweep
  retries them. A sweep never waits out a pause.
- More than 20 accepted communities have `last_backfill_at` unset and are outside
  their backoff. A community in backoff does not count, and one whose backoff has
  lapsed does. A community whose last 3 or more walks since the process started
  all ended unfinished does not count, though it keeps retrying on its backoff.
  This is checked before each listed add, and entries in
  `communities` ignore it. If the count cannot be read, the error is logged and
  listed adds stop for that sweep.

A listed or post-discovered community can be skipped for a while. A skipped
community uses no slot and no fetch.

- A refused one, for example `#nobridge`, is skipped for 24 hours.
- One whose add failed for any other reason is skipped for 1 hour.
- One stopped by the budget is not skipped.
- Entries in `communities` are never skipped and retry every sweep.

Each host has a resume position, so later sweeps reach later pages. One read
takes at most 100 pages. A host moves to its next position only when no candidate
from the read is left over. Otherwise the same pages are read again next sweep.
A left-over community that only a post walk found does not hold the position.
Every host is read and walked on every sweep, even when no add is possible.

Each host also has a post mark: the newest post of its last successful walk. A
walk reads newest first back to the mark, at most 20 pages of 50 posts. Pinned
(`featured_local`) posts come first and do not end the walk. A host removed from
`instances` loses its mark, so adding it again starts with a first walk.

The resume positions, post marks, post-discovered candidates and the skip map are
in memory and are lost on restart. The next sweep starts each host at
oldest-first page 1 with a first walk, and each skipped community costs one more
fetch.

### Listing limit

An instance entry reaches about 10,000 communities on one host. Lemmy 0.19.20
answers 400 past page 100 or limit 50, and the endpoint has no cursor, so one sort
order reaches 5,000 communities. Tidepool reads oldest first (`sort=Old`). A host
with a full page 100 is then read newest first (`sort=New`) until the two ends
meet.

If a full `sort=New` page 100 has not met the `sort=Old` end, the listing has
reached its limit. It is not a listing failure, and the host goes back to
oldest-first page 1. Communities between the oldest 5,000 and the newest 5,000
are never listed. The first successful listing that reaches the limit starts
the host's id walk, even when leftover adds hold the host on the same pages.
Each time the host moves past a listing that reached the limit while its id walk
is missing or not completed, this warning is logged with the `host` and
`limit=10000`:

```
community listing reached its limit: communities between the two ends may be unreachable
```

A host whose id walk is completed logs no warning.

#### Id walk

The id walk reads the communities between the two ends one id at a time, with
an anonymous `GET /api/v3/community?id=N`. Lemmy gives local communities serial
ids in creation order, so the gap is the ids strictly between the id of the last
`sort=Old` page 100 result and the id of the last `sort=New` page 100 result.
Remote communities hold ids in the same sequence, so the range includes their
ids too; they are read and dropped. The range is fixed the first time the host
reaches the limit: communities that later fall between the two ends are not
walked. A walk is refused, logged at error with the `host` and both ids, when
either id is 0 or less or the range spans more than 1,000,000 ids.

- Pace: each id request waits at least 1 s after the previous one, then waits on
  the same per-host rate limiter as Tidepool's ActivityPub fetches, community
  listings and post walks, so they together stay within the host's rate. A sweep reads at most
  100 ids per host, and stops after 5 minutes on one host. At the default
  15-minute sweep interval that is 9,600 ids a day. lemmy.world's measured
  range is about 40,000 ids, about 9% of them local, so its walk takes about 4
  days.
- A community is kept when it is local, not deleted, not removed, not hidden,
  and its actor id is on the host. The name is kept to 255 bytes and the title
  to 1,024. An id answered `400 couldnt_find_community` is passed
  over. Any other answer (a 429, another status, a body that does not decode, a
  timeout) stops the walk at that id until the next sweep.
- A sweep whose listing of the host failed reads no ids.
- Progress is stored in `instance_id_walks` (`next_id`, `end_id`,
  `completed_at`), so a restart resumes at `next_id`. A walk that passes
  `end_id` is complete and is never read or started again. Each sweep that
  reads ids logs `follow reconciler: community id walk progress` at info with
  `host`, `next_id`, `end_id`, `found` and `completed`. A read that stopped on
  an error logs it at warn with the `error`, which names the id, the status and
  Lemmy's error code. An id that fails every sweep holds the walk there; once
  the error shows the id cannot be read, skip it:

  ```sql
  UPDATE instance_id_walks SET next_id = next_id + 1 WHERE host = 'lemmy.world';
  ```
- Found communities are stored in `instance_id_walk_communities` with their
  name, title and NSFW flag, and are held: they are not followed.

Release a host's found communities once its walk is completed, after checking
them for NSFW names and titles the host did not flag. The walk is completed when
`completed_at` is set:

```sql
SELECT next_id, end_id, completed_at FROM instance_id_walks WHERE host = 'lemmy.world';
```

Then list what it found:

```sql
SELECT actor_id, name, title, nsfw
FROM instance_id_walk_communities
WHERE host = 'lemmy.world'
ORDER BY actor_id;
```

Then set `release_id_walk: true` on the host's `instances` entry. It takes
`true` or `false`, a missing key is `false`, and any other value is an error
naming the host. Each sweep then adds the released communities through the
listed adds: `exclude`, `communities` entries, tracked communities, the
20-a-sweep limit, the backfill backlog gate and, on a `skip_nsfw` host, the
stored NSFW flag and the `sensitive` Group check before a DID is minted all
apply as for listed communities. Add an `exclude` entry for any community the
check rejects before releasing. A release set on a host whose walk is missing
or not completed releases nothing and logs a warning each sweep. Setting
`release_id_walk` back to `false` stops further adds but does not unfollow the
communities already added; use `exclude` for that. On a `skip_nsfw` host a
community the walk stored NSFW is left out even when the listing returns it
unflagged.

The hold applies only to communities the id walk found. A held community that
posts can still be found by the post walk and followed through it.

The post walk reaches a community outside the two windows once a local post in
it is read:

- The first walk after a start reads at most 1,000 posts.
- Later walks read back to the previous successful walk's newest post, also at
  most 1,000 posts. A community whose only posts fall past that cap is not found
  until it posts again. The cap is logged at info as
  `post walk stopped at the page cap` with the `host`.
- A community outside the windows with no post since the walk began is found
  by the id walk and followed once the host is released. Before that, or when
  it fell outside the walk's range, it needs a `communities` entry.
- `hidden` communities are returned by neither the community list nor the post
  list, and the id walk skips them. Tidepool reads anonymously, and Lemmy does
  not return them to an anonymous request.
- An entry in `communities` does not use the listing, so it still reaches a
  community past the limit.
- Check a host's community count before adding a large instance.
