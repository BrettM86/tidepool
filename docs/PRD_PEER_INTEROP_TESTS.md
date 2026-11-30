# Tidepool multi-peer test plan: PieFed, PyLova, Mbin, Lemmy 1.0

Status: proposal. This is research only and no files were changed. The checkouts read, confirmed with `git describe` and `git rev-parse`:

| Peer | Tag | Commit |
|---|---|---|
| PieFed | `v1.8.8` | `c30e4e5` (HEAD of `~/Code/piefed` is the tag) |
| PyLova | `v0.3.0`, also known as `v0.3` | `e8a7b77` |
| Mbin | `v1.11.0` | `134dae3` (HEAD of `~/Code/mbin` is the tag) |
| Lemmy | `0.19.20` | reference checkout |
| Lemmy | `1.0.0-beta.3` | `dff7956` |

PieFed and Mbin citations in this plan come from the tagged checkouts. Some citations came from the earlier peer maps, which were read at PieFed `b57908d` and Mbin `9597a5d`; those commits diverge from the tags. T1 re-checks every such citation at the tag before a fixture cites it (§1.1).

## 0. Outcomes

1. Each README "Supported peers" cell is set by the written evidence rule in §5, not by judgement. The cells are Communities, Posts, Comments, Votes, Users, Outbound, and a new Moderation column.
2. Every peer at its pinned version gets a unit conformance suite driven by fixtures.
   - It reuses the existing ingest, materialize, votes and outbound harnesses.
   - Every fixture comes from upstream source at the pinned tag and cites file:line.
   - No test fetches anything live.
3. The e2e compose harness gets one lane per peer: `lemmy10`, `piefed`, `pylova`, `mbin`.
   - The Lemmy 0.19.20 lane keeps its test behaviour. It moves behind a profile and onto the egress-blocked network (§3.1).
   - Every peer lane runs real infrastructure on a network with no route out (`internal: true`) and in-stack DNS. Host access is through loopback ports only.
   - When a peer cannot perform a scenario, the scenario is marked not applicable in a reviewed table with a citation. It is never `t.Skip`ped.
4. Each open gap in the confirmed-gap list maps to exactly one test type in Appendix A:
   - **R**: a RED test written inside that gap's `/tdd` fix chunk (G1–G16). No failing test lands on main.
   - **P**: a pin of today's Tidepool behaviour, either waiting on a product decision or with no fix planned.
   - **E2E**: e2e-only, plus a unit P pin wherever Tidepool's side of the behaviour can be observed.
   - **refuted**: no test.

   Until a gap's fix merges, its cell follows the §5 rule.

What blocks honest "Tested" cells today, most severe first:

- **Peer containers could reach the public internet.**
  - The e2e network is a plain bridge without `internal: true` (`docker-compose.e2e.yml:765-778`).
  - Only the bridge uses CoreDNS (`dns: [10.231.53.53]`, `docker-compose.e2e.yml:217-221`). Every other container uses Docker's resolver, which forwards to the host.
  - New peer lanes must not ship on this network (§3.1). The existing Lemmy 0.19 lane has the same exposure today; it is fixed in T4.
- **Most Mbin magazine content never arrives.**
  - Mbin does not use FEP-1b12 fan-out for content its own users create. That content comes as a bare Create, Update, Delete, Like, Lock or Block signed by the Person, with no Group Announce (mbin `Outbox/CreateHandler.php:56-76`, `Outbox/LikeHandler.php:70-80`, `Outbox/LockHandler.php:66-90`, `Outbox/BlockHandler.php:77-97`).
  - Tidepool drops all bare non-profile content and votes (`internal/ingest/handler.go:313-324`, `507-530`). The comment there assumes Mbin "follows the same FEP-1b12 fan-out" (`handler.go:512-518`), which is wrong.
  - Mbin Posts, Comments, Votes and Moderation cannot reach Tested until an authorization design is approved (Q1).
- **The Mbin e2e lane needs HTTPS on both sides and a subnet that is not private.**
  - Mbin rejects any keyId or activity id that is not https (`mbin src/Service/ActivityPub/SignatureValidator.php:135-145`).
  - Its HTTP client blocks private networks and has no switch to turn that off (`src/Factory/WwwHttpClientFactory.php:74-78`). The e2e subnet `10.231.53.0/24` is RFC1918 (`docker-compose.e2e.yml:773-778`).
  - Tidepool runs on http in the e2e stack (`docker-compose.e2e.yml:149`).
- **Duplicate deliveries to a real Lemmy end up poisoned.**
  - The classifier looks for the phrase "already received" (`internal/outbound/worker.go:852-861`), and its tests assert that wording (`internal/outbound/duplicate_classification_test.go:122-123`).
  - Lemmy 0.19.20 answers a duplicate with `unknown` (`lemmy crates/db_schema/src/impls/activity.rs:54-62`). Lemmy 1.0 answers with `couldnt_create` (`lemmy-1.0 crates/db_schema/src/impls/activity.rs:45-61`).
  - This affects the existing 0.19 lane too.
- **Lemmy 1.0 can refuse votes per community, and its private communities send content that is not public.**
  - A community can refuse federated votes (`lemmy-1.0 crates/api/api_utils/src/utils.rs:342-392`) and answers `400 vote_not_allowed`. Tidepool retries that 400 eight times and then poisons the delivery (`worker.go:391-394`, `79`).
  - Private communities send content without Public addressing (`lemmy-1.0 crates/apub/objects/src/utils/functions.rs:208-218`). Tidepool has no Public-addressing check (`handler.go:369-455`), so it would bridge that content into public repos.
- **A PieFed Accept can get lost, and the subscription then stays pending forever.**
  - Tidepool writes `pending` only after `SendActivity` returns (`internal/ingest/follow.go:477-489`).
  - In debug mode PieFed POSTs its Accept before it answers the Follow (`piefed app/activitypub/routes.py:727-733`, `signature.py:82-87`).
  - PieFed never re-Accepts a member who follows again (`routes.py:942-959`).
- **The README has three errors.**
  - It says PieFed votes come "from anonymous per-user actors" (`README.md:37-38`). They come from the real user actor, and private votes are not federated (`piefed app/shared/tasks/likes.py:24-31,74-77`).
  - It lists Lemmy 1.0 votes as a "Known gap" (`README.md:31`). The 1.0 vote wire format is unchanged (`lemmy-1.0 crates/apub/activities/src/protocol/voting/vote.rs:17-32`). The real 1.0 vote gap is the per-community vote setting.
  - The Mbin "Backfill unit-tested" claim is false. `internal/ingest/backfill_mbin_test.go:41-47` serves an Mbin Page inside a Lemmy-style `/c/technology/outbox`, not Mbin's real `{}` outbox (`mbin Magazine/MagazineOutboxController.php:15-18`).

## 1. Unit layer

### 1.1 Fixtures

**Location.** Each pinned peer gets one directory under `internal/ap/testdata/`, named `<peer>-<version>`: `piefed-1.8.8/`, `pylova-0.3.0/`, `mbin-1.11.0/`, `lemmy-1.0.0-beta.3/`.

The 11 existing flat Lemmy 0.19 files stay where they are, because `loadFixture` (`internal/ingest/ingest_test.go:517`) and `loadFixtureObject` (`internal/materialize/materialize_test.go:410`) read them by bare name. Expected outputs sit beside the fixtures as `<scenario>.expected.json`.

**Naming.** `<direction>_<activity>_<object>[_<variant>].json`, for example:

- `in_announce_create_page_link.json`
- `in_bare_lock_by_moderator.json`
- `actor_group.json`
- `nodeinfo_2_1.json`
- `out_like_expected.json`

**Provenance rule.**

- Every fixture has a row in a `MANIFEST.md` table in its peer directory. The row gives:
  - the upstream file:line that produces the shape, re-checked at the tag commit listed in the header;
  - the derivation, which is one of:
    - `snapshot`: copied from an upstream test asset, such as Mbin `tests/Unit/ActivityPub/Outbox/JsonSnapshots/*.json` or Lemmy 1.0 `crates/apub/apub/assets/lemmy/**`, with hosts and `SCRUBBED_ID` placeholders rewritten. Q7 decides whether this is allowed.
    - `hand-derived`: built by hand from the serializer code.
- Hosts are `*.test` or `example.invalid` only. T1 review must confirm that no upstream host (`lemmy.ml`, `kbin.social`, `piefed.social` and so on) remains in any snapshot, by grepping each file. Without P1, this is a checklist line in the T1 review.
- Keys are placeholders. The harness swaps in local RSA keys through `newRemoteActor`/`serveActorDoc` (`ingest_test.go:539-559`).
- Captured signatures cannot be replayed, because of the 1h Date skew limit (`internal/ap/httpsig.go:56-58`). The harness re-signs every activity through `deliver`.
- Fixtures are never fetched live, and `internal/ap/live_smoke_test.go` stays gated off.
- Expected values are written by hand from upstream behaviour, never generated by Tidepool's builders. `GOLDEN_UPDATE=1` (`internal/materialize/golden_test.go:24-148`) must not create a peer's first expected file.
- Existing tests that break this rule are corrected inside the chunk that touches them. `backfill_mbin_test.go:41-47` is replaced in G6 with Mbin's real outbox shape.

### 1.2 Harness prerequisites (defects that block a multi-peer suite)

1. **Fixture routing ignores the host.**
   - The ingest fixture server routes by path only (`ingest_test.go:67-77`, `497-511`), and the materialize `serveJSON` panics when a path is registered twice (`materialize_test.go:316-323`).
   - Fix: `serveJSON`/`serveObject` (`ingest_test.go:487,503`; `materialize_test.go:309,316`) take a full IRI. The path-only helpers stay as wrappers.
2. **The nodeinfo fixture always reports 0.19.0** (`materialize_test.go:340-358`). It becomes `nodeInfoFixture(software, version, repository)`.
3. **`fakeMinter` derives handles differently from production** (`ingest_test.go:80-112` versus `internal/identity/minter.go:351-394`). Handle tests therefore assert through the materialize harness and `internal/identity/minter_test.go`.

### 1.3 Conformance suite

Each package gets one table-driven `TestPeerConformance`. Every row is a `t.Run("<peer>/<cell>/<case>")` subtest. The suite has no skip paths: a row that does not apply to a peer is left out of the table.

| Package / file | Harness reused | Drives |
|---|---|---|
| `internal/ingest/conformance_test.go` | `newHarness` (`ingest_test.go:247`), `newRemoteActor`/`serveActorDoc` (`:549`), `serveJSON`/`serveObject` (`:487,503`), `subscribeCommunityURL` (`:754`), `deliver`/`deliverTo`/`deliverToUserInbox` (`:635,640,648`), `drain` (`:666`), `firehoseOps` (`:811`), `h.logs` | Inbound path: real inbox, verifier, queue, handler and materializer, through to records. Asserts records, follow_state, skip reasons and expvar counters (`VoteBareDropped`, `ContentBareDropped`). |
| `internal/materialize/conformance_test.go` | `newHarness` (`:201`), `serveObject` (`:309`), `nodeInfoFixture` (`:340`), `loadFixtureObject` (`:410`), `assertGolden` (`golden_test.go:24`) | Object-to-record fidelity. |
| `internal/votes/conformance_test.go` | `deliverVote`/`announceVote` (`internal/votes/e2e_test.go:120,133`), the fake API pattern from `seed_test.go` | Tallies, retraction, seeding. |
| `internal/outbound/conformance_test.go` | The fake peer in `outer_acceptance_test.go`, `senderReturning`/`httpErr` from `worker_test.go`, the `inbox_discovery_test.go` resolvers | Outbound wire shapes and the classification of each peer's real error bodies. Bodies come from upstream source, not the existing fake at `outer_acceptance_test.go:714`. |
| `internal/ap/vocab_<peer>_test.go` | `loadFixture`/`parseFixture` (`internal/ap/vocab_test.go`), following the `vocab_mbin_test.go` pattern | Parse tolerance. |

### 1.4 Per-cell tests per peer

Legend:

- **E**: expected green today. Lands in T2.
- **R**: RED inside the named G chunk.
- **P**: pins today's behaviour. "Q*n*" means it is waiting on that decision; "no fix" means no change is planned.

Gap severity is in Appendix A.

#### Lemmy 0.19.20

| Cell | Test | Assertion | Gap / chunk |
|---|---|---|---|
| Outbound | R `outbound/lemmy019_duplicate` | A diesel UniqueViolation body `{"error":"unknown",...}` on a redelivered id does not poison a delivery that Lemmy already processed. The match has to be narrower than any 400, because `unknown` is generic. | `lemmy10-outbound-duplicate-classifier-never-matches` (also 0.19: `lemmy crates/db_schema/src/impls/activity.rs:54-62`), G2. G2 replaces the "already received" expectations in `duplicate_classification_test.go:122-123` instead of adding beside them. |

#### PieFed 1.8.8

| Cell | Test | Assertion | Gap / chunk |
|---|---|---|---|
| Communities | E `piefed/communities/group_actor` | `actor_group.json` (`piefed routes.py:495-556`) becomes a community profile, with an nsfw label when `sensitive` is set (`internal/materialize/actors.go:730-732`). `lemmy:tagsForPosts` and `postUrlType` are tolerated. | — |
| Communities | E `piefed/communities/accept_inner_to_null` | An Accept whose inner Follow has `to:null` (`routes.py:950-959`) moves the community to `accepted` and starts backfill (`handler.go:712-720`). | — |
| Communities | E `piefed/communities/profile_update` | Announce{Update{Group}} reaches `applyProfileUpdate` (`handler.go:544-548`) and updates the community profile. | — |
| Communities | R `piefed/communities/accept_during_follow_post` | The Accept is delivered and drained before the Follow POST returns 202. The community ends `accepted` and backfill runs. A second Follow that gets no Accept does not stay `pending` forever. | `piefed-follow-accept-race-never-reaccepted`, G1 |
| Communities | R `piefed/communities/resubscribe_after_lost_undo` | Subscribe, unsubscribe with a failed Undo, subscribe again. The community reaches `accepted` (by sending Undo then Follow), or the stuck state shows in the admin API. | `piefed-resubscribe-after-lost-undo-stuck-pending`, G1 |
| Communities | R `piefed/communities/mixed_case_iri` | Subscribe by `/c/TideTest` while Announces and the Accept are signed as `/c/tidetest`. The community is accepted and content materializes. | `piefed-mixed-case-community-iri-signer-mismatch`, G1 |
| Communities | E `piefed/communities/outbox_backfill` | An inline unpaged outbox of at most 50 items (`routes.py:1962-1992`) materializes. When `attributedTo` is null, the author comes from `Create.actor` (`util.py:99-224`). | — |
| Posts | E `piefed/posts/link` | Body from markdown `source` (`internal/materialize/html.go:30-38`), an external embed with the `image` thumb, langs `["en"]`. | — |
| Posts | E `piefed/posts/image_alt` | An `{type:Image,url,name}` attachment becomes an images embed with alt=`name` (`internal/materialize/posts.go:324-357`). | — |
| Posts | E `piefed/posts/edit` | Announce{Update{Page}} updates title and body on the existing record. | — |
| Posts | E `piefed/posts/author_delete_no_summary` | Announce{Delete} from the author with no `summary` tombstones the post and records no community removal (`internal/ingest/consent.go:279-289`). | — |
| Posts | E `piefed/posts/restore` | Announce{Undo{Delete}} after a removal restores the post. | — |
| Posts | P(Q5) `piefed/posts/platform_label` | `federatedFrom.platform == "lemmy"` (`posts.go:224-232`). | `piefed-platform-label-hardcoded-lemmy` |
| Posts | P(Q4) `piefed/posts/question_event` | Announce{Create{Question}} and Announce{Create{Event}} produce the named skip `unsupported content type` with no retry. A reply Note is skipped as `ancestor ... unsupported type`, and the walk is bounded by `maxAncestorDepth` (`handler.go:611-612`, `internal/materialize/comments.go:207-210`). | `piefed-question-event-posts-and-their-threads-dropped` |
| Posts | P(no fix) `piefed/posts/hashtag_flair_parse` | Hashtags, flairs and mentions parse into `ap.Link` and are dropped without error (`internal/ap/vocab.go:537-547`). | `piefed-hashtags-flair-mentions-dropped` |
| Posts | R `piefed/posts/gallery_ext` | Gallery `Document` attachments ending in `.heic`, `.svg` or no extension produce an images embed with alt text. | `piefed-gallery-documents-without-image-signal`, G11 |
| Comments | E `piefed/comments/note_friendly_parent` | A friendly-id `inReplyTo` (`/c/x@host/p/42/slug`) lands under the mapped post. | — |
| Comments | E `piefed/comments/edit` | Announce{Update{Note}} updates the comment. | — |
| Comments | R `piefed/comments/deleted_placeholder` | A parent fetch that returns a 200 Note with `<p>Deleted by author</p>` (`piefed util.py:271-278`) is not materialized as authored content. | `piefed-deleted-comment-refetch-materializes-placeholder`, G11 |
| Votes | E `piefed/votes/announce_like` | Announce{Like} counts. Emoji `content` is ignored. Undo{Dislike} with a freshly minted inner id retracts through the (voter, subject) fallback (`internal/votes/aggregator.go:384-435`). | — |
| Votes | E `piefed/votes/pollvote_skip` | PollVote and ChooseAnswer activities produce named skips, not errors. | — |
| Votes | R `piefed/votes/seed_friendly_id` | Today: no HTTP call, returns nil (`internal/votes/seed.go:147-150`). After G9b: seeds through PieFed's API. Stays a P pin if Q12 says no. | `piefed-vote-seed-friendly-ids-never-seeded`, G9b (Q12) |
| Votes | R `piefed/votes/seed_v3_absent` | A `/post/42` id on a host whose `/api/v3/*` returns 404 logs no seeding failure. Seeding is gated on the community host's nodeinfo. | `piefed-vote-seed-api-v3-absent-errors`, G9 |
| Users | E `piefed/users/person` | Handle from `preferredUsername` plus host, origin account name `alice`. | — |
| Users | E `piefed/users/account_delete_still_served` | A bare Delete{actor==object, removeData} arrives while the actor still answers 200 (`routes.py:363-381`). Verification succeeds and the repo is scrubbed. | — |
| Users | P(Q2) `piefed/users/indexable_false` | An actor with `indexable:false, discoverable:false` is bridged. | `piefed-indexable-discoverable-not-consulted` |
| Outbound | E `outbound/piefed_wire` | Persona Like, Dislike, Undo, Create{Page}, Create{Note} and Delete each have a title where needed and `source.mediaType` set. Object host equals actor host (`piefed util.py:3642-3673`). Votes are Person-signed (`piefed utils.py:2069-2070`). The oracle is a checklist derived from those lines. | — |
| Outbound | E `outbound/piefed_signature_shape` | Outbound requests carry rsa-sha256, a `Digest: SHA-256=` over the exact body, and a Date within ±1h, matching PieFed's verifier (`piefed signature.py:443-483`). | — |
| Outbound | E `outbound/piefed_application_doc` | Tidepool's apex Application document has both `inbox` and `outbox`. PieFed reads `instance_json['outbox']` unguarded (`piefed app/activitypub/util.py:1882-1904`). | — |
| Outbound | P(no fix) `outbound/piefed_200_marks_delivered` | A 200 from the inbox marks the delivery and the vote ledger `delivered`, including for a downvote, a 5th post from a new persona, and a post into a restricted community. This pins the Tidepool side of the gaps PieFed drops silently. | `piefed-dropped-deliveries-look-delivered`, `piefed-downvotes-silently-dropped-by-policy`, `piefed-new-persona-post-cap-silent-drop` |
| Outbound | P(no fix) `outbound/piefed_markdown_dialect` | Pins Tidepool's output for runs of four or more colons (`internal/apobject/richtext.go:1070-1079`) and for backslash escapes, against PieFed's parser rules (`piefed utils.py:613-641`), with hand-written expectations. | `piefed-markdown-dialect-outbound` |
| Outbound | R `outbound/piefed_posting_restricted` | Admission refuses a native post into a Group with `postingRestrictedToMods:true` and gives a named decision. | `piefed-posting-restricted-community-silent-drop`, G10 |
| Moderation | E `piefed/mod/remove_with_reason`, `remove_reasonless` | An announced Delete with `summary` is a removal. A Delete without `summary` from a non-author is also a removal (`consent.go:279-289`). | — |
| Moderation | E `piefed/mod/native_post_removal` | An announced Delete with summary on a bridge-origin id takes the native-removal path (`consent.go:587-592`) and withdraws the acceptance. | — |
| Moderation | E `piefed/mod/unlock_unban` | Announce{Undo{Lock}} clears the lock. Announce{Undo{Block}} deletes the `community_bans` row. | — |
| Moderation | E `piefed/mod/flag_skip` | Announce{Flag} produces a named skip. | — |
| Moderation | R `piefed/mod/comment_lock_subtree` | Lock comment C. A native reply to a child of C is refused as parent-locked. | `piefed-comment-lock-subtree-not-enforced`, G7 |
| Moderation | E `piefed/mod/ban_both_expiry` | An announced Block with `endTime`+`expires`, `removeData:false` and `summary` writes a `community_bans` row with the expiry (`vocab.go:158-175`). | — |
| Moderation | P(no fix) `piefed/mod/site_ban_via_deletes` | A sequence of per-item Deletes with no Block (the PieFed site-ban shape: `piefed shared/user.py:160-170`, `shared/tasks/deletes.py:178-204`) removes each item and records no ban. | `piefed-site-ban-never-delivered` |
| Moderation | P(no fix) `piefed/mod/move_skip` | Announce{Move} is the named skip `unsupported announced activity type Move` (`handler.go:448-452`). | `piefed-move-post-ignored` |
| Moderation | P(no fix) `piefed/mod/featured_skip` | Announce{Add{target featured}} is skipped and removes nothing. | `piefed-featured-pins-not-ingested` |

#### PyLova 0.3.0

These rows reuse PieFed fixtures where the code is byte-identical: the Follow, Accept, Like and Undo paths (`pylova routes.py:894-940`, `shared/tasks/likes.py:60-160`). The PieFed rows for edit, author delete without summary, restore, unlock/unban, flag skip, signature shape, Application document and native-post removal also run for PyLova.

| Cell | Test | Assertion | Gap / chunk |
|---|---|---|---|
| Communities | E `pylova/communities/follow_accept` | As PieFed. A Reject for a local_only community moves it to `rejected` (`pylova routes.py:912-920`). | — |
| Communities | P(no fix) `pylova/communities/delete_group` | Announce{Delete{own group id}} is accepted (`consent.go:688-690`) and is a no-op with a Warn (`internal/materialize/updates.go:100-103`). | `pylova-community-delete-not-honoured` |
| Communities | R `pylova/communities/duplicate_follow` | Shares the fix with the PieFed resubscribe row. | `pylova-duplicate-follow-no-reaccept`, G1 |
| Posts | E `pylova/posts/friendly_id_no_domain` | A `/c/gardening/p/42/slug` id materializes through the `/c/` fallback (`handler.go:795-829`). | — |
| Posts | P(Q4) `pylova/posts/question_event` | As PieFed. | `pylova-question-event-posts-dropped` |
| Posts | P(Q5) `pylova/posts/platform_label` | `federatedFrom.platform == "lemmy"` (`posts.go:224-232`). | `pylova-federatedfrom-platform-lemmy` |
| Posts | R `pylova/posts/spoiler` | A `>!x!<` reddit spoiler is not rendered as plain text. Single newlines already survive (`internal/materialize/richtext.go:656-657`). | `pylova-reddit-spoiler-and-softbreak-markdown`, G13 |
| Comments | R `pylova/comments/replies_cap` | A replies collection with 250 inline Notes either pages past 200 or logs the cap. Today the walk stops silently at 200 (`internal/ingest/backfill.go:27,420-423`). | `pylova-backfill-replies-cap`, G14 |
| Votes | R `pylova/votes/seed` | Gated as G9. Seeding itself under G9b. | `pylova-vote-seeding-noop-or-error`, G9 / G9b |
| Users | P(Q5) `pylova/users/origin_software` | `pylova_nodeinfo_wellknown` lists 2.0 first, so `originSoftware == "piefed"` (`internal/nodeinfo/nodeinfo.go:97-102,123`). | `pylova-originsoftware-reads-piefed` |
| Users | P(Q2) `pylova/users/indexable_false` | As PieFed. | `pylova-indexable-discoverable-ignored` |
| Outbound | P(no fix) `outbound/pylova_200_marks_delivered` | A 200 marks the delivery and vote ledger `delivered` in each case: a downvote from a persona that is not a member, a vote from a persona whose local part is exactly 8 characters (`pylova models.py:1248-1252`), a post into a local_only Group, and a post from a banned persona. | `pylova-outbound-200-for-silent-rejections` (local_only and banned halves), `pylova-outbound-downvotes-gated-by-membership`, `pylova-outbound-votes-8char-personas-unscored` |
| Outbound | R `outbound/pylova_posting_restricted` | Admission refuses posts where `postingRestrictedToMods = restricted_to_mods or local_only` (`pylova routes.py:499`). | `pylova-outbound-200-for-silent-rejections` (restricted half), G10 |
| Moderation | R `pylova/mod/restore_without_summary` | A moderator Announce{Delete} with no summary records a removal. The following Announce{Undo{Delete}} with no summary lifts it and re-pins the acceptance. | `pylova-mod-restore-without-summary-leaves-removal`, G8 |
| Moderation | P(no fix) `pylova/mod/ban_2100` | `expires`/`endTime` of `2100-01-01T00:00:00+00:00` is stored as `ExpiresAt=2100` and is in force (`internal/ingest/moderation.go:276-279`). With `removeData:false`, no purge runs and the user's bridged content stays. | `pylova-permanent-ban-as-2100-expiry` (both halves) |
| Moderation | P(no fix) `pylova/mod/deleted_served_200` | The sweep returns `OutcomeStillLive` for a 200 Page of a soft-deleted post (`internal/ingest/sweep.go:118-150`). | `pylova-deleted-objects-served-200` |
| Moderation | P(no fix) `pylova/mod/add_remove_skip` | As PieFed, plus Add/Remove on the moderators collection. | `pylova-featured-and-mod-list-ignored` |

#### Mbin 1.11.0

| Cell | Test | Assertion | Gap / chunk |
|---|---|---|---|
| Communities | E `mbin/communities/follow_accept` | `FollowTest__testAcceptFollowMagazine__1.json` moves the community to `accepted`. The `/f/inbox` shared inbox passes the authority check (`internal/outbound/inbox_resolver.go:174-197`). | — |
| Communities | E `mbin/communities/bare_update_group` | A bare Update{Group} from the owner reaches `applyProfileUpdate` (`consent.go:90-95`). | — |
| Communities | R `mbin/communities/empty_outbox` | A Group whose outbox serves `{}` (`mbin Magazine/MagazineOutboxController.php:15-18`) does not fail backfill with "want a collection type" (`internal/ap/client.go:402-409`). The fix decides whether featured `/m/x/pinned` Pages get backfilled. Replaces `backfill_mbin_test.go:41-47`. | `mbin-backfill-empty-outbox`, G6 |
| Communities | P(no fix) `mbin/communities/deletion` | A soft-deleted magazine still answers a 200 Group (`MagazineController.php:20-22`) and sends no Delete{Group}. | `mbin-magazine-deletion-undetectable` |
| Posts | R `mbin/posts/bare_create_page` | Subscribe to `/m/tech`. A bare Create from `/u/alice` on the magazine's host produces a postv2, and `ContentBareDropped` does not increase. | `mbin-bare-create-page-dropped`, G5 (Q1) |
| Posts | R `mbin/posts/bare_update` | A bare `mbin_update_page` updates the title. | `mbin-bare-update-dropped`, G5 |
| Posts | E + R `mbin/posts/third_party_announce` | E: the Group's Announce{Create{Note}} relaying a remote comment (`AnnounceTest__testAnnounceCreateEntryComment__1.json`) materializes the comment, and the native entry through the ancestor walk. R: the entry fetched as an ancestor is marked community-announced (`MarkCommunityAnnounced`), so it is not treated as unaccepted. | `mbin-native-entries-only-as-ancestors`, G15 |
| Posts | P(Q4) `mbin/posts/microblog_note` | Announce{Create{Note, inReplyTo:null}} produces the named skip "comment has no inReplyTo" (`comments.go:45-46`). | `mbin-microblog-note-dropped` |
| Posts | P(Q5) `mbin/posts/platform_label` | `federatedFrom.platform == "lemmy"` (`posts.go:224-232`). | `mbin-federatedfrom-platform-lemmy` |
| Posts | E `mbin/posts/service_author` | A Page whose author is a `Service` actor (the type Mbin's `client_credentials` bots get: `CreateClientApi.php:107-136`) is bridged and not filtered. The test records any bot label Tidepool applies. | — (lane validity, §3.2) |
| Posts | R `materialize/mbin_link_with_image` | `mbin_create_link_page_with_image` produces an external embed whose uri is the link, with the image as thumb. | `mbin-link-post-image-drops-link`, G11 |
| Posts | R `materialize/mbin_contentmap_lang` | Only `contentMap {"de":…}` gives `langs == ["de"]`. | `mbin-language-from-contentmap-ignored`, G11 |
| Comments | R `mbin/comments/bare_create_note` | A bare Create{Note} replying to a native Coves post (`audience=/m/tech`), sent to `/inbox` and to the persona inbox, produces a comment. | `mbin-bare-create-comment-dropped`, G5 |
| Votes | R `mbin/votes/bare_like` | A bare `mbin_like_favourite` raises up by 1, and a bare Undo{Like} retracts it. | `mbin-favourite-like-bare-dropped`, G5 |
| Votes | E `mbin/votes/group_relayed_dislike` | The Group's Announce{Dislike} and Announce{Undo{Dislike}} for a third-party vote count and retract. | — |
| Votes | R/P(Q1) `mbin/votes/boost_announce` | `mbin_user_boost_announce` signed by a Person either counts under a new rule or is recorded as a counted skip. Today it is an uncounted generic skip (`handler.go:375-377`). | `mbin-boost-person-announce-skipped`, G5 |
| Votes | R `votes/seed_mbin_id` | Today `/m/tech/t/42` makes no HTTP call and returns nil. After G9b: seeded through the Mbin API. Stays P if Q12 says no. | `mbin-vote-seed-unsupported`, G9b (Q12) |
| Users | E `mbin/users/deleted_410` | A Person GET that returns 410 with a Tombstone (`mbin User/UserController.php:33-39`) confirms the bare self-Delete (`internal/ingest/inbox.go:353-457`). | — |
| Users | R `ap/webfinger_two_self_links` | A JRD listing `/u/tech` before `/m/tech`, resolved as `!tech@host`, picks the Group link. | `mbin-webfinger-name-collision`, G6 |
| Users | P(Q2) `mbin/users/indexable_false` | As PieFed. | `mbin-indexable-discoverable-ignored` |
| Outbound | E `outbound/mbin_persona_webfinger` | Tidepool's persona WebFinger has a `rel=self` link whose type is exactly `application/activity+json` at the persona's https host. Mbin's lookup requires it (`mbin src/Service/ActivityPub/Webfinger/WebFinger.php:88-91`). | — |
| Outbound | E `outbound/mbin_accept_header` | Tidepool's GETs to Mbin send `application/activity+json` as the first Accept type. Mbin routes AP requests on the first acceptable type (`mbin config/services.yaml:27`). | — |
| Outbound | E `outbound/mbin_https_ids` | With `BRIDGE_SCHEME=https`, the keyId host, the activity id host and the actor host are the same https origin (`internal/consume/dispatch.go:769`, `SignatureValidator.php:135-145`). | — |
| Outbound | P(no fix) `outbound/mbin_200_marks_delivered` | A 200 from `SharedInboxController` (`mbin SharedInboxController.php:37-47`) marks the delivery and vote ledger `delivered`, including a Dislike to an instance with downvotes disabled, and a Like that Mbin records as a favourite. | `mbin-inbox-always-200`, `mbin-outbound-dislike-silently-dropped`, `mbin-outbound-like-becomes-favourite` |
| Outbound | R `outbound/mbin_posting_restricted` | Admission refuses a native post from someone who is not a moderator into a Group with `postingRestrictedToMods`. The fix decides how moderators are admitted, for example through the moderators collection (`mbin Entity/Magazine.php:517-532`). | `mbin-posting-restricted-ignored`, G10 |
| Moderation | R `mbin/mod/same_host_delete` | A bare Delete{Tombstone} with no `summary` (`mbin DeleteWrapper.php:32-73`) from a non-author records a community removal, not a global tombstone. | `mbin-mod-delete-same-host-treated-as-self-delete`, G5 |
| Moderation | R `mbin/mod/cross_host_delete` | A bare Delete from `/u/owner` on a native Coves post withdraws the acceptance. Today it is skipped as `cross-authority actor` (`consent.go:680-686`). | `mbin-mod-removal-cross-host-ignored`, G5 |
| Moderation | R `mbin/mod/bare_lock` | A bare `mbin_lock_by_moderator` sets the lock. `commentsEnabled:false` on a fetched Page also sets it. A bare Undo{Lock} clears it. | `mbin-lock-bare-ignored`, G5 |
| Moderation | R `mbin/mod/bare_magazine_ban` | A bare `mbin_magazine_ban_block` on a persona writes a `community_bans` row. A bare Undo{Block} deletes it. | `mbin-magazine-ban-bare-ignored`, G5 |
| Moderation | E `mbin/mod/bare_add_remove_flag_skip` | Announce{Flag} and bare Add/Remove (pinned collection, moderators collection) produce named skips. | — |
| Moderation | P(no fix) `mbin/mod/instance_ban` | A Block with target `https://mbin.test` and no `removeData` is ignored with `directBlockIgnoredReason` (`internal/ingest/upstream_ban.go:142-146`). Mbin never federates a ban of a remote persona. A site ban of a bridged Mbin user removes none of that user's bridged content. | `mbin-instance-ban-ignored` (both halves) |

#### Lemmy 1.0.0-beta.3

Snapshot fixtures come from `lemmy-1.0/crates/apub/apub/assets/lemmy/**`, subject to Q7. Hand-derived fixtures follow the peer map.

| Cell | Test | Assertion | Gap / chunk |
|---|---|---|---|
| Communities | E `lemmy10/communities/group` | A Group with `description` plus a sidebar `summary` parses. `CommunityPostTag` entries are tolerated. | — |
| Communities | E `lemmy10/communities/profile_update` | Announce{Update{Group}} reaches `applyProfileUpdate` (`handler.go:544-548`). | — |
| Communities | E `lemmy10/communities/reject_follow` | Reject{Follow} moves the community to `rejected`. | — |
| Communities | E `lemmy10/communities/feed_ignored` | Follow{Feed} and Update{Feed} for a Feed at `/m/tech` are ignored. `IsActor` rejects a Feed (`internal/ap/vocab.go:349-356`). | — |
| Communities | E `lemmy10/communities/rebackfill_stable` | Backfilling the same outbox twice (1.0 uses deterministic outbox ids) creates no duplicate records. | — |
| Communities | R `lemmy10/communities/private_public_gate` | Announce{Create{Page}} with `to=[group, group/followers]` and no Public is not materialized. A subscribe to a Group with `manuallyApprovesFollowers:true` is refused or flagged. | `lemmy10-communities-private-content-bridged-publicly`, G4 (Q3) |
| Communities | R `lemmy10/communities/unlisted_no_accept` | A `discoverable:false` Group that never sends an Accept does not leave native posts permanently blocked with `DecisionCommunityNotFollowed` (`internal/accept/engine.go:533`). | `lemmy10-communities-unlisted-follow-never-accepted`, G12 (Q10) |
| Communities | R `materialize/lemmy10_short_description` | The community description is the short `description`, not the sidebar. | `lemmy10-communities-short-description-not-used`, G11 |
| Communities | R `materialize/lemmy10_nobridge_in_description` | `#nobridge` in the Group `description` (`lemmy-1.0 objects/community.rs:127-129`) opts the community out. Today `actors.go:587-608` never reads `description`. | `lemmy10-consent-nobridge-in-group-description-missed`, G16 |
| Communities | P(Q2) `lemmy10/communities/discoverable_false` | A `discoverable:false` Group is bridged. | `lemmy10-consent-unlisted-discoverable-ignored` |
| Posts | E `lemmy10/posts/create_page` | `lemmy10_create_page_in_community` materializes, with the community taken from `audience` (`posts.go:245-250`). | — |
| Posts | E `lemmy10/posts/edit` | Announce{Update{Page}} updates the post. | — |
| Posts | E `lemmy10/posts/restore_bare_id` | Announce{Undo{Delete}} whose inner object is a bare id (1.0's `IdOrNestedObject`) restores the post. | — |
| Posts | P(Q4) `lemmy10/posts/video_event` | Announce{Create{Video}} produces the named skip `unsupported content type`. | `lemmy10-fidelity-video-event-pages-skipped` |
| Posts | P(Q5) `lemmy10/posts/mixed_platform` | A post from a PieFed author in a Lemmy 1.0 community has `federatedFrom.platform == "lemmy"`. | `lemmy10-mixed-origin-platform-constant` |
| Comments | E `lemmy10/comments/note` | `lemmy10_note_comment` addressed to `[community, Public]` materializes. The bare copy sent to the persona inbox is dropped. | — |
| Votes | E `lemmy10/votes/announce_like`, `undo_dislike` | `voting/like_note.json` and `lemmy10_announce_undo_dislike_comment` produce tallies. | — |
| Votes | E `lemmy10/votes/undo_bare_id` | Undo{Vote} whose inner object is a bare id retracts through the (voter, subject) fallback (`aggregator.go:384-435`). | — |
| Votes | R `outbound/lemmy10_vote_not_allowed` | `400 {"error":"vote_not_allowed","cause":"VoteNotAllowed"}` (`lemmy-1.0 crates/utils/src/error.rs:9,163,230-236`) is terminal on the first answer. Coves shows the outcome per Q9. | `lemmy10-votes-outbound-vote-settings-rejected`, G3 (Q9) |
| Votes | R `votes/lemmy10_resolve_failed` | `400 {"error":"resolve_object_failed",...}` (`lemmy-1.0 crates/api/api/src/federation/resolve_object.rs:42-49`) is a quiet miss. | `lemmy10-votes-seed-resolve-miss-shape`, G9 |
| Users | E `lemmy10/users/person` | A Person parses. A persona document passes 1.0's inbox/outbox same-domain check (`internal/personas/serving.go:318-340`). | — |
| Users | E `lemmy10/users/delete_person` | A bare Delete{Person} from the actor scrubs the repo. The deleted-actor GET response is taken from the e2e `account_deletion` capture. Until that capture exists, the test serves the response activitypub_federation 0.7 is expected to give, and the MANIFEST marks it unconfirmed (`lemmy-1.0 crates/apub/apub/src/http/person.rs:19-25`). | — |
| Outbound | E `outbound/lemmy10_wire` | A native Page names the community in `to`/`cc` and is addressed as 1.0 requires. A comment is addressed to the community and Public. Votes are signed by the persona, never by the Service actor. The Application document has `inbox` and `outbox`. | — |
| Outbound | E `outbound/lemmy10_inbox_reresolve` | When the cached `/c/x/inbox` returns 404, the resolver re-reads the Group's `inbox`/`endpoints.sharedInbox` (`inbox_discovery_test.go` resolvers). | — |
| Outbound | R `outbound/lemmy10_duplicate` | `400 {"error":"couldnt_create","cause":"CouldntCreate"}` on a redelivered id that Lemmy already processed ends `delivered` and releases the child comment. The match is narrower than any `couldnt_create`. | `lemmy10-outbound-duplicate-classifier-never-matches`, G2 |
| Outbound | R `outbound/lemmy10_retry_after_4xx` | A retry of an id that failed during receive gets `couldnt_create`. The fix decides between minting a fresh id on retry and classifying the failure terminal (not specific to 1.0: `lemmy crates/apub/src/lib.rs:206-214`). | `lemmy10-outbound-retry-after-4xx-hits-dedupe`, G2 |
| Outbound | R `outbound/lemmy10_private_refuse` | A native post into a Group with `manuallyApprovesFollowers:true` is refused before enqueue with a named reason. | `lemmy10-outbound-private-community-rejects-public`, G4 |
| Moderation | E `lemmy10/mod/native_post_removal` | `lemmy10_remove_post_with_replies` targeting a native post withdraws the acceptance. A removal requires a reason (`lemmy-1.0 crates/apub/activities/src/lib.rs:207-224`). | — |
| Moderation | E `lemmy10/mod/unlock_unban` | Undo{Lock} and Undo{Block} clear the lock and the ban. | — |
| Moderation | R `lemmy10/mod/with_replies` | `lemmy10_remove_post_with_replies` on a comment with two mapped bridged replies removes the replies too. | `lemmy10-moderation-remove-with-replies-ignored`, G7 |
| Moderation | R `lemmy10/mod/comment_lock_subtree` | Lock comment A. A native reply to A's child B is refused. | `lemmy10-moderation-comment-lock-descendants`, G7 |
| Moderation | E `lemmy10/mod/new_types_skip` | Warn, Announce{Flag}, Announce{ResolveReport}, CollectionAdd and CollectionRemove produce named skips (`handler.go:326-327,448-452`). | — |
| Moderation | P(no fix) `lemmy10/mod/featured_skip` | Featured Add/Remove is skipped and changes nothing. Coves has no pin state (`coves internal/atproto/lexicon/social/coves/feed/defs.json:17,40`). | `lemmy10-moderation-featured-pins-not-bridged` |
| Moderation | E `lemmy10/mod/block_endtime_only` | `lemmy10_block_user_endtime_only` stores the expiry from `endTime` (`vocab.go:339-347`). | — |
| Moderation | R `materialize/lemmy10_flair_named_nobot` | A `CommunityPostTag` whose display name is `nobot` does not opt the community out (`actors.go:600-607`). | `lemmy10-fidelity-post-flairs-dropped`, G11 |

## 2. Cross-cutting areas

### (a) Moderation

**Inbound** (rows are in §1.4):

- **Removals and restores.**
  - PieFed and PyLova: announced Delete, with or without `summary`. PyLova restores carry no summary (R, G8).
  - Mbin: bare Delete with no `summary`, from the same host and from other hosts (R, G5).
  - Lemmy 1.0: adds `withReplies` (R, G7), and its Undo{Delete} can carry a bare id (E).
- **Locks.**
  - Post locks are already covered (`internal/ingest/moderation_lock_test.go:144`).
  - Comment-subtree locks on PieFed and Lemmy 1.0 are R in G7. Both peers refuse replies in the locked subtree: Lemmy at `lemmy-1.0 crates/db_schema/src/impls/comment.rs:247-257` with `objects/comment.rs:185`, PieFed at `piefed routes.py:1355-1361`.
  - Mbin sends locks bare (R, G5).
  - Unlock is E for every peer.
- **Featured.** Named skip for every peer (P, no fix), because Coves has no pin state.
- **Bans.**
  - Community bans: PieFed, PyLova and Lemmy 1.0 announce them (E). Mbin sends them bare (R).
  - Unban: E for PieFed, PyLova and Lemmy 1.0. R for Mbin.
  - Lemmy site bans keep `tests/e2e/upstream_ban_test.go`.
  - PieFed delivers site bans only to the software names it recognises (`piefed shared/tasks/blocks.py:157-163`). The unit P pin and the e2e assert per-item removal and no ban recorded.
- **Purges.** Lemmy keeps the existing e2e. PieFed and PyLova purges arrive as Deletes.
- **Reports and modlog-only actions.** Lemmy 1.0 Warn, Report and ResolveReport produce skips (E). Flag is an E named skip on every peer.
- **Moderator list changes.** Named skips (P/E). This becomes R only if Q1 reads the moderators collection.

**Outbound: does a peer honour its own moderators' removal of a native Coves post?**

| Peer | Unit | E2E |
|---|---|---|
| PieFed, PyLova | E `*/mod/native_post_removal` | `mod_removes_native_post` |
| Lemmy 1.0 | E `lemmy10/mod/native_post_removal` | `mod_removes_native_post` |
| Mbin | R `mbin/mod/cross_host_delete` | `mod_removes_native_post` is RED until G5 |

### (b) Communities

| Topic | Unit | E2E |
|---|---|---|
| Follow and Accept with the Service actor | E per peer. R for the PieFed race, resubscribe and mixed case, and for the Lemmy 1.0 unlisted case. E for the Lemmy 1.0 Reject. | `subscribe` on every lane. PieFed and PyLova run in debug mode, so the race is exercised for real. |
| Group actor shape | E per peer | — |
| Profile edits | Announce{Update{Group}} (Lemmy 1.0, PieFed, PyLova) and Mbin's bare Update{Group} both reach `applyProfileUpdate` (`handler.go:544-548`, `consent.go:90-95`). E: the test asserts a `community.profile` update. | `edit_community_profile` asserts the update arrives through the activity, the working path documented in `docs/E2E.md:188-189`, without waiting out the TTL. |
| Deletion | P for PyLova and Mbin | `delete_community` on the PyLova lane asserts the documented no-op. |
| Posting-restricted and local-only | R (G10) | `post_into_restricted` reads back through the peer API and asserts the post is absent. |
| NSFW | E: Group `sensitive` produces an nsfw label | PieFed refuses remote sensitive Groups unless `site.enable_nsfw` is set (`piefed app/activitypub/util.py:1197`). `init-db` writes a different setting, `Settings allow_nsfw=false` (`piefed app/cli.py:149`). The seeder sets `Site.enable_nsfw=true`. That only matters for nsfw communities hosted on PieFed. |
| Backfill | E for PieFed, PyLova and Lemmy 1.0 (with stable re-backfill). R for the Mbin empty outbox (G6) and the PyLova replies cap (G14). | `backfill_on_accept` on every lane. RED on Mbin until G6. |

### (c) Mixed-origin threads

**Unit** tests use host-keyed routing (§1.2) and live in `internal/ingest/conformance_mixed_test.go`:

1. A PieFed user comments in a Lemmy 0.19 community. The comment has a friendly id and `audience`. The embedded body is not on the signer's authority, so it is refetched from `piefed.test` (`handler.go:636-641`).
2. A Lemmy user comments in a PieFed community. PieFed re-announces it (`piefed routes.py:1895-1960`), and Tidepool refetches it from Lemmy.
3. A PyLova user comments and votes in a PieFed community. The PieFed Group re-announces both, and both land.
4. An Mbin user comments in a Lemmy community and in a PieFed community. Mbin sends a bare Create to the Group, the host announces it, and Tidepool materializes the announced copy.
5. An Mbin user favourites a post in a Lemmy community. The Like arrives in Lemmy's Announce and counts. A boost sent as a Person Announce is a counted skip (P, `mbin-boosts-lost-in-mixed-communities`).
6. A Lemmy user comments in an Mbin magazine. The Group relays it (E). The native root comes in only through the ancestor walk (R, G15).
7. A PieFed user votes in a Lemmy 1.0 community. The vote is announced and counts.
8. Every case asserts that `federatedFrom.instance` is the author's host. The platform label is P (Q5).

**E2E.** Each pair needs two peers that can reach each other:

| Pair | Status |
|---|---|
| `lemmy019+lemmy10` | Most feasible: plain HTTP, both debug builds. Two source builds cannot share one 90-minute CI job (`.github/workflows/ci.yml:73-80`), so it runs locally or on dispatch with cached images. |
| `piefed+pylova` | Feasible but unverified. httpx 0.28 honours `SSL_CERT_FILE` (`piefed requirements.txt:15`). |
| `lemmy10+piefed` | Unverified. Lemmy 1.0 uses `rustls-platform-verifier` (`lemmy-1.0 Cargo.lock:5778`), which may honour the OS store. |
| `piefed+mbin` | Blocked by the same thing as the Mbin lane: Mbin rejects PieFed's RFC1918 address (`WwwHttpClientFactory.php:74-78`). Feasible only once the §3.4 subnet fix works, because both peers sit on that network. |
| `lemmy019` with any https peer | Hard blocker. Lemmy 0.19 uses bundled webpki roots (`lemmy Cargo.toml:128-133`, `e2e/lemmy/Dockerfile:16-19`), and PieFed, PyLova and Mbin ids are always https (`piefed routes.py:489,499-526`). Unit cases 1–2 only. |

Scenario `mixed_comment_and_vote`: the host peer creates a community, a guest-peer user comments and votes, and Tidepool shows both.

### (d) Consent and identity

- **`#nobridge` and `#nobot`.**
  - E per peer for `summary` and `source`.
  - R for the Lemmy 1.0 Group `description` (G16).
  - E2E `nobridge_refresh` on every lane generalizes `tests/e2e/lifecycle_test.go`.
- **indexable, discoverable and searchableBy, and Lemmy 1.0 `discoverable:false`.** P pins waiting on Q2. Only the operator can subscribe (`internal/ingest/follow.go:217-220`, `reconcile.go:295`).
- **Delete{Person} and deleted actors.**
  - PieFed and PyLova keep serving the actor with 200 (E).
  - Mbin answers 410 with a Tombstone (E).
  - Lemmy 1.0: a unit E row; the e2e `account_deletion` captures the real status and body and replaces the unconfirmed fixture.
  - A 404 for a deleted actor stays unhandled by design (`inbox.go:393-397`). No pinned peer sends one.
- **Handle naming.**
  - The minter uses `preferredUsername` plus the host (`minter.go:351-394`). Unit tests cover `/c/`, `/m/` and `/u/` actors and assert the `c-` prefix on Groups.
  - The origin account name is the last path segment (`posts.go:199-222`).
  - The e2e helper `bridgedHandle` hardcodes `.lemmy.ap.` (`tests/e2e/helpers.go:1244-1259`). It becomes per-peer, with the label derived as in `minter.go:284-305`.
  - PyLova shows personas as `did:plc:…@origin`: P e2e `persona_handle_on_peer` (`pylova-persona-shown-as-did-handle`).
- **Nodeinfo labels.** `originSoftware` is `piefed` for PieFed, `piefed` for PyLova (P, Q5), `mbin` for Mbin, and `lemmy` for Lemmy 1.0 (`internal/materialize/actors.go:331-337`). Every lane asserts it.

### (e) Content fidelity

- **Markdown versus HTML.** The body prefers `source` (`html.go:30-38`).
  - Mbin's string `source` falls back to HTML, already covered by `internal/ap/vocab_mbin_test.go`.
  - Reddit spoilers are R (G13).
  - Outbound dialect: e2e `native_facets` per lane reads back `body_html` from PieFed and PyLova (`/api/alpha/post`) or the body from Lemmy, with hand-written expectations. There is also the unit P pin `outbound/piefed_markdown_dialect`.
- **Mentions, hashtags and flairs.** P, parsed and dropped (`vocab.go:537-547`). A flair named nobot is R (G11).
- **Language.** `language` is E. Mbin `contentMap` is R.
- **NSFW.** `sensitive` gives an nsfw label (E, `posts.go:311-313`). PieFed's `nsfl` is ignored.
- **Images and alt text.** E for PieFed, PyLova and Lemmy 1.0. R for PieFed galleries and for Mbin link plus image.
- **Edits.** E for PieFed, PyLova and Lemmy 1.0 posts and comments. Mbin edits are R (G5).
- **Polls, events, Video and microblog Notes.** Named skips with no retry (P, Q4).

### (f) Protocol

- **Signatures in.**
  - Each peer gets a re-signed conformance delivery covering PieFed's rsa-sha256 with digest and content-type (`piefed signature.py:443-483`) and Mbin's `(request-target) date host digest` (`mbin ApHttpClient.php:634-676`).
  - New P `ap/httpsig_rfc9421_fails_closed`: a request carrying only `Signature-Input`/`Signature` gets 401 (`internal/ap/httpsig.go:294-297`).
  - Lemmy 1.0 crate 0.7 is e2e-only: capture the headers Tidepool's inbox sees into a fixture (`lemmy10-protocol-signature-crate-0-7`).
- **Signatures out.** E rows per peer (§1.4): Digest exactness, Date window, keyId and id hosts.
- **Digest.** Existing tests (`internal/ap/httpsig_test.go:190`) plus the per-peer fixtures.
- **Key rotation.** No test, because Tidepool never rotates keys:
  - personas are minted once at version 1 (`internal/personas/personas.go:26-28,151-157`);
  - the KEK reseal re-encrypts the same key (`internal/identity/reseal.go:448`);
  - FOLLOWUPS already records this (`FOLLOWUPS.md:285-290`).

  The three rotation gaps are refuted: `piefed-cached-key-no-refetch-on-failure`, `mbin-cached-persona-key-no-refresh` and `pylova-outbound-stale-key-400-poisons`.
- **Actor refetch.** Existing coverage. PieFed refetches at most daily (`piefed actor.py:118-131`).
- **Retries.**
  - The status taxonomy is in `worker_test.go`.
  - New E `ingest/inbox_never_410_418`: Tidepool's inbox status set (`inbox.go:221-350`) contains neither code. PieFed blacklists a whole domain on 410 or 418 (`piefed signature.py:128-132`).
  - Retry after dedupe is R (G2).
- **Peers that answer 200 to everything.** PieFed, PyLova and Mbin answer 200 before processing (`piefed routes.py:727-735`, `mbin SharedInboxController.php:37-47`).
  - The unit P pins assert what Tidepool records.
  - Every outbound e2e reads the peer's API back, because delivery state cannot be the oracle.
- **Host header.**
  - PieFed signs Host without a port (`piefed signature.py:445-450`). On the http lanes the bridge listens on `:80` (`docker-compose.e2e.yml:143-144`), so they are unaffected. The gap `piefed-host-header-without-port` remains only for a dev `AP_USER_ORIGIN` with a port.
  - The Mbin https lane puts Caddy in front of Tidepool. T8 must confirm that Caddy passes the client's Host through unchanged and that Tidepool's origin check accepts it. The e2e `subscribe` on that lane checks it: any signature mismatch fails the run.

## 3. E2E layer

### 3.1 Compose structure and network isolation

**Profiles.** There is one `docker-compose.e2e.yml`, with a profile per lane: `lemmy019`, `lemmy10`, `piefed`, `pylova`, `mbin`.

- The Lemmy 0.19 services move behind `lemmy019`. Otherwise every other lane would also start and build Lemmy 0.19, about 15 minutes (`e2e/lemmy/Dockerfile:24`).
- `make e2e` defaults to `COMPOSE_PROFILES=lemmy019`, so today's command keeps working.
- The precedent for profiles is `profiles: [direct]` (`docker-compose.e2e.yml:690`).
- T4 checks two things:
  - every `depends_on` from a profile-free service (the bridge) to a profiled peer becomes `required: false`, or moves to the peer's side;
  - `tests/e2e/compose_oneshots_test.go` still passes when a one-shot's dependents sit in another profile.

Build inputs live in `e2e/<peer>/`, matching `e2e/lemmy/`.

**Egress block.** This is required before any peer lane merges.

- A new network, `tidepool-e2e-peers`, with `internal: true`. Every peer service, the existing Lemmy 0.19 service included, attaches only to it.
- `tidepool` (the bridge), `handle-tls` (Caddy) and `dns` (CoreDNS) attach to both networks.
- CoreDNS gets a fixed address on the peer network. Every peer service sets `dns:` to that address. CoreDNS answers NXDOMAIN outside `.test` (`tests/e2e/dns/Corefile`).
- Builds still use the network, as the Lemmy build already does. Runtime has no route out.
- Internal networks cannot publish host ports. Peer APIs are therefore reached from the host through `handle-tls`, which publishes one `127.0.0.1:<port>` per peer and reverse-proxies to fixed upstreams only. It is not a forward proxy.
- `docs/E2E.md:58-69` gains these ports in its port table.
- The host-side Go client trusts the Caddy CA by copying the root out of the `handle-tls-ca` volume at test start (`docker compose cp handle-tls:<pki root>`) into its `RootCAs`.

**Peer network subnet.** It is chosen once, outside Symfony's private-network list (§3.4), so that Mbin, and the `piefed+mbin` pair, can reach Tidepool. `10.231.53.0/24` stays as it is for the existing stack.

**Fixture hosts in content.** The existing e2e content uses `https://example.com/page` and `https://example.com/p.png` (`tests/e2e/native_facets_test.go:163-181`). PieFed fetches opengraph for link URLs (`piefed app/models.py:2042-2046`), and Mbin downloads images. The internal network would cause such fetches to fail rather than leak, but every non-Lemmy lane still rewrites these URLs to a local fixture host (`fixtures.test`, served by Caddy). Otherwise they would produce failures that come from the network block, not from the bridge.

### 3.2 Per-peer recipe

**Lemmy 1.0** (profile `lemmy10`, host `lemmy10`)

- Build: `e2e/lemmy10/Dockerfile` does a debug source build at `1.0.0-beta.3` with Rust 1.98 (`lemmy-1.0 rust-toolchain.toml`) on a newer Debian runtime. Debug is the switch for plain HTTP and SSRF (`lemmy-1.0 crates/server/src/lib.rs:230`, `crates/api/api_utils/src/request.rs:64-68`).
- Config: `lemmy10.hjson` uses `database.connection`, because the old key is rejected by `deny_unknown_fields` (`crates/utils/src/settings/structs.rs:80-97`). It sets `setup.bootstrap_instances: []` (`structs.rs:129-136`).
- Healthcheck: `/api/v3/site` (`crates/api/routes_v3/src/lib.rs:44-47`).
- Seeder: v4 API (`crates/api/routes/src/lib.rs:195-488`). The allowlist goes through `POST /api/v4/admin/instance/allow`.
- Build time: more than 0.19's ~15 min; not measured.

**PieFed** (profile `piefed`, host `piefed.test` behind Caddy)

- Build: from tag `v1.8.8` (`c30e4e5`) with the upstream Dockerfile (`piefed Dockerfile:1-70`).
- Services: postgres:17, redis:6.2, web. No celery, because debug mode runs synchronously (`routes.py:727-733`).
- Environment: `FLASK_DEBUG=1`, `FLASK_ENV=development` (this disables the private-IP block: `utils.py:4796-4835`), `HTTP_PROTOCOL=https`, `SERVER_NAME=piefed.test`.
- Entrypoint override: `flask db upgrade && flask init-db --interactive no && exec flask run …`. The stock entrypoint calls `populate_community_search`, which fetches from the internet (`cli.py:1798-1862`).
- Seeding: users are created through `flask shell`, mirroring `cli.py:251-263`, because the register API is a stub (`api/alpha/utils/user.py:1038-1039`). Everything else uses `/api/alpha` with a JWT. The seeder enables downvotes and sets `Site.enable_nsfw`.
- **New-account post cap.** `user.created_very_recently() and user.post_count > 3` refuses posts (`piefed app/utils.py:2105`), and "very recently" means under 24h (`models.py:1465-1466`). Every persona on a fresh lane is new, and the cap applies to every scenario. Each PieFed scenario uses its own persona and posts at most 4 times. `post_cap_new_persona` deliberately posts a 5th time.
- Hosts: test domains must avoid init-db's banned list (`cli.py:146-163`). Link URLs point at `fixtures.test`.

**PyLova** (profile `pylova`, host `pylova.test`)

- Follows the PieFed recipe with these changes:
  - `builder` target (`pylova compose.yaml:61`);
  - a named volume instead of `./pgdata` (`compose.yaml:7,44`);
  - `FLASK_DEBUG=1` without `FLASK_ENV`, so the server is gunicorn.
- **Entrypoint override is required.** The stock `entrypoint.sh` runs `flask populate_community_search` under `set -e` (`pylova entrypoint.sh:2,9`), which GETs `https://data.lemmyverse.net/data/community.full.json` (`pylova app/cli.py:1066`). The override is `flask db upgrade && flask init-db --interactive no && exec gunicorn --config gunicorn.conf.py --preload pyfedi:app` (`entrypoint.sh:16-17`).
- Debug mode is mandatory, because PyLova guards outbound POSTs (`signature.py:97-99`).
- The default persona local parts avoid exactly 8 characters (`pylova models.py:1248-1252`). One deliberate 8-character persona runs `vote_8char_persona` (P), which asserts score effect 0 on PyLova while Tidepool marks the vote delivered.

**Mbin** (profile `mbin`, host `mbin.test`)

- Image: `ghcr.io/mbinorg/mbin` 1.11.0, pinned by digest (`sha256:52d3f0ec…cbdcfc`, labelled revision `9597a5d`, which differs from tag commit `134dae3` in 13 SCSS, twig and test files only; docs/E2E.md).
- Services: php, messenger, postgres, valkey, rabbitmq, amqproxy (`mbin compose.yaml:3-93`).
- Environment: `KBIN_DOMAIN=mbin.test`, `KBIN_FEDERATION_ENABLED=true`, `MBIN_DOWNVOTES_MODE=enabled`, `KBIN_ADMIN_ONLY_OAUTH_CLIENTS=false`.
- CA trust: the php and messenger containers run `update-ca-certificates` on the Caddy root through a wrapper entrypoint, or set `curl.cainfo` to it, so Mbin's curl trusts Tidepool over https.
- Seeding: `bin/console mbin:user:create`, `mbin:magazine:create` and `mbin:ap:import` (`docs/02-admin/04-running-mbin/05-cli.md`). Content and votes go through `client_credentials`.
- `client_credentials` users are Service-type bots (`CreateClientApi.php:107-136`), so all seeded content is bot-authored, and these users cannot downvote (`VoteManager.php:48-50`). Two consequences:
  - The unit row `mbin/posts/service_author` and the e2e scenario `service_author_bridged` assert that Service authors are bridged, not filtered.
  - The README notes that Mbin lane content is bot-authored. Downvotes are tested inbound only.

### 3.3 TLS

- PieFed, PyLova and Mbin sit behind `handle-tls` (`tls internal`, `docker-compose.e2e.yml:591-626`). The bridge already trusts that CA (`docker-compose.e2e.yml:196-209`).
- PieFed and PyLova can keep Tidepool on http. Instance discovery falls back to http (`piefed app/activitypub/util.py:1887-1893`).
- **Mbin needs Tidepool on https**, because keyIds, ids and WebFinger must be https (`SignatureValidator.php:135-145`, `WebFingerFactory.php:30`). The Mbin lane runs `BRIDGE_SCHEME=https` with Caddy in front of `tidepool` and `coves-users`. This brings in more work:
  - It changes the PDS endpoint in minted DID documents (`internal/identity/minter.go:102-151`), so the relay (`--crawl-insecure-ws`, `HANDLE_RESOLVER_HOSTS=tidepool`) and the PDS must also trust the CA.
    - T8 first half outcome (amended 2026-11-17 in chunk 27, confirmed by Bretton 2026-11-28): relay trust configured; crawl stays `ws://`; the https endpoint is first exercised by Mbin in chunk 28. Reason: with `--crawl-insecure-ws` bigsky 0a2d4173 is not in SSL mode, so `requestCrawl` rejects an `https://` host with 400 "this server does not support https" (`bgs/handlers.go:154-156`), and ws or wss follows that global mode (`bgs/fedmgr.go:476-479`).
  - Mbin's php and messenger containers trust it as described in §3.2.
  - The Host passthrough is re-checked (§2f).
  - None of this is proven yet, and it is the largest piece of work in the plan.

### 3.4 Hard blockers and fallbacks

| Blocker | Fallback |
|---|---|
| Mbin's private-network block has no switch (`WwwHttpClientFactory.php:74-78`). It also blocks `piefed+mbin`. | (a) The peer network (§3.1) uses a subnet outside Symfony's private list, with `tidepool`, `dns` and `handle-tls` on both networks. First read `vendor/symfony/http-client/NoPrivateNetworkHttpClient.php` inside the built image without executing anything, then pick the subnet. (b) Bind-mount a test-only factory without the wrapper. This patches the peer and needs Q6. If neither works, Mbin stays Unit-tested. |
| HTTPS Tidepool lane (relay, PDS and Mbin trust) | If the relay cannot trust the CA, Mbin stays Unit-tested and the README says why. |
| Lemmy 0.19 cannot trust a local CA | Mixed lanes with 0.19 are unit-only, except `lemmy019+lemmy10` over plain HTTP. |
| Lemmy 1.0 `rustls-platform-verifier` trust is unverified | `lemmy10+piefed` is attempted. If it fails, the case is unit-only. |
| PieFed and PyLova debug mode is synchronous, unlike production | Accepted: it is the only offline mode, and it makes the Accept race worst-case. |

### 3.5 Seeder interface and coverage table

These need approval (§6 P3–P4). The proposed shape:

- `tests/e2e/peer.go`, with a `peer` interface:
  - `Name`, `Host`, `CommunityIRI`, `Bootstrap`;
  - `RegisterUser`, `CreateCommunity(opts{NSFW, RestrictedToMods, Visibility, VoteSettings})`, `EditCommunity`;
  - `CreatePost`, `EditPost`, `DeletePost`, `CreateComment`, `Vote`;
  - `ModRemove`, `ModRestore`, `Lock`, `Feature`, `BanFromCommunity`, `BanFromSite`, `Purge`, `DeleteAccount`, `SetBio`;
  - `ReadPost`, `ReadComment`, `ResolveObject`, `BridgedHandle`.
- Implementations:
  - `peer_lemmy019.go`: the current `lemmyClient`, moved with no behaviour change (`helpers.go:362-816`);
  - `peer_lemmy10.go`;
  - `peer_piefed.go`, also used by PyLova with its own config;
  - `peer_mbin.go`.
- The peer is selected by `TIDEPOOL_E2E_PEER`. Build tags are not used, so `go vet -tags e2e` keeps covering every peer (`.github/workflows/ci.yml:49`).
- `uniqueName`'s 20-character limit (`helpers.go:263-272`) becomes per-peer.

**No-skip rule.**

- `tests/e2e/coverage.go` holds a scenario × peer table. Each cell is `run` or `na: "<reason> (<upstream file:line>)"`. A scenario never calls `t.Skip`.
- The existing `TestMixedEra_LegacyPostDispatch` always skips (`tests/e2e/moderation_test.go:188-191`, `docs/E2E.md:260-265`). Parameterizing `moderation_test.go` would copy that skip into every lane. Its fate is Q11, and T4 does not merge until that is decided.

### 3.6 Scenarios: shared versus peer-specific

| Existing file | Becomes |
|---|---|
| `bridge_test.go` | Parameterized. Seeding: Lemmy seeds. PieFed, PyLova and Mbin are a no-op until G9b, or permanently if Q12 is no. |
| `lifecycle_test.go` | Parameterized. Deleted-actor status per peer is recorded in the coverage table. |
| `media_test.go` | Parameterized, with URLs on `fixtures.test`. |
| `moderation_test.go` | Parameterized after Q11. Adds `mod_removes_native_post`. |
| `upstream_ban_test.go` | Lemmy 0.19 and 1.0. PieFed gets `site_ban_content_removal`. |
| `native_facets_test.go` | Parameterized through `peer.ReadPost`, which replaces `/api/v3/post/list` (`native_facets_test.go:251`), with URLs on `fixtures.test`. |
| `votes_hammer_test.go` | Lemmy 0.19 only, for cost. |
| `rename_test.go`, `dns_test.go` | Parameterized through `BridgedHandle` only. |
| `native_pds_test.go`, `relay_test.go`, `identity_test.go`, `compose_oneshots_test.go`, `zz_sweep_test.go` | Unchanged. |

New peer-specific scenarios:

- PieFed: `post_cap_new_persona` (the 5th post is refused per `utils.py:2105`), `downvote_members_mode`, `question_post_skip`, `site_ban_content_removal`.
- PyLova: `mod_restore_web_form`, `vote_8char_persona`, `persona_handle_on_peer`, `delete_community`.
- Lemmy 1.0: `vote_settings_local`, `unlisted_follow`, `private_follow`, `lock_note`, `warn_arrives`, `account_deletion` (capture).
- Mbin: `like_is_favourite` (records which counter moves: `mbin Inbox/LikeHandler.php:62-72`), `dislike_when_disabled`, `service_author_bridged`.

### 3.7 Running lanes and cost

The make targets are §6 P5–P6. The smaller alternative is setting `COMPOSE_PROFILES` and `TIDEPOOL_E2E_PEER` by hand on the existing `make e2e` (`Makefile:101-119`).

Each lane tears down with `-v`. CI gets one job per lane, because the 90-minute job timeout (`ci.yml:73-80`) cannot hold two Lemmy source builds.

| Lane | Cold | Warm |
|---|---|---|
| Lemmy 0.19 | ~15 min build (`e2e/lemmy/Dockerfile:24`) | existing |
| Lemmy 1.0 | more than 15 min (unmeasured) | minutes |
| PieFed, PyLova | several minutes each (pip build) | ~1 min |
| Mbin | image pull plus 6 containers, ~30–60 s start, more than 1 GB | ~1 min |

## 4. Chunks

Each chunk merges on its own and passes `make ci`. RED gap tests land only inside G chunks.

| # | Chunk | Size | Decision |
|---|---|---|---|
| T0 | Harness prerequisites: host-keyed routing, `nodeInfoFixture` version (§1.2) | S (~150 lines) | — |
| T1 | Fixture corpus with `MANIFEST.md`, citations re-checked at the tag commits, upstream-host grep, `vocab_<peer>_test.go` | M (~70 fixtures) | Q7 |
| T2 | Conformance runners plus every E and P row in §1.4 and §2 | L | — |
| T3 | README: Moderation column, PieFed vote text, Lemmy 1.0 vote text, Mbin backfill cell downgraded, cells set by §5, severity confirmed for Appendix A | S (docs) | Q5 |
| T4 | Egress block (internal peer network, CoreDNS on peers, Lemmy 0.19 moved onto it), profiles with the `lemmy019` default, loopback gateway ports and the `docs/E2E.md` port table. With P3/P4 approved: the peer interface and coverage table. No change to 0.19 test behaviour. | M | Q11, P3, P4 |
| T5 | Lemmy 1.0 lane | L | Q8 |
| T6 | Caddy peer sites, `fixtures.test`, PieFed lane | L | — |
| T7 | PyLova lane | S–M | — |
| T8 | HTTPS Tidepool lane, Mbin lane, CA trust in Mbin, the relay and the PDS, Host re-check | XL | Q6 |
| T9 | Mixed-origin unit cases, plus e2e pairs if P6 is approved | M | P6 |

Gap fixes. Each is filed with `/file-issue` and run as its own `/tdd`, RED first:

| # | Fix | Size | Decision |
|---|---|---|---|
| G1 | PieFed and PyLova follow race, resubscribe through Undo then Follow, mixed-case IRI, PyLova duplicate follow | M | — |
| G2 | Duplicate classifier from real Lemmy 0.19 and 1.0 bodies, replacing the `duplicate_classification_test.go:122-123` expectations; retry after a 4xx versus dedupe | S–M | — |
| G3 | Lemmy 1.0 vote settings; `vote_not_allowed` is terminal | M | Q9 |
| G4 | Public-addressing gate; refusing private communities in and out | M | Q3 |
| G5 | Mbin bare-activity ingestion: Create, Update, Delete, Like, Undo, Lock, Block | XL | Q1 |
| G6 | Mbin empty outbox (replaces `backfill_mbin_test.go`), featured backfill, WebFinger link choice | M | — |
| G7 | `withReplies` and the comment-lock subtree (PieFed and Lemmy 1.0) | M | — |
| G8 | PyLova restore without summary | S | — |
| G9 | Vote seeding gated on nodeinfo software, plus `resolve_object_failed` | S | — |
| G9b | Vote seeding for PieFed `/api/alpha` and Mbin (new capability) | M | Q12 |
| G10 | `postingRestrictedToMods` admission (PieFed, PyLova, Mbin) | M | — |
| G11 | Fidelity batch: contentMap language, Mbin link plus image, gallery extensions, deleted placeholder, Lemmy 1.0 short description, flair opt-out | M | — |
| G12 | Lemmy 1.0 unlisted follow never Accepted | S | Q10 |
| G13 | Reddit spoilers | S | — |
| G14 | PyLova replies cap: page past 200 or log | S | — |
| G15 | Mbin ancestor-fetched entries marked community-announced | S | — |
| G16 | Lemmy 1.0 `#nobridge` in the Group `description` | S | — |

Order:

1. T0 → T1 → T2 → T3.
2. T4 (the egress block before any peer lane) → T5 and T6 in parallel → T7 → T9 → T8.
3. G chunks interleave after T2. The breaks-feature fixes that need no decision come first: G2, G1, G8, G16. G3, G4 and G5 follow their decisions.

## 5. README matrix rule

Columns: Communities | Posts | Comments | Votes | Users | **Moderation** | Outbound.

Moderation covers inbound removals, restores, locks, bans, purges and skips, and whether the peer honours its own moderators' removal of a native post.

**Severity** (every gap has one in Appendix A, confirmed in T3):

- **breaks-feature**: the cell's main function fails in normal use. Content, votes or moderation are lost or applied wrongly, private content becomes public, a consent opt-out is ignored, or a subscription or delivery gets stuck without manual repair.
- **degrades**: the cell works but loses some data in an edge case, records success for something the peer dropped, or needs manual recovery in a rare sequence.
- **cosmetic**: a label, a log line or a display detail. No data is lost.

An opt-out ignored only in a shape that no pinned peer sends is degrades (an edge case). Such a gap cites no README cell; FOLLOWUPS lists it.

| Value | Evidence |
|---|---|
| **Tested** | Every scenario mapped to the cell in the coverage table is `run` and passed in a lane run at the pinned version. `na` entries carry an upstream citation. The cell also meets Unit-tested. |
| **Unit-tested** | Every conformance row listed for the cell in §1.4 exists and passes, using fixtures from the peer's pinned source. |
| **Known gap (id…)** | A breaks-feature or degrades gap in the cell is open and is not waiting on a decision. This overrides Tested and Unit-tested. The cell shows the gap ID, and the canonical record is the backlog issue in `~/Code/claude-skills/issues/` with that ID. The README names IDs and does not link to that private path. FOLLOWUPS "Other platforms" entries point to the same IDs. |
| **… (pending Q*n*)** | A gap whose only test is a P pin waiting on an open or deferred question does not downgrade the cell. The cell keeps its value with the suffix, for example "Unit-tested (pending Q2)". Once the question is answered, the gap is either closed as intended or reclassified, and the normal rule applies. |
| **Untested** | None of the above applies. |
| **n/a** | The peer has no such feature. |

Rules:

- Cosmetic gaps are listed in a footnote and do not downgrade a cell.
- Bumping a pin resets that peer's Tested cells to Unit-tested until the lane re-runs at the new pin.
- The row label carries the pin, for example `PieFed 1.8.8`.
- The Mastodon row is unchanged.
- A P(no fix) gap, or a P pin whose question was answered as intended, does not downgrade a cell; the README lists it under documented behaviour.
- An R row whose fix waits on a deferred question (Q1, the G5 Mbin rows) counts as Known gap, because the R row records content lost today.
- "(pending Q*n*)" applies only to P(Q*n*) rows. It may follow a Known gap value that names other IDs in the same cell, as "Known gap (a, b) (pending Q1: c)".
- A row whose only test is E2E, while its lane does not exist, does not change the cell; the README names it in a footnote.
- "attended" after a Known gap's IDs means the fix changes consent, privacy or moderation authority and is built with the maintainer, not by the unattended loop.

Expected state after T2 and T3 with no G fixes, for orientation only:

| Peer | Cell state |
|---|---|
| Lemmy 0.19 | Outbound: Known gap (G2) |
| Lemmy 1.0 | Communities, Votes, Outbound: Known gap |
| Mbin | Communities (backfill), Posts, Comments, Votes, Moderation: Known gap |
| PieFed | Communities: Known gap (G1) |
| PyLova | Communities and Moderation: Known gap (G1, G8) |
| Everything else | Unit-tested, some with a "(pending Q*n*)" suffix |

## 6. Proposals needing approval (not in the approved outcomes)

| # | Proposal | Failure prevented | Smaller alternative | Added work |
|---|---|---|---|---|
| P1 | Lint test for the fixture manifest: every testdata file has a row with a citation, and only `.test`/`.invalid` hosts | An uncited fixture, or one with a live host, slipping in | Checklist line plus a grep in the T1 review | ~80 lines |
| P2 | Meta-test over `coverage.go`: every cell is `run` or has a non-empty `na` reason | A silently uncovered cell counting as Tested | Hand review of the table in T4 | ~60 lines |
| P3 | `tests/e2e/peer.go` interface plus four implementations | Scenario logic duplicated per peer, drifting out of sync | Per-peer copies of only the scenario files that the §5 Tested cells need, sharing helpers | ~1,500 lines for the interface route; the alternative is similar size, but grows with each scenario |
| P4 | `coverage.go` `run`/`na` table | `na` reasons living outside reviewed source, or a skip used instead | An `na` table in `docs/E2E.md`, enforced in review | ~100 lines |
| P5 | `PEER=` variable on `make e2e`, `e2e-up` and `e2e-test` | Hand-typed env mistakes (wrong profile, wrong peer) | Documented `COMPOSE_PROFILES=… TIDEPOOL_E2E_PEER=… make e2e` | ~15 lines of Makefile |
| P6 | `make e2e-mixed PEERS=` and `make e2e-all` | Mixed lanes and the full sweep never being run | Documented multi-profile command lines; mixed cases stay unit-only | ~30 lines, plus compose wiring for paired peers |

Outcome 3 is delivered with whichever of P3–P5 or their alternatives is approved.

## 7. Open questions

Decisions (2026-11-05):

- Q1: deferred. G5 is out of scope; Mbin bare activities stay dropped and their P pins stay documented.
- Q2: no. Only `#nobridge`/`#nobot` opt out; `indexable`, `discoverable` and `searchableBy` are search preferences.
- Q3: refuse to subscribe to private communities.
- Q4: keep the named skip with a logged reason.
- Q5: use each origin's nodeinfo software name (PyLova is `pylova`).
- Q6: Mbin unit tests now; the HTTPS Mbin lane (T8) last.
- Q7: copy the AGPL upstream test assets, each with its citation.
- Q8: Lemmy 0.19 on every run; other lanes on demand.
- Q9: do not show a refused vote.
- Q10: the first delivered Announce counts as acceptance.
- Q11: delete `TestMixedEra_LegacyPostDispatch`.
- Q12: no G9b; the two gaps stay as documented pins.
- §6: P3, P4 and P5 approved. P1, P2 and P6 take their smaller alternatives.

1. **Mbin Person-signed bare activities.** Accept them, and under what authorization? The options are an actor on the followed magazine's host, or checking the actor against `/m/x/moderators` (`mbin GroupFactory.php:37-108`) for moderator actions.
2. **indexable, discoverable and searchableBy, and Lemmy 1.0 `discoverable:false`.** Do they count as a bridging opt-out? On PieFed they are search preferences (`pylova user/forms.py:73`), and PLAN decision 6 names only the hashtags (`PLAN.md:104-105`).
3. **Lemmy 1.0 private communities.** Refuse the subscribe, or something else? Coves repos are public.
4. **Polls, events, Video and Mbin microblog Notes.** Keep the named skip, or degrade them to text or link posts?
5. **`federatedFrom.platform`.** Use each origin's nodeinfo value, or keep `"lemmy"` as the dialect family (`lexicons/README.md:54-56`)? Should PyLova be labelled `piefed` or `pylova`?
6. **Mbin e2e.** May the lane bind-mount a test-only HTTP client factory if the subnet route fails? Is the cost of the HTTPS Tidepool lane acceptable?
7. **Upstream test assets.** May Mbin JsonSnapshots and Lemmy `assets/` (both AGPL) be copied into Tidepool, or must every fixture be hand-derived?
8. **CI.** Which lanes run on the `run-e2e` label, and which only on dispatch?
9. **Lemmy 1.0 refused votes.** Should Coves still show a vote that the community refused?
10. **Lemmy 1.0 unlisted communities never Accept.** Should the first Announce, or `discoverable:false`, count as acceptance?
11. **`TestMixedEra_LegacyPostDispatch`** always calls `t.Skip` (`tests/e2e/moderation_test.go:188-191`). Delete it, since its comment says unit tests cover the behaviour, or keep it as a known exception kept out of parameterization?
12. **Vote seeding for PieFed and Mbin (G9b).** Build it, or keep seeding Lemmy-only and leave the two gaps as permanent pins?

## Appendix A. Per-gap mapping

The confirmed-gap list has 84 IDs: PieFed 22, PyLova 18, Mbin 27, Lemmy 1.0 17. Three are refuted. The 84th (Mbin) ID, `mbin-https-only-blocks-http-dev`, was reconstructed in chunk 04 from critique item 21 and the Mbin v1.11.0 source; its row is below. Gaps found while the loop ran are added after it, under "Found during the loop".

Severities confirmed in T3 (chunk 23, 2026-11-16) against §5's definitions; none changed. Open as of that date, each with a backlog issue. Cited in the README matrix: the G5 Mbin bare-activity IDs (Q1 deferred), the G4 and G16 IDs (attended), `lemmy10-fidelity-post-flairs-dropped` (G11's flair half, attended with G16), and the loop-found `piefed-backfill-null-author-dropped` and `pylova-telegram-spoiler-unrendered`. Listed only in FOLLOWUPS, with no README cell: the loop-found `generic-users-nobot-string-source-ignored` (no pinned peer sends the shape) and `lemmy-mod-comment-removal-lifted-by-author-undelete` (an investigate item; reachability on Lemmy is unshown). Every other R row's fix has landed (G1–G3, G6–G15 less the flair half, chunks 29 and 30). Q2, Q4, Q5 and Q12 are answered, so their P pins are closed as intended (Q2, Q4, Q12) or fixed (Q5, chunk 21); `lemmy10-protocol-signature-crate-0-7` is tested by the Lemmy 1.0 lane since chunk 24 (captured inbound POSTs verify in `TestLemmy10CapturedInboundPOSTsVerify`).

| ID | Cell | Severity | Type | Test(s) | Chunk |
|---|---|---|---|---|---|
| piefed-follow-accept-race-never-reaccepted | Communities | breaks-feature | R | `piefed/communities/accept_during_follow_post`, e2e `subscribe` | G1 |
| piefed-resubscribe-after-lost-undo-stuck-pending | Communities | degrades | R | `piefed/communities/resubscribe_after_lost_undo` | G1 |
| piefed-mixed-case-community-iri-signer-mismatch | Communities | degrades | R | `piefed/communities/mixed_case_iri` | G1 |
| piefed-platform-label-hardcoded-lemmy | Posts | cosmetic | P(Q5) | `piefed/posts/platform_label` | — |
| piefed-question-event-posts-and-their-threads-dropped | Posts | degrades | P(Q4) | `piefed/posts/question_event`, e2e `question_post_skip` | — |
| piefed-gallery-documents-without-image-signal | Posts | degrades | R | `piefed/posts/gallery_ext` | G11 |
| piefed-deleted-comment-refetch-materializes-placeholder | Comments | degrades | R | `piefed/comments/deleted_placeholder` | G11 |
| piefed-vote-seed-friendly-ids-never-seeded | Votes | degrades | R or P(Q12) | `piefed/votes/seed_friendly_id` | G9b |
| piefed-vote-seed-api-v3-absent-errors | Votes | cosmetic | R | `piefed/votes/seed_v3_absent` | G9 |
| piefed-indexable-discoverable-not-consulted | Users | degrades | P(Q2) | `piefed/users/indexable_false` | — |
| piefed-posting-restricted-community-silent-drop | Outbound | degrades | R | `outbound/piefed_posting_restricted`, e2e `post_into_restricted` | G10 |
| piefed-comment-lock-subtree-not-enforced | Moderation | degrades | R | `piefed/mod/comment_lock_subtree` | G7 |
| piefed-move-post-ignored | Moderation | degrades | P(no fix) | `piefed/mod/move_skip` | — |
| piefed-featured-pins-not-ingested | Moderation | cosmetic | P(no fix) | `piefed/mod/featured_skip` | — |
| piefed-site-ban-never-delivered | Moderation | degrades | P(no fix) + E2E | `piefed/mod/site_ban_via_deletes`, e2e `site_ban_content_removal` | — |
| piefed-markdown-dialect-outbound | Outbound | degrades | P(no fix) + E2E | `outbound/piefed_markdown_dialect`, e2e `native_facets` | — |
| piefed-hashtags-flair-mentions-dropped | Posts | cosmetic | P(no fix) | `piefed/posts/hashtag_flair_parse` | — |
| piefed-dropped-deliveries-look-delivered | Outbound | degrades | P(no fix) + E2E | `outbound/piefed_200_marks_delivered`, API read-back in every outbound e2e | — |
| piefed-downvotes-silently-dropped-by-policy | Votes | degrades | P(no fix) + E2E | `outbound/piefed_200_marks_delivered`, e2e `downvote_members_mode` | — |
| piefed-new-persona-post-cap-silent-drop | Outbound | degrades | P(no fix) + E2E | `outbound/piefed_200_marks_delivered`, e2e `post_cap_new_persona` | — |
| piefed-host-header-without-port | Outbound | cosmetic | none (dev origin with a port only; https lane re-check in T8) | — | — |
| piefed-cached-key-no-refetch-on-failure | — | — | refuted | — | — |
| pylova-community-delete-not-honoured | Communities | degrades | P(no fix) + E2E | `pylova/communities/delete_group`, e2e `delete_community` | — |
| pylova-duplicate-follow-no-reaccept | Communities | degrades | R | `pylova/communities/duplicate_follow` | G1 |
| pylova-question-event-posts-dropped | Posts | degrades | P(Q4) | `pylova/posts/question_event` | — |
| pylova-federatedfrom-platform-lemmy | Posts | cosmetic | P(Q5) | `pylova/posts/platform_label` | — |
| pylova-reddit-spoiler-and-softbreak-markdown | Posts | degrades | R | `pylova/posts/spoiler` | G13 |
| pylova-backfill-replies-cap | Comments | degrades | R | `pylova/comments/replies_cap` | G14 |
| pylova-vote-seeding-noop-or-error | Votes | degrades | R | `pylova/votes/seed` | G9, G9b |
| pylova-outbound-votes-8char-personas-unscored | Votes | degrades | P(no fix) + E2E | `outbound/pylova_200_marks_delivered`, e2e `vote_8char_persona` | — |
| pylova-outbound-downvotes-gated-by-membership | Votes | degrades | P(no fix) + E2E | `outbound/pylova_200_marks_delivered` | — |
| pylova-originsoftware-reads-piefed | Users | cosmetic | P(Q5) | `pylova/users/origin_software` | — |
| pylova-indexable-discoverable-ignored | Users | degrades | P(Q2) | `pylova/users/indexable_false` | — |
| pylova-persona-shown-as-did-handle | Users | cosmetic | P(no fix) E2E | e2e `persona_handle_on_peer` | — |
| pylova-outbound-200-for-silent-rejections | Outbound | degrades | R (restricted) + P (local_only, banned) | `outbound/pylova_posting_restricted`, `outbound/pylova_200_marks_delivered` | G10 |
| pylova-mod-restore-without-summary-leaves-removal | Moderation | breaks-feature | R | `pylova/mod/restore_without_summary`, e2e `mod_restore_web_form` | G8 |
| pylova-permanent-ban-as-2100-expiry | Moderation | degrades | P(no fix) | `pylova/mod/ban_2100` (both halves) | — |
| pylova-deleted-objects-served-200 | Moderation | degrades | P(no fix) | `pylova/mod/deleted_served_200` | — |
| pylova-featured-and-mod-list-ignored | Moderation | cosmetic | P(no fix) | `pylova/mod/add_remove_skip` | — |
| pylova-outbound-stale-key-400-poisons | — | — | refuted | — | — |
| mbin-backfill-empty-outbox | Communities | degrades | R | `mbin/communities/empty_outbox`, e2e `backfill_on_accept` | G6 |
| mbin-magazine-deletion-undetectable | Communities | degrades | P(no fix) | `mbin/communities/deletion` | — |
| mbin-bare-create-page-dropped | Posts | breaks-feature | R | `mbin/posts/bare_create_page` | G5 |
| mbin-bare-update-dropped | Posts | degrades | R | `mbin/posts/bare_update` | G5 |
| mbin-native-entries-only-as-ancestors | Posts | breaks-feature | E + R | `mbin/posts/third_party_announce` | G15 |
| mbin-microblog-note-dropped | Posts | degrades | P(Q4) | `mbin/posts/microblog_note` | — |
| mbin-federatedfrom-platform-lemmy | Posts | cosmetic | P(Q5) | `mbin/posts/platform_label` | — |
| mbin-link-post-image-drops-link | Posts | degrades | R | `materialize/mbin_link_with_image` | G11 |
| mbin-language-from-contentmap-ignored | Posts | degrades | R | `materialize/mbin_contentmap_lang` | G11 |
| mbin-bare-create-comment-dropped | Comments | breaks-feature | R | `mbin/comments/bare_create_note` | G5 |
| mbin-favourite-like-bare-dropped | Votes | breaks-feature | R | `mbin/votes/bare_like` | G5 |
| mbin-boost-person-announce-skipped | Votes | degrades | R/P(Q1) | `mbin/votes/boost_announce` | G5 |
| mbin-boosts-lost-in-mixed-communities | Votes | degrades | P(Q1) | mixed case 5 | — |
| mbin-vote-seed-unsupported | Votes | degrades | R or P(Q12) | `votes/seed_mbin_id` | G9b |
| mbin-outbound-dislike-silently-dropped | Votes | degrades | P(no fix) + E2E | `outbound/mbin_200_marks_delivered`, e2e `dislike_when_disabled` | — |
| mbin-outbound-like-becomes-favourite | Votes | degrades | P(no fix) + E2E | `outbound/mbin_200_marks_delivered`, e2e `like_is_favourite` | — |
| mbin-webfinger-name-collision | Users | degrades | R | `ap/webfinger_two_self_links` | G6 |
| mbin-indexable-discoverable-ignored | Users | degrades | P(Q2) | `mbin/users/indexable_false` | — |
| mbin-inbox-always-200 | Outbound | degrades | P(no fix) + E2E | `outbound/mbin_200_marks_delivered` | — |
| mbin-posting-restricted-ignored | Outbound | degrades | R | `outbound/mbin_posting_restricted` | G10 |
| mbin-mod-delete-same-host-treated-as-self-delete | Moderation | degrades | R | `mbin/mod/same_host_delete` | G5 |
| mbin-mod-removal-cross-host-ignored | Moderation | breaks-feature | R | `mbin/mod/cross_host_delete`, e2e `mod_removes_native_post` | G5 |
| mbin-lock-bare-ignored | Moderation | degrades | R | `mbin/mod/bare_lock` | G5 |
| mbin-magazine-ban-bare-ignored | Moderation | degrades | R | `mbin/mod/bare_magazine_ban` | G5 |
| mbin-instance-ban-ignored | Moderation | degrades | P(no fix) | `mbin/mod/instance_ban` (both halves) | — |
| mbin-cached-persona-key-no-refresh | — | — | refuted | — | — |
| lemmy10-outbound-duplicate-classifier-never-matches | Outbound (also 0.19) | breaks-feature | R | `outbound/lemmy10_duplicate`, `outbound/lemmy019_duplicate` | G2 |
| lemmy10-outbound-retry-after-4xx-hits-dedupe | Outbound | degrades | R | `outbound/lemmy10_retry_after_4xx` | G2 |
| lemmy10-outbound-private-community-rejects-public | Outbound | degrades | R | `outbound/lemmy10_private_refuse` | G4 |
| lemmy10-communities-private-content-bridged-publicly | Communities | breaks-feature | R | `lemmy10/communities/private_public_gate`, e2e `private_follow` | G4 |
| lemmy10-communities-unlisted-follow-never-accepted | Communities | degrades | R | `lemmy10/communities/unlisted_no_accept`, e2e `unlisted_follow` | G12 |
| lemmy10-communities-short-description-not-used | Communities | cosmetic | R | `materialize/lemmy10_short_description` | G11 |
| lemmy10-consent-nobridge-in-group-description-missed | Communities | breaks-feature | R | `materialize/lemmy10_nobridge_in_description` | G16 |
| lemmy10-consent-unlisted-discoverable-ignored | Communities | degrades | P(Q2) | `lemmy10/communities/discoverable_false` | — |
| lemmy10-fidelity-video-event-pages-skipped | Posts | degrades | P(Q4) | `lemmy10/posts/video_event` | — |
| lemmy10-fidelity-post-flairs-dropped | Posts | degrades | R | `materialize/lemmy10_flair_named_nobot` | G11 |
| lemmy10-mixed-origin-platform-constant | Posts | cosmetic | P(Q5) | `lemmy10/posts/mixed_platform` | — |
| lemmy10-votes-outbound-vote-settings-rejected | Votes | breaks-feature | R | `outbound/lemmy10_vote_not_allowed`, e2e `vote_settings_local` | G3 |
| lemmy10-votes-seed-resolve-miss-shape | Votes | cosmetic | R | `votes/lemmy10_resolve_failed` | G9 |
| lemmy10-moderation-remove-with-replies-ignored | Moderation | degrades | R | `lemmy10/mod/with_replies` | G7 |
| lemmy10-moderation-comment-lock-descendants | Moderation | degrades | R | `lemmy10/mod/comment_lock_subtree`, e2e `lock_note` | G7 |
| lemmy10-moderation-featured-pins-not-bridged | Moderation | cosmetic | P(no fix) | `lemmy10/mod/featured_skip` | — |
| lemmy10-protocol-signature-crate-0-7 | Users / Outbound | degrades | E2E (capture into a fixture) | e2e header capture on the `lemmy10` lane | T5 |
| mbin-https-only-blocks-http-dev | Protocol | degrades | P(no fix) | `mbin/outbound/mbin_http_scheme_ids`, `mbin/outbound/mbin_http_scheme_ids_bridge_follow` | — |

Found during the loop:

| ID | Cell | Severity | Type | Test(s) | Chunk |
|---|---|---|---|---|---|
| piefed-unban-read-as-stale-undo | Moderation | breaks-feature | R | `piefed/mod/unlock_unban` and chunk 29 rows | 29 (fixed) |
| pylova-unban-read-as-stale-undo | Moderation | breaks-feature | R | `pylova/mod/unlock_unban` and chunk 29 rows | 29 (fixed) |
| piefed-web-ban-date-only-expiry-unparsed | Moderation | breaks-feature | R | `piefed/mod/ban_date_only_expiry` | 29 (fixed) |
| piefed-web-mod-restore-without-summary | Moderation | breaks-feature | R | `piefed/mod/web_restore_without_summary` | 08 (fixed) |
| pylova-communities-reject-state-none | Communities | degrades | R | `pylova/communities/follow_accept` (local_only Reject), `piefed/communities/follow_reject`, `internal/ingest/follow_rejected_test.go` | 30 (fixed) |
| lemmy10-communities-reject-state-none | Communities | degrades | R | `lemmy10/communities/reject_follow` | 30 (fixed) |
| lemmy10-post-walk-v3-next-page-missing | Communities | degrades | R | `TestLemmy10PostWalk_WalksByCursorToTheSinceMark`, e2e `TestPostWalk_FindsCommunitiesOfLocalPosts` (lemmy10 lane) | 31 (fixed) |
| lemmy10-community-list-v3-page-ignored | Communities | degrades | R | `TestLemmy10Listing_WalksPagesByCursor`, e2e `TestFollowList_InstanceEntryFollowsEveryLocalCommunity`, `TestCommunityRemoval_RemovedCommunityIsUnfollowedThroughAWholeInstanceSweep` (lemmy10 lane) | 31 (fixed) |
| piefed-backfill-null-author-dropped | Communities | degrades | P (known gap) | `piefed/communities/outbox_backfill_null_author` | — (not scheduled) |
| piefed-permanent-ban-far-future-expiry | Moderation | degrades | P(no fix) | e2e `TestModeration_CommunityBanAndUnbanWriteBanRecords` (piefed lane) | — |
| piefed-instance-listing-lemmy-v3-only | Communities | degrades | R | `TestAlphaListing_FollowsNextPageToNull`, e2e `TestFollowList_InstanceEntryFollowsEveryLocalCommunity`, `TestCommunityRemoval_RemovedCommunityIsUnfollowedThroughAWholeInstanceSweep` (piefed lane) | 31 (fixed) |
| piefed-post-walk-lemmy-v3-only | Communities | degrades | R | `TestAlphaPostWalk_WalksToTheSinceMark`, `TestAlphaPostWalk_IgnoresNextPage`, e2e `TestPostWalk_FindsCommunitiesOfLocalPosts`, `TestFollowList_InstanceEntryFollowsEveryLocalCommunity` (piefed lane) | 31 (fixed) |
| piefed-vote-origin-inner-like-unfetchable | Votes | degrades | R | `TestOriginVerifierCommunityVouched`, `piefed/votes/local_vote_record`, `piefed/votes/remote_voter_not_vouched`, `piefed/votes/announcer_is_signer` (guard: the announcer passed on is the Announce's signer), `TestSweepVouchesWithTheStoredAnnouncer`, e2e `TestVotes_RepoVoterBecomesRecord` (piefed lane) | 32 (fixed; `community_vouched`) |
| pylova-instance-listing-lemmy-v3-only | Communities | degrades | R | `TestAlphaListing_FollowsNextPageToNull`, e2e `TestFollowList_InstanceEntryFollowsEveryLocalCommunity`, `TestCommunityRemoval_RemovedCommunityIsUnfollowedThroughAWholeInstanceSweep` (pylova lane) | 31 (fixed, with piefed-instance-listing-lemmy-v3-only) |
| pylova-post-walk-lemmy-v3-only | Communities | degrades | R | `TestAlphaPostWalk_WalksToTheSinceMark`, `TestAlphaPostWalk_IgnoresNextPage`, e2e `TestPostWalk_FindsCommunitiesOfLocalPosts`, `TestFollowList_InstanceEntryFollowsEveryLocalCommunity` (pylova lane) | 31 (fixed, with piefed-post-walk-lemmy-v3-only) |
| pylova-vote-origin-inner-like-unfetchable | Votes | degrades | R | `TestOriginVerifierCommunityVouched`, `pylova/votes/local_vote_record`, e2e `TestVotes_RepoVoterBecomesRecord` (pylova lane) | 32 (fixed, with piefed-vote-origin-inner-like-unfetchable) |
| mbin-instance-listing-lemmy-v3-only | Communities | degrades | R | `TestMbinListing_PagesToMaxPage`, e2e `TestFollowList_InstanceEntryFollowsEveryLocalCommunity`, `TestCommunityRemoval_RemovedCommunityIsUnfollowedThroughAWholeInstanceSweep` (mbin lane) | 31 (fixed; `/api/magazines`) |
| mbin-post-walk-lemmy-v3-only | Communities | degrades | R | `TestMbinPostWalk_PagesToMaxPage`, e2e `TestPostWalk_FindsCommunitiesOfLocalPosts`, `TestFollowList_InstanceEntryFollowsEveryLocalCommunity` (mbin lane) | 31 (fixed; `/api/entries`) |
| http-bridge-instance-listing-https-peer | Communities | degrades (dev http bridge only; production refuses `BRIDGE_SCHEME=http`) | P (known gap) E2E | e2e `TestFollowList_InstanceEntryFollowsEveryLocalCommunity`, `TestCommunityRemoval_RemovedCommunityIsUnfollowedThroughAWholeInstanceSweep` (piefed and pylova lanes). The lister reads every host over `BRIDGE_SCHEME`, not only PieFed and PyLova: an https peer's `https://` ids fail the scheme match, and on Mbin `mbinMagazineRef.actorID` builds `http://<host>/m/<name>`, a wrong id that passes the host check. Fix: https profile on the piefed and pylova lanes, or a per-host lister scheme | — (not scheduled; found in 31) |
| mbin-entries-count-cached-forever | Communities | degrades (upstream) | P(no fix) | documented in `TestPostWalk_FindsCommunitiesOfLocalPosts` (mbin lane); Tidepool stops at `maxPage` | — (found in 31) |
| pylova-new-persona-post-cap-silent-drop | Outbound | degrades | P(no fix) E2E | e2e `TestPiefed_PostCapNewPersona` (pylova lane) | — |
| pylova-telegram-spoiler-unrendered | Posts | degrades | R | — | — (not scheduled) |
| generic-users-nobot-string-source-ignored | Users (no pinned peer sends it) | degrades | P (attended fix) | `mbin/users/nobot_source` (string-source half) | attended, with G16 |
| lemmy-mod-comment-removal-lifted-by-author-undelete | Moderation (Lemmy 0.19 and 1.0) | degrades | R | — (not written) | attended |

## Critique not applied

- **Item 5, "re-derive the citations or re-pin the e2e".** Partly applied. `~/Code/piefed` and `~/Code/mbin` are checked out at the tag commits (`c30e4e5`, `134dae3`), so citations this plan read from those checkouts are already at the tag. The PieFed post-cap citation `utils.py:2105` is correct at the tag. Only citations carried over from the peer maps, which were read at `b57908d` and `9597a5d`, need re-checking; T1 does that. The draft's PieFed commit `b57908d` was wrong and is corrected in the header.
- **Item 1, "without the egress block, item 4's fixtures reach public hosts".** Not applied as stated. Item 4's fixtures are unit-test files that are never loaded by compose services, so the network block does not affect them. The host rewrite is enforced separately in T1 (and in P1 if approved).
- **Item 3, the PieFed opengraph example.** Applied as a precaution, but the stated mechanism was corrected. The `native_facets` URLs are links inside the body, not link-post URLs. PieFed's opengraph fetch is for link posts (`piefed app/models.py:2042-2046`; the draft's `2059-2068` was the wrong range). The URLs are rewritten anyway, because Mbin downloads images and the egress block would otherwise turn those fetches into failures that have nothing to do with the bridge.
- **Item 21, "84 gaps".** Applied, with one unresolved ID. Only 83 IDs are named in the draft and the critique, and the source gap list is not on disk in this workspace. The one remaining Mbin ID has to be added from the list in T1.
- **Item 16, "decide its fate in T4".** Not decided by the plan. Removing an existing test is a product decision, so it is Q11.

## Implementation notes

Built on branch `prd/prd_peer_interop_tests`, one squash commit per chunk.

### Chunks

- 01 harness-host-routing — ebf189f
- 02 piefed-unit-conformance — 76c0d5d
- 03 pylova-unit-conformance — bc0bcee
- 04 mbin-unit-conformance — ca982e6
- 05 lemmy10-unit-conformance — 8a6294d
- 06 duplicate-classifier — d2d9949
- 07 follow-race-resubscribe — fbf3f81
- 08 pylova-restore-without-summary — fe86047
- 09 e2e-egress-block-profiles — 69e757c
- 10 e2e-peer-interface-coverage — 2a13d6d
- 11 lemmy10-vote-not-allowed — 3f62410
- 12 mbin-outbox-webfinger — deb5840
- 13 remove-with-replies-comment-lock — 4d791f3
- 14 vote-seed-gating — d6350f3
- 15 posting-restricted-admission — 4fde3e3
- 16 fidelity-batch — f9bf5f6
- 17 lemmy10-unlisted-accept — 4a517a4
- 18 reddit-spoilers — 9b5f6ca
- 19 pylova-replies-cap — b022d0f
- 20 mbin-ancestor-announced — 7550566
- 21 origin-platform-label — abf6055
- 22 mixed-origin-unit — b5d1535
- 23 readme-matrix — 93492c3
- 24 lemmy10-e2e-lane — 67fbbbd
- 25 piefed-e2e-lane — 0f4e56a
- 26 pylova-e2e-lane — 9d59ef8
- 27 https-bridge-lane — 4da1143
- 28 mbin-e2e-lane — 24926fd
- 29 piefed-unban-lift — cb52eb3
- 30 follow-rejected-state — 7f15e25
- 31 lemmy10-v3-listing-pagination — 81c70fc
- 32 piefed-vote-origin — 9000e5d

### Migrations

073 through 083 were added. They were renumbered four times: 043 and 044 became 068 and 069 when main was merged in, 068 through 078 became 069 through 079 when the branch was rebased onto main's `068_blob_object_store`, 069 through 079 became 070 through 080 when main's `069_community_sensitive` was merged in, and 070 through 080 became 073 through 083 on 2026-11-29 when main's `070_record_blob_refs`, `071_instance_id_walks` and `072_outbound_activity_object_at_uri` were merged in. The next free number is 084.

- 073 `outbound_delivery_post_history`: `outbound_deliveries.unanswered_posts` and `rejected_status_code` (duplicate classifier).
- 074 `community_follow_activity_id`: the outstanding Follow id.
- 075 `outbound_vote_refused`: `outbound_votes` delivered state `refused`.
- 076 `ap_object_parent`: `ap_objects.parent_at_uri`.
- 077 `object_moderation_lock_decided_at`.
- 078 `community_posting_policy`: `postingRestrictedToMods` and the moderators list.
- 079 `follow_state_rejected_gave_up`: follow states `rejected` and `gave_up`.
- 080 `community_manually_approves_followers` (nullable; NULL fails closed).
- 081 `instance_platform`: `instances.platform`, the origin label.
- 082 `instance_software_version`: tells Lemmy 1.0 (v4 API) from 0.19.
- 083 `vote_event_announcer`: `vote_events.announced_by` and the `community_vouched` origin verdict.

### Interfaces that changed

- `ingest.NewHandler` requires `HandlerOptions.Instances` (`store.InstanceDiscovery`); nil is rejected. `BackfillOptions` requires `Objects` and `Software`.
- `hostSoftwareName(ctx, instances, iri)` in `internal/ingest/consent.go` reads the stored nodeinfo software name. It is matched against `"piefed"` (summary-less restore lift, PyLova reports `piefed`) and `"mbin"` (ancestor arrival mark). The platform label lives in `instances.platform`, so the raw software name stays `piefed` for PyLova.
- `store.InstanceDiscovery.RecordSoftware(ctx, host, name, platform, version, fetchedAt)`.
- `votes.NewLemmySeeder(store, software, client, userAgent, logger)`; seeding is skipped only when the community host is a known non-`lemmy` name. `votes.OriginCommunityVouched` accepts PieFed and PyLova local-community votes vouched by the community's Announce signer.
- Follow lifecycle: `Communities.LockSubscription`, `RevertPendingFollow`, `RejectFollow`, `GiveUpStalePendingFollows`, `AcceptFollowByAnnounce(ctx, apGroupID, receivedAt)`; `AdminOptions.FollowAfterUndoDelay` (default 3s).
- Outbound: `MarkDeliveredByDedupe`, `HoldForRefusalSettlement`, `store.DeliveryClassVoteNotAllowed`, `store.DeliveredStateRefused`.
- `CommunityBans.Lift` returns `(lifted bool, retained *RetainedBan, err)`.
- `ap.Client` returns `ap.GoneError` for 410 (unwraps to `TombstonedError`).
- Instance listings and post walks pick the API per software through `InstanceSoftwareLookup.SoftwareVersion` (`internal/ingest/instance_listing.go`).
- e2e: lanes `PEER=lemmy10|piefed|pylova|mbin` beside the default `lemmy019`; `https` profile (`tidepool-tls`) for Mbin. `PEER=x make e2e-down` ignores `PEER`; tear down with `COMPOSE_PROFILES=<same profiles>`. An `na` coverage cell reports PASS without `-v`, so every `na` reason is listed in `docs/E2E.md` and the README; `na` is never used for a Tidepool defect.

### Deploy notes

- After 074: every existing accepted community, and every pending one whose Follow was sent, carries `follow_activity_id = 'tidepool:unrecorded-follow'` (`store.UnrecordedFollowActivityID`): a Follow was sent before 074 and its id is unknown.
  - A marked pending row accepts an Accept naming any Follow, or none, until the retrier's next claim records a real id. An Announce does not accept a marked row (`AcceptFollowByAnnounce` needs a recorded Follow).
  - A marked accepted row matches a Reject naming any Follow from its community, so a peer's revocation still ends the subscription.
  - A marked pending row past its attempt budget moves to `gave_up` on the first sweep (see After 079) and keeps the mark, so a late Accept still recovers it. A row whose Follow the retrier withdrew has a NULL id and never takes that lenient match. List gave_up rows that stay stuck for an operator re-subscribe: `SELECT ap_group_id FROM communities WHERE follow_state = 'gave_up' AND follow_activity_id = 'tidepool:unrecorded-follow'`.
- Before deploying 077: check production for a comment Lock A, a Lock B under it, and an Undo{Lock B}. Unlocks recorded before 077 carry no decision time.
- After 078 (and 080): run `POST /admin/communities/refresh-profile {"all":true}` once. 078 rows read unrestricted until a Group fetch records the posting policy; the same run records 080's `manually_approves_followers`, so existing unlisted communities can be accepted by Announce sooner.
- After 079: the first retrier sweep moves every exhausted pending community to `gave_up` at once. Expect a burst of Error logs; list them with `GET /admin/communities`.
- After 081: rows whose software name is `piefed` (they may be PyLova) or NULL keep `platform` NULL and are rediscovered on their next nodeinfo lookup. NULL covers every host whose last discovery failed and every row `RecordHostGone` created, which includes the unreachable backfill hosts. Expect a one-time rediscovery burst: each such host costs one discovery, up to the 5s deadline, on the inbox, vote-origin or listing path that asks first. Rows with any other software name were backfilled by the migration. Count them before deploy: `SELECT count(*) FROM instances WHERE software_name IS NULL OR software_name = 'piefed'`.
- After 082: Lemmy 1.0 hosts stay on the v3 listing API until their nodeinfo refresh, up to 24 hours (`nodeinfo.RefreshInterval`).
- Migration 073 repair: a delivery in flight at deploy whose earlier POST timed out ends poisoned, and a redrive does not recover it (`rejected_status_code` survives `RedrivePoisoned`). After confirming the peer holds the activity: `UPDATE outbound_deliveries SET rejected_status_code = NULL, unanswered_posts = 1 WHERE activity_id = '…' AND target_inbox = '…'`, then redrive. The `AND target_inbox` clause is required; without it every inbox of the activity is rewritten. A delivery already poisoned before deploy has no history either: redriven after deploy to a peer that holds the activity, the dedupe 400 is recorded as its rejection and it is poisoned again. Apply the same UPDATE before redriving it.
- Do not deploy chunk 16 to production without G16. Chunk 16 shows a Lemmy 1.0 community's `description` on the bridged profile, but `hasNobridgeMarker` (`internal/materialize/actors.go`) does not read `description`, so a `#nobridge` there is not honoured. Deploy without G16 only if Bretton explicitly accepts that window.

### Residuals in the landed code

- `HoldForRefusalSettlement` is the first write after a `vote_not_allowed` answer; if it fails, nothing durable records the refusal and a re-POST's dedupe can read as delivered.
- Queued recasts B and C, Lemmy refuses B, C exhausts transport retries: the ledger keeps delivered for a vote Lemmy removed. The divergence exclusion keys on mutable `last_error_class`.
- `RemoveBridgedComment` overwrites a standing removal's code, so a moderator removal on an author-banned comment becomes moderator-discretion and a later Undo lifts it.
- The stopped-walk lock fallback (`HoldsCommentLockInThread`, `CommunityHoldsAnyLock`) ignores later unlocks.
- Process death between the profile stamp and the posting-policy write leaves the policy stale for the TTL; a `refresh-profile {"all":true}` walk can miss a community that changes state between its per-state queries (a rerun covers it).
- If the `AcceptFollowByAnnounce` write fails past the inbox attempt cap, deferred content waits for the community's next Announce.
- PieFed and PyLova announce a Delete or Undo{Delete} to followers even after refusing it (piefed `app/activitypub/routes.py` ~1284 and ~1705), so the announce is not the community's decision. Fixed 2026-11-28 (01dc22f, replacing the Undo-actor-equals-inner-Delete-actor stopgap): on a PieFed-family announcer Tidepool reads the community's moderators collection fresh from the Group (`Materializer.CommunityModerators`) and applies an announced removal or restore only when its own actor is a listed moderator who is not the content's author. The inner Delete's actor and summary decide nothing. The author's own Delete keeps the author-delete path; anyone else's Delete is consumed with nothing written, legacy posts and unmapped targets included. A failed moderators read is retryable. withReplies never cascades there. Instance admins who are not moderators are not recognised, because PieFed publishes no list of them. Lemmy and other software are unchanged.

### Deferred items still open (not built)

Excluded from the unattended loop, to be run attended:

- G4: public-addressing gate and private-community refusal, in and out. Consent-class; a wrong Public-IRI match would drop every peer's content.
- G16: `#nobridge` in the Lemmy 1.0 Group `description`, with G11's `nobot`-named flair not opting out. Run as one change with the next item.
- `generic-users-nobot-string-source-ignored`: `#nobot` only in a string-form `source` is not read (`internal/ap/vocab.go` decodes `source` only as an object).
- `liftBridgedCommentRemoval` (`internal/ingest/consent.go`) lifts a comment removal on a summary-less Undo{Delete} on Lemmy communities too, where Lemmy treats that shape as an author undelete. Fix: the PieFed/PyLova-only rule chunk 08 applies to posts.
- Upstream: PieFed and PyLova announce an unauthorized Undo{Delete} even after rejecting the restorer. Worth an upstream report.

Proposals needing approval:

- Warn when a paged replies collection hits the page cap or a next-loop (`ap.ErrCollectionTruncated` is dropped without a log in `backfillReplies`). About 4 LOC plus a paged test row.
- Lemmy `withReplies` removal also removes native Coves descendants in the subtree. About 60 LOC plus one row.
- `FollowReconciler` re-subscribes `communities.yaml` rows still pending after the retrier's 5 attempts. About 30 LOC.
- A "posted" stamp on `outbound_deliveries` so a lapsed claim is not read as delivered when the POST never went out. New state, about 40 LOC plus a migration.
- Store the Group's real `preferredUsername` on admin subscribe (`EnsureCommunity` gets a bare `{ID}`). About 10 LOC; nothing observable today.
- Real relay TLS-crawl coverage for the https bridge (chunk 27). Half a day to a day.
- Mint Mbin actors through pinned-entry backfill so the rename, DNS, PLC budget, identity, blob-withhold and image-post scenarios run on the mbin lane (chunk 28). No estimate recorded; the smaller alternative (Users cell stays Unit-tested) is applied.
- Treat `lemmy` with NULL `software_version` as stale, or refresh pre-082 rows at deploy, so Lemmy 1.0 hosts switch to v4 right after deploy (chunk 31). 1 to 2 hours.

Gaps found and not scheduled:

- `pylova-telegram-spoiler-unrendered`: PyLova renders `|| text ||` as a spoiler; Tidepool keeps the pipes.
- `http-bridge-instance-listing-https-peer`: dev and e2e only (production refuses `BRIDGE_SCHEME=http`). Fix: https profile on the piefed and pylova lanes, or a per-host lister scheme.
- `lemmy-mod-comment-removal-lifted-by-author-undelete`: the `liftBridgedCommentRemoval` item above.
- Backlog candidates (pre-existing): goldmark is quadratic on deeply nested quotes; `ap` FetchActor redirect hops may not be re-checked against the keyId's host.

### Decisions recorded

- 2026-11-16, Bretton: won't-fix (P no fix) gaps do not downgrade a README cell; they keep the cell and are listed as documented behaviour (§5). May be revisited per gap.
- 2026-11-16, Bretton: chunk 21's design approved — a failed nodeinfo refresh keeps the last known platform label; the label is omitted only when nodeinfo was never read.
- Chunk 27 DoD amended with option (a): relay trust is configured, the relay crawl stays `ws://` (bigsky with `--crawl-insecure-ws` crawls the bare host over http/ws), and the https endpoint is first exercised by Mbin in chunk 28. Bretton confirmed (a) on 2026-11-28; the rejected alternatives were (b) relay SSL mode and (c) the §3.4 fallback. Test stack only; production is unaffected.

### Known test flakes

- Full-tree `go test` at default parallelism can hit `testutil.DB`'s 5-minute advisory-lock wait (pq 57014) in repo, store, votes and sync. `-p 1` passes.
- Lemmy returns 502 or is marked unhealthy after a restart or at stack-up. Two sightings: `tidepool-e2e-lemmy-1` unhealthy at stack-up (2026-11-16), and 502 for 5 minutes after the stop/start in `TestFollowList_InstanceEntry`, cascading into about 30 failures (2026-11-17). Both re-ran green.

### Coves lexicon drift

The vendored Coves lexicons differ from GitHub Coves main at 97906d2 in 3 community lexicon files. Not synced on this branch.
