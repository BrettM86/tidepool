# PRD: show peer inline images natively in posts and comments

Status: built on branch prd/prd_inline_images by /prd-loop 2026-12-13, not merged or deployed.

## Problem

A markdown image in a bridged post or comment body (`![alt](url)`) is shown in Coves as its alt text (or the word "image") linked to the image URL. `renderImage` in `internal/materialize/richtext.go` has done this since b1fa6ca (2026-07-23), when Coves had no way to place an image inside body text.

Coves has since added `social.coves.richtext.facet#image`, which places `embed.images.images[index]` at a position in the body. The web and mobile apps render it in posts and comments, and Tidepool's outbound path already turns these placements into inline images for Lemmy. Only the inbound path still writes links.

Measured on prod, 2026-12-11, last 30 days by `created_at` (includes backfilled content), counting link facets whose URI ends in an image extension or contains `/pictrs/image/`. This is an upper bound, since it also counts plain links to images:

| | Items | Items with image links | Image links |
|---|---|---|---|
| Bridged posts | 35,376 | 1,183 (3.3%) | 2,667 |
| Bridged comments | 235,543 | 7,138 (3.0%) | 7,916 |

Most items have one image (94% of comments, 62% of posts); 40 posts have more than 8. Top hosts: lemmy.world (4,153), lemmy.zip, sh.itjust.works, lemmy.dbzer0.com, media.piefed.social, lemmy.ca, lemmy.ml.

## Outcomes

1. An inline markdown image in a bridged post or comment, or in a remote post or comment delivered to a hosted Group, is stored as a blob in the author's repo and placed in the body with an `#image` facet, so Coves shows it inline.
2. An inline image that cannot be placed (fetch failure, unusable media, over the 8-image cap, a second use of the same image, inside code) keeps today's rendering: alt text linked to the URL. No content is lost.
3. Placed images get the coverage gallery images already get: the Coves classifier scores them, and community removals, Lemmy removals, bans and operator takedowns withhold them.
4. The records pass Coves's `#image` write rules (`CheckImageFacets` in Coves `internal/core/richtext/image_facets.go`), so a native client editing nothing sees what Coves would have accepted from its own composer.
5. Edits behave as they do for gallery images: a transient fetch failure keeps the image the record holds; a removal at origin (404/401/403/410) drops it.
6. New content only. Existing records are not rewritten (D3).

## Decisions

- **D1 (decided).** Re-host as blobs in Tidepool's configured blob store (S3 in prod), served to readers through the Coves image proxy (img.coves.social, behind Cloudflare), the same path as gallery images. Not proxied or hotlinked.
- **D2 (decided).** A linked image (`[![alt](img)](href)`) is placed as an image and the outer link is dropped, since `#image` must be the only feature on its facet.
- **D3 (decided).** Forward only. No backfill now; revisit with measured numbers after deploy.
- **D4 (decided).** Images past the 8-image gallery cap stay links. No lexicon change.
- **D5 (decided).** Gallery order when a post has image attachments and inline images: the first attachment (Lemmy's single post image, the lead image) first, then inline images in body order, then the remaining attachments (PieFed galleries), until 8. Lemmy has no galleries, so its authors put the top image in the post and further images at chosen places in the body; this keeps those placements. A large PieFed gallery loses its tail before body images do.
- **D6 (decided).** Budget. Today a post's media fetches share a 45-second budget, and a direct (hosted-Group) post fetches at most 8 image attachments. Decided: inline images share the same budget and the same 8-attempt cap, in the D5 order. Per-host rate limits already apply to media fetches (`waitForHost` in `fetchMediaOnce`), so a 1-rps host with 8 images takes at least 8 seconds.

## Design

### Converter

`renderImage` stops writing a link facet. It records a pending placement: the image URL (after the existing unescape and http(s) scheme check), the alt text, and the byte range of the covered text. The covered text stays as today: the alt text, or "image" when empty.

The converter returns the plaintext, the facets, and the pending placements. A placement is dropped back to a link facet (today's output) when:

- it lies inside a `#code` or `#codeBlock` range;
- its URL fails the link scheme gate;
- an outer link wraps it (D2: the outer link facet is not written; the image placement wins);
- truncation cut its range.

Facet caps (200 facets, 20 features each) count placements.

### Gallery assembly (posts)

`buildPostEmbed` takes the pending placements. Images are fetched in the D5 order (first attachment, inline images in body order, remaining attachments) until the gallery holds 8 images or the budget runs out (D6). Each fetched image appends to the gallery and its placement becomes `{"$type": "social.coves.richtext.facet#image", "index": i}`; alt text from the markdown goes into the image's `alt`. Every other placement becomes the link facet it would be today.

A URL already in the gallery (an attachment, or an earlier inline use of the same image) is placed once at its existing index; later uses stay links (Coves allows each index once).

When the post also has a link (today `embed.external`), the embed becomes `social.coves.embed.imagesWithAttachment` with the external link as its `attachment`, including its thumb. When no inline image fetches, the embed is exactly what it is today.

### Comments

Bridged comments (`internal/materialize/comments.go`) and remote comments in hosted Groups (`internal/materialize/direct_comments.go`) gain an `embed` of `social.coves.embed.images` holding their fetched inline images, with placements as for posts. Comments have no attachments, so the gallery is inline images only. The media target is the comment's at-uri in the author's repo, so `PutRecordBlob` records the live reference and the existing comment removal withhold (`comment_removal.go`, which withholds the blobs a bridged comment's current record references) covers them.

An image-only comment converts to its alt text, so it no longer hits `ErrCommentEmpty`; `comment_empty` stays for a comment with no text and no image.

### Edits and carry-forward

Today a post keeps held images by position, only when it holds one image per attachment. Inline images move when a body is edited, so carry-forward is keyed by source URL: the materializer reads the held record's gallery and placements, maps each held image to the URL it came from (attachments by position as today; inline images through the placement's covered range in the held text and the held facet's index), and reuses a held image when its URL fails transiently. A removal at origin drops it.

If mapping a held image back to its URL turns out unreliable, the fallback is to store the source URL alongside the blob in Tidepool's own database (not in the record). Chunk 2 picks one and records why.

### Outbound

Bridged records are not federated back by Tidepool. Remote posts in hosted Groups are re-announced verbatim, so peers see the author's markdown. Nothing changes outbound.

## Moderation and CSAM

- The Coves classifier scores post images (`PostImages`) and comment images (`CommentImages`) for the record owner's blobs, including `imagesWithAttachment`. No Coves change.
- Comment images add image input to comment classification jobs; at today's counts that is about 260 more images a day, an upper bound. The classifier's daily request cap (10,000) and spend (about $1.10/day) are watched after deploy.
- Coves stores and serves these bytes, the same hosting exposure gallery images carry today at higher volume. Chunk 4 confirms img.coves.social is proxied through the coves.social Cloudflare zone, where the CSAM Scanning Tool is enabled. Hash matching at `PutBlob` and NCMEC registration remain open from the content classification proposal and are not in this PRD.

## Cost

- Storage: about 10,600 images in 30 days at the measured upper bound, about 350 a day. At the 279 kB average bridged blob (2026-11-14), about 100 MB a day, 3 GB a month, in OVH S3.
- Origin load: about 350 more media GETs a day spread over peer hosts, under the existing per-host limits.
- Reader bandwidth: through img.coves.social as for gallery images.

## Build order (chunks for `/prd-loop`)

1. **Converter.** Pending placements with link fallback, D2 outer-link handling, code ranges, truncation, facet caps. Unit tests from fixture markdown written for Lemmy, PieFed and Mbin, asserting fixture-derived output independently of the builder.
2. **Posts.** Gallery assembly, `#image` facets, `imagesWithAttachment` when the post has a link, budget and cap (D5, D6), URL-keyed carry-forward on edit. Bridged and hosted-Group paths. Tests run each produced record through Coves's `#image` rules (a copy of the rule set as an independent oracle or a check against the synced lexicon plus fixture expectations).
3. **Comments.** Images embed and placements for bridged and hosted-Group comments, image-only replies accepted, removal withhold covers comment blobs.
4. **E2E and docs.** E2E with real Lemmy and PieFed peers and the real Coves AppView in the stack: a post with inline images, a post with a link and inline images, a comment with an inline image, an edit that moves an image, an image deleted at origin, a community removal withholding a comment image. `docs/PROTOCOL.md` updated. Deploy checklist: classifier jobs for new comment images succeed, img.coves.social behind the Cloudflare CSAM scan.

## Not in scope

- Backfill of existing records (D3).
- Raising the 8-image cap (D4).
- Coves, web or mobile changes. If chunk 4's e2e shows a client fails to render `imagesWithAttachment` with placements, that is filed as a Coves-side issue.
- Hash matching at `PutBlob`, NCMEC registration.

## Tests

- Converter: each fallback reason produces today's link facet byte for byte; a body with no images converts exactly as before.
- Posts and comments: 1, 8 and 9 inline images; attachment plus inline over the cap; duplicate URL; image inside a code block; linked image; transient failure on edit keeps the held image; 404 on edit drops it; AVIF and oversize inline images transcode and fit as attachments do.
- E2E as in chunk 4, against real peers. A skipped test is a failure.

## Implementation notes

Built by /prd-loop on branch `prd/prd_inline_images` (base 560e9a6), one squash commit per chunk:

- 01 Converter placements — d824ce2
- 02 Post galleries — f3fcfd1
- 03 Comment images — 97aa949
- 04 Inline carry-forward — f0bc8e8

### Decisions made during the build (2026-12-13)

- Image under bold, italic or strikethrough: the image is placed and that formatting is dropped for the image's range. An image inside a spoiler range is not placed; it stays today's linked alt text with the spoiler facet intact. Spoilered images are never fetched, placed or carried forward.
- Attempt cap: image attachments are fetched exactly as on main (bridged: no new cap and no deadline; hosted-Group direct: existing 8-attempt cap and 45 s deadline). Inline images get a new cap: at most 8 inline fetch attempts per record, failures included, on every path; on the direct path they also count within the existing deadline and attempt cap. On the bridged post and comment paths, inline fetches get the same time budget (`DirectPostMediaBudget`, 45 s by default), counted from when inline fetching starts, so it does not tick during attachment fetches; an inline image not fetched in time keeps the image the record holds for its URL, or stays a link. On the direct path, an attachment left past the attempt cap by inline fetches is not fetched but keeps the image the record holds for it. The gallery still stops at 8 images in D5 order.
- Source-URL table approved: an additive table, one row per (did, record path, CID, source URL), in a new migration.

### Code notes

- Converter: `convertRichText(md, platform, maxGraphemes, maxBytes)` returns `richTextConversion{text, uncut, facets, placements, dropped}`; `resolveImagePlacements(facets, placements, galleryIndex)` turns placements into `#image` facets or today's links and returns a drop count. A nil gallery index gives today's links. `bridgedRichText`/`bridgedRichTextUncut` are gone.
- `finalizeFacets` is now `groupFacets` + `capFacets`; the facet cap keeps spoilers and `#image` facets first. `placementsOutsideHiddenRanges` demotes placements inside `#code`/`#codeBlock` or touching any spoiler.
- A test-only copy of Coves `CheckImageFacets` (from Coves 30f87728) is the oracle at `internal/materialize/coves_image_facets_test.go`.
- Fetch-and-place helper in `internal/materialize/gallery.go` (`newImageGallery`, `fetchInlineImages`, `placementIndex`); `maxInlineImageAttempts = maxGalleryImages = 8`. Posts: `buildPostEmbed` returns the gallery index, `placeInlineImages` applies it. Comments: `placeCommentImages` in `comments.go`, used by `commitCommentLeaf` and `WriteDirectComment`. `mediaSubjectURI` covers comments, so classifier and removal withhold cover comment image blobs.
- Migration `115_record_image_sources.sql` (did, path, cid, source_url, source_url_sha256; primary key (did, path, cid, source_url_sha256), so a source URL of any length gets its row and no bridged image is left without one): migration 115; prd/prd_host_gate must renumber its own 115 to 116. `TestMigration115_*` calls `MigrateDownTo(114)`.
- `store.RecordImageSources` (`ReplaceTx`, `List`), wired through `Options.ImageSources` in `cmd/tidepool/main.go`. Rows are replaced in the commit transaction via `withImageSources` and deleted on `OpActionDelete`.
- Carry-forward: on edit, held images carry by source URL (a transient fetch failure keeps the held image; removal at origin drops it). Attachments carry by URL when the held record has rows; the positional rule applies only to records written before migration 115. An edited record without rows keeps today's link for inline images (forward only, D3).

### Deferred

- Chunk 01: 8 review suggestions (loop review-r1.md); pre-existing quadratic `splitContainingQuotes` on 1 MiB quote-heavy bodies.
- Chunk 02: 10 + 2 review suggestions (review-r1.md, review-r2.md).
- Chunk 03: 8 review suggestions (review-r1.md); mutation (b), a wrong communityDID in `mediaSubjectURI`, is not caught by any test.
- Chunk 04: 8 review suggestions (review-r1.md).
- Follow-up: show spoilered inline images blurred like NSFW (Coves clients plus placing images inside spoiler ranges). Until then a spoilered image stays a link.

### Post-merge deploy checklist (human)

- [ ] Coves classifier jobs for new comment images succeed (comment classification jobs with image input complete; no new error class), and the classifier's daily request cap (10,000) and spend (about $1.10/day) stay in bounds over the first days.
- [ ] img.coves.social is proxied through the coves.social Cloudflare zone with the CSAM Scanning Tool enabled.

### Environment

The local PLC (:3002) was down for the whole build, so the 4 PLC tests skipped in every gate.
