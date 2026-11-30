package materialize

import (
	"context"
	stderrors "errors"
	"fmt"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"

	"tidepool/internal/ap"
	"tidepool/internal/apobject"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// linkPreviewTimeout bounds one link unfurl: resolving the thumbnail URL and
// downloading the thumbnail together.
const linkPreviewTimeout = 10 * time.Second

// MaterializePost translates a Lemmy Page (or Article) into a
// social.coves.community.postv2 record, written into the AUTHOR's repo
// (PLAN.md decision 20: authorship IS the repo, so the record carries no
// `author` field, and `community` names the community it was submitted to).
// Community and author profiles are ensured — and therefore committed —
// before the post itself, preserving the emission-ordering guarantee.
//
// An object the bridge has already materialized is re-committed EXACTLY
// where its mapping says it lives — same repo, collection and rkey. That is
// what keeps a post from being relocated by an upstream edit, and it is also
// how the two eras coexist: a post first materialized under the deprecated
// collection keeps being updated there (no migration is planned; Coves
// indexes both), while everything new is a postv2.
//
// A non-nil Result beside an error means the post committed and its acceptance
// failed. Every other error wrote no post.
func (m *Materializer) MaterializePost(ctx context.Context, page *ap.Object, communityIRI string) (*Result, error) {
	if err := requireBoundCommunityIRI(communityIRI); err != nil {
		return nil, err
	}
	if page == nil || page.ID == "" {
		return nil, errors.NewValidationError("page", "must carry an AP object id")
	}
	if page.Type != ap.TypePage && page.Type != ap.TypeArticle {
		return nil, errors.NewValidationError("page",
			"object "+page.ID+" has type "+page.Type+", want Page or Article")
	}
	rkey, err := recordRKey(page)
	if err != nil {
		return nil, err
	}

	authorRef := page.AttributedTo.First()
	if authorRef == nil || authorRef.ID == "" {
		return nil, skip(page.ID, "post has no attributedTo author")
	}
	// Before anything is minted: a forged attribution must not cost the actor
	// it names a DID, nor the community it claims a repo.
	if err := requireSameAuthorityAuthor(page, authorRef); err != nil {
		return nil, err
	}

	groupRef := communityRef(page)
	if groupRef == nil {
		return nil, skip(page.ID, "post names no community (no audience/to group IRI)")
	}
	// The delivering community can only speak for itself. Checked before the
	// Group is bridged, so a Page naming some other Group cannot get it a repo.
	if groupRef.ID != communityIRI {
		return nil, skip(page.ID, "post names community "+groupRef.ID+", not the delivering community "+communityIRI)
	}

	// The coordinates below are taken from an existing mapping wholesale, so a
	// Page whose id the bridge holds as something else (a bridged actor's
	// same-host id, say) would be written over that record: a post committed at
	// the actor's profile collection and rkey "self". Refused before anything
	// is ensured, so the refusal costs no community or author a DID.
	existing, err := m.objects.GetByAPID(ctx, page.ID)
	// boundCommunityDID is the community the post is bound to: its stored
	// community when it has a mapping, else the delivering community's DID
	// (set once that community is ensured).
	var boundCommunityDID string
	switch {
	case err == nil:
		if existing.Collection != CollectionPost && existing.Collection != CollectionPostV2 {
			return nil, skip(page.ID, fmt.Sprintf(
				"id already maps a %s record; refusing to materialize it as a post", existing.Collection))
		}
		// A post's community is fixed at first materialization, so the
		// audience above proves nothing about a post already stored: an edit
		// retargeted at C is still D's post, and C may not re-commit it.
		stored, storedErr := CommunityDIDOf(ctx, m.repos, existing)
		if storedErr != nil {
			return nil, storedErr
		}
		if err := m.requireBoundCommunity(ctx, stored, communityIRI, page.ID); err != nil {
			return nil, err
		}
		boundCommunityDID = stored
		// The refusal commitRecord would make, made before the record is
		// built: building fetches and stores the Page's media, and a deleted
		// post's image stored now would sit under the author's DID with no
		// record referencing it and no withhold covering it (the author
		// delete deletes those bytes and lifts their withhold). An announced
		// restore clears the soft delete before it gets here.
		if existing.IsDeleted() {
			return nil, skip(page.ID, "object was deleted upstream; not resurrecting")
		}
	case errors.IsNotFound(err):
		existing = nil
	default:
		return nil, fmt.Errorf("materialize: check mapping for %s: %w", page.ID, err)
	}

	community, err := m.EnsureCommunity(ctx, groupRef)
	if err != nil {
		return nil, err
	}
	if existing == nil {
		boundCommunityDID = community.DID
	}
	author, err := m.EnsureActor(ctx, authorRef)
	if err != nil {
		return nil, err
	}

	did, collection, authorDID := author.DID, CollectionPostV2, author.DID
	if existing != nil {
		did, collection, rkey = existing.DID, existing.Collection, existing.RKey
		// The repo a postv2 lives in IS its authorship claim, so authorship is
		// fixed at first materialization. attributedTo on an updated Page is
		// proposed by whoever delivered the update: honouring a changed value
		// would write the record into an unrelated bridged user's repo — the
		// strongest authorship statement atproto has — and strand the real
		// author's copy. The stored mapping is the authority on who authored a
		// bridged object, exactly as the stored record is on its community.
		if existing.AuthorDID != "" {
			authorDID = existing.AuthorDID
		}
	}

	// The blob DID is the repo the record lands in, not the community: a blob
	// ref resolves against the repo its record lives in, so embed media
	// fetched anywhere else is unresolvable for every consumer.
	var record map[string]any
	if collection == CollectionPost {
		record = m.buildPostRecord(ctx, page, community.DID, author.DID, did)
	} else {
		// Provenance is built from the FETCHED actor document, never from the
		// page's own attributedTo: on a content path that object is authored by
		// whoever sent the content. actorDoc(allowEmbedded=false) is the same
		// authority-bound fetch the actor path trusts, and it is re-read here
		// rather than borrowed from EnsureActor because EnsureActor skips the
		// fetch for a profile still inside its TTL — provenance that appeared
		// or vanished with profile freshness would churn the record (and the
		// firehose) on every re-materialization.
		authorDoc, err := m.actorDoc(ctx, authorRef, false)
		if err != nil {
			return nil, err
		}
		record = m.buildPostV2Record(ctx, page, community.DID, author, authorDoc, did)
	}
	// The media store counts the post as a live reference of its images
	// only when its community has no removal of it standing, so a
	// community-removal withhold of another post by the same author does not
	// refuse them. A removed post's media is stored only where nothing
	// withholds it. A legacy post record, or one whose community is unknown,
	// always counts: only postv2 records and comments are removable.
	mediaSubjectURI, err := m.postMediaSubjectURI(ctx, did, collection, rkey, boundCommunityDID)
	if err != nil {
		return nil, err
	}
	// Embed media is fetched into the record's repo. A byte-store failure
	// fails the post before anything is committed for it, so it is retried
	// with its images rather than bridged without them.
	embed, err := m.buildPostEmbed(ctx, page, mediaTarget{did: did, subjectURI: mediaSubjectURI})
	if err != nil {
		return nil, err
	}
	if embed != nil {
		record["embed"] = embed
	}
	res, err := m.commitRecord(ctx, did, collection, rkey, record, page, authorDID, community.DID)
	if err != nil {
		return nil, err
	}
	if collection == CollectionPostV2 {
		// The community is read back off the COMMITTED record, not from the
		// EnsureCommunity above: on an update whose audience was retargeted,
		// carryForwardFields has restored the immutable stored community by
		// now, and accepting into the audience's community instead would plant
		// an attestation in a community that was never given the post.
		//
		// A failure here fails the whole materialization on purpose. The
		// alternative — logging and returning the post as materialized — would
		// leave a post that exists and is invisible, with nothing left to
		// retry it; this way redelivery heals it. The result stays beside the
		// error because the post is committed: it is how a caller tells this
		// failure from a refusal that wrote nothing.
		acceptingDID, _ := record["community"].(string)
		if err := m.acceptPost(ctx, acceptingDID, res.ATURI, res.CID, page.Published.Time); err != nil {
			return res, err
		}
	}
	return res, nil
}

// buildPostV2Record translates the Page per the community.postv2 lexicon:
// the shared text fields (MaterializePost adds the embed), plus the provenance a bridged record owes its
// readers. There is deliberately no `author` — the record's repo is the
// authorship claim, and a field restating it would invite a consumer to
// trust the field over the repo.
func (m *Materializer) buildPostV2Record(ctx context.Context, page *ap.Object, communityDID string, author *store.BridgedActor, authorDoc *ap.Object, _ string) map[string]any {
	record := map[string]any{
		"$type":     CollectionPostV2,
		"community": communityDID,
		"createdAt": recordDatetime(page.Published.Time),
	}
	m.fillPostContent(page, record, apobject.MaximumPostContentGraphemes, apobject.MaximumPostContentBytes)
	record["originalAuthor"] = originalAuthorOf(author, authorDoc)
	record["federatedFrom"] = m.federatedFromOf(ctx, page)
	return record
}

// originalAuthorOf names the account on the ORIGIN platform. It is provenance,
// never an authorship claim about the repo (the lexicon says so explicitly),
// and empty fields are omitted rather than written blank — a reader cannot
// tell an empty string from an assertion that the value is empty.
func originalAuthorOf(author *store.BridgedActor, authorDoc *ap.Object) map[string]any {
	out := map[string]any{"apId": author.APActorID}
	if instance := (&ap.Object{ID: author.APActorID}).Host(); instance != "" {
		out["instance"] = instance
	}
	if handle := originAccountName(author); handle != "" {
		out["handle"] = handle
	}
	// ONLY the fetched document may name the account. The inline attributedTo
	// object a page carries is written by the sending instance, so honouring it
	// would let any remote host hang an arbitrary display name on a real
	// account in a field consumers render. A document that asserts no name
	// leaves the field absent: an absence is not licence to substitute one.
	if authorDoc != nil && authorDoc.Name != "" {
		out["displayName"] = authorDoc.Name
	}
	return out
}

// originAccountName is the account's name ON THE ORIGIN PLATFORM — the
// username a reader would type to find them there — NOT the bridged
// tidepool handle, which names a repo on this side of the bridge and would
// mislead anyone trying to trace the post back to its source.
//
// It is read off the actor's CANONICAL AP id, whose last path segment is the
// origin username (Lemmy `/u/Name`, PieFed and Mastodon alike). That id is
// authority-bound at mint time, so unlike an inlined `attributedTo` — which
// is attacker-influenced on every content path — it cannot be spelled by
// whoever authored the post. The bridged handle's local part is the fallback
// for an id with no usable segment; it is the same derivation
// preferredUsernameFor already uses, and it loses the original casing, which
// is why it is second rather than first.
func originAccountName(author *store.BridgedActor) string {
	if idx := strings.LastIndexByte(author.APActorID, '/'); idx >= 0 {
		if name := author.APActorID[idx+1:]; name != "" {
			return name
		}
	}
	if idx := strings.IndexByte(author.Handle, '.'); idx > 0 {
		return author.Handle[:idx]
	}
	return author.Handle
}

// federatedFromOf names where the post came from. platform is the Page id
// host's nodeinfo platform label (the software name, "pylova" for PyLova),
// display only; it is omitted when unknown (no discovery of the host has ever
// succeeded, since a failed refresh keeps the label, or an id that is not a
// bare http or https host) rather than guessed. Discovery never fails the
// post write.
func (m *Materializer) federatedFromOf(ctx context.Context, page *ap.Object) map[string]any {
	out := map[string]any{"apId": page.ID}
	if instance := page.Host(); instance != "" {
		out["instance"] = instance
	}
	if scheme, host := originSchemeAndHost(page); host != "" && (scheme == "http" || scheme == "https") {
		if platform := m.software.Platform(ctx, scheme, host); platform != "" {
			out["platform"] = platform
		}
	}
	return out
}

// communityRef finds the community Group IRI a post belongs to: Lemmy sets
// `audience` (FEP-1b12); older objects carry the group in `to`/`cc` next to
// the public collection. Public-collection IRIs are skipped in EVERY list,
// audience included — the ingest layer's communityIRIFrom does the same, and
// a divergence there is not cosmetic: an `audience: ["as:Public"]` post that
// ingest reads as "names no community" would arrive here as
// EnsureCommunity("as:Public"), whose failure is retryable and would back the
// whole ordering key off into poison.
func communityRef(page *ap.Object) *ap.Object {
	for _, iri := range page.Audience {
		if iri != "" && !isPublicCollection(iri) {
			return &ap.Object{ID: iri}
		}
	}
	for _, list := range []ap.Audience{page.To, page.Cc} {
		for _, iri := range list {
			if iri == "" || isPublicCollection(iri) {
				continue
			}
			// Heuristic for addressing lists that mix users and groups:
			// Lemmy community IRIs live under /c/.
			if strings.Contains(iri, "/c/") {
				return &ap.Object{ID: iri}
			}
		}
	}
	return nil
}

// isPublicCollection reports whether an addressing IRI is the AS2 public
// collection. All three spellings appear in the wild (Lemmy always writes the
// full IRI); ap.Object.IsPublic and ingest.isPublicIRI accept the same set.
func isPublicCollection(iri string) bool {
	return iri == ap.PublicAudience || iri == "as:Public" || iri == "Public"
}

// buildPostRecord translates the Page fields per the DEPRECATED
// community.post lexicon, all but the embed, which MaterializePost adds. Reached only for a post already materialized under
// that collection, which keeps being updated where it lies.
func (m *Materializer) buildPostRecord(_ context.Context, page *ap.Object, communityDID, authorDID, _ string) map[string]any {
	record := map[string]any{
		"$type":     CollectionPost,
		"community": communityDID,
		"author":    authorDID,
		"createdAt": recordDatetime(page.Published.Time),
	}
	// The deprecated community.post lexicon keeps the 10000-grapheme /
	// 100000-byte body limit postv2 has outgrown.
	m.fillPostContent(page, record, 10000, 100000)
	return record
}

// fillPostContent adds the text fields both post eras share — title, body
// and facets, langs, self-labels. The body is truncated to the era's lexicon
// limits. The embed is added by MaterializePost, which can fail on it.
func (m *Materializer) fillPostContent(page *ap.Object, record map[string]any, maximumContentGraphemes, maximumContentBytes int) {
	if page.Name != "" {
		record["title"] = truncateText(page.Name, 300, 3000)
	}
	if content := markdownFromObject(page); content != "" {
		// bridgedRichText can reduce an HTML-only body to nothing once tags
		// are stripped; a post is still valid without content (title/embed
		// carry it), so the field is simply omitted.
		if body, facets := bridgedRichText(content, maximumContentGraphemes, maximumContentBytes); body != "" {
			record["content"] = body
			if len(facets) > 0 {
				record["facets"] = facets
			}
		}
	}
	if langs := recordLangs(page); len(langs) > 0 {
		record["langs"] = langs
	}
	if page.Sensitive != nil && *page.Sensitive {
		record["labels"] = selfLabels("nsfw")
	}
}

// fetchEmbedImage stores one embed image in target.did and returns its
// social.coves.embed.images#image entry with the aspect ratio of the stored
// bytes, so clients can size the frame before the image loads. It returns
// nil when the image is omitted, and an error only for a byte-store failure.
func (m *Materializer) fetchEmbedImage(ctx context.Context, target mediaTarget, url string) (map[string]any, error) {
	// A fetch failure is logged in fetchMedia; post images are optional, but
	// a byte-store failure fails the post so it is retried with its image.
	blob, data, err := m.fetchMedia(ctx, target, url, slotEmbedImage)
	if errors.IsBlobStoreUnavailable(err) {
		return nil, err
	}
	if blob == nil {
		return nil, nil
	}
	image := map[string]any{"image": *blob}
	if aspectRatio := imageAspectRatio(blob.MimeType, data); aspectRatio != nil {
		image["aspectRatio"] = aspectRatio
	} else {
		m.logger.Debug("embed image dimensions unreadable; omitting aspectRatio",
			"url", url, "mime_type", blob.MimeType)
	}
	return image, nil
}

// buildPostEmbed maps the Page's attachments onto the post embed union: a
// non-image link attachment (or `url`) → social.coves.embed.external with
// the Page's `image` as thumb, falling back to the link's unfurled thumbnail
// (YouTube oEmbed or og:image) when the Page has none or it fails to fetch;
// otherwise image attachments → social.coves.embed.images (blobs in
// target.did, the repo that will hold the record). A link attachment wins
// over images because Mbin sends a link entry's image as an Image attachment
// too. A link to the Page itself (PieFed's gallery self-link) is never the
// external link. When there is no link and no image fetches (nor the Page's
// `image`), the first gallery file (a Document with no mediaType) becomes the
// external link, titled with its name. The media is stored for target (see
// mediaTarget): its subjectURI is the at-uri of the record the media is for
// when that record is not removed, or "" (see PutRecordBlob). A byte-store
// failure for any of that media is returned as an error.
func (m *Materializer) buildPostEmbed(ctx context.Context, page *ap.Object, target mediaTarget) (map[string]any, error) {
	var imageAttachments []ap.Link
	var externalLink *ap.Link
	// galleryLink is the first PieFed gallery file (a Document with no
	// mediaType): the link kept when none of the images fetch.
	var galleryLink *ap.Link
	for i := range page.Attach {
		link := &page.Attach[i]
		href := link.Href
		if href == "" {
			href = link.URL // PieFed image attachments carry url
		}
		if href == "" {
			continue
		}
		if isImageAttachment(link) {
			imageAttachments = append(imageAttachments, ap.Link{Href: href, Name: link.Name})
			if galleryLink == nil && link.Type == ap.TypeDocument && link.MediaType == "" &&
				href != page.ID && isSafeLinkScheme(href) {
				galleryLink = &ap.Link{Href: href, Name: link.Name}
			}
		} else if externalLink == nil && href != page.ID && isSafeLinkScheme(href) {
			// Remember the resolved href (Href or the PieFed `url` fallback),
			// not link.Href — which may be empty when only `url` was set.
			externalLink = &ap.Link{Href: href, Name: link.Name}
		}
	}
	if externalLink == nil {
		var images []any
		for _, attachment := range imageAttachments {
			if len(images) >= 8 {
				break // lexicon maxLength
			}
			image, err := m.fetchEmbedImage(ctx, target, attachment.Href)
			if err != nil {
				return nil, err
			}
			if image == nil {
				continue
			}
			if attachment.Name != "" {
				image["alt"] = truncateText(attachment.Name, 1000, 10000)
			}
			images = append(images, image)
		}
		if len(images) > 0 {
			return map[string]any{
				"$type":  "social.coves.embed.images",
				"images": images,
			}, nil
		}
	}

	uri := ""
	title := ""
	if externalLink != nil {
		uri = externalLink.Href
		title = externalLink.Name
	} else if u := page.URLString(); u != "" && u != page.ID && isSafeLinkScheme(u) {
		// Older Lemmy put the shared link in `url` instead of `attachment`.
		uri = u
	}
	if uri == "" {
		// No link, no images. A Lemmy thumbnail alone (image posts sometimes
		// deliver the pictrs file in `image`) still makes an images embed.
		if thumbURL := imageURL(page.Image); thumbURL != "" {
			image, err := m.fetchEmbedImage(ctx, target, thumbURL)
			if err != nil {
				return nil, err
			}
			if image != nil {
				return map[string]any{
					"$type":  "social.coves.embed.images",
					"images": []any{image},
				}, nil
			}
		}
		// Every gallery file failed to fetch (HEIC or SVG, which no embed
		// slot accepts): link to the first one. A failed Image attachment
		// is simply omitted.
		if galleryLink == nil {
			return nil, nil
		}
		uri = galleryLink.Href
		title = galleryLink.Name
	}

	external := map[string]any{"uri": uri}
	if title != "" {
		external["title"] = truncateGraphemes(title, 500)
	}
	if thumbURL := imageURL(page.Image); thumbURL != "" {
		blob, err := m.fetchBlob(ctx, target, thumbURL, slotExternalThumb)
		if err != nil {
			return nil, err
		}
		if blob != nil {
			external["thumb"] = *blob
		}
	}
	if _, ok := external["thumb"]; !ok && m.linkPreviews != nil {
		blob, err := m.unfurlThumb(ctx, target, uri)
		if err != nil {
			return nil, err
		}
		if blob != nil {
			external["thumb"] = *blob
		}
	}
	return map[string]any{
		"$type":    "social.coves.embed.external",
		"external": external,
	}, nil
}

// unfurlThumb resolves uri's thumbnail through the link previewer and
// fetches it as an external thumb. linkPreviewTimeout bounds the resolve and
// the origin download only; the store runs under ctx, so the unfurl deadline
// never cuts it. Every failure is logged (fetchAndStoreMedia logs its own)
// and leaves the embed without a thumb, except a byte-store failure, which
// is returned so the materialization is retried with its thumb.
func (m *Materializer) unfurlThumb(ctx context.Context, target mediaTarget, uri string) (*atdata.Blob, error) {
	if err := ctx.Err(); err != nil {
		m.logger.Warn("link thumbnail unfurl skipped",
			"uri", uri, "did", target.did, "reason", "context ended", "error", err)
		return nil, nil
	}
	// One deadline covers the resolve and the thumbnail download, so a slow
	// resolver cannot buy the download a fresh budget.
	unfurlCtx, cancel := context.WithTimeout(ctx, linkPreviewTimeout)
	defer cancel()
	thumbURL, err := m.linkPreviews.ThumbnailURL(unfurlCtx, uri)
	if err != nil {
		// The ingest context ending says nothing about the link; the unfurl's
		// own deadline expiring with the parent still live is a failure.
		if ctx.Err() != nil && (stderrors.Is(err, context.Canceled) || stderrors.Is(err, context.DeadlineExceeded)) {
			m.logger.Warn("link thumbnail unfurl skipped",
				"uri", uri, "did", target.did, "reason", "context ended", "error", err)
			return nil, nil
		}
		m.logger.Warn("link thumbnail unfurl failed", "uri", uri, "did", target.did, "error", err)
		return nil, nil
	}
	if thumbURL == "" {
		return nil, nil
	}
	blob, _, err := m.fetchAndStoreMedia(unfurlCtx, ctx, target, thumbURL, slotExternalThumb)
	if errors.IsBlobStoreUnavailable(err) {
		return nil, err
	}
	// Any other error is the origin's (fetchAndStoreMedia logged it): the
	// embed goes without a thumb, as fetchBlob does.
	return blob, nil
}

// postMediaSubjectURI is the at-uri of the post record at did/collection/rkey
// for its media store, or "" when the community the post is bound to has a
// removal of it standing, read from that community's removal record. A
// legacy social.coves.community.post record, or one whose community is
// unknown (communityDID ""), always gets its at-uri: only postv2 records and
// comments are removable.
func (m *Materializer) postMediaSubjectURI(ctx context.Context, did, collection, rkey, communityDID string) (string, error) {
	subjectURI := "at://" + did + "/" + collection + "/" + rkey
	if collection != CollectionPostV2 || communityDID == "" {
		return subjectURI, nil
	}
	removed, err := m.removalStands(ctx, communityDID, SubjectRKey(subjectURI))
	if err != nil {
		return "", err
	}
	if removed {
		return "", nil
	}
	return subjectURI, nil
}

// isSafeLinkScheme restricts bridge-authored clickable URIs (external
// embeds, link facets) to http/https. The lexicon's format:"uri" accepts
// javascript:/data:/vbscript:, which a downstream client rendering the
// remote-actor-controlled link as clickable would treat as a scripting URI.
// Fail closed: an unsafe scheme drops the embed or facet rather than
// erroring the whole record.
func isSafeLinkScheme(uri string) bool {
	lower := strings.ToLower(strings.TrimSpace(uri))
	return strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://")
}

// isImageAttachment reports whether an attachment is an image: an explicit
// image/* mediaType, an AS2 Image type, a Document with no mediaType (PieFed
// gallery files), or a href with a well-known image extension (Lemmy
// usually sets mediaType; pictrs URLs carry extensions).
func isImageAttachment(link *ap.Link) bool {
	if strings.HasPrefix(strings.ToLower(link.MediaType), "image/") {
		return true
	}
	if link.Type == ap.TypeImage || (link.Type == ap.TypeDocument && link.MediaType == "") {
		return true
	}
	href := strings.ToLower(link.Href)
	if href == "" {
		href = strings.ToLower(link.URL)
	}
	for _, ext := range []string{".png", ".jpg", ".jpeg", ".webp", ".gif", ".avif"} {
		if strings.HasSuffix(href, ext) {
			return true
		}
	}
	return false
}
