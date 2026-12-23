package materialize

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"

	"tidepool/internal/ap"
	"tidepool/internal/apobject"
	"tidepool/internal/errors"
	"tidepool/internal/repo"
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
	if err := page.AdmissionError(); err != nil {
		return nil, skipRefusedDocument(page.ID, "post is over a size cap", err)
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
	// text is the postv2 body before its inline images are placed. A
	// deprecated community.post record keeps every inline image a link: its
	// embed union has no imagesWithAttachment.
	var text postText
	if collection == CollectionPost {
		record, err = m.buildPostRecord(ctx, page, community.DID, author.DID)
	} else {
		// Provenance is built from the FETCHED actor document, never from the
		// page's own attributedTo: on a content path that object is authored by
		// whoever sent the content. actorDoc(allowEmbedded=false) is the same
		// authority-bound fetch the actor path trusts, and it is re-read here
		// rather than borrowed from EnsureActor because EnsureActor skips the
		// fetch for a profile still inside its TTL — provenance that appeared
		// or vanished with profile freshness would churn the record (and the
		// firehose) on every re-materialization.
		authorDoc, fetchErr := m.actorDoc(ctx, authorRef, false)
		if fetchErr != nil {
			return nil, fetchErr
		}
		record, text, err = m.postV2Record(ctx, page, community.DID, author, authorDoc)
	}
	if err != nil {
		return nil, err
	}
	// The media store counts the post as a live reference of its images
	// only when its community has no removal of it standing, so a
	// community-removal withhold of another post by the same author does not
	// refuse them. A removed post's media is stored only where nothing
	// withholds it. A legacy post record, or one whose community is unknown,
	// always counts: only postv2 records and comments are removable.
	mediaSubjectURI, err := m.mediaSubjectURI(ctx, did, collection, rkey, boundCommunityDID)
	if err != nil {
		return nil, err
	}
	// Embed media is fetched into the record's repo. A byte-store failure
	// fails the post before anything is committed for it, so it is retried
	// with its images rather than bridged without them. A re-materialization
	// passes the images the stored record holds, kept when their attachments
	// fail to fetch.
	var held heldGallery
	if existing != nil {
		held, err = m.heldEmbedImages(ctx, did, collection, rkey)
		if err != nil {
			return nil, err
		}
	}
	embed, galleryIndex, sources, err := m.buildPostEmbed(ctx, page, mediaTarget{did: did, subjectURI: mediaSubjectURI}, held, text.placements)
	if err != nil {
		return nil, err
	}
	if embed != nil {
		record["embed"] = embed
	}
	if collection == CollectionPostV2 {
		m.placeInlineImages(record, text, galleryIndex)
	}
	res, err := m.commitRecordWith(ctx, did, collection, rkey, record, page, authorDID, community.DID,
		m.withImageSources(did, collection, rkey, sources, nil))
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

// postV2Record translates the Page per the community.postv2 lexicon: the
// shared text fields but the facets, plus the provenance a bridged record
// owes its readers. The body's facets come back as text, for
// placeInlineImages once the embed's gallery is known (MaterializePost adds
// the embed). There is deliberately no `author` — the record's repo is the
// authorship claim, and a field restating it would invite a consumer to
// trust the field over the repo.
func (m *Materializer) postV2Record(ctx context.Context, page *ap.Object, communityDID string, author *store.BridgedActor, authorDoc *ap.Object) (map[string]any, postText, error) {
	platform := m.originPlatform(ctx, page)
	converted, err := convertPostBody(page, platform, apobject.MaximumPostContentGraphemes, apobject.MaximumPostContentBytes)
	if err != nil {
		return nil, postText{}, err
	}
	record, text := m.postV2RecordFrom(page, platform, converted, communityDID, author, authorDoc)
	return record, text, nil
}

// postV2RecordFrom is postV2Record for a body already converted.
func (m *Materializer) postV2RecordFrom(page *ap.Object, platform string, converted richTextConversion, communityDID string,
	author *store.BridgedActor, authorDoc *ap.Object) (map[string]any, postText) {
	record := map[string]any{
		"$type":     CollectionPostV2,
		"community": communityDID,
		"createdAt": recordDatetime(page.Published.Time),
	}
	text := m.setPostFields(record, page, converted)
	record["originalAuthor"] = originalAuthorOf(author, authorDoc)
	record["federatedFrom"] = federatedFromOf(page, platform)
	return record, text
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
	if authorDoc != nil {
		if displayName := truncateText(authorDoc.Name, 64, 640); displayName != "" {
			out["displayName"] = displayName
		}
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

// federatedFromOf names where the post came from. platform is the Page's
// originPlatform, display only; it is omitted when unknown rather than
// guessed.
func federatedFromOf(page *ap.Object, platform string) map[string]any {
	out := map[string]any{"apId": page.ID}
	if instance := page.Host(); instance != "" {
		out["instance"] = instance
	}
	if platform != "" {
		out["platform"] = platform
	}
	return out
}

// originPlatform is the nodeinfo platform label of obj's id host (the
// software name, "pylova" for PyLova), or "" when unknown: no discovery of
// the host has ever succeeded (a failed refresh keeps the label), or the id
// is not a bare http or https host. Discovery never fails the write.
func (m *Materializer) originPlatform(ctx context.Context, obj *ap.Object) string {
	scheme, host := originSchemeAndHost(obj)
	if host == "" || (scheme != "http" && scheme != "https") {
		return ""
	}
	return m.software.Platform(ctx, scheme, host)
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
func (m *Materializer) buildPostRecord(ctx context.Context, page *ap.Object, communityDID, authorDID string) (map[string]any, error) {
	record := map[string]any{
		"$type":     CollectionPost,
		"community": communityDID,
		"author":    authorDID,
		"createdAt": recordDatetime(page.Published.Time),
	}
	// The deprecated community.post lexicon keeps the 10000-grapheme /
	// 100000-byte body limit postv2 has outgrown.
	text, err := m.postContent(page, m.originPlatform(ctx, page), record, 10000, 100000)
	if err != nil {
		return nil, err
	}
	m.placeInlineImages(record, text, nil)
	return record, nil
}

// postText is a post body's rich text before its inline images are placed:
// the converter's facets (every inline image still a link), its placements
// in body order, and the facets it dropped. It is zero for a post with no
// content.
type postText struct {
	objectID   string
	facets     []any
	placements []imagePlacement
	dropped    int
}

// postContent converts the page's body and sets the shared post fields.
func (m *Materializer) postContent(page *ap.Object, platform string, record map[string]any, maximumContentGraphemes, maximumContentBytes int) (postText, error) {
	converted, err := convertPostBody(page, platform, maximumContentGraphemes, maximumContentBytes)
	if err != nil {
		return postText{}, err
	}
	return m.setPostFields(record, page, converted), nil
}

// convertPostBody converts a mirrored post's body, cut to the given caps. A
// rejected body is a skip: it must never replace a stored one with an empty
// edit.
func convertPostBody(page *ap.Object, platform string, maximumGraphemes, maximumBytes int) (richTextConversion, error) {
	content, err := markdownFromObject(page, platform)
	if err != nil {
		return richTextConversion{}, skipMarkdownLimit(page.ID)
	}
	converted := convertRichText(content, platform, maximumGraphemes, maximumBytes)
	if converted.limitExceeded {
		return richTextConversion{}, skipMarkdownLimit(page.ID)
	}
	return converted, nil
}

// setPostFields sets the shared post fields and returns the facets for
// placeInlineImages.
func (m *Materializer) setPostFields(record map[string]any, page *ap.Object, converted richTextConversion) postText {
	var text postText
	if page.Name != "" {
		record["title"] = truncateText(page.Name, 300, 3000)
	}
	// convertRichText can reduce an HTML-only body to nothing once tags are
	// stripped; a post is still valid without content (title/embed carry it),
	// so the field is simply omitted.
	if converted.text != "" {
		record["content"] = converted.text
		text = postText{objectID: page.ID, facets: converted.facets,
			placements: converted.placements, dropped: converted.dropped}
	} else {
		m.logFacetCapDrop(page.ID, converted.dropped, len(converted.facets))
	}
	if langs := recordLangs(page); len(langs) > 0 {
		record["langs"] = langs
	}
	if page.Sensitive != nil && *page.Sensitive {
		record["labels"] = selfLabels("nsfw")
	}
	return text
}

// placeInlineImages sets the record's facets from text, each placement in
// galleryIndex (placement position → gallery index) an #image facet and
// every other one its link, and logs the facets the conversion and the
// facet cap dropped.
func (m *Materializer) placeInlineImages(record map[string]any, text postText, galleryIndex map[int]int) {
	facets, resolverDropped := resolveImagePlacements(text.facets, text.placements, galleryIndex)
	m.logFacetCapDrop(text.objectID, text.dropped+resolverDropped, len(facets))
	if len(facets) > 0 {
		record["facets"] = facets
	}
}

// fetchEmbedImage stores one embed image in target.did and returns its
// social.coves.embed.images#image entry with the aspect ratio of the stored
// bytes, so clients can size the frame before the image loads. It returns
// nil when the image is omitted. The error is a byte-store failure
// (errors.IsBlobStoreUnavailable), which fails the post so it is retried
// with its image, or, for an omitted image, the origin fetch error or a
// transcode skipped before it looked at the media, which callers use only
// to tell a transient failure from a removal at origin.
func (m *Materializer) fetchEmbedImage(ctx context.Context, target mediaTarget, url string) (map[string]any, error) {
	// A fetch failure is logged in fetchMedia.
	blob, data, err := m.fetchMedia(ctx, target, url, slotEmbedImage)
	if err != nil {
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
//
// placements are the body's inline images (nil for none). The gallery is
// fetched in the D5 order: the first image attachment, then the inline
// images in body order (see fetchInlineImages), then the remaining
// attachments, until it holds 8 images. Image attachments are fetched under
// target's attempt cap and deadline only. An inline image whose URL is an
// image attachment's is not fetched inline: it is placed at that
// attachment's index. The returned map is placement position → gallery
// index, for resolveImagePlacements; nil when no image is placed. The
// returned sources are the record_image_sources rows of the gallery the
// embed holds. When the
// post has a link and an inline image fetches, the embed is
// social.coves.embed.imagesWithAttachment: the inline images, with the
// external embed as its attachment. When no inline image fetches, the embed
// is the one the Page makes without them.
//
// held is the gallery of the record already stored for the Page (zero on a
// first materialization). When an image attachment fails to fetch for a
// reason other than removal at origin (404/401/403/410, see
// isTransientFetchFailure), the record keeps the image its source row names
// for that attachment or, for a record stored without source rows, the image
// it holds for that attachment in the D5 layout (see
// heldGallery.attachmentIndex).
// An inline image that so fails keeps the image its source row names (see
// fetchInlineImages). When no attachment maps and none fetches, it keeps
// every image it holds, with their stored alts, unless an attachment was
// removed at origin, but for the images the inline uses decide (see
// heldGallery.withoutInline), followed by the inline images it held before
// (carried or fetched again); an inline image new to the record stays a
// link. The Page's thumbnail never replaces images
// the record holds: when the attachments yield no image, the post links to
// its first gallery file with no thumb, or the embed is dropped when it has
// none. The thumbnail, like an unfurled one, is another file with another
// CID, which no withhold of the original image covers.
func (m *Materializer) buildPostEmbed(ctx context.Context, page *ap.Object, target mediaTarget, held heldGallery,
	placements []imagePlacement) (map[string]any, map[int]int, []store.RecordImageSource, error) {
	attachments := postAttachmentsOf(page)
	gallery := newImageGallery()
	var fetched attachmentFetch
	if attachments.external == nil {
		var err error
		fetched, err = m.fetchPostGallery(ctx, target, gallery, attachments.images, held, placements)
		if err != nil {
			return nil, nil, nil, err
		}
		if fetched.images > 0 {
			sources, err := gallery.sources(len(gallery.images))
			return imagesEmbed(gallery.images), gallery.placementIndex(placements), sources, err
		}
	} else if err := m.fetchInlineImages(ctx, target, gallery, placements, nil, held); err != nil {
		return nil, nil, nil, err
	}
	kept, err := held.withoutInline(placements)
	if err != nil {
		return nil, nil, nil, err
	}
	embed, err := m.postEmbedWithoutGallery(ctx, page, target, kept.images, len(held.images) > 0, attachments, fetched,
		len(gallery.images) > 0)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(gallery.images) == 0 {
		images, _ := embed["images"].([]any)
		sources, err := kept.sourcesOf(images)
		return embed, nil, sources, err
	}
	switch {
	case embed == nil:
		sources, err := gallery.sources(len(gallery.images))
		return imagesEmbed(gallery.images), gallery.placementIndex(placements), sources, err
	case embed["$type"] == "social.coves.embed.external":
		sources, err := gallery.sources(len(gallery.images))
		return map[string]any{
			"$type":      "social.coves.embed.imagesWithAttachment",
			"images":     imagesEmbed(gallery.images),
			"attachment": embed,
		}, gallery.placementIndex(placements), sources, err
	default:
		// The images the record holds, kept on a transient failure, then
		// the inline images it held before (carried or fetched again), up
		// to the gallery cap. An inline image new to the record stays a
		// link.
		images, _ := embed["images"].([]any)
		sources, err := kept.sourcesOf(images)
		if err != nil {
			return nil, nil, nil, err
		}
		inGallery := make(map[int]int)
		for k, url := range gallery.urls {
			if _, wasHeld := held.byURL[url]; !wasHeld || len(images) >= maxGalleryImages {
				continue
			}
			image, _ := gallery.images[k].(map[string]any)
			c, err := imageBlobCID(image)
			if err != nil {
				return nil, nil, nil, err
			}
			inGallery[k] = len(images)
			images = append(images, image)
			sources = append(sources, store.RecordImageSource{CID: c, URL: url})
		}
		index := make(map[int]int)
		for position, k := range gallery.placementIndex(placements) {
			if at, ok := inGallery[k]; ok {
				index[position] = at
			}
		}
		return imagesEmbed(images), index, sources, nil
	}
}

// imagesEmbed is the social.coves.embed.images embed of images.
func imagesEmbed(images []any) map[string]any {
	return map[string]any{
		"$type":  "social.coves.embed.images",
		"images": images,
	}
}

// postAttachments is a Page's attachments as buildPostEmbed reads them: the
// image attachments (href resolved, with their names), the first non-image
// link that is not the Page itself, and the first PieFed gallery file (a
// Document with no mediaType), the link kept when none of the images fetch.
type postAttachments struct {
	images      []ap.Link
	external    *ap.Link
	galleryFile *ap.Link
}

// attachmentFetch is what fetching a post's image attachments came to: the
// gallery images they yielded (held images included), whether one failed
// for a reason other than removal at origin, and whether one was removed at
// origin (404/401/403/410).
type attachmentFetch struct {
	images           int
	transientFailure bool
	removedAtOrigin  bool
}

// fetchPostGallery fills gallery in the D5 order: image attachment 0, the
// inline images of placements, then the remaining attachments, until the
// gallery is full. An attachment past target's attempt cap is not fetched,
// and, like a transiently failed attachment, keeps the image its source row
// names or, for a record stored without source rows, the image held for it
// in the D5 layout (see heldGallery.attachmentIndex). Neither keeps a held
// image for an href already removed at origin earlier in the pass (an
// attachment repeated under one href).
// The only error returned is a byte-store failure.
func (m *Materializer) fetchPostGallery(ctx context.Context, target mediaTarget, gallery *imageGallery,
	attachments []ap.Link, held heldGallery, placements []imagePlacement) (attachmentFetch, error) {
	var fetched attachmentFetch
	heldIndex := held.attachmentIndex(attachments, placements)
	// removedHrefs are the hrefs whose fetch in this pass found them
	// removed at origin; no later attachment carries a held image for them.
	removedHrefs := make(map[string]bool)
	// heldFor is the image the record holds for attachment i, or nil. A
	// record stored with source rows carries an attachment only by the row
	// naming its URL, wherever the layout put its image; the D5 layout
	// position is read only for a record with none.
	heldFor := func(i int) map[string]any {
		if len(held.sources) > 0 {
			return held.imageFor(attachments[i].Href)
		}
		if k := heldIndex(i); k >= 0 {
			return heldImage(held.images[k])
		}
		return nil
	}
	// fetch fetches attachment i into the gallery, reporting false when the
	// gallery takes no more attachments. Past target's attempt cap the
	// attachment is not fetched, but keeps the image the record holds for
	// it, as a transient failure would, unless its href was removed at
	// origin earlier in this pass.
	fetch := func(i int) (bool, error) {
		if gallery.full() {
			return false, nil
		}
		attachment := attachments[i]
		var image map[string]any
		var err error
		if !gallery.attemptsLeft(target) {
			if !removedHrefs[attachment.Href] {
				image = heldFor(i)
			}
			if image != nil {
				m.logger.Info("media attempt cap reached; keeping the image the post record holds",
					"did", target.did, "url", attachment.Href)
			}
		} else {
			gallery.attempts++
			image, err = m.fetchEmbedImage(ctx, target, attachment.Href)
			if errors.IsBlobStoreUnavailable(err) {
				return false, err
			}
		}
		if image == nil && err != nil && !isTransientFetchFailure(err) {
			fetched.removedAtOrigin = true
			removedHrefs[attachment.Href] = true
		}
		if image == nil && isTransientFetchFailure(err) {
			fetched.transientFailure = true
			if !removedHrefs[attachment.Href] {
				image = heldFor(i)
			}
			if image != nil {
				m.logger.Info("media fetch failed; keeping the image the post record holds",
					"did", target.did, "url", attachment.Href)
			}
		}
		if image == nil {
			return true, nil
		}
		if attachment.Name != "" {
			image["alt"] = truncateText(attachment.Name, 1000, 10000)
		}
		gallery.add(attachment.Href, image)
		fetched.images++
		return true, nil
	}
	if len(attachments) > 0 {
		if _, err := fetch(0); err != nil {
			return fetched, err
		}
	}
	reserved := make(map[string]bool, len(attachments))
	for _, attachment := range attachments {
		reserved[attachment.Href] = true
	}
	if err := m.fetchInlineImages(ctx, target, gallery, placements, reserved, held); err != nil {
		return fetched, err
	}
	for i := 1; i < len(attachments); i++ {
		more, err := fetch(i)
		if err != nil {
			return fetched, err
		}
		if !more {
			break
		}
	}
	return fetched, nil
}

// postAttachmentsOf reads page's attachments for buildPostEmbed.
func postAttachmentsOf(page *ap.Object) postAttachments {
	var out postAttachments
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
			out.images = append(out.images, ap.Link{Href: href, Name: link.Name})
			if out.galleryFile == nil && link.Type == ap.TypeDocument && link.MediaType == "" &&
				href != page.ID && isSafeLinkScheme(href) {
				out.galleryFile = &ap.Link{Href: href, Name: link.Name}
			}
		} else if out.external == nil && href != page.ID && isSafeLinkScheme(href) {
			// Remember the resolved href (Href or the PieFed `url` fallback),
			// not link.Href — which may be empty when only `url` was set.
			out.external = &ap.Link{Href: href, Name: link.Name}
		}
	}
	return out
}

// postEmbedWithoutGallery is the embed of a Page whose image attachments
// yielded no image: its external link (or `url`), the images held (kept
// whole on a transient failure), the Page's thumbnail as an images embed
// (not when the record holds images, holdsImages, which counts the images
// an inline use decided too, nor when inlineImages, the post having inline
// images of its own), its first gallery file as a link, or nil.
func (m *Materializer) postEmbedWithoutGallery(ctx context.Context, page *ap.Object, target mediaTarget, held []any,
	holdsImages bool, attachments postAttachments, fetched attachmentFetch, inlineImages bool) (map[string]any, error) {
	externalLink, galleryLink, imageAttachments := attachments.external, attachments.galleryFile, attachments.images
	transientImageFailure, removedAtOrigin := fetched.transientFailure, fetched.removedAtOrigin
	// keepsHeldImages: the record holds images for these attachments, so
	// the Page's thumbnail does not make an images embed when none of them
	// fetches.
	keepsHeldImages := holdsImages && len(imageAttachments) > 0
	// withoutThumb is set for a gallery link of a record that keeps held
	// images: it takes neither the Page's thumbnail nor an unfurled one.
	withoutThumb := false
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
		// The image attachments failed to fetch for now, none was removed at
		// origin, and the record already holds images: it keeps them as
		// stored, alts included, since they do not map onto the attachments
		// by position.
		if transientImageFailure && !removedAtOrigin {
			if images := heldImagesWithAlt(held); len(images) > 0 {
				m.logger.Info("media fetch failed; keeping the images the post record holds",
					"did", target.did, "images", len(images))
				return imagesEmbed(images), nil
			}
		}
		// No link, no images. A Lemmy thumbnail alone (image posts sometimes
		// deliver the pictrs file in `image`) still makes an images embed,
		// unless the record holds images for these attachments or the post
		// has inline images of its own.
		if thumbURL := imageURL(page.Image); thumbURL != "" && !keepsHeldImages && !inlineImages {
			image, err := m.fetchEmbedImage(ctx, target, thumbURL)
			if errors.IsBlobStoreUnavailable(err) {
				return nil, err
			}
			if image != nil {
				return imagesEmbed([]any{image}), nil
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
		withoutThumb = keepsHeldImages
	}

	external := map[string]any{"uri": uri}
	if title != "" {
		external["title"] = truncateGraphemes(title, 500)
	}
	if thumbURL := imageURL(page.Image); thumbURL != "" && !withoutThumb {
		blob, err := m.fetchBlob(ctx, target, thumbURL, slotExternalThumb)
		if err != nil {
			return nil, err
		}
		if blob != nil {
			external["thumb"] = *blob
		}
	}
	if _, ok := external["thumb"]; !ok && m.linkPreviews != nil && !withoutThumb {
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
	deadline := time.Now().Add(linkPreviewTimeout)
	if !target.fetchDeadline.IsZero() && target.fetchDeadline.Before(deadline) {
		deadline = target.fetchDeadline
	}
	unfurlCtx, cancel := context.WithDeadline(ctx, deadline)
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

// mediaSubjectURI is the at-uri of the post or comment record at
// did/collection/rkey for its media store, or "" when the community the
// record is bound to has a removal of it standing, read from that
// community's removal record. A legacy social.coves.community.post record,
// or one whose community is unknown (communityDID ""), always gets its
// at-uri: only postv2 records and comments are removable.
func (m *Materializer) mediaSubjectURI(ctx context.Context, did, collection, rkey, communityDID string) (string, error) {
	subjectURI := "at://" + did + "/" + collection + "/" + rkey
	if (collection != CollectionPostV2 && collection != CollectionComment) || communityDID == "" {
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

// maxLinkURIBytes is the length limit of the lexicon's format:"uri".
const maxLinkURIBytes = 8192

// isSafeLinkScheme restricts bridge-authored clickable URIs (external
// embeds, link facets) to http/https of at most maxLinkURIBytes. The
// lexicon's format:"uri" accepts javascript:/data:/vbscript:, which a
// downstream client rendering the remote-actor-controlled link as clickable
// would treat as a scripting URI. Fail closed: an unsafe scheme or an
// overlong URI drops the embed or facet rather than erroring the whole record.
func isSafeLinkScheme(uri string) bool {
	if len(uri) > maxLinkURIBytes {
		return false
	}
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

// heldEmbedImages returns the gallery of the stored post or comment record
// (its images embed, or its imagesWithAttachment embed's images) with the
// indices its #image facets place and its record_image_sources rows, or a
// zero heldGallery when the record is gone or has none. Any other read
// error is returned: without the held images a failed attachment fetch
// would let the thumbnail in under a CID no withhold covers, so the record
// is retried.
func (m *Materializer) heldEmbedImages(ctx context.Context, did, collection, rkey string) (heldGallery, error) {
	stored, _, err := m.repos.GetRecord(ctx, did, collection, rkey)
	if errors.IsNotFound(err) {
		return heldGallery{}, nil
	}
	if err != nil {
		return heldGallery{}, fmt.Errorf("materialize: read %s/%s/%s for media carry-forward: %w", did, collection, rkey, err)
	}
	held := heldGalleryOf(stored)
	if len(held.images) == 0 {
		return held, nil
	}
	rows, err := m.imageSources.List(ctx, did, collection+"/"+rkey)
	if err != nil {
		return heldGallery{}, fmt.Errorf("materialize: read image sources of %s/%s/%s for media carry-forward: %w", did, collection, rkey, err)
	}
	return held.withSources(rows)
}

// withImageSources is then preceded, in the commit's transaction, by
// replacing the record_image_sources rows of did's collection/rkey record
// with sources, the source URLs of the gallery the committed record holds.
func (m *Materializer) withImageSources(did, collection, rkey string, sources []store.RecordImageSource,
	then repo.TxSideEffect) repo.TxSideEffect {
	return func(ctx context.Context, tx *sql.Tx, res *repo.CommitResult) error {
		if err := m.imageSources.ReplaceTx(ctx, tx, did, collection+"/"+rkey, sources); err != nil {
			return fmt.Errorf("materialize: record image sources of %s/%s/%s: %w", did, collection, rkey, err)
		}
		if then != nil {
			return then(ctx, tx, res)
		}
		return nil
	}
}

// heldImagesWithAlt copies the held entries that carry an image blob, each
// with its stored alt, up to the lexicon's 8 images.
func heldImagesWithAlt(held []any) []any {
	var images []any
	for _, entry := range held {
		if len(images) >= 8 {
			break // lexicon maxLength
		}
		image := heldImage(entry)
		if image == nil {
			continue
		}
		if alt, ok := entry.(map[string]any)["alt"]; ok {
			image["alt"] = alt
		}
		images = append(images, image)
	}
	return images
}

// heldImage copies one stored images#image entry without its alt, which the
// caller sets from the current attachment. It returns nil for an entry with
// no image blob.
func heldImage(entry any) map[string]any {
	stored, ok := entry.(map[string]any)
	if !ok {
		return nil
	}
	if _, ok := stored["image"]; !ok {
		return nil
	}
	image := make(map[string]any, len(stored))
	for key, value := range stored {
		if key != "alt" {
			image[key] = value
		}
	}
	return image
}

// isTransientFetchFailure reports whether err is a media fetch failure that
// leaves the media probably still there: any error from fetchMedia other
// than a removal at origin, such as a timeout, a 5xx, a dial failure or a
// transcode skipped before it looked at the media. A removal at origin
// (IsNotFound for 404/401/403, IsTombstoned for 410) and no error at all
// (media omitted as unusable) are not.
func isTransientFetchFailure(err error) bool {
	return err != nil && !errors.IsNotFound(err) && !errors.IsTombstoned(err)
}
