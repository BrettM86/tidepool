package materialize

import (
	"context"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// maxGalleryImages is the social.coves.embed.images lexicon's maxLength.
const maxGalleryImages = 8

// maxInlineImageAttempts caps the inline image fetches of one record,
// failures included, on every path.
const maxInlineImageAttempts = 8

// imageGallery is a record's social.coves.embed.images gallery while it is
// assembled: its images in order, the URL each was fetched (or held) for,
// the index of the first image fetched from each URL, and the image fetch
// attempts made for it, failures included (attachments and inline images
// together, which a direct post's shared attempt cap counts).
type imageGallery struct {
	images   []any
	urls     []string
	indexOf  map[string]int
	attempts int
}

func newImageGallery() *imageGallery {
	return &imageGallery{indexOf: map[string]int{}}
}

// full reports whether the gallery holds the lexicon's maximum of images.
func (g *imageGallery) full() bool {
	return len(g.images) >= maxGalleryImages
}

// attemptsLeft reports whether target's shared attempt cap, when it has one,
// allows another fetch.
func (g *imageGallery) attemptsLeft(target mediaTarget) bool {
	return target.imageAttempts <= 0 || g.attempts < target.imageAttempts
}

// add appends image, fetched (or held) for url.
func (g *imageGallery) add(url string, image map[string]any) {
	if _, ok := g.indexOf[url]; !ok {
		g.indexOf[url] = len(g.images)
	}
	g.images = append(g.images, image)
	g.urls = append(g.urls, url)
}

// sources is the record_image_sources rows of the gallery's first n images:
// each image's blob CID with the URL it was fetched (or held) for.
func (g *imageGallery) sources(n int) ([]store.RecordImageSource, error) {
	var sources []store.RecordImageSource
	for i := 0; i < n && i < len(g.images); i++ {
		image, _ := g.images[i].(map[string]any)
		c, err := imageBlobCID(image)
		if err != nil {
			return nil, err
		}
		if c != "" {
			sources = append(sources, store.RecordImageSource{CID: c, URL: g.urls[i]})
		}
	}
	return sources, nil
}

// imageBlobCID is the blob CID of one images#image entry, "" when it has no
// blob.
func imageBlobCID(image map[string]any) (string, error) {
	if image == nil {
		return "", nil
	}
	cids, err := committedBlobCIDs(map[string]any{"image": image["image"]})
	if err != nil || len(cids) == 0 {
		return "", err
	}
	return cids[0], nil
}

// placementIndex maps each placement whose URL has an image in the gallery
// to that image's index, for resolveImagePlacements. Each index is placed
// once, by the first placement in body order using its URL; later uses stay
// links.
func (g *imageGallery) placementIndex(placements []imagePlacement) map[int]int {
	index := make(map[int]int)
	placed := make(map[int]bool)
	for i, p := range placements {
		k, ok := g.indexOf[p.url]
		if !ok || placed[k] {
			continue
		}
		placed[k] = true
		index[i] = k
	}
	return index
}

// fetchInlineImages fetches the inline images of placements into g, in body
// order, each with its markdown alt (truncated as an attachment's is). A URL
// already in g, or in reserved (an image attachment the caller fetches
// itself), is not fetched, and no URL is fetched twice. Fetching stops once
// g is full, after maxInlineImageAttempts inline fetches, when target's
// shared attempt cap is used up, or once target.fetchDeadline has passed (a
// target without one gets m.directMediaBudget from the call's start), so
// no request starts after it; a placement left unfetched for the attempts or
// the deadline keeps the image held's record holds for its URL, without a
// fetch. An inline image whose fetch fails for a
// reason other than removal at origin (see isTransientFetchFailure) keeps
// the image held's record holds for its URL (see heldGallery.imageFor);
// any other failed inline image is omitted and stays a link. The only error
// returned is a byte-store failure (errors.IsBlobStoreUnavailable), which
// fails the record so it is retried with its images.
func (m *Materializer) fetchInlineImages(ctx context.Context, target mediaTarget, g *imageGallery,
	placements []imagePlacement, reserved map[string]bool, held heldGallery) error {
	// A path with no media deadline of its own (a bridged post or comment)
	// gets the direct media budget for its inline fetches, counted from
	// here. target is this call's copy, so the caller's attachment fetches
	// stay unbounded.
	if target.fetchDeadline.IsZero() {
		target.fetchDeadline = time.Now().Add(m.directMediaBudget)
	}
	tried := make(map[string]bool)
	inlineAttempts := 0
	for _, p := range placements {
		if g.full() {
			return nil
		}
		if _, inGallery := g.indexOf[p.url]; inGallery || reserved[p.url] || tried[p.url] {
			continue
		}
		tried[p.url] = true
		// Out of attempts or past the deadline, the placement is not
		// fetched, but keeps the image its source row names, as a
		// transient failure would.
		outOfBudget := inlineAttempts >= maxInlineImageAttempts || !g.attemptsLeft(target) ||
			(!target.fetchDeadline.IsZero() && !time.Now().Before(target.fetchDeadline))
		var image map[string]any
		var err error
		if outOfBudget {
			image = held.imageFor(p.url)
		} else {
			inlineAttempts++
			g.attempts++
			image, err = m.fetchEmbedImage(ctx, target, p.url)
			if errors.IsBlobStoreUnavailable(err) {
				return err
			}
		}
		if image == nil && isTransientFetchFailure(err) {
			image = held.imageFor(p.url)
			if image != nil {
				m.logger.Info("media fetch failed; keeping the inline image the record holds",
					"did", target.did, "url", p.url)
			}
		}
		if image == nil {
			continue
		}
		if p.alt != "" {
			image["alt"] = truncateText(p.alt, 1000, 10000)
		}
		g.add(p.url, image)
	}
	return nil
}

// heldGallery is the gallery of the post or comment record already stored
// for an object: its images (from an images embed, or an
// imagesWithAttachment embed's nested images), the gallery indices its
// #image facets place, and its record_image_sources rows that name one of
// its images, with the held index of the image each row's URL names.
type heldGallery struct {
	images  []any
	placed  map[int]bool
	sources []store.RecordImageSource
	byURL   map[string]int
}

// withSources sets h's sources from rows, keeping the rows whose CID one of
// h's images has.
func (h heldGallery) withSources(rows []store.RecordImageSource) (heldGallery, error) {
	indexOfCID := make(map[string]int, len(h.images))
	for k, entry := range h.images {
		c, err := imageBlobCID(heldImage(entry))
		if err != nil {
			return heldGallery{}, err
		}
		if _, seen := indexOfCID[c]; c != "" && !seen {
			indexOfCID[c] = k
		}
	}
	h.sources, h.byURL = nil, make(map[string]int, len(rows))
	for _, row := range rows {
		k, ok := indexOfCID[row.CID]
		if !ok {
			continue
		}
		h.sources = append(h.sources, row)
		if _, seen := h.byURL[row.URL]; !seen {
			h.byURL[row.URL] = k
		}
	}
	return h, nil
}

// imageFor copies, without its alt, the held image whose source row names
// url, or returns nil when no row names it.
func (h heldGallery) imageFor(url string) map[string]any {
	k, ok := h.byURL[url]
	if !ok {
		return nil
	}
	return heldImage(h.images[k])
}

// withoutInline is h without the images the inline uses of placements
// decide: a held image an #image facet placed (an inline image of the held
// record), and a held image every source row of which names a URL used
// inline, are left out, with the rows naming a URL used inline. So a
// fallback that keeps the held gallery keeps no inline image the edit
// spoilered, removed from the body or that was removed at origin, and does
// not double one carried to its new placement. A held image with no source
// row is left out only when a facet placed it. Only a record stored before
// source rows were kept has images without rows, and it has no #image
// facets, so it is returned whole.
func (h heldGallery) withoutInline(placements []imagePlacement) (heldGallery, error) {
	inline := make(map[string]bool, len(placements))
	for _, p := range placements {
		inline[p.url] = true
	}
	decided := map[string]bool{}
	for _, row := range h.sources {
		if _, seen := decided[row.CID]; !seen {
			decided[row.CID] = true
		}
		if !inline[row.URL] {
			decided[row.CID] = false
		}
	}
	out := heldGallery{placed: map[int]bool{}, byURL: map[string]int{}}
	for k, entry := range h.images {
		c, err := imageBlobCID(heldImage(entry))
		if err != nil {
			return heldGallery{}, err
		}
		if decided[c] || h.placed[k] {
			continue
		}
		out.images = append(out.images, entry)
	}
	for _, row := range h.sources {
		if !decided[row.CID] && !inline[row.URL] {
			out.sources = append(out.sources, row)
		}
	}
	return out, nil
}

// sourcesOf is h's source rows naming the blob CID of one of images.
func (h heldGallery) sourcesOf(images []any) ([]store.RecordImageSource, error) {
	var sources []store.RecordImageSource
	for _, entry := range images {
		image, _ := entry.(map[string]any)
		c, err := imageBlobCID(image)
		if err != nil {
			return nil, err
		}
		for _, row := range h.sources {
			if row.CID == c {
				sources = append(sources, row)
			}
		}
	}
	return sources, nil
}

// attachmentIndex maps the record's current image attachments onto the held
// gallery's D5 layout [A0, inline-only images, A1..]: it returns the held
// index of attachment i, or -1 when none maps. With n attachments and a held
// gallery below the cap, the inline-only count is len(images) − n, and every
// one of indices 1..that count must be placed; otherwise nothing maps. At
// the cap the inline-only count is the run of placed indices from 1, and
// nothing maps when that run plus n is short of the cap (the attachments
// shrank) or, with no inline-only run, when n is not exactly the held count.
// Attachment 0 maps to index 0 and attachment i > 0 to inline-only count +
// i. An attachment i > 0 whose index a #image facet places maps only when
// its URL is among placements' URLs (the held image is then its inline use);
// otherwise the placed image may be an inline image that took the slot of an
// attachment that failed on an earlier fetch, and nothing maps for it.
//
// This positional rule applies only to records stored without source rows
// (before migration 115); fetchPostGallery carries an attachment of a record
// with source rows by the row naming its URL instead. For records without
// rows two ambiguities stay open: an attachment 0 that failed when the
// record was stored leaves the first inline image at index 0 ([I0, A1]),
// onto which attachment 0 then maps; and at the cap with an inline-only run,
// an attachment that failed when the record was stored shifts the later
// attachments' held indices.
func (h heldGallery) attachmentIndex(attachments []ap.Link, placements []imagePlacement) func(i int) int {
	none := func(int) int { return -1 }
	n := len(attachments)
	if len(h.images) == 0 || n == 0 {
		return none
	}
	inlineOnly := 0
	if len(h.images) < maxGalleryImages {
		inlineOnly = len(h.images) - n
		if inlineOnly < 0 {
			return none
		}
		for k := 1; k <= inlineOnly; k++ {
			if !h.placed[k] {
				return none
			}
		}
	} else {
		for inlineOnly+1 < len(h.images) && h.placed[inlineOnly+1] {
			inlineOnly++
		}
		if inlineOnly+n < len(h.images) || (inlineOnly == 0 && n != len(h.images)) {
			return none
		}
	}
	placementURLs := make(map[string]bool, len(placements))
	for _, p := range placements {
		placementURLs[p.url] = true
	}
	return func(i int) int {
		k := i
		if i > 0 {
			k = inlineOnly + i
		}
		if k >= len(h.images) {
			return -1
		}
		if i > 0 && h.placed[k] && !placementURLs[attachments[i].Href] {
			return -1
		}
		return k
	}
}

// heldGalleryOf reads the gallery of a stored post record.
func heldGalleryOf(stored map[string]any) heldGallery {
	embed, ok := stored["embed"].(map[string]any)
	if !ok {
		return heldGallery{}
	}
	switch embed["$type"] {
	case "social.coves.embed.images":
	case "social.coves.embed.imagesWithAttachment":
		nested, ok := embed["images"].(map[string]any)
		if !ok {
			return heldGallery{}
		}
		if t, typed := nested["$type"]; typed && t != "social.coves.embed.images" {
			return heldGallery{}
		}
		embed = nested
	default:
		return heldGallery{}
	}
	images, _ := embed["images"].([]any)
	held := heldGallery{images: images, placed: map[int]bool{}}
	facets, _ := stored["facets"].([]any)
	for _, raw := range facets {
		facet, _ := raw.(map[string]any)
		features, _ := facet["features"].([]any)
		for _, f := range features {
			feature, _ := f.(map[string]any)
			if feature["$type"] != facetTypePrefix+"image" {
				continue
			}
			if index, ok := asInt(feature["index"]); ok {
				held.placed[index] = true
			}
		}
	}
	return held
}
