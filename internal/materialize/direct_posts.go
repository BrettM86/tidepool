package materialize

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/apobject"
	"tidepool/internal/errors"
	"tidepool/internal/repo"
	"tidepool/internal/store"
)

// maximumPostTitleGraphemes and maximumPostTitleBytes are the postv2
// lexicon's title bounds (postContent cuts a bridged title to them).
const (
	maximumPostTitleGraphemes = 300
	maximumPostTitleBytes     = 3000
)

// maxDirectPostImageAttempts caps the images of a direct post that are
// fetched, image attachments and inline images together, failed fetches
// included (the lexicon holds 8 images).
const maxDirectPostImageAttempts = 8

// defaultDirectPostMediaBudget bounds all of a direct post's media fetches
// together, well under the inbox queue's 2-minute lease, so one Page cannot
// hold the Group's ordered direct queue past it.
const defaultDirectPostMediaBudget = 45 * time.Second

// WriteDirectPost writes page, a post a remote author delivered directly to
// the hosted community communityDID, as a postv2 record naming that
// community in the author's repo. Coves decides whether the community
// accepts it, so no acceptance is written here. A Page already mapped is an
// edit: it keeps its repo and key, and names communityDID, which the caller
// passes as the Group the post is stored in. Its images (attachments and
// inline images, see buildPostEmbed) are fetched under a bound: at most
// maxDirectPostImageAttempts of them, and all of the post's media fetches
// within the materializer's direct post media budget, so one Page cannot
// outlast the inbox queue's lease.
//
// The record must hold what the Group later re-announces verbatim, so its
// text is never cut: a title or content over the lexicon's bounds, or a Page
// with an AdmissionError, is ErrContentTooLong, excessive block depth or work
// is ErrMarkdownLimit, and more spoilers than facets fit is
// ErrTooManySpoilers. All are checked before the author is minted; no
// published time is
// ErrCommentUndated. An author EnsureActor skips is ErrAuthorNotBridgeable.
// The author is bridged through EnsureActor (and so through the mint gate)
// outside any transaction, as is the embed's media; then the record, its
// ap_objects mapping and sideEffect commit in one transaction.
func (m *Materializer) WriteDirectPost(ctx context.Context, page *ap.Object, communityDID string,
	sideEffect DirectCommentSideEffect) (*Result, error) {
	if page == nil || page.ID == "" {
		return nil, errors.NewValidationError("page", "must carry an AP object id")
	}
	if err := page.AdmissionError(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrContentTooLong, err)
	}
	rkey, err := recordRKey(page)
	if IsSkip(err) {
		return nil, fmt.Errorf("%w: %w", ErrCommentUndated, err)
	}
	if err != nil {
		return nil, err
	}
	authorRef := page.AttributedTo.First()
	if authorRef == nil || authorRef.ID == "" {
		return nil, skip(page.ID, "post has no attributedTo author")
	}
	if err := requireSameAuthorityAuthor(page, authorRef); err != nil {
		return nil, err
	}
	if len(page.Name) > maximumPostTitleBytes || graphemeCount(page.Name) > maximumPostTitleGraphemes {
		return nil, ErrContentTooLong
	}
	if content := markdownFromObject(page); content != "" {
		converted := convertRichText(content, m.originPlatform(ctx, page), math.MaxInt32, math.MaxInt32)
		body, whole := converted.text, converted.uncut
		switch {
		case converted.limitExceeded:
			return nil, ErrMarkdownLimit
		case len(whole) > apobject.MaximumPostContentBytes || graphemeCount(whole) > apobject.MaximumPostContentGraphemes:
			return nil, ErrContentTooLong
		case body != whole:
			return nil, ErrTooManySpoilers
		}
	}

	existing, err := m.objects.GetByAPID(ctx, page.ID)
	switch {
	case errors.IsNotFound(err):
		existing = nil
	case err != nil:
		return nil, fmt.Errorf("materialize: check mapping for %s: %w", page.ID, err)
	case existing.Collection != CollectionPostV2:
		return nil, skip(page.ID, fmt.Sprintf("id already maps a %s record; refusing to write it as a post", existing.Collection))
	case existing.IsDeleted():
		return nil, skip(page.ID, "object was deleted upstream; not resurrecting")
	}
	author, err := m.EnsureActor(ctx, authorRef)
	if IsSkip(err) {
		return nil, fmt.Errorf("%w: %w", ErrAuthorNotBridgeable, err)
	}
	if err != nil {
		return nil, err
	}
	// The commit carries the signer's DID as the author: the caller's
	// transaction refuses it unless it is the post's stored author.
	did, authorDID := author.DID, author.DID
	if existing != nil {
		did, rkey = existing.DID, existing.RKey
	}
	authorDoc, err := m.actorDoc(ctx, authorRef, false)
	if IsSkip(err) {
		return nil, fmt.Errorf("%w: %w", ErrAuthorNotBridgeable, err)
	}
	if err != nil {
		return nil, err
	}
	record, text, err := m.postV2Record(ctx, page, communityDID, author, authorDoc)
	if err != nil {
		return nil, err
	}
	mediaSubjectURI, err := m.mediaSubjectURI(ctx, did, CollectionPostV2, rkey, communityDID)
	if err != nil {
		return nil, err
	}
	var held heldGallery
	if existing != nil {
		held, err = m.heldEmbedImages(ctx, did, CollectionPostV2, rkey)
		if err != nil {
			return nil, err
		}
	}
	embed, galleryIndex, sources, err := m.buildPostEmbed(ctx, page, mediaTarget{did: did, subjectURI: mediaSubjectURI,
		fetchDeadline: time.Now().Add(m.directMediaBudget), imageAttempts: maxDirectPostImageAttempts}, held, text.placements)
	if err != nil {
		return nil, err
	}
	if embed != nil {
		record["embed"] = embed
	}
	m.placeInlineImages(record, text, galleryIndex)
	atURI := "at://" + did + "/" + CollectionPostV2 + "/" + rkey
	return m.commitRecordWith(ctx, did, CollectionPostV2, rkey, record, page, authorDID, communityDID,
		m.withImageSources(did, CollectionPostV2, rkey, sources,
			func(ctx context.Context, tx *sql.Tx, res *repo.CommitResult) error {
				return sideEffect(ctx, tx, DirectCommentCommit{ATURI: atURI, AuthorDID: authorDID, CID: res.RecordCID, Record: record})
			}))
}

// DeleteDirectPost applies the author's delete of the direct post mapping
// maps, as DeleteDirectComment does a comment's, with sideEffect run in the
// record delete's commit.
func (m *Materializer) DeleteDirectPost(ctx context.Context, mapping *store.APObjectMapping, sideEffect DirectCommentSideEffect) error {
	return m.DeleteDirectComment(ctx, mapping, sideEffect)
}
