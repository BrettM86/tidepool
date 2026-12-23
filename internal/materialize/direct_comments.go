package materialize

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"math"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/apobject"
	"tidepool/internal/errors"
	"tidepool/internal/repo"
	"tidepool/internal/store"
)

// Why WriteDirectComment refuses a comment a remote author delivered
// directly to a hosted community, each for good. The comment record must
// hold what the Group re-announces verbatim, so the text is never cut.
var (
	// ErrMarkdownLimit means the body exceeded a Markdown parse or render
	// limit, or an HTML limit (html_limits.go).
	ErrMarkdownLimit = stderrors.New("materialize: markdown exceeds the parser limits")
	// ErrContentTooLong: the comment converts to text over the comment
	// lexicon's bounds, or its markdown is over maxDirectMarkdownBytes.
	ErrContentTooLong = stderrors.New("materialize: comment content is over the lexicon's bounds")
	// ErrTooManySpoilers: the comment has more distinct spoiler ranges than
	// a record holds facets; storing it would cut its text at the first
	// spoiler that does not fit.
	ErrTooManySpoilers = stderrors.New("materialize: comment has more spoilers than a record holds facets")
	// ErrCommentEmpty: the comment converts to no text and no inline image
	// (an attachment-only reply, say); a comment record needs content.
	ErrCommentEmpty = stderrors.New("materialize: comment has no text")
	// ErrCommentUndated: the Note has no usable published time, which the
	// record key is derived from.
	ErrCommentUndated = stderrors.New("materialize: comment has no published time")
	// ErrAuthorNotBridgeable: the author cannot be bridged (an opt-out, an
	// actor document with no usable handle, a tombstoned actor, ...).
	ErrAuthorNotBridgeable = stderrors.New("materialize: comment author cannot be bridged")
)

// maxDirectMarkdownBytes bounds the markdown of a directly delivered post or
// comment before it is parsed. A comment gets the post's budget: long link
// URLs can make its markdown far larger than its text.
const maxDirectMarkdownBytes = apobject.MaximumPostContentBytes + parseSlack

// convertDirectBody converts the whole body of a directly delivered post or
// comment, or refuses it: its text is never cut.
func convertDirectBody(object *ap.Object, platform string, maximumGraphemes, maximumBytes int) (richTextConversion, error) {
	content, err := markdownFromObject(object, platform)
	if err != nil {
		return richTextConversion{}, err
	}
	if len(content) > maxDirectMarkdownBytes {
		return richTextConversion{}, ErrContentTooLong
	}
	// No caps: markdown can render longer than its source, and text cut here
	// could pass the bounds below.
	converted := convertRichText(content, platform, math.MaxInt32, math.MaxInt32)
	switch {
	case converted.limitExceeded:
		return richTextConversion{}, ErrMarkdownLimit
	case len(converted.uncut) > maximumBytes || graphemeCount(converted.uncut) > maximumGraphemes:
		return richTextConversion{}, ErrContentTooLong
	case converted.text != converted.uncut:
		return richTextConversion{}, ErrTooManySpoilers
	}
	return converted, nil
}

// DirectCommentCommit is what the side effect of a direct comment's commit is
// told about the record: its at-uri, its author, and for a write its CID and
// the record as committed (for a delete, CID is empty and Record nil).
type DirectCommentCommit struct {
	ATURI     string
	AuthorDID string
	CID       string
	Record    map[string]any
}

// DirectCommentSideEffect runs inside a direct comment's commit transaction;
// its error rolls the commit back, record included.
type DirectCommentSideEffect func(ctx context.Context, tx *sql.Tx, commit DirectCommentCommit) error

// WriteDirectComment writes note, a comment a remote author delivered
// directly to the hosted community communityDID, as a comment record in the
// author's repo. The caller has checked the thread: reply holds the
// reply.root and reply.parent strongRefs. A Note already mapped is an edit:
// it keeps its repo and key, and the commit carries the stored record's
// reply refs forward over reply.
//
// The content is checked before the author is minted: HTML over the
// converter's limits and excessive block nesting or parsing work are
// ErrMarkdownLimit, text over the lexicon's bounds, markdown over
// maxDirectMarkdownBytes or a Note with an AdmissionError is
// ErrContentTooLong, more spoilers than facets fit is ErrTooManySpoilers, no
// text is ErrCommentEmpty and no
// published time ErrCommentUndated. An author EnsureActor skips is
// ErrAuthorNotBridgeable (still a skip). The author is bridged through
// EnsureActor (and so through the mint gate) outside any transaction; then
// the comment's inline images are fetched into the author's repo under the
// comment's media subject URI, bounded like a direct post's media (the
// direct media budget and attempt cap), and a byte-store failure fails the
// comment. Last, the record, its ap_objects mapping and sideEffect commit
// in one transaction.
func (m *Materializer) WriteDirectComment(ctx context.Context, note *ap.Object, reply map[string]any, communityDID string,
	sideEffect DirectCommentSideEffect) (*Result, error) {
	if err := note.AdmissionError(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrContentTooLong, err)
	}
	rkey, err := recordRKey(note)
	if IsSkip(err) {
		return nil, fmt.Errorf("%w: %w", ErrCommentUndated, err)
	}
	if err != nil {
		return nil, err
	}
	authorRef := note.AttributedTo.First()
	if authorRef == nil || authorRef.ID == "" {
		return nil, skip(note.ID, "comment has no attributedTo author")
	}
	if err := requireSameAuthorityAuthor(note, authorRef); err != nil {
		return nil, err
	}
	converted, err := convertDirectBody(note, m.originPlatform(ctx, note),
		apobject.MaximumCommentContentGraphemes, apobject.MaximumCommentContentBytes)
	if err != nil {
		return nil, err
	}
	if converted.text == "" {
		return nil, ErrCommentEmpty
	}

	existing, err := m.objects.GetByAPID(ctx, note.ID)
	switch {
	case errors.IsNotFound(err):
		existing = nil
	case err != nil:
		return nil, fmt.Errorf("materialize: check mapping for %s: %w", note.ID, err)
	}
	author, err := m.EnsureActor(ctx, authorRef)
	if IsSkip(err) {
		return nil, fmt.Errorf("%w: %w", ErrAuthorNotBridgeable, err)
	}
	if err != nil {
		return nil, err
	}
	did, authorDID := author.DID, author.DID
	if existing != nil {
		did, rkey = existing.DID, existing.RKey
		if existing.AuthorDID != "" {
			authorDID = existing.AuthorDID
		}
	}
	subjectURI, err := m.mediaSubjectURI(ctx, did, CollectionComment, rkey, communityDID)
	if err != nil {
		return nil, err
	}
	held, err := m.heldCommentImages(ctx, existing, did, rkey)
	if err != nil {
		return nil, err
	}
	facets, embed, sources, err := m.placeHeldCommentImages(ctx, note.ID, mediaTarget{did: did, subjectURI: subjectURI,
		fetchDeadline: time.Now().Add(m.directMediaBudget), imageAttempts: maxDirectPostImageAttempts}, held,
		converted.facets, converted.placements, converted.dropped)
	if err != nil {
		return nil, err
	}
	record := map[string]any{
		"$type":     CollectionComment,
		"reply":     reply,
		"content":   converted.text,
		"createdAt": recordDatetime(note.Published.Time),
	}
	if len(facets) > 0 {
		record["facets"] = facets
	}
	if embed != nil {
		record["embed"] = embed
	}
	if langs := recordLangs(note); len(langs) > 0 {
		record["langs"] = langs
	}
	if note.Sensitive != nil && *note.Sensitive {
		record["labels"] = selfLabels("nsfw")
	}
	atURI := "at://" + did + "/" + CollectionComment + "/" + rkey
	return m.commitRecordWith(ctx, did, CollectionComment, rkey, record, note, authorDID, communityDID,
		m.withImageSources(did, CollectionComment, rkey, sources,
			func(ctx context.Context, tx *sql.Tx, res *repo.CommitResult) error {
				return sideEffect(ctx, tx, DirectCommentCommit{ATURI: atURI, AuthorDID: authorDID, CID: res.RecordCID, Record: record})
			}))
}

// DeleteDirectComment applies the author's delete of the direct comment
// mapping maps, as HandleAuthorDeleteRecord does, with sideEffect run in the
// record delete's commit.
func (m *Materializer) DeleteDirectComment(ctx context.Context, mapping *store.APObjectMapping, sideEffect DirectCommentSideEffect) error {
	return m.deleteMappingWith(ctx, mapping, func(ctx context.Context) error {
		return m.deleteAuthorRecord(ctx, mapping, func(ctx context.Context, tx *sql.Tx, _ *repo.CommitResult) error {
			authorDID := mapping.AuthorDID
			if authorDID == "" {
				authorDID = mapping.DID
			}
			return sideEffect(ctx, tx, DirectCommentCommit{ATURI: mapping.ATURI, AuthorDID: authorDID})
		})
	})
}
