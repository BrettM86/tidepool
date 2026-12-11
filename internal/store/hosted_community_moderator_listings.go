package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"time"

	"tidepool/internal/errors"
)

// HostedCommunityModeratorListing is a roster member a hosted Group's
// followers know as listed in its moderators collection: announced by an
// Add, or served when a mint or reconcile refresh wrote the roster. It is
// kept apart from the roster mirror (which a refresh replaces) until the
// member's role record delete announces its Remove.
type HostedCommunityModeratorListing struct {
	// RecordURI is the member's role record at-uri.
	RecordURI    string
	CommunityDID string
	MemberDID    string
	// ObjectID is the member's persona actor id, the Add's and Remove's
	// object.
	ObjectID string
	// CreatedAt is when the member was first listed.
	CreatedAt time.Time
}

// HostedCommunityModeratorListings reads and writes the hosted Groups'
// listed moderators.
// Every method works on the caller's transaction, which holds the hosted
// community's row first (the lock order).
type HostedCommunityModeratorListings struct{}

// NewHostedCommunityModeratorListings returns the listed moderators store.
func NewHostedCommunityModeratorListings() *HostedCommunityModeratorListings {
	return &HostedCommunityModeratorListings{}
}

// ListingForUpdateTx returns, locked on tx, the listing kept for the role
// record at recordURI, or nil when none is kept.
func (l *HostedCommunityModeratorListings) ListingForUpdateTx(ctx context.Context, tx *sql.Tx, recordURI string) (*HostedCommunityModeratorListing, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	listing := HostedCommunityModeratorListing{RecordURI: recordURI}
	err := tx.QueryRowContext(ctx, `
		SELECT community_did, member_did, object_id, created_at
		FROM hosted_community_moderator_listings
		WHERE record_uri = $1
		FOR UPDATE`, recordURI).
		Scan(&listing.CommunityDID, &listing.MemberDID, &listing.ObjectID, &listing.CreatedAt)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the moderator listed for role record %q: %w", recordURI, err)
	}
	return &listing, nil
}

// RecordListingTx keeps listing and returns when the member was listed (the
// database clock); a listing already kept for its role record stays as it
// was, and its time is returned.
func (l *HostedCommunityModeratorListings) RecordListingTx(ctx context.Context, tx *sql.Tx, listing HostedCommunityModeratorListing) (time.Time, error) {
	if tx == nil {
		return time.Time{}, errors.NewValidationError("tx", "must not be nil")
	}
	switch {
	case listing.RecordURI == "":
		return time.Time{}, errors.NewValidationError("record_uri", "must not be empty")
	case listing.CommunityDID == "" || listing.MemberDID == "":
		return time.Time{}, errors.NewValidationError("moderator_listing", "community and member must not be empty")
	case listing.ObjectID == "":
		return time.Time{}, errors.NewValidationError("object_id", "must not be empty")
	}
	var listedAt time.Time
	if err := tx.QueryRowContext(ctx, `
		INSERT INTO hosted_community_moderator_listings (record_uri, community_did, member_did, object_id)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (record_uri) DO UPDATE SET record_uri = EXCLUDED.record_uri
		RETURNING created_at`,
		listing.RecordURI, listing.CommunityDID, listing.MemberDID, listing.ObjectID).Scan(&listedAt); err != nil {
		return time.Time{}, fmt.Errorf("keep the moderator listed for role record %q: %w", listing.RecordURI, err)
	}
	return listedAt, nil
}

// RecordServedMembersTx keeps a listing for every roster member of
// communityDID its moderators collection serves now (a role of owner or
// moderator and an enabled, untombstoned persona), leaving the listings
// already kept as they were. It deletes none.
func (l *HostedCommunityModeratorListings) RecordServedMembersTx(ctx context.Context, tx *sql.Tx, communityDID string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO hosted_community_moderator_listings (record_uri, community_did, member_did, object_id)
		SELECT roles.record_uri, roles.community_did, roles.member_did, actors.actor_id
		FROM hosted_community_roles roles
		JOIN ap_actors actors ON actors.did = roles.member_did AND actors.kind = 'person'
			AND actors.enabled AND actors.tombstoned_at IS NULL
		WHERE roles.community_did = $1 AND roles.role IN ('owner', 'moderator')
		ORDER BY roles.record_uri
		ON CONFLICT (record_uri) DO NOTHING`, communityDID); err != nil {
		return fmt.Errorf("keep the served moderators of hosted community %q: %w", communityDID, err)
	}
	return nil
}

// ServedModeratorActorIDTx returns the persona actor id under which the
// moderators collection of communityDID serves memberDID, locking the
// persona row FOR SHARE, or "" when it does not serve them (no role of owner
// or moderator, or no enabled, untombstoned persona).
func (l *HostedCommunityModeratorListings) ServedModeratorActorIDTx(ctx context.Context, tx *sql.Tx, communityDID, memberDID string) (string, error) {
	if tx == nil {
		return "", errors.NewValidationError("tx", "must not be nil")
	}
	var actorID string
	err := tx.QueryRowContext(ctx, `
		SELECT actors.actor_id
		FROM hosted_community_roles roles
		JOIN ap_actors actors ON actors.did = roles.member_did AND actors.kind = 'person'
			AND actors.enabled AND actors.tombstoned_at IS NULL
		WHERE roles.community_did = $1 AND roles.member_did = $2 AND roles.role IN ('owner', 'moderator')
		FOR SHARE OF actors`, communityDID, memberDID).Scan(&actorID)
	if stderrors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read the served moderator %q of hosted community %q: %w", memberDID, communityDID, err)
	}
	return actorID, nil
}

// ServedModeratorByRecordTx returns the member of communityDID whose role
// record is at recordURI and the persona actor id under which their community's
// moderators collection serves them, locking the persona row FOR SHARE, or
// "" for both when no role row carries recordURI or the collection does not
// serve its member (ServedModeratorActorIDTx).
func (l *HostedCommunityModeratorListings) ServedModeratorByRecordTx(ctx context.Context, tx *sql.Tx, communityDID, recordURI string) (memberDID, actorID string, err error) {
	if tx == nil {
		return "", "", errors.NewValidationError("tx", "must not be nil")
	}
	err = tx.QueryRowContext(ctx, `
		SELECT roles.member_did, actors.actor_id
		FROM hosted_community_roles roles
		JOIN ap_actors actors ON actors.did = roles.member_did AND actors.kind = 'person'
			AND actors.enabled AND actors.tombstoned_at IS NULL
		WHERE roles.community_did = $1 AND roles.record_uri = $2 AND roles.role IN ('owner', 'moderator')
		FOR SHARE OF actors`, communityDID, recordURI).Scan(&memberDID, &actorID)
	if stderrors.Is(err, sql.ErrNoRows) {
		return "", "", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("read the served moderator of role record %q: %w", recordURI, err)
	}
	return memberDID, actorID, nil
}

// DeleteListingTx drops the listing kept for the role record at recordURI
// (its Remove was announced). No row is not an error.
func (l *HostedCommunityModeratorListings) DeleteListingTx(ctx context.Context, tx *sql.Tx, recordURI string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM hosted_community_moderator_listings WHERE record_uri = $1`, recordURI); err != nil {
		return fmt.Errorf("drop the moderator listed for role record %q: %w", recordURI, err)
	}
	return nil
}
