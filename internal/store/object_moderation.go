package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"slices"
	"time"

	"github.com/lib/pq"

	"tidepool/internal/errors"
)

// postgresObjectModeration is the object_moderation repository: the moderation
// state the bridge itself owns, described on the ObjectModeration interface and
// in migration 025.
//
// It is its own repository over its own table, and postgresAPObjects EMBEDS it
// so a holder of the concrete mapping store can be type-asserted to
// ObjectModeration (see ingest.NewHandler's default) — a wiring convenience that
// deliberately does NOT widen the APObjects interface, because a store held for
// strongRef resolution must not carry moderation mutators.
type postgresObjectModeration struct {
	db *sql.DB
}

// collectionComment is the comment collection, spelled here because store
// cannot import materialize (materialize.CollectionComment) without a cycle.
const collectionComment = "social.coves.community.comment"

// NewObjectModeration creates the postgres-backed object_moderation repository.
func NewObjectModeration(db *sql.DB) ObjectModeration {
	return &postgresObjectModeration{db: db}
}

func (r *postgresObjectModeration) SetLock(ctx context.Context, object ModeratedObject, locked bool) error {
	if object.ATURI == "" {
		return errors.NewValidationError("at_uri", "must not be empty")
	}
	if object.CommunityDID == "" {
		// The binding is not bookkeeping: an unbound row is one any co-hosted
		// community's Undo{Lock} could clear, so a write that cannot name the
		// deciding community is refused rather than stored unbound.
		return errors.NewValidationError("community_did", "must not be empty")
	}

	if object.APID == "" {
		return errors.NewValidationError("ap_id", "must not be empty")
	}

	if !locked {
		// An Undo{Lock} writes an EXPLICIT unlocked decision, row or no row:
		// it opens the object's subtree even under a locked ancestor, as the
		// peers' subtree overwrite does (migration 077). It is scoped to the
		// holder: authorization upstream established that this community owns
		// the target's mapping, and a row another community holds is left as
		// it is.
		if _, err := r.db.ExecContext(ctx, `
			INSERT INTO object_moderation (at_uri, ap_id, community_did, lock_decided_at)
			VALUES ($1, $2, $3, now())
			ON CONFLICT (at_uri) DO UPDATE SET
				locked_at = NULL,
				lock_decided_at = EXCLUDED.lock_decided_at,
				updated_at = now()
			 WHERE object_moderation.community_did = EXCLUDED.community_did`,
			object.ATURI, object.APID, object.CommunityDID); err != nil {
			return fmt.Errorf("clear lock on %q: %w", object.ATURI, err)
		}
		return nil
	}

	if _, err := r.db.ExecContext(ctx, `
		INSERT INTO object_moderation (at_uri, ap_id, community_did, locked_at, lock_decided_at)
		VALUES ($1, $2, $3, now(), now())
		ON CONFLICT (at_uri) DO UPDATE SET
			ap_id = EXCLUDED.ap_id,
			community_did = EXCLUDED.community_did,
			-- COALESCE, never EXCLUDED outright: a re-delivered Announce{Lock}
			-- is the SAME decision arriving twice, and re-stamping it would walk
			-- the moderators' timestamp forward every time Lemmy retried.
			locked_at = COALESCE(object_moderation.locked_at, EXCLUDED.locked_at),
			-- The decision time DOES move: a Lock overwrites every lock state
			-- decided beneath it earlier, as the peers' subtree overwrite does.
			lock_decided_at = EXCLUDED.lock_decided_at,
			updated_at = now()`,
		object.ATURI, object.APID, object.CommunityDID); err != nil {
		return fmt.Errorf("record lock on %q: %w", object.ATURI, err)
	}
	return nil
}

func (r *postgresObjectModeration) SetRemoval(ctx context.Context, object ModeratedObject, code, reason string) (time.Time, error) {
	if object.ATURI == "" {
		return time.Time{}, errors.NewValidationError("at_uri", "must not be empty")
	}
	if object.APID == "" {
		return time.Time{}, errors.NewValidationError("ap_id", "must not be empty")
	}
	if object.CommunityDID == "" {
		// Same rule as a lock: an unbound decision is one any co-hosted
		// community's Undo could lift.
		return time.Time{}, errors.NewValidationError("community_did", "must not be empty")
	}
	if code == "" {
		// A removal with no code is a decision with no machine-readable why, and
		// the admin surface reading this row has nothing else to go on.
		return time.Time{}, errors.NewValidationError("removal_code", "must not be empty")
	}
	var removedAt time.Time
	if err := r.db.QueryRowContext(ctx, `
		INSERT INTO object_moderation (
			at_uri, ap_id, community_did, removed_at, removal_code, removal_reason)
		VALUES ($1, $2, $3, now(), $4, $5)
		ON CONFLICT (at_uri) DO UPDATE SET
			ap_id = EXCLUDED.ap_id,
			community_did = EXCLUDED.community_did,
			-- COALESCE, as for a lock: a re-delivered Delete is the same removal
			-- arriving twice, and re-stamping would walk the moderators' timestamp
			-- forward every time Lemmy retried.
			removed_at = COALESCE(object_moderation.removed_at, EXCLUDED.removed_at),
			removal_code = EXCLUDED.removal_code,
			removal_reason = EXCLUDED.removal_reason,
			updated_at = now()
		RETURNING removed_at`,
		object.ATURI, object.APID, object.CommunityDID, code, reason).Scan(&removedAt); err != nil {
		return time.Time{}, fmt.Errorf("record removal of %q: %w", object.ATURI, err)
	}
	return removedAt, nil
}

func (r *postgresObjectModeration) ClearRemoval(ctx context.Context, atURI, communityDID string) (bool, error) {
	if atURI == "" {
		return false, errors.NewValidationError("at_uri", "must not be empty")
	}
	if communityDID == "" {
		return false, errors.NewValidationError("community_did", "must not be empty")
	}
	// The code and the reason go with it: they describe a decision that no
	// longer stands, and leaving them behind would let an admin surface read a
	// live reason off a lifted removal.
	//
	// `removed_at IS NOT NULL` is what makes the row count meaningful: without
	// it, an UPDATE that blanked already-blank columns would report one row
	// affected and the caller would log a reversal that reversed nothing.
	result, err := r.db.ExecContext(ctx, `
		UPDATE object_moderation
		   SET removed_at = NULL, removal_code = '', removal_reason = '', updated_at = now()
		 WHERE at_uri = $1 AND community_did = $2 AND removed_at IS NOT NULL`,
		atURI, communityDID)
	if err != nil {
		return false, fmt.Errorf("clear removal of %q: %w", atURI, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("clear removal of %q: rows affected: %w", atURI, err)
	}
	return affected > 0, nil
}

func (r *postgresObjectModeration) LockedAmong(ctx context.Context, atURIs ...string) (string, error) {
	// The caller names a thread — a parent and a root, sometimes the same object
	// twice — so the empties and duplicates it may hold are filtered here rather
	// than at every call site.
	candidates := make([]string, 0, len(atURIs))
	for _, atURI := range atURIs {
		if atURI != "" && !slices.Contains(candidates, atURI) {
			candidates = append(candidates, atURI)
		}
	}
	if len(candidates) == 0 {
		return "", nil
	}
	var locked string
	err := r.db.QueryRowContext(ctx, `
		SELECT at_uri FROM object_moderation
		 WHERE at_uri = ANY($1) AND locked_at IS NOT NULL
		 LIMIT 1`, pq.Array(candidates)).Scan(&locked)
	if stderrors.Is(err, sql.ErrNoRows) {
		// No row at all: nobody has ever moderated any of these objects, which is
		// true of almost every object. Not a NotFound error — the question asked
		// is "is anything here locked", and "no" is a complete answer to it.
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read lock state for %v: %w", candidates, err)
	}
	return locked, nil
}

func (r *postgresObjectModeration) CommentLockAmong(ctx context.Context, chain ...string) (string, error) {
	candidates := make([]string, 0, len(chain))
	for _, atURI := range chain {
		if atURI != "" && !slices.Contains(candidates, atURI) {
			candidates = append(candidates, atURI)
		}
	}
	if len(candidates) == 0 {
		return "", nil
	}
	// The latest decision wins; on a tie the nearer object, as the later
	// overwrite of a nested subtree would.
	var (
		decidedOn string
		locked    bool
	)
	err := r.db.QueryRowContext(ctx, `
		SELECT at_uri, locked_at IS NOT NULL FROM object_moderation
		 WHERE at_uri = ANY($1::text[])
		   AND COALESCE(lock_decided_at, locked_at) IS NOT NULL
		 ORDER BY COALESCE(lock_decided_at, locked_at) DESC,
		          array_position($1::text[], at_uri)
		 LIMIT 1`, pq.Array(candidates)).Scan(&decidedOn, &locked)
	if stderrors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read comment lock state for %v: %w", candidates, err)
	}
	if !locked {
		return "", nil
	}
	return decidedOn, nil
}

func (r *postgresObjectModeration) RemovedAmong(ctx context.Context, atURIs ...string) (string, error) {
	candidates := make([]string, 0, len(atURIs))
	for _, atURI := range atURIs {
		if atURI != "" && !slices.Contains(candidates, atURI) {
			candidates = append(candidates, atURI)
		}
	}
	if len(candidates) == 0 {
		return "", nil
	}
	var removed string
	err := r.db.QueryRowContext(ctx, `
		SELECT at_uri FROM object_moderation
		 WHERE at_uri = ANY($1) AND removed_at IS NOT NULL
		 LIMIT 1`, pq.Array(candidates)).Scan(&removed)
	if stderrors.Is(err, sql.ErrNoRows) {
		// No standing removal on any of them, which is true of almost every
		// object: a complete answer, not a NotFound.
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read removal state for %v: %w", candidates, err)
	}
	return removed, nil
}

func (r *postgresObjectModeration) CommunityHoldsAnyLock(ctx context.Context, communityDID string) (bool, error) {
	if communityDID == "" {
		return false, errors.NewValidationError("community_did", "must not be empty")
	}
	var held bool
	// EXISTS, not a count: the caller only asks whether there is anything at all
	// that could have locked a thread it could not name.
	if err := r.db.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM object_moderation
			 WHERE community_did = $1 AND locked_at IS NOT NULL)`,
		communityDID).Scan(&held); err != nil {
		return false, fmt.Errorf("read standing locks of %q: %w", communityDID, err)
	}
	return held, nil
}

func (r *postgresObjectModeration) HoldsCommentLockInThread(ctx context.Context, communityDID, threadRootATURI string) (bool, error) {
	if communityDID == "" {
		return false, errors.NewValidationError("community_did", "must not be empty")
	}
	if threadRootATURI == "" {
		return false, errors.NewValidationError("thread_root_at_uri", "must not be empty")
	}
	var held bool
	// A locked object is a comment when its mapping says so, or — with no
	// mapping — when its outbound state is not a post (depth 0). Its thread is
	// the mapping's thread_root_at_uri, else the outbound snapshot's
	// rootAtUri; recorded in neither, it falls back to $2 and counts, because
	// "we cannot tell which thread this lock is in" must not read as "not
	// this one".
	if err := r.db.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1
			  FROM object_moderation AS moderation
			  LEFT JOIN ap_objects AS mapping ON mapping.at_uri = moderation.at_uri
			  LEFT JOIN outbound_objects AS outbound ON outbound.at_uri = moderation.at_uri
			 WHERE moderation.community_did = $1
			   AND moderation.locked_at IS NOT NULL
			   AND (mapping.collection = $3
			        OR (mapping.at_uri IS NULL AND outbound.depth IS DISTINCT FROM 0))
			   AND COALESCE(NULLIF(mapping.thread_root_at_uri, ''),
			                NULLIF(outbound.translated_snapshot->>'rootAtUri', ''),
			                $2) = $2)`,
		communityDID, threadRootATURI, collectionComment).Scan(&held); err != nil {
		return false, fmt.Errorf("read comment locks of %q in thread %q: %w", communityDID, threadRootATURI, err)
	}
	return held, nil
}
