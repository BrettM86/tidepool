package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/lib/pq"

	"tidepool/internal/errors"
)

type postgresAPObjects struct {
	db *sql.DB
	// The object_moderation repository is EMBEDDED, and only so that a holder of
	// the concrete mapping store can be type-asserted to store.ObjectModeration
	// (ingest.NewHandler defaults its moderation store that way). It is
	// deliberately NOT part of the APObjects interface: five callers hold that
	// interface to resolve strongRefs, and none of them may reach a moderation
	// mutator.
	postgresObjectModeration
}

// NewAPObjects creates the postgres-backed ap_objects repository.
func NewAPObjects(db *sql.DB) APObjects {
	return &postgresAPObjects{db: db, postgresObjectModeration: postgresObjectModeration{db: db}}
}

const apObjectColumns = `
	id, ap_id, ap_type, origin_instance, origin, did, author_did, community_did,
	thread_root_at_uri, parent_at_uri, collection, rkey, at_uri, cid, ap_published_at,
	indexed_at, deleted_at`

func (r *postgresAPObjects) PutMapping(ctx context.Context, mapping APObjectMapping) (*APObjectMapping, error) {
	return r.putMapping(ctx, r.db, mapping)
}

func (r *postgresAPObjects) PutMappingTx(ctx context.Context, tx *sql.Tx, mapping APObjectMapping) (*APObjectMapping, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	return r.putMapping(ctx, tx, mapping)
}

// queryRower is the slice of *sql.DB / *sql.Tx putMapping needs.
type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func (r *postgresAPObjects) putMapping(ctx context.Context, q queryRower, mapping APObjectMapping) (*APObjectMapping, error) {
	if err := validateMapping(&mapping); err != nil {
		return nil, err
	}

	query := `
		INSERT INTO ap_objects (
			ap_id, ap_type, origin_instance, origin, did, author_did,
			community_did, thread_root_at_uri, parent_at_uri, collection, rkey,
			at_uri, cid, ap_published_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		ON CONFLICT (ap_id) DO UPDATE SET
			ap_type = EXCLUDED.ap_type,
			origin = EXCLUDED.origin,
			did = EXCLUDED.did,
			-- The STORED value first: author_did is immutable once known. Since
			-- the postv2 flip it records whose repo signed the record — the
			-- strongest authorship statement atproto has — and it is also how
			-- deleteIsByAuthor decides SELF-DELETE vs MODERATOR REMOVAL. A re-put
			-- that omitted it would silently turn every later author delete into
			-- "not provably the author", and one that restated it differently
			-- would re-attribute bridged content to somebody who never wrote it.
			-- A NULL is still filled by the first write that knows the answer.
			author_did = COALESCE(ap_objects.author_did, EXCLUDED.author_did),
			-- Same rule, same reason: community_did is the binding that
			-- authorizes announced moderation of this object, so an object's
			-- community is decided once. A re-put that omits it (a
			-- re-materialization, a legacy write path) must not NULL a good
			-- binding and make moderation refuse forever, and a re-put that names
			-- a DIFFERENT community must not hand that community moderation
			-- authority over content posted somewhere else.
			community_did = COALESCE(ap_objects.community_did, EXCLUDED.community_did),
			-- COALESCE for the same reason, with one difference worth stating:
			-- the materializer re-derives this from the record it is committing,
			-- so a re-put normally re-supplies it and a row written before
			-- migration 026 heals itself. The COALESCE is what stops a write path
			-- that does NOT know the thread (any non-materializer mapping write)
			-- from blanking one that does.
			thread_root_at_uri = COALESCE(EXCLUDED.thread_root_at_uri, ap_objects.thread_root_at_uri),
			-- Same rule as the thread root: a write that does not know the
			-- parent edge (migration 076) must not blank one that does.
			parent_at_uri = COALESCE(EXCLUDED.parent_at_uri, ap_objects.parent_at_uri),
			collection = EXCLUDED.collection,
			rkey = EXCLUDED.rkey,
			at_uri = EXCLUDED.at_uri,
			cid = EXCLUDED.cid,
			ap_published_at = EXCLUDED.ap_published_at,
			indexed_at = CURRENT_TIMESTAMP,
			deleted_at = NULL
		-- A mapping's collection is fixed by the record it maps: an AP id that
		-- already maps a record in one collection never moves to another, live
		-- or soft-deleted. The materializer checks this before the repo write,
		-- but only this clause is atomic with the upsert; a refused row returns
		-- nothing.
		WHERE ap_objects.collection = EXCLUDED.collection
		RETURNING` + apObjectColumns

	row := q.QueryRowContext(ctx, query,
		mapping.APID, mapping.APType, mapping.OriginInstance, string(mapping.Origin),
		mapping.DID, nullIfEmpty(mapping.AuthorDID), nullIfEmpty(mapping.CommunityDID),
		nullIfEmpty(mapping.ThreadRootATURI), nullIfEmpty(mapping.ParentATURI),
		mapping.Collection, mapping.RKey, mapping.ATURI, mapping.CID, mapping.PublishedAt,
	)
	stored, err := scanAPObject(row)
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("put ap_object mapping for %q as %s: %w",
				mapping.APID, mapping.Collection, errors.ErrCollectionImmutable)
		}
		// ap_id conflicts are handled by the upsert, so the only expected
		// unique violation is the at_uri constraint: a different AP object
		// already claimed this at-uri. Deterministic rkeys make this a
		// caller bug.
		if constraint, ok := uniqueViolation(err); ok && constraint == "ap_objects_at_uri_key" {
			return nil, errors.NewConflictError("ap_object", "at_uri", mapping.ATURI)
		}
		return nil, fmt.Errorf("put ap_object mapping for %q: %w", mapping.APID, err)
	}
	return stored, nil
}

func (r *postgresAPObjects) GetByAPID(ctx context.Context, apID string) (*APObjectMapping, error) {
	query := `SELECT` + apObjectColumns + ` FROM ap_objects WHERE ap_id = $1`
	mapping, err := scanAPObject(r.db.QueryRowContext(ctx, query, apID))
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return nil, errors.NewNotFoundError("ap_object", apID)
		}
		return nil, fmt.Errorf("get ap_object by ap_id %q: %w", apID, err)
	}
	return mapping, nil
}

func (r *postgresAPObjects) DeletedInTx(ctx context.Context, tx *sql.Tx, apID string) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	var deletedAt sql.NullTime
	err := tx.QueryRowContext(ctx,
		`SELECT deleted_at FROM ap_objects WHERE ap_id = $1`, apID).Scan(&deletedAt)
	if stderrors.Is(err, sql.ErrNoRows) {
		return false, errors.NewNotFoundError("ap_object", apID)
	}
	if err != nil {
		return false, fmt.Errorf("read deleted_at for ap_object %q: %w", apID, err)
	}
	return deletedAt.Valid, nil
}

func (r *postgresAPObjects) ATURIInTx(ctx context.Context, tx *sql.Tx, apID string) (string, error) {
	if tx == nil {
		return "", errors.NewValidationError("tx", "must not be nil")
	}
	var atURI string
	err := tx.QueryRowContext(ctx,
		`SELECT at_uri FROM ap_objects WHERE ap_id = $1`, apID).Scan(&atURI)
	if stderrors.Is(err, sql.ErrNoRows) {
		return "", errors.NewNotFoundError("ap_object", apID)
	}
	if err != nil {
		return "", fmt.Errorf("read at_uri for ap_object %q: %w", apID, err)
	}
	return atURI, nil
}

func (r *postgresAPObjects) GetByATURI(ctx context.Context, atURI string) (*APObjectMapping, error) {
	query := `SELECT` + apObjectColumns + ` FROM ap_objects WHERE at_uri = $1`
	mapping, err := scanAPObject(r.db.QueryRowContext(ctx, query, atURI))
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return nil, errors.NewNotFoundError("ap_object", atURI)
		}
		return nil, fmt.Errorf("get ap_object by at_uri %q: %w", atURI, err)
	}
	return mapping, nil
}

func (r *postgresAPObjects) ResolveStrongRef(ctx context.Context, apID string) (string, string, error) {
	query := `SELECT at_uri, cid, deleted_at FROM ap_objects WHERE ap_id = $1`

	var atURI, cid string
	var deletedAt sql.NullTime
	err := r.db.QueryRowContext(ctx, query, apID).Scan(&atURI, &cid, &deletedAt)
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return "", "", errors.NewNotFoundError("ap_object", apID)
		}
		return "", "", fmt.Errorf("resolve strongRef for %q: %w", apID, err)
	}
	if deletedAt.Valid {
		return "", "", errors.NewTombstonedError("ap_object", apID)
	}
	return atURI, cid, nil
}

func (r *postgresAPObjects) ListByActorDID(ctx context.Context, did string) ([]*APObjectMapping, error) {
	if did == "" {
		return nil, errors.NewValidationError("did", "must not be empty")
	}
	query := `SELECT` + apObjectColumns + `
		FROM ap_objects
		WHERE (did = $1 OR author_did = $1) AND deleted_at IS NULL
		ORDER BY id`
	rows, err := r.db.QueryContext(ctx, query, did)
	if err != nil {
		return nil, fmt.Errorf("list ap_objects for actor %q: %w", did, err)
	}
	defer func() { _ = rows.Close() }()

	var mappings []*APObjectMapping
	for rows.Next() {
		mapping, err := scanAPObject(rows)
		if err != nil {
			return nil, fmt.Errorf("scan ap_object for actor %q: %w", did, err)
		}
		mappings = append(mappings, mapping)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list ap_objects for actor %q: %w", did, err)
	}
	return mappings, nil
}

func (r *postgresAPObjects) ListLiveFediverseAfter(ctx context.Context, collections []string, afterID int64, limit int) ([]*APObjectMapping, error) {
	if len(collections) == 0 {
		return nil, errors.NewValidationError("collections", "must not be empty")
	}
	if limit < 1 {
		return nil, errors.NewValidationError("limit", "must be positive")
	}
	query := `SELECT` + apObjectColumns + `
		FROM ap_objects
		WHERE collection = ANY($1) AND origin = $2 AND deleted_at IS NULL AND id > $3
		ORDER BY id
		LIMIT $4`
	rows, err := r.db.QueryContext(ctx, query, pq.Array(collections), OriginFediverse, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("list live ap_objects after %d: %w", afterID, err)
	}
	defer func() { _ = rows.Close() }()

	var mappings []*APObjectMapping
	for rows.Next() {
		mapping, err := scanAPObject(rows)
		if err != nil {
			return nil, fmt.Errorf("scan ap_object after %d: %w", afterID, err)
		}
		mappings = append(mappings, mapping)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list live ap_objects after %d: %w", afterID, err)
	}
	return mappings, nil
}

func (r *postgresAPObjects) ListCommentChildren(ctx context.Context, parentATURIs []string) ([]*APObjectMapping, error) {
	if len(parentATURIs) == 0 {
		return nil, nil
	}
	rows, err := r.db.QueryContext(ctx, `SELECT`+apObjectColumns+`
		FROM ap_objects
		WHERE parent_at_uri = ANY($1::text[])
		ORDER BY id`, pq.Array(parentATURIs))
	if err != nil {
		return nil, fmt.Errorf("list ap_object children: %w", err)
	}
	return scanAPObjects(rows, "list ap_object children")
}

func (r *postgresAPObjects) ListThreadCommentsWithoutParent(ctx context.Context, threadRootATURI string) ([]*APObjectMapping, error) {
	if threadRootATURI == "" {
		return nil, errors.NewValidationError("thread_root_at_uri", "must not be empty")
	}
	rows, err := r.db.QueryContext(ctx, `SELECT`+apObjectColumns+`
		FROM ap_objects
		WHERE thread_root_at_uri = $1 AND parent_at_uri IS NULL
		ORDER BY id`, threadRootATURI)
	if err != nil {
		return nil, fmt.Errorf("list ap_objects without parent in thread %s: %w", threadRootATURI, err)
	}
	return scanAPObjects(rows, "list ap_objects without parent in thread "+threadRootATURI)
}

// scanAPObjects reads every mapping off rows and closes them; what names the
// query in an error.
func scanAPObjects(rows *sql.Rows, what string) ([]*APObjectMapping, error) {
	defer func() { _ = rows.Close() }()
	var mappings []*APObjectMapping
	for rows.Next() {
		mapping, err := scanAPObject(rows)
		if err != nil {
			return nil, fmt.Errorf("%s: scan: %w", what, err)
		}
		mappings = append(mappings, mapping)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	return mappings, nil
}

func (r *postgresAPObjects) SoftDelete(ctx context.Context, apID string) error {
	// COALESCE keeps the original tombstone time on re-delete, making the
	// whole operation a single atomic statement: affected == 0 can only
	// mean the row does not exist.
	query := `
		UPDATE ap_objects
		SET deleted_at = COALESCE(deleted_at, CURRENT_TIMESTAMP)
		WHERE ap_id = $1`

	result, err := r.db.ExecContext(ctx, query, apID)
	if err != nil {
		return fmt.Errorf("soft delete ap_object %q: %w", apID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("soft delete ap_object %q: rows affected: %w", apID, err)
	}
	if affected == 0 {
		return errors.NewNotFoundError("ap_object", apID)
	}
	return nil
}

func (r *postgresAPObjects) Restore(ctx context.Context, apID string) error {
	// Clearing an already-clear deleted_at is harmless, so affected == 0
	// can only mean the row does not exist.
	query := `
		UPDATE ap_objects
		SET deleted_at = NULL
		WHERE ap_id = $1`

	result, err := r.db.ExecContext(ctx, query, apID)
	if err != nil {
		return fmt.Errorf("restore ap_object %q: %w", apID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("restore ap_object %q: rows affected: %w", apID, err)
	}
	if affected == 0 {
		return errors.NewNotFoundError("ap_object", apID)
	}
	return nil
}

func (r *postgresAPObjects) MarkCommunityAnnounced(ctx context.Context, apID string) error {
	result, err := r.db.ExecContext(ctx,
		`UPDATE ap_objects SET arrival = 'community_announced' WHERE ap_id = $1`, apID)
	if err != nil {
		return fmt.Errorf("mark ap_object %q community announced: %w", apID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("mark ap_object %q community announced: rows affected: %w", apID, err)
	}
	if affected == 0 {
		return errors.NewNotFoundError("ap_object", apID)
	}
	return nil
}

func (r *postgresAPObjects) SetCommunityDIDIfUnset(ctx context.Context, apID, communityDID string) error {
	if _, err := syntax.ParseDID(communityDID); err != nil {
		return errors.NewValidationError("community_did", err.Error())
	}
	_, err := r.db.ExecContext(ctx,
		`UPDATE ap_objects SET community_did = $2 WHERE ap_id = $1 AND community_did IS NULL`,
		apID, communityDID)
	if err != nil {
		return fmt.Errorf("set community_did for ap_object %q: %w", apID, err)
	}
	return nil
}

func (r *postgresAPObjects) SetParentATURIIfUnset(ctx context.Context, apID, parentATURI string) error {
	if _, err := syntax.ParseATURI(parentATURI); err != nil {
		return errors.NewValidationError("parent_at_uri", err.Error())
	}
	// putMapping stores an unknown edge as NULL (nullIfEmpty); '' is matched
	// too so a hand-written empty edge is filled the same way.
	_, err := r.db.ExecContext(ctx,
		`UPDATE ap_objects SET parent_at_uri = $2
		  WHERE ap_id = $1 AND (parent_at_uri IS NULL OR parent_at_uri = '')`,
		apID, parentATURI)
	if err != nil {
		return fmt.Errorf("set parent_at_uri for ap_object %q: %w", apID, err)
	}
	return nil
}

// validateMapping checks the atproto identifiers with indigo's syntax
// package, defaults Origin to fediverse, and derives ATURI from
// (DID, Collection, RKey).
func validateMapping(mapping *APObjectMapping) error {
	if mapping.APID == "" {
		return errors.NewValidationError("ap_id", "must not be empty")
	}
	if mapping.APType == "" {
		return errors.NewValidationError("ap_type", "must not be empty")
	}
	if mapping.OriginInstance == "" {
		return errors.NewValidationError("origin_instance", "must not be empty")
	}
	if mapping.Origin == "" {
		mapping.Origin = OriginFediverse
	}
	if !mapping.Origin.Valid() {
		return errors.NewValidationError("origin",
			fmt.Sprintf("must be %q or %q, got %q", OriginFediverse, OriginBridge, mapping.Origin))
	}
	if _, err := syntax.ParseCID(mapping.CID); err != nil {
		return errors.NewValidationError("cid", err.Error())
	}
	did, err := syntax.ParseDID(mapping.DID)
	if err != nil {
		return errors.NewValidationError("did", err.Error())
	}
	if mapping.AuthorDID != "" {
		if _, err := syntax.ParseDID(mapping.AuthorDID); err != nil {
			return errors.NewValidationError("author_did", err.Error())
		}
	}
	if mapping.CommunityDID != "" {
		if _, err := syntax.ParseDID(mapping.CommunityDID); err != nil {
			return errors.NewValidationError("community_did", err.Error())
		}
	}
	collection, err := syntax.ParseNSID(mapping.Collection)
	if err != nil {
		return errors.NewValidationError("collection", err.Error())
	}
	rkey, err := syntax.ParseRecordKey(mapping.RKey)
	if err != nil {
		return errors.NewValidationError("rkey", err.Error())
	}
	mapping.ATURI = fmt.Sprintf("at://%s/%s/%s", did, collection, rkey)
	return nil
}

// rowScanner covers *sql.Row and *sql.Rows.
type rowScanner interface {
	Scan(destinations ...any) error
}

func scanAPObject(row rowScanner) (*APObjectMapping, error) {
	var mapping APObjectMapping
	var origin string
	var authorDID, communityDID, threadRootATURI, parentATURI sql.NullString
	err := row.Scan(
		&mapping.ID, &mapping.APID, &mapping.APType, &mapping.OriginInstance,
		&origin, &mapping.DID, &authorDID, &communityDID, &threadRootATURI, &parentATURI,
		&mapping.Collection, &mapping.RKey, &mapping.ATURI, &mapping.CID,
		&mapping.PublishedAt, &mapping.IndexedAt, &mapping.DeletedAt,
	)
	if err != nil {
		return nil, err
	}
	mapping.Origin = Origin(origin)
	mapping.AuthorDID = authorDID.String
	mapping.CommunityDID = communityDID.String
	mapping.ThreadRootATURI = threadRootATURI.String
	mapping.ParentATURI = parentATURI.String
	return &mapping, nil
}

// nullIfEmpty maps "" to SQL NULL for optional text columns.
func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// uniqueViolation reports whether err is a postgres unique constraint
// violation (SQLSTATE 23505) and, if so, which named constraint fired.
// Callers map known constraint names to precise conflict errors and let
// unknown ones fall through as wrapped internal errors.
func uniqueViolation(err error) (constraint string, ok bool) {
	var pqError *pq.Error
	if stderrors.As(err, &pqError) && pqError.Code == "23505" {
		return pqError.Constraint, true
	}
	return "", false
}
