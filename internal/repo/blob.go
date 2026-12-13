package repo

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/ipfs/go-cid"
	"github.com/lib/pq"
	"github.com/multiformats/go-multihash"

	"tidepool/internal/blobstore"
	"tidepool/internal/blobwithhold"
	"tidepool/internal/errors"
)

// rawBlobPrefix computes atproto blob CIDs: CIDv1, raw codec, sha-256 —
// the convention every PDS uses for blob refs (unlike record/commit blocks,
// which are dag-cbor).
var rawBlobPrefix = cid.Prefix{
	Version:  1,
	Codec:    uint64(cid.Raw),
	MhType:   multihash.SHA2_256,
	MhLength: 32,
}

// BlobCID is the CID PutBlob gives data: a raw-codec, sha2-256 CIDv1.
func BlobCID(data []byte) (cid.Cid, error) {
	return rawBlobPrefix.Sum(data)
}

// PutBlob stores binary media (avatar, banner, post image) for a DID and
// returns the atdata.Blob ref to embed in a record. Blobs are
// content-addressed: re-putting identical bytes is an idempotent no-op.
// Blob writes do not create commits — the record that references the blob
// carries it onto the firehose.
//
// A (DID, CID) covered by an active blob withhold is not stored: PutBlob
// returns the computed ref together with an error satisfying
// errors.IsBlobWithheld, so a caller can keep the ref in its record while
// the bytes stay refused. The check and the insert run under the shared
// per-CID lock (blobstore.LockCID) and then the shared blob store lock
// (blobstore.Lock), so a DeleteBlobTx that lifts a withhold with the bytes,
// or an operator DeleteBytes of the CID, either waits for this store and
// deletes what it inserted, or commits first and this check sees its
// outcome.
//
// Any other failure (beginning the transaction, taking a lock, the withhold
// check, the byte store write, or the commit) stores nothing and returns an
// error satisfying errors.IsBlobStoreUnavailable. It is logged at Error with
// code blob_object_put_failed unless the caller's own context ended, which
// is the caller's outcome, not a byte store failure.
func (m *Manager) PutBlob(ctx context.Context, did, mimeType string, data []byte) (*atdata.Blob, error) {
	return m.PutRecordBlob(ctx, did, "", mimeType, data)
}

// PutRecordBlob is PutBlob for a blob of the record subjectURI
// (at://did/collection/rkey) about to be committed: the withhold check counts
// the pending record as a live reference of the CID unless it has an active
// community-removal withhold, so a community-removal withhold of another
// record does not refuse the store. A caller passes the subject only for a
// record it has found not removed. An empty subjectURI is PutBlob; any other
// must be an at-uri whose authority is did.
func (m *Manager) PutRecordBlob(ctx context.Context, did, subjectURI, mimeType string, data []byte) (*atdata.Blob, error) {
	if _, err := syntax.ParseDID(did); err != nil {
		return nil, errors.NewValidationError("did", err.Error())
	}
	if subjectURI != "" {
		subject, err := syntax.ParseATURI(subjectURI)
		if err != nil {
			return nil, errors.NewValidationError("subject_uri", err.Error())
		}
		if subject.Authority().String() != did {
			return nil, errors.NewValidationError("subject_uri", "authority "+subject.Authority().String()+" is not "+did)
		}
	}
	if mimeType == "" {
		return nil, errors.NewValidationError("mime_type", "must not be empty")
	}
	if len(data) == 0 {
		return nil, errors.NewValidationError("blob", "must not be empty")
	}
	blobCID, err := BlobCID(data)
	if err != nil {
		return nil, fmt.Errorf("repo: compute blob cid: %w", err)
	}
	ref := &atdata.Blob{
		Ref:      atdata.CIDLink(blobCID),
		MimeType: mimeType,
		Size:     int64(len(data)),
	}
	cidStr := blobCID.String()
	covered, err := m.storeBlob(ctx, did, subjectURI, cidStr, mimeType, data)
	if err != nil {
		if ctx.Err() == nil {
			m.logger.Error("blob store failed", "code", "blob_object_put_failed", "did", did, "cid", cidStr, "error", err)
		}
		return nil, fmt.Errorf("repo: store blob %s for %s: %w: %w", cidStr, did, errors.ErrBlobStoreUnavailable, err)
	}
	if covered {
		return ref, fmt.Errorf("repo: store blob %s for %s: %w", cidStr, did, errors.ErrBlobWithheld)
	}
	return ref, nil
}

// IndexBlobRefs rebuilds did's blob reference index from its current
// records, under the commit lock so no commit of did lands in between, and
// clears the record_image_sources rows of records no longer in the repo. It
// serves records committed before commits kept the index. A DID with no repo
// is a no-op.
func (m *Manager) IndexBlobRefs(ctx context.Context, did string) error {
	if _, err := syntax.ParseDID(did); err != nil {
		return errors.NewValidationError("did", err.Error())
	}
	return m.WithCommitLock(ctx, did, func(ctx context.Context, tx *sql.Tx) error {
		entries, err := listRecordsIn(ctx, tx, did)
		if errors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("repo: index blob refs of %s: %w", did, err)
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM record_blob_refs WHERE did = $1`, did); err != nil {
			return fmt.Errorf("repo: clear blob refs of %s: %w", did, err)
		}
		paths := make([]string, 0, len(entries))
		for _, entry := range entries {
			path := entry.Collection + "/" + entry.Rkey
			paths = append(paths, path)
			if err := insertRecordBlobRefs(ctx, tx, did, path, entry.Value); err != nil {
				return err
			}
		}
		// Image source rows cannot be rebuilt from the records (a record
		// does not carry its source URLs), so only those of records gone
		// from the repo are cleared.
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM record_image_sources WHERE did = $1 AND NOT (path = ANY($2))`,
			did, pq.Array(paths)); err != nil {
			return fmt.Errorf("repo: clear image sources of gone records of %s: %w", did, err)
		}
		return nil
	})
}

// storeBlob runs PutRecordBlob's transaction: the shared CID lock, the shared
// blob store lock, the withhold check (with subjectURI as the pending record,
// if any), and the byte store write. covered reports a withhold that
// refused the store (nothing written, no error).
func (m *Manager) storeBlob(ctx context.Context, did, subjectURI, cidStr, mimeType string, data []byte) (covered bool, err error) {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := blobstore.LockCID(ctx, tx, cidStr, true); err != nil {
		return false, err
	}
	if err := blobstore.Lock(ctx, tx, did, cidStr, true); err != nil {
		return false, err
	}
	covered, err = m.withholds.CoversTx(ctx, tx, did, cidStr, subjectURI)
	if err != nil {
		return false, fmt.Errorf("blob withhold check: %w", err)
	}
	if covered {
		return true, nil
	}
	if err := m.blobStore.Put(ctx, tx, did, cidStr, mimeType, data); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit: %w", err)
	}
	return false, nil
}

// DeleteBlob removes one stored blob. Missing rows are a no-op success
// (scrubs are idempotent). Task 11's Delete(Actor)/nobridge scrub uses this
// for blobs the deleted actor's records referenced — including post images
// stored under COMMUNITY DIDs, which record deletion alone never touches.
// Caveat, accepted: blobs are content-addressed, so if two different records
// in the same repo embedded byte-identical media, scrubbing one deletes the
// blob out from under the other (a missing image, not missing content) —
// tracking cross-record blob references is not worth that edge at bridge
// scale.
//
// A CID under an active operator withhold is left in place: only the
// operator's delete-bytes action deletes those bytes. The withhold check is
// part of the DELETE statement, so a withhold committed concurrently is
// never raced past.
//
// In s3 mode the delete queues the object's delete in the same statement,
// and DeleteBlob then processes that queue row; a failed object delete is
// logged and left to the sweeper, not returned.
func (m *Manager) DeleteBlob(ctx context.Context, did, cidStr string) error {
	if _, err := cid.Parse(cidStr); err != nil {
		return errors.NewValidationError("cid", err.Error())
	}
	n, err := m.blobStore.Delete(ctx, m.db, did, cidStr)
	if err != nil {
		return fmt.Errorf("repo: delete blob %s for %s: %w", cidStr, did, err)
	}
	if n > 0 {
		m.blobStore.ProcessObjectDeletes(ctx, did, cidStr)
		return nil
	}
	held, err := m.withholds.HasActiveOperator(ctx, cidStr)
	if err != nil {
		return fmt.Errorf("repo: delete blob %s for %s: %w", cidStr, did, err)
	}
	if held {
		m.logger.Info("blob under operator withhold kept on delete", "did", did, "cid", cidStr)
	}
	return nil
}

// DeleteBlobTx is DeleteBlob in the caller's transaction, for a delete that
// must commit together with other rows. gone reports whether no bytes remain
// stored under (did, cidStr) afterwards: false only when an active operator
// withhold kept them. It takes the blob store lock exclusively first, so a
// PutBlob in flight for (did, cidStr) commits its insert before the delete
// runs, and one not yet past its withhold check makes that check after tx
// commits. In s3 mode the object's delete is queued in tx and left to the
// sweeper: the exclusive lock tx holds would block processing it here.
func (m *Manager) DeleteBlobTx(ctx context.Context, tx *sql.Tx, did, cidStr string) (gone bool, err error) {
	if _, err := cid.Parse(cidStr); err != nil {
		return false, errors.NewValidationError("cid", err.Error())
	}
	if err := blobstore.Lock(ctx, tx, did, cidStr, false); err != nil {
		return false, err
	}
	if _, err := m.blobStore.Delete(ctx, tx, did, cidStr); err != nil {
		return false, fmt.Errorf("repo: delete blob %s for %s: %w", cidStr, did, err)
	}
	var kept bool
	if err := tx.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM blobs WHERE did = $1 AND cid = $2)`, did, cidStr).Scan(&kept); err != nil {
		return false, fmt.Errorf("repo: delete blob %s for %s: check kept bytes: %w", cidStr, did, err)
	}
	if kept {
		m.logger.Info("blob under operator withhold kept on delete", "did", did, "cid", cidStr)
	}
	return !kept, nil
}

// DeleteBlobsForDID removes every blob stored under a DID — the terminal
// Delete(Actor) path for the actor's own (now frozen) repo, where getBlob
// already refuses to serve and nothing can reference the bytes again. It
// returns how many rows were deleted. Blobs whose CID is under an active
// operator withhold are kept: only the operator's delete-bytes action
// deletes those bytes. In s3 mode the objects' deletes are queued and
// processed as in DeleteBlob.
func (m *Manager) DeleteBlobsForDID(ctx context.Context, did string) (int64, error) {
	if _, err := syntax.ParseDID(did); err != nil {
		return 0, errors.NewValidationError("did", err.Error())
	}
	n, err := m.blobStore.DeleteForDID(ctx, m.db, did)
	if err != nil {
		return 0, fmt.Errorf("repo: delete blobs for %s: %w", did, err)
	}
	if n > 0 {
		m.blobStore.ProcessObjectDeletes(ctx, did, "")
	}
	return n, nil
}

// GetBlob reads a stored blob by (did, cid). A missing blob is an error
// satisfying errors.IsNotFound. com.atproto.sync.getBlob serves this. A
// (DID, CID) covered by an active blob withhold answers exactly as a missing
// one. A row whose bytes are held in an object store this Manager's byte
// store cannot read is an error wrapping blobstore.ErrBytesInObjectStore
// (not NotFound), logged at Error with code blob_bytes_in_object_store.
//
// In s3 mode a missing bucket object is NotFound, unlogged, when the row was
// deleted or the blob withheld since the row read; with the row still there
// and not withheld it is an internal error logged with code
// blob_object_missing. An object whose length differs from the row's size
// is logged with code blob_object_size_mismatch, and any other failed
// object read, with the caller's context still live, with code
// blob_object_read_failed. Other byte store failures (a row read, the
// caller's context ending) are returned unlogged. None of these is NotFound.
func (m *Manager) GetBlob(ctx context.Context, did, cidStr string) (data []byte, mimeType string, err error) {
	if _, err := cid.Parse(cidStr); err != nil {
		return nil, "", errors.NewValidationError("cid", err.Error())
	}
	covered, err := m.withholds.Covers(ctx, did, cidStr)
	if err != nil {
		return nil, "", fmt.Errorf("repo: blob withhold check %s for %s: %w", cidStr, did, err)
	}
	if covered {
		return nil, "", errors.NewNotFoundError("blob", fmt.Sprintf("%s/%s", did, cidStr))
	}
	data, mimeType, err = m.blobStore.Get(ctx, did, cidStr)
	if errors.IsNotFound(err) {
		return nil, "", err
	}
	if stderrors.Is(err, blobstore.ErrBytesInObjectStore) {
		m.logger.Error("blob bytes held in the object store", "code", "blob_bytes_in_object_store", "did", did, "cid", cidStr)
		return nil, "", fmt.Errorf("repo: read blob %s for %s: %w", cidStr, did, err)
	}
	if stderrors.Is(err, blobstore.ErrObjectMissing) {
		return nil, "", m.objectMissing(ctx, did, cidStr, err)
	}
	if stderrors.Is(err, blobstore.ErrObjectSizeMismatch) {
		m.logger.Error("blob object size differs from its row", "code", "blob_object_size_mismatch", "did", did, "cid", cidStr, "error", err)
		return nil, "", fmt.Errorf("repo: read blob %s for %s: %w", cidStr, did, err)
	}
	if err != nil {
		if stderrors.Is(err, blobstore.ErrObjectReadFailed) && ctx.Err() == nil {
			m.logger.Error("blob object read failed", "code", "blob_object_read_failed", "did", did, "cid", cidStr, "error", err)
		}
		return nil, "", fmt.Errorf("repo: read blob %s for %s: %w", cidStr, did, err)
	}
	return data, mimeType, nil
}

// objectMissing classifies a bucket object missing under a blobs row that
// GetBlob read: a row deleted or a blob withheld since then is NotFound;
// otherwise the object is lost, which is logged.
func (m *Manager) objectMissing(ctx context.Context, did, cidStr string, missing error) error {
	var rowKept bool
	if err := m.db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM blobs WHERE did = $1 AND cid = $2)`, did, cidStr).Scan(&rowKept); err != nil {
		return fmt.Errorf("repo: read blob %s for %s: re-read row: %w", cidStr, did, err)
	}
	covered := false
	if rowKept {
		var err error
		if covered, err = m.withholds.Covers(ctx, did, cidStr); err != nil {
			return fmt.Errorf("repo: blob withhold check %s for %s: %w", cidStr, did, err)
		}
	}
	if !rowKept || covered {
		return errors.NewNotFoundError("blob", fmt.Sprintf("%s/%s", did, cidStr))
	}
	m.logger.Error("blob object missing", "code", "blob_object_missing", "did", did, "cid", cidStr)
	return fmt.Errorf("repo: read blob %s for %s: %w", cidStr, did, missing)
}

// writeRecordBlobRefs replaces, in the commit's transaction, the indexed blob
// references of every record path the commit's ops touch: a delete leaves the
// path with none (and clears its record_image_sources rows), and a create or update indexes the blob CIDs of the new
// record (its pending record block, matched by the op's CID).
func writeRecordBlobRefs(ctx context.Context, tx *sql.Tx, did string, records []pendingRecord, ops []Op) error {
	recordBytes := make(map[string][]byte, len(records))
	for _, rec := range records {
		recordBytes[rec.cid.String()] = rec.bytes
	}
	for _, op := range ops {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM record_blob_refs WHERE did = $1 AND path = $2`, did, op.Path); err != nil {
			return fmt.Errorf("repo: clear blob refs of %s/%s: %w", did, op.Path, err)
		}
		if op.Action == OpActionDelete {
			if _, err := tx.ExecContext(ctx,
				`DELETE FROM record_image_sources WHERE did = $1 AND path = $2`, did, op.Path); err != nil {
				return fmt.Errorf("repo: clear image sources of %s/%s: %w", did, op.Path, err)
			}
			continue
		}
		data, ok := recordBytes[op.CID]
		if !ok {
			return fmt.Errorf("repo: index blob refs of %s/%s: no pending record block %s", did, op.Path, op.CID)
		}
		value, err := atdata.UnmarshalCBOR(data)
		if err != nil {
			return fmt.Errorf("repo: index blob refs of %s/%s: decode record: %w", did, op.Path, err)
		}
		if err := insertRecordBlobRefs(ctx, tx, did, op.Path, value); err != nil {
			return err
		}
	}
	return nil
}

// insertRecordBlobRefs indexes the distinct blob CIDs of record at path.
func insertRecordBlobRefs(ctx context.Context, tx *sql.Tx, did, path string, record map[string]any) error {
	seen := map[string]bool{}
	for _, blob := range atdata.ExtractBlobs(record) {
		cidStr, err := blobwithhold.Canonicalize(cid.Cid(blob.Ref).String())
		if err != nil {
			return fmt.Errorf("repo: index blob refs of %s/%s: %w", did, path, err)
		}
		if seen[cidStr] {
			continue
		}
		seen[cidStr] = true
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO record_blob_refs (did, path, cid) VALUES ($1, $2, $3)
			ON CONFLICT DO NOTHING`, did, path, cidStr); err != nil {
			return fmt.Errorf("repo: index blob ref %s of %s/%s: %w", cidStr, did, path, err)
		}
	}
	return nil
}

// SharedRemovalBlobGap is one indexed blob reference of a live record whose
// bytes are not stored under the record's owner although no withhold covers
// them any longer: a community-removal withhold of another record of the
// owner refused the store before such withholds followed live references.
type SharedRemovalBlobGap struct {
	DID  string
	Path string // collection/rkey
	CID  string
}

// SharedRemovalBlobGaps lists the blob references (from the record blob
// reference index) with no stored bytes under their owner where an active
// community-removal withhold of another subject names (owner, CID), the
// referencing record has no active community-removal withhold of its own, and
// no operator or label withhold covers (owner, CID). They are ordered by DID,
// path and CID. The index must have been built (IndexBlobRefs) for records
// committed before commits kept it.
//
// Its withhold rule is a copy of blobwithhold's covers, and
// scripts/count-shared-removal-blob-gaps.sql is a third: the three change in
// step.
func (m *Manager) SharedRemovalBlobGaps(ctx context.Context) ([]SharedRemovalBlobGap, error) {
	rows, err := m.db.QueryContext(ctx, `
		SELECT ref.did, ref.path, ref.cid
		FROM record_blob_refs ref
		WHERE NOT EXISTS (
			SELECT 1 FROM blobs b WHERE b.did = ref.did AND b.cid = ref.cid
		)
		  AND EXISTS (
			SELECT 1 FROM blob_withholds removal
			WHERE removal.cid = ref.cid AND removal.owner_did = ref.did
			  AND removal.source = 'community-removal' AND removal.lifted_at IS NULL
			  AND removal.subject_uri <> 'at://' || ref.did || '/' || ref.path
		)
		  AND NOT EXISTS (
			SELECT 1 FROM blob_withholds own
			WHERE own.source = 'community-removal' AND own.lifted_at IS NULL
			  AND own.subject_uri = 'at://' || ref.did || '/' || ref.path
		)
		  AND NOT EXISTS (
			SELECT 1 FROM blob_withholds strict
			WHERE strict.cid = ref.cid AND strict.lifted_at IS NULL
			  AND (strict.scope = 'every-owner'
			       OR (strict.scope IN ('subject', 'owner', 'community') AND strict.owner_did = ref.did
			           AND strict.source <> 'community-removal'))
		)
		  AND NOT EXISTS (
			SELECT 1 FROM blob_withholds account
			WHERE account.cid IS NULL AND account.source = 'label' AND account.scope = 'owner'
			  AND account.owner_did = ref.did AND account.lifted_at IS NULL
		)
		ORDER BY ref.did, ref.path, ref.cid`)
	if err != nil {
		return nil, fmt.Errorf("repo: list shared removal blob gaps: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var gaps []SharedRemovalBlobGap
	for rows.Next() {
		var gap SharedRemovalBlobGap
		if err := rows.Scan(&gap.DID, &gap.Path, &gap.CID); err != nil {
			return nil, fmt.Errorf("repo: scan shared removal blob gap: %w", err)
		}
		gaps = append(gaps, gap)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("repo: list shared removal blob gaps: %w", err)
	}
	return gaps, nil
}

// BlobStored reports whether bytes of cidStr are stored under did (a blobs
// row), whatever withholds cover them.
func (m *Manager) BlobStored(ctx context.Context, did, cidStr string) (bool, error) {
	var stored bool
	if err := m.db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM blobs WHERE did = $1 AND cid = $2)`, did, cidStr).Scan(&stored); err != nil {
		return false, fmt.Errorf("repo: blob %s stored under %s: %w", cidStr, did, err)
	}
	return stored, nil
}
