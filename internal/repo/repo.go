// Package repo maintains a real, signed atproto repository (Merkle Search
// Tree + commit chain) per bridged DID, persisted in postgres. It is the Go
// port of arroba's virtual-PDS job, built on indigo's atproto/repo and
// atproto/repo/mst primitives: every write produces a properly signed v3
// commit with a monotonically increasing rev TID, stores the new blocks,
// and appends a firehose event in the same transaction (task 04 serves
// those events over com.atproto.sync.subscribeRepos).
package repo

import (
	"bytes"
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"log/slog"
	"sync"

	indigorepo "github.com/bluesky-social/indigo/atproto/repo"
	"github.com/bluesky-social/indigo/atproto/repo/mst"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"

	blockformat "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"

	"tidepool/internal/blobstore"
	"tidepool/internal/blobwithhold"
	"tidepool/internal/errors"
)

// ErrPreconditionFailed is returned by PutRecordCAS when the record currently
// at the target path does not match the caller's expected previous CID — an
// optimistic-concurrency mismatch. It is the signal for the caller's
// read-modify-write retry: re-read the current record, re-derive the write, and
// try again. It exists because the vote-stats and carry-forward paths read the
// record OUTSIDE the commit serialization (per-DID mutex + global advisory
// lock); the precondition, checked INSIDE it, turns that stale read into a
// harmless retry instead of a silent lost update or resurrection.
var ErrPreconditionFailed = stderrors.New("repo: record precondition failed")

// casPrecondition, when non-nil, requires the record currently at the write
// path to match expectCID before the commit proceeds. expectCID == "" means
// the record must NOT currently exist (a guarded create). A nil precondition
// disables the check entirely (the ordinary PutRecord/DeleteRecord path).
type casPrecondition struct {
	expectCID string
}

// KeyUse says what a signing key is being requested for, so key custody
// can apply consent policy per operation kind: tombstoned (consent-revoked)
// actors are frozen for new writes but their records must remain deletable.
type KeyUse int

const (
	// KeyUseWrite covers record creates and updates.
	KeyUseWrite KeyUse = iota
	// KeyUseDelete covers record deletions — including scrubbing a
	// tombstoned actor's records, which must always be possible (that IS
	// the intent of consent revocation).
	KeyUseDelete
)

// SigningKeys resolves the commit-signing key for a bridged DID.
// identity.ActorKeys implements it: tombstoned actors' keys are never
// released for KeyUseWrite (errors.IsTombstoned), which is what freezes
// their repos, but KeyUseDelete still releases the key so task 05's
// Delete(Actor) → scrub-records flow works after a consent flip.
type SigningKeys interface {
	SigningKey(ctx context.Context, did string, use KeyUse) (atcrypto.PrivateKey, error)
}

// commitAdvisoryLockKey is the postgres advisory-lock key every commit
// transaction takes (pg_advisory_xact_lock) before reading repo_state. It
// is ONE GLOBAL lock — not per-DID — on purpose, buying two guarantees:
//
//  1. Genesis safety across processes: SELECT ... FOR UPDATE on a missing
//     repo_state row locks nothing, so without this two processes could
//     both build a genesis commit for the same DID and the head upsert
//     would silently overwrite one of them.
//  2. Firehose cursor safety: firehose_events.seq (bigserial) is assigned
//     at INSERT time, but rows become visible in transaction-commit order.
//     Serializing all commits makes seq order equal commit-visibility
//     order, so a task-04 tailer doing `WHERE seq > cursor` can never
//     permanently skip an event.
//
// Globally serializing commits is acceptable at bridge write volume
// (PLAN.md: one deployment, full control of emission order). The per-DID
// mutex and the repo_state row lock are kept as fast-path/backstop.
//
// This key MUST stay distinct from internal/testutil's per-package test
// lock key (0x7469646570, session-scoped, held for a whole test binary) —
// sharing it would deadlock every commit made from tests.
const commitAdvisoryLockKey int64 = 0x7469646570636d // "tidep"+"cm" (commit)

// Manager owns all bridged repos. Writes take a per-DID in-process mutex
// (local fairness), then a global advisory transaction lock
// (commitAdvisoryLockKey) that serializes every commit across processes —
// that lock, not the repo_state row lock, is what makes genesis commits
// race-free and firehose seq order match commit-visibility order. The row
// lock (SELECT ... FOR UPDATE) is kept as a backstop.
type Manager struct {
	db     *sql.DB
	keys   SigningKeys
	logger *slog.Logger

	mu sync.Mutex
	// locks is never evicted: it is bounded by the number of bridged
	// actors, and a stale mutex per DID is 8 bytes of pointer.
	locks map[string]*sync.Mutex

	// treeCache holds decoded MST trees per DID so the common commit path
	// skips the O(repo size) full-tree reload (one SELECT per node). Only
	// the write path touches it, and only under the per-DID lock — see
	// treecache.go for the coherence model.
	treeCache *mstTreeCache

	// withholds answers "may (DID, CID) be stored or served" for the blob
	// paths, over the same database.
	withholds *blobwithhold.Store

	// blobStore holds blob bytes; blobstore.NewPostgres(db) unless
	// WithBlobStore set another.
	blobStore blobstore.Store
}

// Option customizes a Manager at construction. Options are additive; the
// zero-option NewManager keeps the previous behavior with a default-sized MST
// tree cache.
type Option func(*Manager)

// WithTreeCacheSize sets the maximum number of per-DID MST trees held in
// memory (LRU eviction beyond it). Passing n <= 0 disables the cache
// entirely (correct, just unoptimized). Only OMITTING the option uses
// DefaultTreeCacheSize — there is no in-band "default" value.
func WithTreeCacheSize(n int) Option {
	return func(m *Manager) { m.treeCache = newTreeCache(n) }
}

// WithBlobStore sets the byte store blob bytes go through, in place of the
// default blobstore.NewPostgres over the Manager's database.
func WithBlobStore(store blobstore.Store) Option {
	return func(m *Manager) { m.blobStore = store }
}

// NewManager builds the repo manager. db and keys must be non-nil; a nil
// logger falls back to slog.Default(). Without options it uses an MST tree
// cache of DefaultTreeCacheSize entries.
func NewManager(db *sql.DB, keys SigningKeys, logger *slog.Logger, opts ...Option) (*Manager, error) {
	if db == nil {
		return nil, errors.NewValidationError("db", "must not be nil")
	}
	if keys == nil {
		return nil, errors.NewValidationError("keys", "must not be nil")
	}
	if logger == nil {
		logger = slog.Default()
	}
	m := &Manager{
		db:        db,
		keys:      keys,
		logger:    logger,
		locks:     make(map[string]*sync.Mutex),
		treeCache: newTreeCache(DefaultTreeCacheSize),
		blobStore: blobstore.NewPostgres(db),
	}
	for _, opt := range opts {
		opt(m)
	}
	m.withholds = blobwithhold.NewStore(db, m.blobStore)
	return m, nil
}

// CommitResult reports what a successful PutRecord/DeleteRecord did.
// Tasks 04/05 consume it to build subscribeRepos frames and ap_objects
// mappings without re-querying.
type CommitResult struct {
	// RecordCID is the CID of the written record; empty for deletes.
	RecordCID string
	// CommitCID is the signed commit block's CID — the repo head after
	// this write (for a NoOp re-put, the pre-existing head).
	CommitCID string
	// Rev is the commit's rev TID (the pre-existing rev on NoOp).
	Rev string
	// Seq is the firehose_events cursor assigned to this commit's event.
	// Zero on NoOp: no event was emitted.
	Seq int64
	// NoOp marks the idempotent re-put path: the identical record already
	// existed, so no new commit or firehose event was produced.
	NoOp bool
}

// TxSideEffect runs INSIDE the commit transaction, after the record write
// and its firehose event but before COMMIT — the seam that makes "record +
// its bookkeeping row" atomic (the materializer's ap_objects mapping rides
// here). An error rolls the whole commit back, record included. The hook
// also runs on the idempotent NoOp path (res.NoOp == true, Seq == 0), so
// bookkeeping refreshes even when no new commit is produced. Keep hooks
// fast: the global commit advisory lock is held while they run.
type TxSideEffect func(ctx context.Context, tx *sql.Tx, res *CommitResult) error

// PutRecord creates or updates a record and commits the change. The first
// write to a DID creates its repo (genesis commit). Re-putting an identical
// record is an idempotent no-op: no new commit or firehose event is
// emitted, and the result carries NoOp with the existing CID, head, and rev
// (deterministic rkeys make re-ingestion hit this path on purpose).
func (m *Manager) PutRecord(ctx context.Context, did, collection, rkey string, record map[string]any) (*CommitResult, error) {
	return m.PutRecordTx(ctx, did, collection, rkey, record, nil)
}

// PutRecordTx is PutRecord with a side effect executed inside the commit
// transaction (see TxSideEffect). A nil sideEffect is exactly PutRecord.
func (m *Manager) PutRecordTx(ctx context.Context, did, collection, rkey string, record map[string]any, sideEffect TxSideEffect) (*CommitResult, error) {
	return m.putRecord(ctx, did, collection, rkey, record, nil, sideEffect)
}

// PutRecordCAS is PutRecordTx with an optimistic-concurrency precondition: the
// record currently at (did, collection, rkey) must have CID expectedPrevCID
// before the write commits — the empty string requiring the record to NOT
// currently exist. On mismatch it returns ErrPreconditionFailed WITHOUT
// committing (the side effect never runs), so a caller whose read happened
// outside the commit serialization can re-read and retry. The precondition is
// evaluated under the same per-DID mutex and global advisory lock the commit
// takes, so it cannot itself race a concurrent commit to the same record.
func (m *Manager) PutRecordCAS(ctx context.Context, did, collection, rkey string, record map[string]any, expectedPrevCID string, sideEffect TxSideEffect) (*CommitResult, error) {
	return m.putRecord(ctx, did, collection, rkey, record, &casPrecondition{expectCID: expectedPrevCID}, sideEffect)
}

func (m *Manager) putRecord(ctx context.Context, did, collection, rkey string, record map[string]any, pre *casPrecondition, sideEffect TxSideEffect) (*CommitResult, error) {
	c, recordBytes, err := encodeRecord(record)
	if err != nil {
		return nil, err
	}
	return m.commitWrite(ctx, did, collection, rkey, &c, recordBytes, pre, sideEffect)
}

// RecordOp is one record mutation in a multi-op commit. Action OpActionDelete
// removes the record; any other action is a put of Record.
//
// CREATE AND UPDATE ARE NOT DISTINGUISHED. Both upsert, and the action that
// reaches the firehose is derived from the MST — whether a value was already
// at that path — not from what the caller wrote here. A caller wanting a
// GUARDED create asks for it with ExpectPrevCID pointing at "", which requires
// the record to be absent at commit time; spelling the Action "create" asserts
// nothing.
//
// ExpectPrevCID is an optional per-op CAS precondition (nil = none; a pointer
// to "" requires the record to not currently exist), mirroring putRecord's
// internal casPrecondition.
type RecordOp struct {
	Action        OpAction
	Collection    string
	RKey          string
	Record        map[string]any
	ExpectPrevCID *string
}

// ApplyOps commits several record ops on ONE repo in ONE commit — the
// primitive a moderation transition needs. Deleting an acceptance and writing
// a removal as two commits puts a window on the firehose where a consumer sees
// the post as neither accepted nor removed; one commit has no such window.
//
// It is commitWrite's discipline generalized, not a second implementation:
// same per-DID mutex and global advisory lock, same repo_state FOR UPDATE,
// same tree cache, same signed-commit tail (finalizeCommit). Where it
// deliberately DIFFERS from the single-op path:
//
//   - A delete of a record that is not there is INERT, not an error. These
//     batches are re-run by heal flows, and the second run necessarily finds
//     the delete already applied; erroring would abort the batch and stop the
//     ops beside it from healing. DeleteRecord keeps its NotFound because a
//     caller asking to delete one specific record wants to hear that.
//   - Key use is decided by the BATCH, not per op: any put makes the whole
//     batch a write. A batch that asked for KeyUseDelete because it happens to
//     contain a delete would smuggle a put past a tombstoned actor's consent
//     gate.
//
// Every put is validated and encoded BEFORE the MST is touched, so the common
// rejection costs no commit work; anything that fails later rolls back with
// the transaction, leaving neither a record change nor a firehose event.
func (m *Manager) ApplyOps(ctx context.Context, did string, ops []RecordOp) (*CommitResult, error) {
	return m.ApplyOpsTx(ctx, did, ops, nil)
}

// ApplyOpsTx is ApplyOps with a side effect executed inside the commit
// transaction (see TxSideEffect). The side effect runs on BOTH the committed
// branch (after the ops write, before COMMIT) AND the all-inert NoOp branch
// (every op turned out to change nothing, so there is no new commit — but the
// side effect must still run and be made durable, because it carries the
// at-least-once outbound enqueue a redelivery has to re-fire). A nil sideEffect
// is exactly ApplyOps.
func (m *Manager) ApplyOpsTx(ctx context.Context, did string, ops []RecordOp, sideEffect TxSideEffect) (*CommitResult, error) {
	if len(ops) == 0 {
		return nil, errors.NewValidationError("ops", "must not be empty")
	}

	prepared := make([]preparedOp, 0, len(ops))
	seen := make(map[string]struct{}, len(ops))
	var parsedDID syntax.DID
	use := KeyUseDelete
	for _, op := range ops {
		path, parsed, err := validatePath(did, op.Collection, op.RKey)
		if err != nil {
			return nil, err
		}
		// Two ops on ONE record in ONE commit is a caller bug, not a
		// composition. The MST would keep only the last write, the firehose op
		// list would disagree with the diff about how many things happened, and
		// the ops are applied in slice order — so which one survived would be
		// decided by argument order rather than by anything the caller meant.
		// Refused at validation, before any of it can reach the tree.
		if _, dup := seen[path]; dup {
			return nil, errors.NewValidationError("ops",
				fmt.Sprintf("path %s appears more than once in one batch", path))
		}
		seen[path] = struct{}{}
		parsedDID = parsed
		next := preparedOp{path: path, expectPrevCID: op.ExpectPrevCID}
		if op.Action != OpActionDelete {
			// Same gate PutRecord applies, run here so a malformed record in
			// op 5 cannot be discovered halfway through mutating the tree.
			c, recordBytes, err := encodeRecord(op.Record)
			if err != nil {
				return nil, fmt.Errorf("repo: op %s: %w", path, err)
			}
			next.newCID, next.bytes = &c, recordBytes
			use = KeyUseWrite
		}
		prepared = append(prepared, next)
	}

	lock := m.lockFor(did)
	lock.Lock()
	defer lock.Unlock()

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("repo: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx,
		`SELECT pg_advisory_xact_lock($1)`, commitAdvisoryLockKey); err != nil {
		return nil, fmt.Errorf("repo: take commit advisory lock: %w", err)
	}

	// The consent gate; see commitWrite for the residual TOCTOU this narrows.
	signingKey, err := m.keys.SigningKey(ctx, did, use)
	if err != nil {
		return nil, err
	}

	state, err := readRepoState(ctx, tx, did, true)
	if err != nil && !errors.IsNotFound(err) {
		return nil, err
	}

	var tree *mst.Tree
	var prevRev string
	var prevData *cid.Cid
	if state == nil {
		if use == KeyUseDelete {
			// Nothing exists and nothing is being written: every op is a
			// delete against a repo with no records, so the whole batch is
			// inert. Genesis is reserved for commits that put something.
			res := &CommitResult{NoOp: true}
			if sideEffect != nil {
				// The at-least-once side effect (the outbound enqueue) still runs
				// and must be made durable even though no repo commit happened —
				// a retraction whose community repo was never created must still
				// enqueue its Delete{Page}. Mirrors the len(emitted)==0 branch.
				if err := sideEffect(ctx, tx, res); err != nil {
					return nil, err
				}
				if err := tx.Commit(); err != nil {
					return nil, fmt.Errorf("repo: commit genesis-delete side effect for %s: %w", did, err)
				}
			}
			return res, nil
		}
		empty := mst.NewEmptyTree()
		tree = &empty
	} else {
		prevRev = state.rev
		if cached, root, ok := m.treeCache.take(did, state.headCID); ok {
			tree = cached
			headData := root
			prevData = &headData
		} else {
			var headData cid.Cid
			tree, headData, err = loadTree(ctx, tx, did, state.headCID)
			if err != nil {
				return nil, err
			}
			prevData = &headData
		}
	}

	// One tree, mutated by every op in turn, so the batch produces a single
	// MST diff and a single commit.
	var emitted []Op
	var records []pendingRecord
	for _, op := range prepared {
		applied, err := indigorepo.ApplyOp(tree, op.path, op.newCID)
		if err != nil {
			return nil, fmt.Errorf("repo: apply op %s: %w", op.path, err)
		}
		// Preconditions are checked even for ops that turn out inert: a caller
		// asserting what the record was is asserting it either way.
		if op.expectPrevCID != nil {
			var current string
			if applied.Prev != nil {
				current = applied.Prev.String()
			}
			if current != *op.expectPrevCID {
				return nil, fmt.Errorf("repo: precondition for %s/%s: expected prev cid %q, have %q: %w",
					did, op.path, *op.expectPrevCID, current, ErrPreconditionFailed)
			}
		}
		switch {
		case op.newCID == nil && applied.Prev == nil:
			continue // tolerated missing delete: nothing happened, report nothing
		case op.newCID != nil && applied.Prev != nil && applied.Prev.Equals(*op.newCID):
			continue // byte-identical re-put
		}
		emitted = append(emitted, opFromIndigoOp(applied))
		if op.newCID != nil {
			records = append(records, pendingRecord{cid: *op.newCID, bytes: op.bytes})
		}
	}

	if len(emitted) == 0 {
		// Every op was inert, so there is nothing to commit and nothing to put
		// on the firehose: redelivery of an already-applied batch must not
		// churn the repo. The transaction rolls back having written nothing.
		//
		// state is non-nil here, and not by luck: a nil state means the repo
		// does not exist, which the genesis branch above already returned from
		// unless the batch contains a put — and a put against an empty tree
		// always emits (it has no prior value to be identical to). So reaching
		// this line with every op inert implies the repo existed.
		res := &CommitResult{CommitCID: state.headCID, Rev: prevRev, NoOp: true}
		if prevData != nil {
			// The tree is untouched by inert ops, so it still represents this
			// head exactly and can go back in the cache.
			m.cacheTree(did, state.headCID, *prevData, tree)
		}
		if sideEffect != nil {
			// The side effect (the at-least-once outbound enqueue) still runs
			// and must still be durable, so this — otherwise write-free —
			// transaction commits even though no repo commit happened. A
			// redelivery whose acceptance record is byte-identical must re-fire
			// the enqueue; dedupe is the peer's job. The head is unchanged
			// whatever the side effect does, so the cacheTree above stays valid.
			if err := sideEffect(ctx, tx, res); err != nil {
				return nil, err
			}
			if err := tx.Commit(); err != nil {
				return nil, fmt.Errorf("repo: commit no-op side effect for %s: %w", did, err)
			}
		}
		return res, nil
	}

	res, newRoot, err := m.finalizeCommit(ctx, tx, did, parsedDID, signingKey,
		tree, prevRev, prevData, records, emitted)
	if err != nil {
		return nil, err
	}
	if sideEffect != nil {
		// Inside the transaction, after the ops write and before COMMIT: a
		// failing side effect rolls the record ops back too — the acceptance
		// commit and the outbound enqueue land together or not at all.
		if err := sideEffect(ctx, tx, res); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("repo: commit tx for %s: %w", did, err)
	}
	m.cacheTree(did, res.CommitCID, newRoot, tree)

	m.logger.Debug("repo batch commit",
		"did", did, "rev", res.Rev, "commit", res.CommitCID, "ops", len(emitted), "seq", res.Seq)
	return res, nil
}

// preparedOp is one RecordOp validated and encoded ahead of the commit locks.
type preparedOp struct {
	path          string
	newCID        *cid.Cid // nil for a delete
	bytes         []byte
	expectPrevCID *string
}

// DeleteRecord removes a record and commits the change. A missing record —
// or a repo that does not exist yet — is an error satisfying
// errors.IsNotFound. The result's RecordCID is empty.
func (m *Manager) DeleteRecord(ctx context.Context, did, collection, rkey string) (*CommitResult, error) {
	return m.commitWrite(ctx, did, collection, rkey, nil, nil, nil, nil)
}

// DB is the database the manager commits to, for stores whose rows are
// written in its commits' transactions.
func (m *Manager) DB() *sql.DB {
	return m.db
}

// GetRecord reads the current version of a record. Missing repo or record
// is an error satisfying errors.IsNotFound. The lookup walks the MST
// root-to-leaf (mstPathToRecord, shared with GetRecordProof) instead of
// materializing the whole tree: GetRecord backs the public repo.getRecord
// endpoint, where collection/rkey are attacker-chosen — an eager full-tree
// load would hand an unauthenticated caller a full-repo read (and a
// whole-tree allocation) per request.
func (m *Manager) GetRecord(ctx context.Context, did, collection, rkey string) (record map[string]any, recordCID string, err error) {
	path, _, err := validatePath(did, collection, rkey)
	if err != nil {
		return nil, "", err
	}

	// This tx runs REPEATABLE READ: one snapshot frozen at the first read
	// below, so head and every block reachable from it come from a single
	// consistent point in time. Blocks are content-addressed and append-only,
	// so once the head is read every block it references is present — and the
	// snapshot makes that hold even against a concurrent blocks GC: a GC
	// DELETE that commits after this snapshot is invisible here, and a GC that
	// committed before it only removed blocks unreachable from a head at or
	// after this snapshot's head (see GCBlocks). Either way the walk sees a
	// complete tree.
	return readRecordSnapshot(ctx, m.db, did, path)
}

// readRecordSnapshot is GetRecord's read: one REPEATABLE READ, read-only
// transaction for the whole root-to-leaf walk.
func readRecordSnapshot(ctx context.Context, db *sql.DB, did, path string) (map[string]any, string, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, "", fmt.Errorf("repo: begin read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	return getRecordIn(ctx, tx, did, path)
}

// RecordReader reads committed records with GetRecord's snapshot and errors,
// for a caller that never commits and so holds no signing keys.
type RecordReader struct {
	db *sql.DB
}

// NewRecordReader returns a RecordReader over db.
func NewRecordReader(db *sql.DB) RecordReader {
	return RecordReader{db: db}
}

// GetRecord is Manager.GetRecord.
func (r RecordReader) GetRecord(ctx context.Context, did, collection, rkey string) (record map[string]any, recordCID string, err error) {
	path, _, err := validatePath(did, collection, rkey)
	if err != nil {
		return nil, "", err
	}
	return readRecordSnapshot(ctx, r.db, did, path)
}

// GetRecordTx reads the current version of a record in the caller's
// transaction, with GetRecord's root-to-leaf walk and errors. A commit side
// effect uses it: the commit holds the global commit lock, so the read sees
// every commit before it and none can land until it commits.
func (m *Manager) GetRecordTx(ctx context.Context, tx *sql.Tx, did, collection, rkey string) (record map[string]any, recordCID string, err error) {
	path, _, err := validatePath(did, collection, rkey)
	if err != nil {
		return nil, "", err
	}
	return getRecordIn(ctx, tx, did, path)
}

// WithCommitLock runs fn in a transaction that holds did's per-DID mutex and
// the global commit advisory lock, then commits fn's writes. It makes no repo
// commit and asks for no signing key, so it serves a reader that must see
// every earlier commit and keep later ones out while it writes rows outside
// the repo (with GetRecordTx for the reads). An error from fn rolls back.
func (m *Manager) WithCommitLock(ctx context.Context, did string, fn func(ctx context.Context, tx *sql.Tx) error) error {
	lock := m.lockFor(did)
	lock.Lock()
	defer lock.Unlock()

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("repo: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, commitAdvisoryLockKey); err != nil {
		return fmt.Errorf("repo: take commit advisory lock: %w", err)
	}
	if err := fn(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("repo: commit locked transaction for %s: %w", did, err)
	}
	return nil
}

// LockCommitsTx takes the global commit lock (commitAdvisoryLockKey) in the
// caller's transaction, held until it ends. It is WithCommitLock for a
// transaction the caller already owns: reads in tx after it (GetRecordTx)
// see every earlier commit, and no commit lands until tx ends.
func LockCommitsTx(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, commitAdvisoryLockKey); err != nil {
		return fmt.Errorf("repo: take commit advisory lock: %w", err)
	}
	return nil
}

// getRecordIn walks did's current tree to the record at path, reading in tx.
func getRecordIn(ctx context.Context, tx *sql.Tx, did, path string) (map[string]any, string, error) {
	state, err := readRepoState(ctx, tx, did, false)
	if err != nil {
		return nil, "", err
	}
	src := &txBlockSource{tx: tx, did: did}
	_, commit, err := readHeadCommit(ctx, src, did, state.headCID)
	if err != nil {
		return nil, "", err
	}
	_, valCID, err := mstPathToRecord(ctx, src, commit.Data, did, path)
	if err != nil {
		return nil, "", err
	}
	blk, err := src.Get(ctx, valCID)
	if err != nil {
		return nil, "", fmt.Errorf("repo: read record block %s: %w", valCID, err)
	}
	record, err := atdata.UnmarshalCBOR(blk.RawData())
	if err != nil {
		return nil, "", fmt.Errorf("repo: decode record %s: %w", valCID, err)
	}
	return record, valCID.String(), nil
}

// Head returns the current head commit CID and rev for a DID. A repo that
// has never committed satisfies errors.IsNotFound.
func (m *Manager) Head(ctx context.Context, did string) (headCID string, rev string, err error) {
	state, err := m.readState(ctx, did)
	if err != nil {
		return "", "", err
	}
	return state.headCID, state.rev, nil
}

type repoState struct {
	headCID string
	rev     string
}

func (m *Manager) readState(ctx context.Context, did string) (*repoState, error) {
	var st repoState
	err := m.db.QueryRowContext(ctx,
		`SELECT head_cid, rev FROM repo_state WHERE did = $1`, did).Scan(&st.headCID, &st.rev)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil, errors.NewNotFoundError("repo", did)
	}
	if err != nil {
		return nil, fmt.Errorf("repo: read repo_state for %s: %w", did, err)
	}
	return &st, nil
}

// commitWrite is the single write path: PutRecord passes the new record CID
// and bytes, DeleteRecord passes nil. It serializes on the per-DID mutex
// and the global commit advisory lock, applies the mutation to the MST,
// signs a new commit, and persists blocks, head, and the firehose event in
// one transaction.
func (m *Manager) commitWrite(ctx context.Context, did, collection, rkey string, newCID *cid.Cid, recordBytes []byte, pre *casPrecondition, sideEffect TxSideEffect) (*CommitResult, error) {
	path, parsedDID, err := validatePath(did, collection, rkey)
	if err != nil {
		return nil, err
	}
	use := KeyUseWrite
	if newCID == nil {
		use = KeyUseDelete
	}

	lock := m.lockFor(did)
	lock.Lock()
	defer lock.Unlock()

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("repo: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Global commit serialization; see commitAdvisoryLockKey. Released
	// automatically when the transaction commits or rolls back.
	if _, err := tx.ExecContext(ctx,
		`SELECT pg_advisory_xact_lock($1)`, commitAdvisoryLockKey); err != nil {
		return nil, fmt.Errorf("repo: take commit advisory lock: %w", err)
	}

	// The signing-key fetch is also the consent gate: tombstoned actors get
	// no key for writes (their repos are frozen), while deletes still get
	// one (scrubbing must survive a consent flip). It runs with the locks
	// held to narrow the TOCTOU against a concurrent consent change — but a
	// flip racing an in-flight commit still has a residual one-commit
	// window, because the consent row is read outside this transaction.
	// Full elimination needs the consent read inside the same tx (deferred).
	signingKey, err := m.keys.SigningKey(ctx, did, use)
	if err != nil {
		return nil, err
	}

	state, err := readRepoState(ctx, tx, did, true)
	if err != nil && !errors.IsNotFound(err) {
		return nil, err
	}

	var tree *mst.Tree
	var prevRev string
	var prevData *cid.Cid // MST root before this commit (firehose prevData)
	if state == nil {
		if newCID == nil {
			return nil, errors.NewNotFoundError("record", fmt.Sprintf("at://%s/%s", did, path))
		}
		empty := mst.NewEmptyTree()
		tree = &empty
	} else {
		prevRev = state.rev
		// Fast path: reuse the in-memory tree for this head if it is cached.
		// take() detaches the entry; it is re-cached only under a
		// durably-committed head (the successful-commit and NoOp paths below),
		// so a commit that errors or rolls back leaves no cached tree and the
		// next commit reloads a correct one from postgres.
		if cached, root, ok := m.treeCache.take(did, state.headCID); ok {
			tree = cached
			headData := root
			prevData = &headData
		} else {
			var headData cid.Cid
			tree, headData, err = loadTree(ctx, tx, did, state.headCID)
			if err != nil {
				return nil, err
			}
			prevData = &headData
		}
	}

	// Note: indigo's mst.Tree.Remove returns (nil, nil) for a missing key —
	// NOT an error — so any ApplyOp error here is real corruption
	// (mst.ErrPartialTree etc.) and must surface as an internal error.
	// Missing-record deletes are detected by op.Prev == nil below.
	op, err := indigorepo.ApplyOp(tree, path, newCID)
	if err != nil {
		return nil, fmt.Errorf("repo: apply op %s: %w", path, err)
	}
	if newCID == nil && op.Prev == nil {
		return nil, errors.NewNotFoundError("record", fmt.Sprintf("at://%s/%s", did, path))
	}

	// Optimistic-concurrency precondition (see casPrecondition): the record
	// that was at this path before this op (op.Prev) must match what the caller
	// based its read-modify-write on. Checked here, under the commit locks, so a
	// stale read outside them cannot revert a concurrent edit, drop a
	// just-committed stamp, or resurrect a deleted record. op.Prev == nil means
	// no record is present (deleted or never existed); expectCID "" is the
	// caller asserting exactly that.
	if pre != nil {
		var current string
		if op.Prev != nil {
			current = op.Prev.String()
		}
		if current != pre.expectCID {
			return nil, fmt.Errorf("repo: precondition for %s/%s: expected prev cid %q, have %q: %w",
				did, path, pre.expectCID, current, ErrPreconditionFailed)
		}
	}

	if newCID != nil && op.Prev != nil && op.Prev.Equals(*newCID) {
		// Identical re-put: idempotent no-op, keep the existing commit.
		// op.Prev != nil implies the repo exists, so state is non-nil here.
		res := &CommitResult{
			RecordCID: newCID.String(),
			CommitCID: state.headCID,
			Rev:       prevRev,
			NoOp:      true,
		}
		// Re-cache the (unmodified) tree under the unchanged head: an
		// identical re-put is an indigo no-op that leaves the tree untouched,
		// so it still exactly represents state.headCID / *prevData. The
		// repo_state head is unchanged whatever the side-effect tx does, so
		// caching here is valid even if the write-free commit below fails.
		if prevData != nil {
			m.cacheTree(did, state.headCID, *prevData, tree)
		}
		if sideEffect != nil {
			// The side effect still runs (bookkeeping refresh) and must still
			// be durable, so the — otherwise write-free — transaction commits.
			if err := sideEffect(ctx, tx, res); err != nil {
				return nil, err
			}
			if err := tx.Commit(); err != nil {
				return nil, fmt.Errorf("repo: commit no-op side effect for %s: %w", did, err)
			}
		}
		return res, nil
	}

	var records []pendingRecord
	if newCID != nil {
		records = append(records, pendingRecord{cid: *newCID, bytes: recordBytes})
	}
	res, newRoot, err := m.finalizeCommit(ctx, tx, did, parsedDID, signingKey,
		tree, prevRev, prevData, records, []Op{opFromIndigoOp(op)})
	if err != nil {
		return nil, err
	}
	if newCID != nil {
		res.RecordCID = newCID.String()
	}
	if sideEffect != nil {
		// Inside the transaction: a failing side effect rolls the record
		// write back too — record and bookkeeping land together or not at
		// all.
		if err := sideEffect(ctx, tx, res); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("repo: commit tx for %s: %w", did, err)
	}

	// The commit is durable: the mutated tree now exactly represents the new
	// head, so cache it for the next commit (skips a full-tree reload). Cached
	// only after a successful Commit — never for a rolled-back write.
	m.cacheTree(did, res.CommitCID, newRoot, tree)

	m.logger.Debug("repo commit",
		"did", did, "rev", res.Rev, "commit", res.CommitCID, "path", path, "seq", res.Seq)
	return res, nil
}

// pendingRecord is a record block a commit is about to introduce.
type pendingRecord struct {
	cid   cid.Cid
	bytes []byte
}

// finalizeCommit is the shared tail of every commit path: turn a mutated tree
// into a signed commit and persist blocks, head, and the firehose event in the
// caller's transaction. It is deliberately decision-free — the caller has
// already decided WHAT changed, which key use it needs, and whether anything
// changed at all — so single-op and multi-op commits produce byte-identical
// structure rather than two implementations that drift.
//
// The block ORDER is part of the contract: MST diff nodes, then record blocks,
// then the commit block, which is the order the CAR slice on the firehose
// event must carry.
func (m *Manager) finalizeCommit(ctx context.Context, tx *sql.Tx, did string, parsedDID syntax.DID,
	signingKey atcrypto.PrivateKey, tree *mst.Tree, prevRev string, prevData *cid.Cid,
	records []pendingRecord, ops []Op) (*CommitResult, cid.Cid, error) {

	newBlocks := newMemBlockstore()
	newRoot, err := tree.WriteDiffBlocks(ctx, newBlocks)
	if err != nil {
		return nil, cid.Cid{}, fmt.Errorf("repo: write MST diff: %w", err)
	}

	for _, rec := range records {
		blk, err := blockformat.NewBlockWithCid(rec.bytes, rec.cid)
		if err != nil {
			return nil, cid.Cid{}, fmt.Errorf("repo: build record block: %w", err)
		}
		if err := newBlocks.Put(ctx, blk); err != nil {
			return nil, cid.Cid{}, err
		}
	}

	rev, err := NextRev(prevRev)
	if err != nil {
		return nil, cid.Cid{}, fmt.Errorf("repo: next rev after %q for %s: %w", prevRev, did, err)
	}

	commit := indigorepo.Commit{
		DID:     parsedDID.String(),
		Version: indigorepo.ATPROTO_REPO_VERSION,
		Prev:    nil, // v3 commits carry no prev pointer; prevData rides the firehose event
		Data:    *newRoot,
		Rev:     rev.String(),
	}
	if err := commit.Sign(signingKey); err != nil {
		return nil, cid.Cid{}, fmt.Errorf("repo: sign commit for %s: %w", did, err)
	}
	var commitBuf bytes.Buffer
	if err := commit.MarshalCBOR(&commitBuf); err != nil {
		return nil, cid.Cid{}, fmt.Errorf("repo: encode commit: %w", err)
	}
	commitCID, err := cidForBlock(commitBuf.Bytes())
	if err != nil {
		return nil, cid.Cid{}, err
	}
	commitBlock, err := blockformat.NewBlockWithCid(commitBuf.Bytes(), commitCID)
	if err != nil {
		return nil, cid.Cid{}, fmt.Errorf("repo: build commit block: %w", err)
	}
	if err := newBlocks.Put(ctx, commitBlock); err != nil {
		return nil, cid.Cid{}, err
	}

	for _, blk := range newBlocks.ordered() {
		// ON CONFLICT refreshes created_at rather than DO NOTHING: blocks are
		// content-addressed so the bytes are identical, but the timestamp is
		// the GC retention floor (see gc.go). A block re-written by this commit
		// — e.g. an MST node whose CID reappears after churn — must read as
		// "written now" so the GC floor protects it even if an in-flight sweep
		// computed it as unreachable from an older head. Refreshing created_at
		// can only make GC MORE conservative, never delete a live block sooner.
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO blocks (did, cid, bytes) VALUES ($1, $2, $3)
			 ON CONFLICT (did, cid) DO UPDATE SET created_at = clock_timestamp()`,
			did, blk.Cid().String(), blk.RawData()); err != nil {
			return nil, cid.Cid{}, fmt.Errorf("repo: store block %s: %w", blk.Cid(), err)
		}
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO repo_state (did, head_cid, rev) VALUES ($1, $2, $3)
		ON CONFLICT (did) DO UPDATE SET
			head_cid = EXCLUDED.head_cid,
			rev = EXCLUDED.rev,
			updated_at = CURRENT_TIMESTAMP`,
		did, commitCID.String(), rev.String()); err != nil {
		return nil, cid.Cid{}, fmt.Errorf("repo: update repo_state for %s: %w", did, err)
	}

	if err := writeRecordBlobRefs(ctx, tx, did, records, ops); err != nil {
		return nil, cid.Cid{}, err
	}

	// The firehose event rides the same transaction: a commit either
	// appears on the stream exactly once or does not exist at all.
	seq, err := appendFirehoseEvent(ctx, tx, firehoseEvent{
		did:       did,
		commitCID: commitCID,
		prevData:  prevData,
		sinceRev:  prevRev, // empty on genesis → NULL
		rev:       rev.String(),
		ops:       ops,
		blocks:    newBlocks.ordered(),
	})
	if err != nil {
		return nil, cid.Cid{}, err
	}

	return &CommitResult{
		CommitCID: commitCID.String(),
		Rev:       rev.String(),
		Seq:       seq,
	}, *newRoot, nil
}

// cacheTree installs a decoded tree into the per-DID MST cache for reuse by the
// next commit. head/root MUST be the durably-committed head and its MST root.
// A partial tree (a block was missing at load, leaving CID stubs) is never
// cached — a later mutation would need to fault those stubs in from a store
// that is no longer available.
func (m *Manager) cacheTree(did, head string, root cid.Cid, tree *mst.Tree) {
	if tree == nil || tree.IsPartial() {
		return
	}
	m.treeCache.put(did, head, root, tree)
}

// lockFor returns the per-DID write mutex, creating it on first use.
func (m *Manager) lockFor(did string) *sync.Mutex {
	m.mu.Lock()
	defer m.mu.Unlock()
	lock, ok := m.locks[did]
	if !ok {
		lock = &sync.Mutex{}
		m.locks[did] = lock
	}
	return lock
}

// readRepoState reads the head pointer, taking the row lock when forUpdate
// (write path). The row lock is only a backstop: cross-process commit
// serialization comes from the global advisory lock (commitAdvisoryLockKey)
// — FOR UPDATE on a missing row locks nothing, so it cannot protect genesis
// commits. A repo with no commits yet satisfies errors.IsNotFound.
func readRepoState(ctx context.Context, tx *sql.Tx, did string, forUpdate bool) (*repoState, error) {
	query := `SELECT head_cid, rev FROM repo_state WHERE did = $1`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	var st repoState
	err := tx.QueryRowContext(ctx, query, did).Scan(&st.headCID, &st.rev)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil, errors.NewNotFoundError("repo", did)
	}
	if err != nil {
		return nil, fmt.Errorf("repo: read repo_state for %s: %w", did, err)
	}
	return &st, nil
}

// readHeadCommit reads and decodes a repo's signed head commit block.
func readHeadCommit(ctx context.Context, src *txBlockSource, did, headCID string) (blockformat.Block, *indigorepo.Commit, error) {
	head, err := cid.Parse(headCID)
	if err != nil {
		return nil, nil, fmt.Errorf("repo: parse head cid %q for %s: %w", headCID, did, err)
	}
	blk, err := src.Get(ctx, head)
	if err != nil {
		return nil, nil, fmt.Errorf("repo: read head commit %s for %s: %w", headCID, did, err)
	}
	var commit indigorepo.Commit
	if err := commit.UnmarshalCBOR(bytes.NewReader(blk.RawData())); err != nil {
		return nil, nil, fmt.Errorf("repo: decode head commit %s for %s: %w", headCID, did, err)
	}
	return blk, &commit, nil
}

// loadTree loads the full MST behind a head commit from the DID's blocks.
// It returns the tree and the commit's data (MST root) CID. Write-path only:
// point lookups use mstPathToRecord instead, which stays proportional to
// tree depth.
func loadTree(ctx context.Context, tx *sql.Tx, did, headCID string) (*mst.Tree, cid.Cid, error) {
	src := &txBlockSource{tx: tx, did: did}
	_, commit, err := readHeadCommit(ctx, src, did, headCID)
	if err != nil {
		return nil, cid.Undef, err
	}
	tree, err := mst.LoadTreeFromStore(ctx, src, commit.Data)
	if err != nil {
		return nil, cid.Undef, fmt.Errorf("repo: load MST for %s: %w", did, err)
	}
	return tree, commit.Data, nil
}

// validatePath validates the identifier triple and returns the MST path.
func validatePath(did, collection, rkey string) (string, syntax.DID, error) {
	parsedDID, err := syntax.ParseDID(did)
	if err != nil {
		return "", "", errors.NewValidationError("did", err.Error())
	}
	nsid, err := syntax.ParseNSID(collection)
	if err != nil {
		return "", "", errors.NewValidationError("collection", err.Error())
	}
	parsedRKey, err := syntax.ParseRecordKey(rkey)
	if err != nil {
		return "", "", errors.NewValidationError("rkey", err.Error())
	}
	return nsid.String() + "/" + parsedRKey.String(), parsedDID, nil
}

// maxRecordBytes caps one record's CBOR encoding.
const maxRecordBytes = 1 << 20

// CheckRecord reports why a write of record would be refused before any
// commit work: a missing $type, an unencodable value, or its encoded size
// (errors.IsTooLarge).
func CheckRecord(record map[string]any) error {
	_, _, err := encodeRecord(record)
	return err
}

// encodeRecord validates record and returns its CID and CBOR bytes.
func encodeRecord(record map[string]any) (cid.Cid, []byte, error) {
	if err := validateRecord(record); err != nil {
		return cid.Undef, nil, err
	}
	recordBytes, err := atdata.MarshalCBOR(record)
	if err != nil {
		return cid.Undef, nil, fmt.Errorf("repo: encode record: %w", err)
	}
	if len(recordBytes) > maxRecordBytes {
		return cid.Undef, nil, errors.NewTooLargeError("record bytes", len(recordBytes), maxRecordBytes)
	}
	c, err := cidForBlock(recordBytes)
	if err != nil {
		return cid.Undef, nil, err
	}
	return c, recordBytes, nil
}

// validateRecord applies the checks record maps must pass before encoding:
// non-nil and carrying the $type every atproto record requires. Full data
// model validation happens implicitly in atdata.MarshalCBOR.
func validateRecord(record map[string]any) error {
	if record == nil {
		return errors.NewValidationError("record", "must not be nil")
	}
	t, ok := record["$type"].(string)
	if !ok || t == "" {
		return errors.NewValidationError("record", "must carry a non-empty $type string")
	}
	return nil
}
