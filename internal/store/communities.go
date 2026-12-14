package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/lib/pq"

	"tidepool/internal/errors"
)

type postgresCommunities struct {
	db *sql.DB
	// The ban repository is EMBEDDED, and only so that a holder of the concrete
	// communities store can be type-asserted to store.CommunityBans (see
	// ingest.NewHandler and accept.NewEngine, which both already hold one). It
	// is deliberately NOT part of the Communities interface: a ban is a
	// different table with a different key, and the follow-state readers that
	// hold Communities have no business writing exclusions.
	postgresCommunityBans
}

// NewCommunities creates the postgres-backed communities repository.
func NewCommunities(db *sql.DB) Communities {
	return &postgresCommunities{db: db, postgresCommunityBans: postgresCommunityBans{db: db}}
}

const communityColumns = `
	id, ap_group_id, did, preferred_username, instance,
	follow_state, followed_at, last_backfill_at, created_at,
	follow_requested_at, follow_attempts, follow_activity_id, follow_provenance,
	posting_restricted_to_mods, posting_moderators, manually_approves_followers,
	sensitive`

func (r *postgresCommunities) UpsertCommunity(ctx context.Context, community Community) (*Community, error) {
	if err := validateCommunity(&community); err != nil {
		return nil, err
	}

	// On conflict only preferred_username updates (display renames happen
	// upstream); did, instance, follow state, sensitive, and timestamps are
	// preserved. Sensitive is written on insert only: SetSensitive updates it
	// when a Group document is in hand.
	// The DO UPDATE's WHERE refuses identity drift (a changed DID or
	// instance for a known ap_group_id): the excluded row surfaces as "no
	// row returned" and is reported as a conflict below.
	query := `
		INSERT INTO communities (
			ap_group_id, did, preferred_username, instance, follow_state, sensitive
		) VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (ap_group_id) DO UPDATE SET
			preferred_username = EXCLUDED.preferred_username
		WHERE communities.did = EXCLUDED.did
		  AND communities.instance = EXCLUDED.instance
		RETURNING` + communityColumns

	followState := community.FollowState
	if followState == "" {
		followState = FollowStateNone
	}

	row := r.db.QueryRowContext(ctx, query,
		community.APGroupID, community.DID, community.PreferredUsername,
		community.Instance, string(followState), community.Sensitive,
	)
	stored, err := scanCommunity(row)
	if stderrors.Is(err, sql.ErrNoRows) {
		// The DO UPDATE's WHERE excluded the existing row: the caller's
		// identity fields diverge from the stored ones.
		existing, getErr := r.GetByAPGroupID(ctx, community.APGroupID)
		if getErr != nil {
			return nil, fmt.Errorf("upsert community %q: recheck after excluded update: %w", community.APGroupID, getErr)
		}
		if existing.DID != community.DID {
			return nil, errors.NewConflictError("community", "did", community.DID)
		}
		return nil, errors.NewConflictError("community", "instance", community.Instance)
	}
	if err != nil {
		// ap_group_id conflicts are absorbed by the upsert, so the only
		// expected unique violation is the did constraint.
		if constraint, ok := uniqueViolation(err); ok && constraint == "communities_did_key" {
			return nil, errors.NewConflictError("community", "did", community.DID)
		}
		return nil, fmt.Errorf("upsert community %q: %w", community.APGroupID, err)
	}
	return stored, nil
}

func (r *postgresCommunities) SetSensitive(ctx context.Context, apGroupID string, sensitive bool) error {
	result, err := r.db.ExecContext(ctx,
		`UPDATE communities SET sensitive = $2 WHERE ap_group_id = $1`, apGroupID, sensitive)
	if err != nil {
		return fmt.Errorf("set sensitive for %q: %w", apGroupID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("set sensitive for %q: rows affected: %w", apGroupID, err)
	}
	if affected == 0 {
		return errors.NewNotFoundError("community", apGroupID)
	}
	return nil
}

func (r *postgresCommunities) GetByAPGroupID(ctx context.Context, apGroupID string) (*Community, error) {
	query := `SELECT` + communityColumns + ` FROM communities WHERE ap_group_id = $1`
	community, err := scanCommunity(r.db.QueryRowContext(ctx, query, apGroupID))
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return nil, errors.NewNotFoundError("community", apGroupID)
		}
		return nil, fmt.Errorf("get community by ap_group_id %q: %w", apGroupID, err)
	}
	return community, nil
}

func (r *postgresCommunities) GetByDID(ctx context.Context, did string) (*Community, error) {
	query := `SELECT` + communityColumns + ` FROM communities WHERE did = $1`
	community, err := scanCommunity(r.db.QueryRowContext(ctx, query, did))
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return nil, errors.NewNotFoundError("community", did)
		}
		return nil, fmt.Errorf("get community by did %q: %w", did, err)
	}
	return community, nil
}

func (r *postgresCommunities) SetFollowState(ctx context.Context, apGroupID string, state FollowState) error {
	return setFollowState(ctx, r.db, apGroupID, state)
}

// SetFollowStateTx is SetFollowState inside the caller's transaction.
func SetFollowStateTx(ctx context.Context, tx *sql.Tx, apGroupID string, state FollowState) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	return setFollowState(ctx, tx, apGroupID, state)
}

func setFollowState(ctx context.Context, db execer, apGroupID string, state FollowState) error {
	if !state.Valid() {
		return errors.NewValidationError("follow_state", fmt.Sprintf("unknown state %q", state))
	}
	result, err := db.ExecContext(ctx, setFollowStateQuery+` WHERE ap_group_id = $1`, apGroupID, string(state))
	if err != nil {
		return fmt.Errorf("set follow_state for %q: %w", apGroupID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("set follow_state for %q: rows affected: %w", apGroupID, err)
	}
	if affected == 0 {
		return errors.NewNotFoundError("community", apGroupID)
	}
	return nil
}

func (r *postgresCommunities) RevertPendingFollow(ctx context.Context, apGroupID, followActivityID string) (bool, error) {
	if followActivityID == "" {
		return false, errors.NewValidationError("follow_activity_id", "must not be empty")
	}
	result, err := r.db.ExecContext(ctx, setFollowStateQuery+`
		WHERE ap_group_id = $1 AND follow_state = 'pending' AND follow_activity_id = $3`,
		apGroupID, string(FollowStateNone), followActivityID)
	if err != nil {
		return false, fmt.Errorf("revert pending follow %q of %q: %w", followActivityID, apGroupID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("revert pending follow %q of %q: rows affected: %w", followActivityID, apGroupID, err)
	}
	return affected > 0, nil
}

func (r *postgresCommunities) SetFollowPendingIf(ctx context.Context, apGroupID string, from FollowState, followActivityID string, provenance FollowProvenance) (bool, error) {
	if !from.Valid() {
		return false, errors.NewValidationError("follow_state", fmt.Sprintf("unknown state %q", from))
	}
	if !provenance.valid() || provenance == FollowProvenanceUnknown {
		return false, errors.NewValidationError("follow_provenance", fmt.Sprintf("unknown provenance %q", provenance))
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("set follow pending for %q if %q: begin: %w", apGroupID, from, err)
	}
	defer func() { _ = tx.Rollback() }()
	// The row lock orders this write with a removal, which takes the same
	// lock (LockCommunityByDIDTx) before recording itself: the removal check
	// below runs after any removal holding the row has committed.
	community, err := scanCommunity(tx.QueryRowContext(ctx,
		`SELECT`+communityColumns+` FROM communities WHERE ap_group_id = $1 FOR UPDATE`, apGroupID))
	if stderrors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("set follow pending for %q if %q: lock: %w", apGroupID, from, err)
	}
	if community.FollowState != from {
		return false, nil
	}
	var removed bool
	if err := tx.QueryRowContext(ctx,
		`SELECT `+communityRemovedCondition("$1::text"), community.DID).Scan(&removed); err != nil {
		return false, fmt.Errorf("set follow pending for %q if %q: read removal: %w", apGroupID, from, err)
	}
	if removed {
		return false, ErrCommunityRemoved
	}
	// The pending bookkeeping of setFollowStateQuery (followed_at kept,
	// follow_requested_at stamped), plus the outstanding Follow's id.
	// follow_attempts restarts at 1, the send this subscribe makes: every
	// subscribe or re-subscribe (of a rejected, gave_up or exhausted pending
	// community too) starts a fresh retry budget, exactly as a subscribe from
	// none records it. A subscribe from none, rejected or gave_up records the
	// caller's provenance (the reconciler never subscribes a rejected or
	// gave_up row, so that caller is the operator); a resend to a pending
	// community keeps the provenance of the path that followed it.
	if _, err := tx.ExecContext(ctx, `UPDATE communities
		SET follow_requested_at = CURRENT_TIMESTAMP,
		    follow_attempts = 1,
		    follow_activity_id = NULLIF($2, ''),
		    follow_state = 'pending',
		    follow_provenance = CASE
		        WHEN follow_provenance IS NULL OR $4 THEN $3
		        ELSE follow_provenance
		    END
		WHERE ap_group_id = $1`,
		apGroupID, followActivityID, string(provenance),
		from == FollowStateNone || from == FollowStateRejected || from == FollowStateGaveUp); err != nil {
		return false, fmt.Errorf("set follow pending for %q if %q: %w", apGroupID, from, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("set follow pending for %q if %q: commit: %w", apGroupID, from, err)
	}
	return true, nil
}

func (r *postgresCommunities) SetPendingFollowActivity(ctx context.Context, apGroupID, followActivityID string) (bool, error) {
	query := `UPDATE communities SET follow_activity_id = NULLIF($2, '')
		WHERE ap_group_id = $1 AND follow_state = 'pending'`
	result, err := r.db.ExecContext(ctx, query, apGroupID, followActivityID)
	if err != nil {
		return false, fmt.Errorf("set pending follow activity for %q: %w", apGroupID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("set pending follow activity for %q: rows affected: %w", apGroupID, err)
	}
	return affected > 0, nil
}

func (r *postgresCommunities) SetClaimedFollowActivity(ctx context.Context, claim *Community, followActivityID string) (bool, error) {
	if claim.FollowRequestedAt == nil {
		return false, errors.NewValidationError("follow_requested_at", "a claim always stamps it")
	}
	// The claim's follow_attempts and follow_requested_at are what its UPDATE
	// wrote; any later pending write (another claim, a re-subscribe, an
	// unsubscribe then subscribe) changes follow_requested_at, so a match on
	// both means the claim is still the latest. The id it replaces is read
	// from the row it locks, so a refund restores what this write replaced.
	query := `UPDATE communities SET follow_activity_id = NULLIF($2, '')
		FROM (SELECT id, follow_activity_id FROM communities WHERE ap_group_id = $1 FOR UPDATE) AS previous
		WHERE communities.id = previous.id AND communities.follow_state = 'pending'
		  AND communities.follow_attempts = $3 AND communities.follow_requested_at = $4
		RETURNING COALESCE(previous.follow_activity_id, '')`
	var replaced string
	err := r.db.QueryRowContext(ctx, query, claim.APGroupID, followActivityID,
		claim.FollowAttempts, *claim.FollowRequestedAt).Scan(&replaced)
	if stderrors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("set claimed follow activity for %q: %w", claim.APGroupID, err)
	}
	claim.claimedFollowWrite = &claimedFollowWrite{written: followActivityID, replaced: replaced}
	return true, nil
}

func (r *postgresCommunities) RefundClaimedFollowAttempt(ctx context.Context, claim *Community) (bool, error) {
	if claim.FollowRequestedAt == nil {
		return false, errors.NewValidationError("follow_requested_at", "a claim always stamps it")
	}
	// The same fence as SetClaimedFollowActivity: a later pending write
	// changed follow_requested_at, and its count and Follow are not this
	// claim's to give back. A claim that wrote no follow_activity_id gives
	// back only its attempt. A claim that wrote one restores the id it
	// replaced only while the row still carries what it wrote: an admin
	// re-subscribe's SetPendingFollowActivity moves neither fence column,
	// and its Follow id must stand.
	query := `UPDATE communities SET follow_attempts = follow_attempts - 1
		WHERE ap_group_id = $1 AND follow_state = 'pending'
		  AND follow_attempts = $2 AND follow_requested_at = $3 AND follow_attempts > 0`
	arguments := []any{claim.APGroupID, claim.FollowAttempts, *claim.FollowRequestedAt}
	if write := claim.claimedFollowWrite; write != nil {
		query = `UPDATE communities SET follow_attempts = follow_attempts - 1,
		    follow_activity_id = CASE
		        WHEN follow_activity_id IS NOT DISTINCT FROM NULLIF($4, '') THEN NULLIF($5, '')
		        ELSE follow_activity_id
		    END
		WHERE ap_group_id = $1 AND follow_state = 'pending'
		  AND follow_attempts = $2 AND follow_requested_at = $3 AND follow_attempts > 0`
		arguments = append(arguments, write.written, write.replaced)
	}
	result, err := r.db.ExecContext(ctx, query, arguments...)
	if err != nil {
		return false, fmt.Errorf("refund claimed follow attempt for %q: %w", claim.APGroupID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("refund claimed follow attempt for %q: rows affected: %w", claim.APGroupID, err)
	}
	return affected > 0, nil
}

func (r *postgresCommunities) AcceptFollow(ctx context.Context, apGroupID, followActivityID string) (bool, error) {
	// followed_at stamps here as setFollowStateQuery stamps it: on the
	// transition into accepted, which this always is (pending or gave_up
	// only).
	//
	// Under READ COMMITTED an UPDATE that waited on a removal's row lock
	// rechecks follow_state against the committed row, which the removal
	// set to none.
	//
	// A pending community with no follow_requested_at has a Follow owed and
	// not yet sent (RestoreFollowTx with sent false): an Accept then answers
	// a Follow from before the removal, which Lemmy has since seen undone, so
	// it is refused and the follow retrier sends the owed Follow. Every path
	// that sends a Follow stamps follow_requested_at (SetFollowPendingIf, the
	// retrier's claim); a pending row from before migration 012 has none
	// either and is accepted once the retrier's first claim resends its
	// Follow.
	//
	// A gave_up community accepts only an Accept naming its recorded final
	// Follow: PieFed and PyLova queue inbox POSTs, so a late Accept of that
	// Follow means the peer now holds us as a follower, and recording it is
	// what lets the community backfill. An Accept naming no inner id is not
	// enough to tell which Follow it answers, so it is refused there.
	//
	// A pending or gave_up community carrying UnrecordedFollowActivityID is
	// a row from before migration 074 that sent a Follow whose id was never
	// recorded (a gave_up one is such a pending row the give-up sweep moved
	// on): there is no id to match, so it accepts an Accept naming any inner
	// Follow, or none. Its Follow was still sent (follow_requested_at) and
	// it must not be removed. A gave_up community with no recorded Follow
	// (follow_activity_id NULL) had its Follow withdrawn by an Undo{Follow}
	// (the retrier's Undo claim, or CompleteOwedUnfollow), so it accepts
	// nothing: the peer has seen that Follow undone.
	query := `UPDATE communities
		SET follow_state = 'accepted', followed_at = CURRENT_TIMESTAMP
		WHERE ap_group_id = $1
		  AND ((follow_state = 'pending' AND ($2 = '' OR follow_activity_id = $2))
		       OR (follow_state IN ('pending', 'gave_up') AND follow_activity_id = $3)
		       OR (follow_state = 'gave_up' AND $2 <> '' AND follow_activity_id = $2))
		  AND follow_requested_at IS NOT NULL
		  AND NOT ` + communityRemovedCondition("communities.did")
	result, err := r.db.ExecContext(ctx, query, apGroupID, followActivityID, UnrecordedFollowActivityID)
	if err != nil {
		return false, fmt.Errorf("accept follow for %q: %w", apGroupID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("accept follow for %q: rows affected: %w", apGroupID, err)
	}
	return affected > 0, nil
}

func (r *postgresCommunities) AcceptFollowByAnnounce(ctx context.Context, apGroupID string, receivedAt time.Time) (bool, error) {
	// A Lemmy 1.0 Unlisted community accepts a Follow without sending an
	// Accept, so its first Announce is the only acceptance we get. Each
	// predicate narrows which rows that Announce may accept:
	//   - pending or gave_up only: accepted needs nothing, and rejected or
	//     none are unfollowed, which an Announce never reverses.
	//   - follow_activity_id set, and not UnrecordedFollowActivityID: a
	//     Follow is outstanding and recorded, so the Group has something to
	//     have accepted. A row from before migration 074 carrying the mark
	//     waits for an explicit Accept or the retrier's next Follow.
	//   - follow_requested_at set: that Follow was actually sent, not merely
	//     owed (RestoreFollowTx with sent false), as AcceptFollow requires.
	//   - follow_requested_at before receivedAt: an Announce received before
	//     the Follow was sent (one queued from before a re-subscribe) says
	//     nothing about that Follow.
	//   - manually_approves_followers IS FALSE: a Lemmy 1.0 Private
	//     community announces to followers awaiting approval or denied, so
	//     only an explicit Accept accepts there. NULL (no Group document has
	//     recorded the flag) fails closed until a Group fetch records it.
	//   - not removed: an operator removal wins, and under READ COMMITTED a
	//     removal that committed first is rechecked here.
	query := `UPDATE communities
		SET follow_state = 'accepted', followed_at = CURRENT_TIMESTAMP
		WHERE ap_group_id = $1
		  AND follow_state IN ('pending', 'gave_up')
		  AND follow_activity_id IS NOT NULL
		  AND follow_activity_id <> $3
		  AND follow_requested_at IS NOT NULL
		  AND follow_requested_at < $2
		  AND manually_approves_followers IS FALSE
		  AND NOT ` + communityRemovedCondition("communities.did")
	result, err := r.db.ExecContext(ctx, query, apGroupID, receivedAt, UnrecordedFollowActivityID)
	if err != nil {
		return false, fmt.Errorf("accept follow by announce for %q: %w", apGroupID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("accept follow by announce for %q: rows affected: %w", apGroupID, err)
	}
	return affected > 0, nil
}

// followed_at stamps only on the transition INTO accepted — AP happily
// redelivers Accept, and a re-accept must not re-stamp the original
// time. none, rejected and gave_up clear it (the peer does not hold us
// as a follower); pending leaves it alone.
//
// The follow-retry bookkeeping (task 11) rides the same statement:
// a set-to-pending through this query means "a Follow is being sent", so
// it stamps follow_requested_at and increments follow_attempts (admin
// subscribe uses SetFollowPendingIf instead, which restarts attempts at
// 1, and the retrier's claim has its own UPDATE); none resets both
// (a fresh subscription starts a fresh budget); accepted, rejected and
// gave_up leave them, and follow_activity_id, for post-mortems (which
// Follow was refused or went unanswered, after how many sends). none
// also clears follow_activity_id: no Follow is outstanding.
//
// setFollowStateQuery is completed by a WHERE clause; $2 is the new state.
const setFollowStateQuery = `
		UPDATE communities
		SET followed_at = CASE
		        WHEN $2 = 'accepted' AND follow_state <> 'accepted' THEN CURRENT_TIMESTAMP
		        WHEN $2 IN ('none', 'rejected', 'gave_up') THEN NULL
		        ELSE followed_at
		    END,
		    follow_requested_at = CASE
		        WHEN $2 = 'pending' THEN CURRENT_TIMESTAMP
		        WHEN $2 = 'none' THEN NULL
		        ELSE follow_requested_at
		    END,
		    follow_attempts = CASE
		        WHEN $2 = 'pending' THEN follow_attempts + 1
		        WHEN $2 = 'none' THEN 0
		        ELSE follow_attempts
		    END,
		    follow_activity_id = CASE
		        WHEN $2 = 'none' THEN NULL
		        ELSE follow_activity_id
		    END,
		    follow_state = $2`

func (r *postgresCommunities) SetLastBackfill(ctx context.Context, apGroupID string, backfilledAt time.Time) error {
	query := `UPDATE communities SET last_backfill_at = $2 WHERE ap_group_id = $1`
	result, err := r.db.ExecContext(ctx, query, apGroupID, backfilledAt)
	if err != nil {
		return fmt.Errorf("set last_backfill_at for %q: %w", apGroupID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("set last_backfill_at for %q: rows affected: %w", apGroupID, err)
	}
	if affected == 0 {
		return errors.NewNotFoundError("community", apGroupID)
	}
	return nil
}

func (r *postgresCommunities) ListByFollowState(ctx context.Context, state FollowState) ([]*Community, error) {
	if !state.Valid() {
		return nil, errors.NewValidationError("follow_state", fmt.Sprintf("unknown state %q", state))
	}

	query := `SELECT` + communityColumns + `
		FROM communities WHERE follow_state = $1 ORDER BY created_at, id`

	rows, err := r.db.QueryContext(ctx, query, string(state))
	if err != nil {
		return nil, fmt.Errorf("list communities by follow_state %q: %w", state, err)
	}
	defer func() { _ = rows.Close() }()

	var communities []*Community
	for rows.Next() {
		community, err := scanCommunity(rows)
		if err != nil {
			return nil, fmt.Errorf("list communities by follow_state %q: scan: %w", state, err)
		}
		communities = append(communities, community)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list communities by follow_state %q: rows: %w", state, err)
	}
	return communities, nil
}

func (r *postgresCommunities) RejectFollow(ctx context.Context, apGroupID, followActivityID string) (bool, error) {
	// A non-empty followActivityID must be the recorded Follow: a Reject of a
	// Follow an Undo withdrew (another id, or none outstanding mid
	// re-subscribe) does not answer the subscription now outstanding. An
	// empty one matches any of the three states (the handler skips a Reject
	// naming no Follow before calling this).
	//
	// An accepted row carrying UnrecordedFollowActivityID was accepted
	// before migration 074 and never gets a real id, so a Reject naming any
	// Follow matches it: otherwise the community could never be told it
	// dropped us. The handler has already bound the Reject's signer to the
	// community. Pending and gave_up rows keep the strict id match.
	//
	// The bookkeeping is kept, as setFollowStateQuery keeps it for rejected.
	query := `UPDATE communities
		SET follow_state = 'rejected', followed_at = NULL
		WHERE ap_group_id = $1
		  AND follow_state IN ('pending', 'accepted', 'gave_up')
		  AND ($2 = '' OR follow_activity_id = $2
		       OR (follow_state = 'accepted' AND follow_activity_id = $3))`
	result, err := r.db.ExecContext(ctx, query, apGroupID, followActivityID, UnrecordedFollowActivityID)
	if err != nil {
		return false, fmt.Errorf("reject follow for %q: %w", apGroupID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("reject follow for %q: rows affected: %w", apGroupID, err)
	}
	return affected > 0, nil
}

func (r *postgresCommunities) GiveUpStalePendingFollows(ctx context.Context, requestedBefore time.Time, maxAttempts int) ([]*Community, error) {
	if maxAttempts <= 0 {
		return nil, errors.NewValidationError("max_attempts", "must be positive")
	}
	// The rows ClaimStalePendingFollows no longer claims (budget spent) whose
	// final Follow got no Accept within the resend window. One UPDATE ...
	// RETURNING, so an Accept that lands concurrently either commits first
	// (the row is accepted and not matched) or matches gave_up afterwards
	// through AcceptFollow's late-Accept rule. followed_at clears as
	// setFollowStateQuery clears it for gave_up; the bookkeeping stays.
	query := `
		UPDATE communities
		SET follow_state = 'gave_up', followed_at = NULL
		WHERE follow_state = 'pending'
		  AND follow_attempts >= $2
		  AND (follow_requested_at IS NULL OR follow_requested_at < $1)
		RETURNING` + communityColumns

	rows, err := r.db.QueryContext(ctx, query, requestedBefore, maxAttempts)
	if err != nil {
		return nil, fmt.Errorf("give up stale pending follows: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var communities []*Community
	for rows.Next() {
		community, err := scanCommunity(rows)
		if err != nil {
			return nil, fmt.Errorf("give up stale pending follows: scan: %w", err)
		}
		communities = append(communities, community)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("give up stale pending follows: rows: %w", err)
	}
	return communities, nil
}

func (r *postgresCommunities) ClaimStalePendingFollows(ctx context.Context, requestedBefore time.Time, maxAttempts int) ([]*Community, error) {
	if maxAttempts <= 0 {
		return nil, errors.NewValidationError("max_attempts", "must be positive")
	}
	// One atomic conditional claim: the UPDATE consumes an attempt and
	// re-stamps follow_requested_at on exactly the rows it matches, and
	// RETURNING hands back only those (post-increment) rows for the retrier
	// to send. Because the claim IS the match, a concurrent sweep and an
	// Accept can never be clobbered:
	//   - two overlapping sweeps: the second UPDATE re-evaluates its WHERE
	//     against the first sweep's just-written follow_requested_at (row is
	//     row-locked until the first commits), which is no longer < the
	//     cutoff, so it claims nothing — no double-send;
	//   - an Accept between sweeps flips follow_state to 'accepted', which
	//     the WHERE excludes, so the claim leaves it untouched (no downgrade
	//     back to pending).
	// NULL follow_requested_at (legacy rows from before migration 012) is
	// treated as stale: a pending row with no recorded send time has, by
	// definition, waited longer than any threshold. A removed community is
	// never claimed: no Follow goes to it while its removal stands.
	query := `
		UPDATE communities
		SET follow_attempts = follow_attempts + 1,
		    follow_requested_at = CURRENT_TIMESTAMP
		WHERE follow_state = 'pending'
		  AND follow_attempts < $2
		  AND (follow_requested_at IS NULL OR follow_requested_at < $1)
		  AND NOT ` + communityRemovedCondition("communities.did") + `
		RETURNING` + communityColumns

	rows, err := r.db.QueryContext(ctx, query, requestedBefore, maxAttempts)
	if err != nil {
		return nil, fmt.Errorf("claim stale pending follows: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var communities []*Community
	for rows.Next() {
		community, err := scanCommunity(rows)
		if err != nil {
			return nil, fmt.Errorf("claim stale pending follows: scan: %w", err)
		}
		communities = append(communities, community)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim stale pending follows: rows: %w", err)
	}
	return communities, nil
}

// subscriptionLockNamespace scopes the per-community subscription locks. The
// two-argument advisory lock functions take (namespace, key) as a pair of
// int32s, a lock space distinct from the one-argument int64 form that
// internal/repo's commit lock and testutil's harness lock use, and this
// namespace differs from internal/consume's account claims ("ac").
const subscriptionLockNamespace = 0x7375 // "su"

// subscriptionLockKey is the per-community half of the advisory lock key: the
// FNV-1a hash of the Group IRI, computed in Go so the key does not depend on
// postgres's undocumented hashtext(). A collision is safe: two communities
// sharing a key serialize against each other, which changes no outcome.
func subscriptionLockKey(apGroupID string) int32 {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(apGroupID)) // hash.Write never returns an error
	return int32(hash.Sum32())           //nolint:gosec // wraparound is fine: this is a lock key, not a value
}

// subscriptionLockAdmissions holds, per *sql.DB, the semaphore bounding how
// many callers may pin a pooled connection for a subscription lock at once.
// It is keyed by the pool, not held on the repository, because
// NewCommunities is called several times on the same *sql.DB.
var subscriptionLockAdmissions sync.Map // *sql.DB -> chan struct{}

// subscriptionLockAdmission returns the pool's admission semaphore. A lock
// holder needs two connections: its lock transaction pins one for the whole
// critical section, and its store calls inside the section run on the pool.
// Waiters blocked in pg_advisory_xact_lock pin one each too, so unbounded
// admission lets lockers take every connection and leave the holders waiting
// for a second one forever. Admitting at most (maxOpen-1)/2 lockers (capped at
// 4, and 4 for an unlimited pool) leaves each a second connection and one
// spare for the rest of the process.
func subscriptionLockAdmission(database *sql.DB) chan struct{} {
	if admission, ok := subscriptionLockAdmissions.Load(database); ok {
		return admission.(chan struct{})
	}
	size := 4
	if maxOpen := database.Stats().MaxOpenConnections; maxOpen > 0 {
		size = min(4, max(1, (maxOpen-1)/2))
	}
	admission, _ := subscriptionLockAdmissions.LoadOrStore(database, make(chan struct{}, size))
	return admission.(chan struct{})
}

func (r *postgresCommunities) LockSubscription(ctx context.Context, apGroupID string) (func() error, error) {
	admission := subscriptionLockAdmission(r.db)
	select {
	case admission <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("lock subscription for %q: await admission: %w", apGroupID, ctx.Err())
	}
	// The transaction is begun on a detached context: database/sql rolls a
	// transaction back when its context is cancelled, which would drop the
	// lock while the holder's send is still in flight. Waiting for the lock
	// uses ctx, so a cancelled caller stops waiting.
	tx, err := r.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		<-admission
		return nil, fmt.Errorf("lock subscription for %q: begin: %w", apGroupID, err)
	}
	var releaseOnce sync.Once
	release := func() error {
		err := tx.Rollback()
		releaseOnce.Do(func() { <-admission })
		if err != nil && !stderrors.Is(err, sql.ErrTxDone) {
			return fmt.Errorf("release subscription lock for %q: %w", apGroupID, err)
		}
		return nil
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1, $2)`,
		subscriptionLockNamespace, subscriptionLockKey(apGroupID)); err != nil {
		if releaseErr := release(); releaseErr != nil {
			err = stderrors.Join(err, releaseErr)
		}
		return nil, fmt.Errorf("lock subscription for %q: %w", apGroupID, err)
	}
	return release, nil
}

func validateCommunity(community *Community) error {
	if community.APGroupID == "" {
		return errors.NewValidationError("ap_group_id", "must not be empty")
	}
	if _, err := syntax.ParseDID(community.DID); err != nil {
		return errors.NewValidationError("did", err.Error())
	}
	if community.PreferredUsername == "" {
		return errors.NewValidationError("preferred_username", "must not be empty")
	}
	if community.Instance == "" {
		return errors.NewValidationError("instance", "must not be empty")
	}
	// Unlike consent, follow state has a safe zero value: "" defaults to
	// none in UpsertCommunity.
	if community.FollowState != "" && !community.FollowState.Valid() {
		return errors.NewValidationError("follow_state",
			fmt.Sprintf("unknown state %q", community.FollowState))
	}
	return nil
}

func scanCommunity(row rowScanner) (*Community, error) {
	var community Community
	var followState string
	var followActivityID sql.NullString
	var provenance sql.NullString
	err := row.Scan(
		&community.ID, &community.APGroupID, &community.DID,
		&community.PreferredUsername, &community.Instance,
		&followState, &community.FollowedAt, &community.LastBackfillAt,
		&community.CreatedAt,
		&community.FollowRequestedAt, &community.FollowAttempts, &followActivityID, &provenance,
		&community.PostingRestrictedToMods, pq.Array(&community.PostingModerators),
		&community.ManuallyApprovesFollowers, &community.Sensitive,
	)
	if err != nil {
		return nil, err
	}
	community.FollowState = FollowState(followState)
	community.FollowActivityID = followActivityID.String
	community.FollowProvenance = FollowProvenance(provenance.String)
	return &community, nil
}

// SetManuallyApprovesFollowers records the latest Group document's
// manuallyApprovesFollowers flag.
func (r *postgresCommunities) SetManuallyApprovesFollowers(ctx context.Context, apGroupID string, manuallyApproves bool) error {
	result, err := r.db.ExecContext(ctx, `
		UPDATE communities
		SET manually_approves_followers = $2
		WHERE ap_group_id = $1`, apGroupID, manuallyApproves)
	if err != nil {
		return fmt.Errorf("set manually approves followers for %q: %w", apGroupID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("set manually approves followers for %q: rows affected: %w", apGroupID, err)
	}
	if affected == 0 {
		return errors.NewNotFoundError("community", apGroupID)
	}
	return nil
}

// SetPostingPolicy replaces the community's stored posting policy with what
// the latest Group document said. A nil moderators list stores the empty
// array, since the column is NOT NULL.
func (r *postgresCommunities) SetPostingPolicy(ctx context.Context, apGroupID string, restricted bool, moderators []string) error {
	if moderators == nil {
		moderators = []string{}
	}
	result, err := r.db.ExecContext(ctx, `
		UPDATE communities
		SET posting_restricted_to_mods = $2, posting_moderators = $3
		WHERE ap_group_id = $1`, apGroupID, restricted, pq.Array(moderators))
	if err != nil {
		return fmt.Errorf("set posting policy for %q: %w", apGroupID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("set posting policy for %q: rows affected: %w", apGroupID, err)
	}
	if affected == 0 {
		return errors.NewNotFoundError("community", apGroupID)
	}
	return nil
}
