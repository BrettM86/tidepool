package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"time"

	"tidepool/internal/errors"
)

// postgresCommunityBans is the community_bans repository: one community's ban of
// one author (migration 027).
//
// It is its own repository over its own table, and postgresCommunities EMBEDS it
// so a holder of the concrete communities store can be type-asserted to
// CommunityBans — a wiring convenience that does NOT widen the Communities
// interface (see the embed for why that matters).
type postgresCommunityBans struct {
	db *sql.DB
}

// NewCommunityBans creates the postgres-backed community_bans repository.
func NewCommunityBans(db *sql.DB) CommunityBans {
	return &postgresCommunityBans{db: db}
}

func (r *postgresCommunityBans) Ban(ctx context.Context, ban CommunityBan) (cancelled int64, refused bool, err error) {
	switch {
	case ban.CommunityDID == "":
		return 0, false, errors.NewValidationError("community_did", "must not be empty")
	case ban.SubjectDID == "":
		return 0, false, errors.NewValidationError("subject_did", "must not be empty")
	case ban.CommunityAPID == "":
		// The delivery side has no other handle for this community, so a ban
		// stored without it is one the queue can never apply.
		return 0, false, errors.NewValidationError("community_ap_id", "must not be empty")
	}

	// ONE TRANSACTION, because the two writes are one decision. The row is what
	// stops the author's NEXT post; the cancellation is what stops the posts
	// already queued. If the row committed and the cancellation did not, the
	// queue would keep pushing a banned author's posts at a community that
	// rejects them until each one poisons — and nothing would retry the
	// cancellation, because Lemmy sends the Block exactly once.
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, fmt.Errorf("ban %q in %q: begin: %w", ban.SubjectDID, ban.CommunityDID, err)
	}
	defer func() { _ = tx.Rollback() }()

	// banned_at is when the ban NOW IN FORCE was recorded, so every write that
	// passes the WHERE clause below resets it to now(): an in-force Block (a
	// re-ban, or the same Block redelivered under a new activity id; the row
	// holds nothing that tells those apart) and a Block over a lapsed row (lapsed
	// rows are never deleted, so a re-ban months later lands here). Lift's clause
	// 4 compares an unban moment with banned_at; kept at the first insert, an
	// unban of the EARLIER ban, delayed past the re-ban, would lift the re-ban. A
	// redelivered Block therefore fails closed: a genuine unban generated before
	// it arrived is refused loudly rather than a re-ban lifted silently. A lapsed
	// Block over a lapsed row resets it too; neither is in force, Lift's clause 3
	// lifts such a row whatever banned_at says, and ListInForce does not list it.
	// The guarded refusal (a lapsed Block over a ban in force) writes nothing, so
	// it keeps banned_at. Everything else the moderator can CHANGE by re-issuing
	// (the expiry, the reason, whether content goes) is taken from the new
	// activity — with ONE exception, which is the WHERE clause below.
	//
	// A BAN THAT IS OVER MAY NOT WEAKEN ONE THAT IS IN FORCE. Without that
	// clause the row is last-writer-wins, and the last writer is not the last
	// moderator: a dead-letter redrive, a backfill replay and a delayed
	// redelivery all present an OLD Block again under a NEW activity id, which
	// the inbox's dedup cannot recognize as a repeat. Sequence — a three-day ban
	// lapses, the moderators escalate to permanent, the old Block is redriven —
	// and expires_at goes back to a timestamp in the past. Standing() reads
	// unbanned from that instant, PERMANENTLY: Lemmy sent its Block exactly once
	// and sends nothing at all to say a ban is still on, so no later activity can
	// correct it. The same last-writer-wins rewrites `reason` and `remove_data`,
	// which is why the guard covers the whole SET rather than the expiry alone.
	//
	// It is deliberately NARROW — it refuses only writes that are already dead on
	// arrival. An arriving ban that IS in force is a moderator re-issuing, and
	// shortening a live ban is a decision they are entitled to make; that shape
	// is indistinguishable from a stale replay with the state this table holds,
	// so it is allowed through (residual, and the mild one: the ban stays a ban).
	//
	// BOTH SIDES ARE WEIGHED AGAINST THE DATABASE'S now(), the same clock
	// Standing() reads, so "in force" cannot mean one thing at the write and
	// another at the read.
	//
	// RETURNING answers two questions in the one statement: no row comes back
	// when the guard refused the update (the standing ban was left alone), and
	// the boolean says whether the row that IS there now is in force.
	var inForce bool
	if err := tx.QueryRowContext(ctx, `
		INSERT INTO community_bans (
			community_did, subject_did, community_ap_id, expires_at, reason, remove_data)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (community_did, subject_did) DO UPDATE SET
			community_ap_id = EXCLUDED.community_ap_id,
			expires_at = EXCLUDED.expires_at,
			reason = EXCLUDED.reason,
			remove_data = EXCLUDED.remove_data,
			banned_at = now(),
			updated_at = now()
		WHERE EXCLUDED.expires_at IS NULL
		   OR EXCLUDED.expires_at > now()
		   OR NOT (community_bans.expires_at IS NULL OR community_bans.expires_at > now())
		RETURNING expires_at IS NULL OR expires_at > now()`,
		ban.CommunityDID, ban.SubjectDID, ban.CommunityAPID,
		ban.ExpiresAt, ban.Reason, ban.RemoveData).Scan(&inForce); err != nil {
		if !stderrors.Is(err, sql.ErrNoRows) {
			return 0, false, fmt.Errorf("ban %q in %q: %w", ban.SubjectDID, ban.CommunityDID, err)
		}
		// The guard refused: a lapsed Block over a ban that is still in force.
		// Nothing was written and nothing may be cancelled — the exclusion that
		// stands is not this activity's, and it did its own cancelling when it
		// landed. The caller is told, so it does not act on a write that did not
		// happen.
		inForce = false
		refused = true
	}

	// THE ROW IS RECORDED EITHER WAY (unless it would weaken a standing ban);
	// THE CANCELLATION IS NOT. A Block whose expiry has already passed when it
	// reaches us is a faithful record of a ban that is over, and storing it keeps
	// the audit trail honest (and idempotent, since a later redelivery finds the
	// same row). But it is not in force, so it must not cancel work by an author
	// nobody is currently excluding: a cancelled delivery is never re-queued.
	//
	// The condition is the SAME predicate Standing() reads — read off the STORED
	// row above, on the database's clock, rather than compared in Go against
	// another one — and it is kept here rather than at the call site so no caller
	// can cancel on a ban that does not apply.
	if inForce {
		cancelled, err = cancelPendingForActorInCommunity(ctx, tx, ban.SubjectDID, ban.CommunityAPID)
		if err != nil {
			return 0, false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, false, fmt.Errorf("ban %q in %q: commit: %w", ban.SubjectDID, ban.CommunityDID, err)
	}
	return cancelled, refused, nil
}

func (r *postgresCommunityBans) Lift(ctx context.Context, communityDID, subjectDID string,
	undoneExpiry *time.Time) (lifted bool, retained *RetainedBan, err error) {

	if communityDID == "" || subjectDID == "" {
		return false, nil, errors.NewValidationError("ban", "community_did and subject_did must not be empty")
	}
	// The row is DELETED rather than marked lifted. A ban is current state, not
	// a log — the admissions ledger already records what happened to each post —
	// and a lifted row that readers had to filter is one more chance to read a
	// ban that no longer exists as one that does.
	//
	// It lifts ONLY the ban. Content removed under removeData stays removed:
	// Lemmy models restoration as a separate restore_data flag, so republishing
	// here would reverse a decision nobody reversed.
	//
	// THE DELETE IS CONDITIONAL, for the reason Ban()'s upsert is guarded: an
	// Undo{Block} can be redriven or replayed under a new activity id long after
	// the ban it reversed stopped being the ban in force, and an unconditional
	// delete then lifts the NEWER one — permanently, since Lemmy will not send a
	// second Block.
	//
	// undoneExpiry is the only description of the reversed ban an Undo carries
	// (the row holds no activity id to match, and Lemmy mints a fresh Block
	// inside the Undo, so ids cannot be compared). The rule it supports: an Undo
	// of a ban that ended at T cannot lift a ban that outlives T — a permanent
	// row (NULL) or one expiring later is a STRONGER ban than the one being
	// undone, so it is not the ban this Undo is about.
	//
	// What is protected is a ban IN FORCE, exactly as in Ban(), and on the same
	// clock: a row that has lapsed excludes nobody, so there is nothing there for
	// a stale Undo to take away and the delete proceeds. Without that third
	// clause the guard would fire on rows whose removal changes nothing, and an
	// operator would be handed a warning about an author who is not banned.
	//
	// RESIDUAL, and it is real: an Undo naming NO expiry — the shape Lemmy sends
	// for a permanent ban, and the common one — is indistinguishable from its own
	// replay, so it still lifts whatever stands. Closing that needs state this
	// table does not hold (the activity id of the ban in force, or the moment the
	// Undo was first seen); it is not inferable from the row.
	//
	// CLAUSE 4: PieFed and PyLova do not name the reversed ban's expiry. Their
	// unban sends Undo{Block} whose endTime and expires are the MOMENT OF THE
	// UNBAN (piefed app/community/routes.py:1735-1736 expiry=utcnow(), written
	// by app/shared/tasks/blocks.py:114-131; pylova community/routes.py:1684-1685),
	// which every permanent or still-running ban outlives, so clauses 1-3 alone
	// refused every such unban. An undoneExpiry in the past (<= now()) and not
	// before the ban now in force was recorded (>= banned_at, which Ban() resets
	// on every write it lets through) is an unban issued after this ban landed,
	// so it lifts this ban. An unban of an EARLIER ban, replayed or delayed past
	// a re-ban, names a moment before the re-ban's banned_at and is refused,
	// whether the re-ban inserted a new row or upserted the old one. Residuals,
	// each with no tolerance window:
	//   (a) an unban generated before Tidepool recorded the ban now in force is
	//       refused loudly, as before: the ban's delivery delayed past the unban,
	//       the same Block redelivered under a new activity id after the unban
	//       was generated (the row cannot tell that from a re-ban, so it fails
	//       closed), or the peer's clock behind ours by more than the
	//       ban-to-unban gap;
	//   (b) a Lemmy Undo of a timed ban, replayed or delayed until after that
	//       ban's own expiry, over a re-ban recorded before that expiry, lifts
	//       the re-ban: the expiry reads as an unban moment after the re-ban;
	//   (c) a peer clock ahead of ours by more than delivery latency puts the
	//       unban moment after now(), refused loudly.
	//
	// The standing CTE reads the row from the statement's snapshot, before the
	// DELETE, so a refusal reports the very ban and clock it was judged on.
	var standing bool
	var standingExpiresAt, standingBannedAt sql.NullTime
	var judgedAt time.Time
	if err := r.db.QueryRowContext(ctx, `
		WITH standing AS (
			SELECT expires_at, banned_at FROM community_bans
			 WHERE community_did = $1 AND subject_did = $2
		), gone AS (
			DELETE FROM community_bans
			 WHERE community_did = $1 AND subject_did = $2
			   AND ($3::timestamptz IS NULL
			        OR (expires_at IS NOT NULL AND expires_at <= $3::timestamptz)
			        OR NOT (expires_at IS NULL OR expires_at > now())
			        OR ($3::timestamptz <= now() AND $3::timestamptz >= banned_at))
			RETURNING 1
		)
		SELECT EXISTS (SELECT 1 FROM gone), EXISTS (SELECT 1 FROM standing),
		       (SELECT expires_at FROM standing), (SELECT banned_at FROM standing), now()`,
		communityDID, subjectDID, undoneExpiry).Scan(
		&lifted, &standing, &standingExpiresAt, &standingBannedAt, &judgedAt); err != nil {
		return false, nil, fmt.Errorf("lift ban on %q in %q: %w", subjectDID, communityDID, err)
	}
	// retained is "a ban was there and is STILL there" — a refusal, not a
	// no-op — and the caller has to be able to say which of the two happened.
	if !standing || lifted {
		return lifted, nil, nil
	}
	retained = &RetainedBan{BannedAt: standingBannedAt.Time, JudgedAt: judgedAt}
	if standingExpiresAt.Valid {
		when := standingExpiresAt.Time
		retained.ExpiresAt = &when
	}
	return false, retained, nil
}

func (r *postgresCommunityBans) Standing(ctx context.Context, communityDID, subjectDID string) (bool, error) {
	return standingBan(ctx, r.db, communityDID, subjectDID)
}

func (r *postgresCommunityBans) StandingTx(ctx context.Context, tx *sql.Tx, communityDID, subjectDID string) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	return standingBan(ctx, tx, communityDID, subjectDID)
}

func standingBan(ctx context.Context, q queryRower, communityDID, subjectDID string) (bool, error) {
	if communityDID == "" || subjectDID == "" {
		return false, errors.NewValidationError("ban", "community_did and subject_did must not be empty")
	}
	var standing bool
	// The expiry test is in the STATEMENT, not in Go, so no reader can forget
	// it: a lapsed ban is indistinguishable from no ban, and the only signal
	// that it lapsed is the clock — Lemmy sends nothing.
	if err := q.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM community_bans
			 WHERE community_did = $1 AND subject_did = $2
			   AND (expires_at IS NULL OR expires_at > now()))`,
		communityDID, subjectDID).Scan(&standing); err != nil {
		return false, fmt.Errorf("read ban on %q in %q: %w", subjectDID, communityDID, err)
	}
	return standing, nil
}

func (r *postgresCommunityBans) ListInForce(ctx context.Context) ([]CommunityBan, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT community_did, subject_did, community_ap_id, expires_at, reason, remove_data, banned_at
		  FROM community_bans
		 WHERE expires_at IS NULL OR expires_at > now()
		 ORDER BY community_did, subject_did`)
	if err != nil {
		return nil, fmt.Errorf("list bans in force: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var bans []CommunityBan
	for rows.Next() {
		var ban CommunityBan
		var expiresAt sql.NullTime
		if err := rows.Scan(&ban.CommunityDID, &ban.SubjectDID, &ban.CommunityAPID, &expiresAt,
			&ban.Reason, &ban.RemoveData, &ban.BannedAt); err != nil {
			return nil, fmt.Errorf("scan ban in force: %w", err)
		}
		if expiresAt.Valid {
			when := expiresAt.Time
			ban.ExpiresAt = &when
		}
		bans = append(bans, ban)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list bans in force: %w", err)
	}
	return bans, nil
}
