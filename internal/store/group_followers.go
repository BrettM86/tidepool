package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"time"

	"tidepool/internal/errors"
)

// GroupFollower is a remote actor's accepted follow of a hosted Group.
type GroupFollower struct {
	GroupDID, FollowerActorID, FollowerInbox, State string
	// FollowerInboxShared is true when FollowerInbox is the follower's
	// sharedInbox (its host's), false when it is the follower's own inbox.
	FollowerInboxShared bool
	// SubscriptionState is the follower's subscription state (List only);
	// FollowerDID is its Tidepool DID once its record is written, else "".
	SubscriptionState, FollowerDID string
	CreatedAt, UpdatedAt           time.Time
}

// GroupFollowerAccepted is the state of an accepted follow.
const GroupFollowerAccepted = "accepted"

// Subscription states of a follower row (group_followers.subscription_state):
// whether the follower's social.coves.community.subscription record exists.
const (
	// SubscriptionPending: no record yet; the subscription sweep retries.
	SubscriptionPending = "pending"
	// SubscriptionSubscribed: the record exists at the row's subscription URI.
	SubscriptionSubscribed = "subscribed"
	// SubscriptionConsentWithheld: the follower's profile withholds bridging
	// consent. Never minted, no record, still a follower for fan-out.
	SubscriptionConsentWithheld = "consent_withheld"
	// SubscriptionRemoving: the follow ended while a record exists. No
	// follower read returns the row; the record is deleted, then the row, at
	// once by the ending path where it can (ingest.FollowerSubscriptions)
	// and otherwise by the subscription sweep. A Follow of the Group again
	// before that restores the row to SubscriptionSubscribed.
	SubscriptionRemoving = "removing"
)

// GroupFollowers stores the followers of hosted Groups.
type GroupFollowers interface {
	// Upsert records f, idempotent on (Group, follower): a repeated Follow
	// refreshes the inbox and state of the standing row.
	Upsert(ctx context.Context, f GroupFollower) error
	// UpsertTx is Upsert on the caller's transaction.
	UpsertTx(ctx context.Context, tx *sql.Tx, f GroupFollower) error
	// Delete removes the follower and reports whether one was removed. A row
	// holding a subscription record is not deleted but marked
	// SubscriptionRemoving, so the record URI survives until the record and
	// then the row are deleted (see SubscriptionRemoving); every follower
	// read already leaves it out.
	Delete(ctx context.Context, groupDID, followerActorID string) (bool, error)
	// DeleteFollowerEverywhere ends followerActorID's follows of every Group
	// as Delete does (the actor deleted itself), whatever their subscription
	// state, and reports how many it ended.
	DeleteFollowerEverywhere(ctx context.Context, followerActorID string) (int, error)
	// DeleteUnconfirmedTx removes the follower's row as Delete does, on the caller's
	// transaction, unless an Accept from the Group of this follower was
	// delivered since the row was created or revived (the follower holds
	// that subscription as accepted) or another Accept of this follower is
	// still pending or held (a host-held one is delivered once its host is
	// restored; a newer Follow's delivery or cancel settles the row).
	// It reports whether a row was removed. The
	// worker calls it when it cancels a Group's Accept, so a follower the
	// peer never saw accepted does not stay one. The pending check is only
	// sound while the caller holds off other cancels and Follows of the Group
	// (the worker holds the hosted community's row lock), so it sees each
	// one committed.
	DeleteUnconfirmedTx(ctx context.Context, tx *sql.Tx, groupDID, followerActorID string) (bool, error)
	// IsFollowerInbox reports whether inbox is the inbox of an accepted
	// follower of the Group (a row being removed is not one).
	IsFollowerInbox(ctx context.Context, groupDID, inbox string) (bool, error)
	// IsSharedFollowerInbox reports whether inbox is stored as the
	// sharedInbox of an accepted follower of the Group.
	IsSharedFollowerInbox(ctx context.Context, groupDID, inbox string) (bool, error)
	// List returns the Group's followers, ordered by follower actor id,
	// leaving out rows being removed.
	List(ctx context.Context, groupDID string) ([]GroupFollower, error)
	// AcceptedInboxesTx returns, on the caller's transaction, the distinct
	// inboxes of the Group's accepted followers, sorted, leaving out rows
	// being removed.
	AcceptedInboxesTx(ctx context.Context, tx *sql.Tx, groupDID string) ([]string, error)
	// CountByGroup returns, per Group DID, the number of accepted followers,
	// leaving out rows being removed.
	CountByGroup(ctx context.Context) (map[string]int64, error)
}

type postgresGroupFollowers struct {
	db *sql.DB
}

// NewGroupFollowers returns the postgres GroupFollowers.
func NewGroupFollowers(db *sql.DB) GroupFollowers {
	return &postgresGroupFollowers{db: db}
}

func (s *postgresGroupFollowers) Upsert(ctx context.Context, f GroupFollower) error {
	return upsertGroupFollower(ctx, s.db, f)
}

func (s *postgresGroupFollowers) UpsertTx(ctx context.Context, tx *sql.Tx, f GroupFollower) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	return upsertGroupFollower(ctx, tx, f)
}

func upsertGroupFollower(ctx context.Context, q execer, f GroupFollower) error {
	_, err := q.ExecContext(ctx, `
		INSERT INTO group_followers (group_did, follower_actor_id, follower_inbox, state, follower_inbox_shared)
		VALUES ($1, $2, $3, $4, $7)
		ON CONFLICT (group_did, follower_actor_id) DO UPDATE
		SET follower_inbox = EXCLUDED.follower_inbox,
		    follower_inbox_shared = EXCLUDED.follower_inbox_shared,
		    state = EXCLUDED.state,
		    subscription_state = CASE
		        WHEN group_followers.subscription_state = $5 THEN $6
		        ELSE group_followers.subscription_state END,
		    -- A follow revived while it was being removed is a new follow: an
		    -- Accept delivered for the ended one does not confirm it
		    -- (DeleteUnconfirmedTx).
		    created_at = CASE
		        WHEN group_followers.subscription_state = $5 THEN now()
		        ELSE group_followers.created_at END,
		    updated_at = now()`,
		f.GroupDID, f.FollowerActorID, f.FollowerInbox, f.State,
		SubscriptionRemoving, SubscriptionSubscribed, f.FollowerInboxShared)
	if err != nil {
		return fmt.Errorf("upsert group follower of %q: %w", f.GroupDID, err)
	}
	return nil
}

func (s *postgresGroupFollowers) Delete(ctx context.Context, groupDID, followerActorID string) (bool, error) {
	var removed bool
	err := inGroupFollowerTx(ctx, s.db, func(tx *sql.Tx) error {
		var err error
		removed, err = removeGroupFollower(ctx, tx, groupDID, followerActorID)
		return err
	})
	return removed, err
}

func (s *postgresGroupFollowers) DeleteFollowerEverywhere(ctx context.Context, followerActorID string) (int, error) {
	var removed int
	err := inGroupFollowerTx(ctx, s.db, func(tx *sql.Tx) error {
		if err := LockFollowerActorTx(ctx, tx, followerActorID); err != nil {
			return err
		}
		var err error
		removed, err = endGroupFollows(ctx, tx, `gf.follower_actor_id = $1`, followerActorID)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("remove follower from every group: %w", err)
	}
	return removed, nil
}

// inGroupFollowerTx runs fn in a transaction on db and commits it.
func inGroupFollowerTx(ctx context.Context, db *sql.DB, fn func(tx *sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// removeGroupFollower ends one follow (endGroupFollows) and reports whether
// a follower was removed; a row already being removed is not one.
func removeGroupFollower(ctx context.Context, tx *sql.Tx, groupDID, followerActorID string) (bool, error) {
	removed, err := endGroupFollows(ctx, tx,
		`gf.group_did = $1 AND gf.follower_actor_id = $2`, groupDID, followerActorID)
	if err != nil {
		return false, fmt.Errorf("remove group follower of %q: %w", groupDID, err)
	}
	return removed > 0, nil
}

// endGroupFollows ends, on tx, every follow matching predicate, a condition
// over group_followers aliased gf with parameters from $1: a row holding a
// subscription record is marked SubscriptionRemoving (its record is deleted,
// then the row, by FollowerSubscriptions), any other row is deleted. It
// returns how many follows it ended; a row already being removed is not
// counted.
//
// It locks the matching rows first and decides from their locked versions,
// in later statements with fresh snapshots: a subscribe that holds a row's
// lock (MarkSubscribedTx) is waited for, and the record it commits is then
// seen and removed rather than missed.
func endGroupFollows(ctx context.Context, tx *sql.Tx, predicate string, args ...any) (int, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT gf.group_did, gf.follower_actor_id, gf.subscription_state,
		       gf.subscription_uri IS NOT NULL
		FROM group_followers gf
		WHERE (`+predicate+`)
		ORDER BY gf.group_did, gf.follower_actor_id
		FOR UPDATE OF gf`, args...)
	if err != nil {
		return 0, fmt.Errorf("lock follows: %w", err)
	}
	type lockedFollow struct {
		groupDID, followerActorID, state string
		hasRecord                        bool
	}
	var locked []lockedFollow
	for rows.Next() {
		var f lockedFollow
		if err := rows.Scan(&f.groupDID, &f.followerActorID, &f.state, &f.hasRecord); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("lock follows: scan: %w", err)
		}
		locked = append(locked, f)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("lock follows: %w", err)
	}
	_ = rows.Close()

	removed := 0
	for _, f := range locked {
		switch {
		case f.state == SubscriptionRemoving:
			continue
		case f.hasRecord:
			_, err = tx.ExecContext(ctx, `
				UPDATE group_followers SET subscription_state = $3, updated_at = now()
				WHERE group_did = $1 AND follower_actor_id = $2`,
				f.groupDID, f.followerActorID, SubscriptionRemoving)
		default:
			_, err = tx.ExecContext(ctx, `
				DELETE FROM group_followers WHERE group_did = $1 AND follower_actor_id = $2`,
				f.groupDID, f.followerActorID)
		}
		if err != nil {
			return 0, fmt.Errorf("end follow of %q: %w", f.groupDID, err)
		}
		removed++
	}
	return removed, nil
}

func (s *postgresGroupFollowers) DeleteUnconfirmedTx(ctx context.Context, tx *sql.Tx, groupDID, followerActorID string) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	return deleteUnconfirmedFollowTx(ctx, tx, groupDID, followerActorID)
}

// deleteUnconfirmedFollowTx is DeleteUnconfirmedTx; the host contacts' cancel
// of an expired host-held Accept calls it too.
func deleteUnconfirmedFollowTx(ctx context.Context, tx *sql.Tx, groupDID, followerActorID string) (bool, error) {
	// The Accept's embedded Follow names the follower as its actor
	// (ingest.buildGroupAcceptFollow); the Group signs it, so actor_did is the
	// Group's DID.
	removed, err := endGroupFollows(ctx, tx, `
		gf.group_did = $1 AND gf.follower_actor_id = $2
		AND NOT EXISTS (
		    SELECT 1
		    FROM outbound_activities a
		    JOIN outbound_deliveries d ON d.activity_id = a.activity_id
		    WHERE a.actor_did = gf.group_did
		      AND a.kind = 'Accept'
		      AND a.payload->'object'->>'actor' = gf.follower_actor_id
		      AND d.state = 'delivered'
		      AND d.delivered_at >= gf.created_at)
		AND NOT EXISTS (
		    SELECT 1
		    FROM outbound_activities a
		    JOIN outbound_deliveries d ON d.activity_id = a.activity_id
		    WHERE a.actor_did = gf.group_did
		      AND a.kind = 'Accept'
		      AND a.payload->'object'->>'actor' = gf.follower_actor_id
		      AND d.state IN ('pending', 'held'))`, groupDID, followerActorID)
	if err != nil {
		return false, fmt.Errorf("delete unconfirmed group follower of %q: %w", groupDID, err)
	}
	return removed > 0, nil
}

func (s *postgresGroupFollowers) IsFollowerInbox(ctx context.Context, groupDID, inbox string) (bool, error) {
	var exists bool
	err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM group_followers
			WHERE group_did = $1 AND follower_inbox = $2 AND state = $3
			  AND subscription_state <> $4)`,
		groupDID, inbox, GroupFollowerAccepted, SubscriptionRemoving).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("check follower inbox of %q: %w", groupDID, err)
	}
	return exists, nil
}

func (s *postgresGroupFollowers) IsSharedFollowerInbox(ctx context.Context, groupDID, inbox string) (bool, error) {
	var shared bool
	err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM group_followers
			WHERE group_did = $1 AND follower_inbox = $2 AND follower_inbox_shared
			  AND state = $3 AND subscription_state <> $4)`,
		groupDID, inbox, GroupFollowerAccepted, SubscriptionRemoving).Scan(&shared)
	if err != nil {
		return false, fmt.Errorf("check shared follower inbox of %q: %w", groupDID, err)
	}
	return shared, nil
}

func (s *postgresGroupFollowers) List(ctx context.Context, groupDID string) ([]GroupFollower, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT group_did, follower_actor_id, follower_inbox, state,
		       subscription_state, COALESCE(follower_did, ''), created_at, updated_at
		FROM group_followers
		WHERE group_did = $1 AND subscription_state <> $2
		ORDER BY follower_actor_id`, groupDID, SubscriptionRemoving)
	if err != nil {
		return nil, fmt.Errorf("list followers of %q: %w", groupDID, err)
	}
	defer func() { _ = rows.Close() }()
	var followers []GroupFollower
	for rows.Next() {
		var f GroupFollower
		if err := rows.Scan(&f.GroupDID, &f.FollowerActorID, &f.FollowerInbox, &f.State,
			&f.SubscriptionState, &f.FollowerDID, &f.CreatedAt, &f.UpdatedAt); err != nil {
			return nil, fmt.Errorf("list followers of %q: scan: %w", groupDID, err)
		}
		followers = append(followers, f)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list followers of %q: %w", groupDID, err)
	}
	return followers, nil
}

func (s *postgresGroupFollowers) AcceptedInboxesTx(ctx context.Context, tx *sql.Tx, groupDID string) ([]string, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT follower_inbox
		FROM group_followers
		WHERE group_did = $1 AND state = $2 AND subscription_state <> $3
		ORDER BY follower_inbox`, groupDID, GroupFollowerAccepted, SubscriptionRemoving)
	if err != nil {
		return nil, fmt.Errorf("list follower inboxes of %q: %w", groupDID, err)
	}
	defer func() { _ = rows.Close() }()
	var inboxes []string
	for rows.Next() {
		var inbox string
		if err := rows.Scan(&inbox); err != nil {
			return nil, fmt.Errorf("list follower inboxes of %q: scan: %w", groupDID, err)
		}
		inboxes = append(inboxes, inbox)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list follower inboxes of %q: %w", groupDID, err)
	}
	return inboxes, nil
}

func (s *postgresGroupFollowers) CountByGroup(ctx context.Context) (map[string]int64, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT group_did, count(*)
		FROM group_followers
		WHERE state = $1 AND subscription_state <> $2
		GROUP BY group_did`, GroupFollowerAccepted, SubscriptionRemoving)
	if err != nil {
		return nil, fmt.Errorf("count followers per group: %w", err)
	}
	defer func() { _ = rows.Close() }()
	counts := make(map[string]int64)
	for rows.Next() {
		var groupDID string
		var count int64
		if err := rows.Scan(&groupDID, &count); err != nil {
			return nil, fmt.Errorf("count followers per group: scan: %w", err)
		}
		counts[groupDID] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("count followers per group: %w", err)
	}
	return counts, nil
}

// LockFollowerActorTx takes, for the rest of tx, the advisory lock on the
// remote actor followerActorID's follows: an account deletion ending them
// (DeleteFollowerEverywhere) and a Follow of a hosted Group admitting one
// take it, so the Follow's recheck (FollowerAccountDeletedTx) sees every
// deletion that committed before it, and a deletion after it ends the
// follow the Follow wrote.
func LockFollowerActorTx(ctx context.Context, tx *sql.Tx, followerActorID string) error {
	if _, err := tx.ExecContext(ctx,
		`SELECT pg_advisory_xact_lock(hashtext('tidepool:group_follower:' || $1))`, followerActorID); err != nil {
		return fmt.Errorf("lock follows of %q: %w", followerActorID, err)
	}
	return nil
}

// FollowerAccountDeletedTx reports, on tx, whether followerActorID's
// account is deleted: its actor id carries a global tombstone marker (its
// own Delete), or its bridged actor's consent is deleted. The bridged
// actor's row is read FOR SHARE, so a consent change ending its follows
// (SetConsentState) either committed first and is seen or waits for tx.
func FollowerAccountDeletedTx(ctx context.Context, tx *sql.Tx, followerActorID string) (bool, error) {
	var tombstoned bool
	if err := tx.QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM ap_tombstones WHERE ap_id = $1 AND announcer = '')`,
		followerActorID).Scan(&tombstoned); err != nil {
		return false, fmt.Errorf("check account tombstone of %q: %w", followerActorID, err)
	}
	if tombstoned {
		return true, nil
	}
	var consent string
	err := tx.QueryRowContext(ctx, `
		SELECT consent_state FROM bridged_actors WHERE ap_actor_id = $1 FOR SHARE`,
		followerActorID).Scan(&consent)
	if stderrors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check consent of %q: %w", followerActorID, err)
	}
	return ConsentState(consent) == ConsentStateDeleted, nil
}
