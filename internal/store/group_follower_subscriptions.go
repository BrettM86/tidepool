package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"

	"tidepool/internal/errors"
)

// ErrSubscriptionSuperseded reports that a follower row is no longer in the
// state a record write or deletion was made for, and the repo commit carrying
// it rolls back. For MarkSubscribedTx (a record write) the row is gone, being
// removed or already holds a record, so no record is left without its row.
// For DeleteRemovedTx and WithholdSubscribedTx (a record deletion) the row
// was followed again or changed state, so its record is kept.
var ErrSubscriptionSuperseded = stderrors.New("store: follower subscription superseded")

// GroupFollowerSubscription is a follower row's subscription columns.
// FollowerDID and URI are empty until a record is written.
type GroupFollowerSubscription struct {
	GroupDID, FollowerActorID, FollowerInbox string
	State, FollowerDID, URI                  string
}

// GroupFollowerSubscriptions reads and writes the subscription columns of
// group_followers for the follower subscription component.
type GroupFollowerSubscriptions struct {
	db *sql.DB
}

// NewGroupFollowerSubscriptions returns the postgres GroupFollowerSubscriptions.
func NewGroupFollowerSubscriptions(db *sql.DB) *GroupFollowerSubscriptions {
	return &GroupFollowerSubscriptions{db: db}
}

const groupFollowerSubscriptionColumns = `group_did, follower_actor_id, follower_inbox,
	subscription_state, COALESCE(follower_did, ''), COALESCE(subscription_uri, '')`

func scanGroupFollowerSubscription(row interface{ Scan(...any) error }) (GroupFollowerSubscription, error) {
	var s GroupFollowerSubscription
	err := row.Scan(&s.GroupDID, &s.FollowerActorID, &s.FollowerInbox, &s.State, &s.FollowerDID, &s.URI)
	return s, err
}

// Get returns (group, follower)'s subscription columns, or a NotFound error.
func (s *GroupFollowerSubscriptions) Get(ctx context.Context, groupDID, followerActorID string) (GroupFollowerSubscription, error) {
	sub, err := scanGroupFollowerSubscription(s.db.QueryRowContext(ctx, `
		SELECT `+groupFollowerSubscriptionColumns+`
		FROM group_followers WHERE group_did = $1 AND follower_actor_id = $2`,
		groupDID, followerActorID))
	if stderrors.Is(err, sql.ErrNoRows) {
		return GroupFollowerSubscription{}, errors.NewNotFoundError("group follower", followerActorID)
	}
	if err != nil {
		return GroupFollowerSubscription{}, fmt.Errorf("get subscription of follower of %q: %w", groupDID, err)
	}
	return sub, nil
}

// MarkConsentWithheld moves a pending follower to SubscriptionConsentWithheld
// and reports whether it did. Any other state is left alone.
func (s *GroupFollowerSubscriptions) MarkConsentWithheld(ctx context.Context, groupDID, followerActorID string) (bool, error) {
	result, err := s.db.ExecContext(ctx, `
		UPDATE group_followers SET subscription_state = $3, updated_at = now()
		WHERE group_did = $1 AND follower_actor_id = $2 AND subscription_state = $4`,
		groupDID, followerActorID, SubscriptionConsentWithheld, SubscriptionPending)
	if err != nil {
		return false, fmt.Errorf("mark consent withheld for follower of %q: %w", groupDID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("mark consent withheld for follower of %q: rows affected: %w", groupDID, err)
	}
	return affected > 0, nil
}

// ListInState returns up to limit rows in state, ordered by (Group, follower)
// and starting after the (afterGroupDID, afterFollowerActorID) key; empty
// strings start at the beginning. Pending rows are listed only while
// accepted.
func (s *GroupFollowerSubscriptions) ListInState(ctx context.Context, state, afterGroupDID, afterFollowerActorID string, limit int) ([]GroupFollowerSubscription, error) {
	return s.list(ctx, state+" follower subscriptions", `
		SELECT `+groupFollowerSubscriptionColumns+`
		FROM group_followers
		WHERE subscription_state = $1
		  AND (subscription_state <> $5 OR state = $6)
		  AND (group_did, follower_actor_id) > ($2, $3)
		ORDER BY group_did, follower_actor_id
		LIMIT $4`, state, afterGroupDID, afterFollowerActorID, limit, SubscriptionPending, GroupFollowerAccepted)
}

// MarkSubscribedTx locks (group, follower)'s row on tx and marks it
// SubscriptionSubscribed with followerDID and the record's uri. It is the
// side effect of the record's repo commit: a row that is gone, not pending,
// or already holds a record yields ErrSubscriptionSuperseded, which rolls the
// record back with it.
func (s *GroupFollowerSubscriptions) MarkSubscribedTx(ctx context.Context, tx *sql.Tx, groupDID, followerActorID, followerDID, uri string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	locked, err := lockGroupFollowerSubscription(ctx, tx, groupDID, followerActorID)
	if err != nil {
		return err
	}
	if locked == nil || locked.State != SubscriptionPending || locked.URI != "" {
		return ErrSubscriptionSuperseded
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE group_followers
		SET subscription_state = $3, follower_did = $4, subscription_uri = $5, updated_at = now()
		WHERE group_did = $1 AND follower_actor_id = $2`,
		groupDID, followerActorID, SubscriptionSubscribed, followerDID, uri); err != nil {
		return fmt.Errorf("mark follower of %q subscribed: %w", groupDID, err)
	}
	return nil
}

// DeleteRemovedTx locks (group, follower)'s row on tx and deletes it if it is
// still SubscriptionRemoving with record uri. It is the side effect of the
// record's deletion commit: a row followed again meanwhile (or otherwise
// changed) yields ErrSubscriptionSuperseded, which keeps the record. A row
// already gone is nothing to do.
func (s *GroupFollowerSubscriptions) DeleteRemovedTx(ctx context.Context, tx *sql.Tx, groupDID, followerActorID, uri string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	locked, err := lockGroupFollowerSubscription(ctx, tx, groupDID, followerActorID)
	if err != nil {
		return err
	}
	if locked == nil {
		return nil
	}
	if locked.State != SubscriptionRemoving || locked.URI != uri {
		return ErrSubscriptionSuperseded
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM group_followers WHERE group_did = $1 AND follower_actor_id = $2`,
		groupDID, followerActorID); err != nil {
		return fmt.Errorf("delete removed follower of %q: %w", groupDID, err)
	}
	return nil
}

// WithholdSubscribedTx locks (group, follower)'s row on tx and moves it from
// SubscriptionSubscribed with record uri to SubscriptionConsentWithheld,
// clearing its DID and URI: the follower stays a follower for fan-out and is
// no longer counted. It is the side effect of the record's deletion commit:
// a row in any other state, or holding another record, yields
// ErrSubscriptionSuperseded, which keeps the record. A row already gone is
// nothing to do.
func (s *GroupFollowerSubscriptions) WithholdSubscribedTx(ctx context.Context, tx *sql.Tx, groupDID, followerActorID, uri string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	locked, err := lockGroupFollowerSubscription(ctx, tx, groupDID, followerActorID)
	if err != nil {
		return err
	}
	if locked == nil {
		return nil
	}
	if locked.State != SubscriptionSubscribed || locked.URI != uri {
		return ErrSubscriptionSuperseded
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE group_followers
		SET subscription_state = $3, follower_did = NULL, subscription_uri = NULL, updated_at = now()
		WHERE group_did = $1 AND follower_actor_id = $2`,
		groupDID, followerActorID, SubscriptionConsentWithheld); err != nil {
		return fmt.Errorf("withhold subscription of follower of %q: %w", groupDID, err)
	}
	return nil
}

// ListRemovingOf returns followerActorID's rows in SubscriptionRemoving, for
// every Group.
func (s *GroupFollowerSubscriptions) ListRemovingOf(ctx context.Context, followerActorID string) ([]GroupFollowerSubscription, error) {
	return s.list(ctx, "removing follower subscriptions", `
		SELECT `+groupFollowerSubscriptionColumns+`
		FROM group_followers
		WHERE follower_actor_id = $1 AND subscription_state = $2
		ORDER BY group_did`, followerActorID, SubscriptionRemoving)
}

// ListSubscribedWithoutConsent returns up to limit SubscriptionSubscribed
// rows whose follower's bridged identity no longer consents (nobridge or
// deleted): their records must go while the follow stays. Rows are ordered
// by (Group, follower) and start after the (afterGroupDID,
// afterFollowerActorID) key; empty strings start at the beginning.
func (s *GroupFollowerSubscriptions) ListSubscribedWithoutConsent(ctx context.Context, afterGroupDID, afterFollowerActorID string, limit int) ([]GroupFollowerSubscription, error) {
	return s.list(ctx, "subscribed followers without consent", `
		SELECT `+groupFollowerSubscriptionColumns+`
		FROM group_followers
		WHERE subscription_state = $1
		  AND follower_actor_id IN (
		      SELECT ap_actor_id FROM bridged_actors WHERE consent_state <> $2)
		  AND (group_did, follower_actor_id) > ($4, $5)
		ORDER BY group_did, follower_actor_id
		LIMIT $3`, SubscriptionSubscribed, string(ConsentStateOK), limit, afterGroupDID, afterFollowerActorID)
}

func (s *GroupFollowerSubscriptions) list(ctx context.Context, what, query string, args ...any) ([]GroupFollowerSubscription, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", what, err)
	}
	defer func() { _ = rows.Close() }()
	var out []GroupFollowerSubscription
	for rows.Next() {
		sub, err := scanGroupFollowerSubscription(rows)
		if err != nil {
			return nil, fmt.Errorf("list %s: scan: %w", what, err)
		}
		out = append(out, sub)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list %s: %w", what, err)
	}
	return out, nil
}

// lockGroupFollowerSubscription reads (group, follower)'s row FOR UPDATE on
// tx; nil when there is none.
func lockGroupFollowerSubscription(ctx context.Context, tx *sql.Tx, groupDID, followerActorID string) (*GroupFollowerSubscription, error) {
	sub, err := scanGroupFollowerSubscription(tx.QueryRowContext(ctx, `
		SELECT `+groupFollowerSubscriptionColumns+`
		FROM group_followers WHERE group_did = $1 AND follower_actor_id = $2
		FOR UPDATE`, groupDID, followerActorID))
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lock follower of %q: %w", groupDID, err)
	}
	return &sub, nil
}
