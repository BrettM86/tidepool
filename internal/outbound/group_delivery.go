package outbound

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// EnqueueGroupDelivery writes, on the caller's tx, a Group-signed activity
// (actor_did = groupDID, so the worker signs as the Group) and one delivery per
// inbox. Each delivery is ordered per (Group, inbox), so one stuck inbox holds
// only that Group's later work to it, and carries groupActorID as its kill
// switch community. The worker delivers it only while the Group federates and
// only to an inbox that follows it.
func (e *Enqueuer) EnqueueGroupDelivery(ctx context.Context, tx *sql.Tx, groupDID, groupActorID string, activity *ap.Object, inboxes []string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if groupDID == "" || groupActorID == "" {
		return errors.NewValidationError("group", "DID and actor id must not be empty")
	}
	if activity == nil || activity.ID == "" || activity.Type == "" {
		return errors.NewValidationError("activity", "must have an id and a type")
	}
	if len(inboxes) == 0 {
		return errors.NewValidationError("inboxes", "must not be empty")
	}
	payload, err := json.Marshal(activity)
	if err != nil {
		return fmt.Errorf("marshal group activity %s: %w", activity.ID, err)
	}
	return e.EnqueueGroupPayload(ctx, tx, groupDID, groupActorID, activity.ID, activity.Type, payload, inboxes)
}

// EnqueueGroupPayload is EnqueueGroupDelivery for an activity already
// encoded: payload is stored and sent byte for byte, so an embedded document
// (a Group's actor document inside its Update) keeps the exact shape it is
// served in. activityID and kind are the activity's id and type.
func (e *Enqueuer) EnqueueGroupPayload(ctx context.Context, tx *sql.Tx, groupDID, groupActorID, activityID, kind string,
	payload json.RawMessage, inboxes []string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if groupDID == "" || groupActorID == "" {
		return errors.NewValidationError("group", "DID and actor id must not be empty")
	}
	if activityID == "" || kind == "" || len(payload) == 0 {
		return errors.NewValidationError("activity", "must have an id, a type and a payload")
	}
	if len(inboxes) == 0 {
		return errors.NewValidationError("inboxes", "must not be empty")
	}
	return e.enqueueGroupRows(ctx, tx, groupActorID, store.OutboundActivity{
		ActivityID: activityID,
		ActorDID:   groupDID,
		Kind:       kind,
		Payload:    payload,
	}, inboxes)
}

// EnqueueGroupAnnounce writes, on the caller's tx, a Group-signed Announce
// (actor_did = groupDID) that wraps innerAuthorDID's activity, recording the
// inner author, the inner activity's kind and the announced subject
// (activity.ObjectATURI) on the row, and one delivery per
// distinct inbox, ordered and kill-switched as EnqueueGroupDelivery's are.
// An empty innerAuthorDID records no inner author: the wrapped actor has no
// DID (a remote voter without a Tidepool repo), so no per-author check
// applies to it. No inboxes (a Group nobody follows, or one followed only
// from the host of the remote activity it re-announces) writes nothing.
func (e *Enqueuer) EnqueueGroupAnnounce(ctx context.Context, tx *sql.Tx, groupDID, groupActorID, innerAuthorDID string,
	activity *TranslatedActivity, inboxes []string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if groupDID == "" || groupActorID == "" {
		return errors.NewValidationError("group", "DID and actor id must not be empty")
	}
	if activity == nil || activity.ActivityID == "" || activity.Kind != "Announce" || activity.InnerKind == "" {
		return errors.NewValidationError("activity", "must be an Announce with an id and an inner kind")
	}
	if len(inboxes) == 0 {
		return nil
	}
	return e.enqueueGroupRows(ctx, tx, groupActorID, store.OutboundActivity{
		ActivityID:     activity.ActivityID,
		ActorDID:       groupDID,
		Kind:           activity.Kind,
		Payload:        activity.Payload,
		ObjectATURI:    activity.ObjectATURI,
		InnerAuthorDID: sql.NullString{String: innerAuthorDID, Valid: innerAuthorDID != ""},
		InnerKind:      sql.NullString{String: activity.InnerKind, Valid: true},
	}, inboxes)
}

// enqueueGroupRows inserts a Group-signed activity row and one delivery per
// distinct inbox, each on the (Group, inbox) ordering key with the Group's
// actor id as its kill switch community.
func (e *Enqueuer) enqueueGroupRows(ctx context.Context, tx *sql.Tx, groupActorID string,
	row store.OutboundActivity, inboxes []string) error {
	if _, err := e.activities.InsertTx(ctx, tx, row); err != nil {
		return fmt.Errorf("insert group activity %s: %w", row.ActivityID, err)
	}
	stopped, err := e.stoppedFollowerHosts(ctx, tx, inboxes)
	if err != nil {
		return err
	}
	seen := make(map[string]bool, len(inboxes))
	held := map[string]string{}
	for _, inbox := range inboxes {
		if seen[inbox] {
			continue
		}
		seen[inbox] = true
		if _, err := e.deliveries.EnqueueTx(ctx, tx, store.OutboundDelivery{
			ActivityID:          row.ActivityID,
			TargetInbox:         inbox,
			OrderingKey:         groupOrderingKey(groupActorID, inbox),
			KillSwitchCommunity: groupActorID,
		}); err != nil {
			return fmt.Errorf("enqueue group delivery for %s: %w", row.ActivityID, err)
		}
		if host := hostOf(inbox); stopped[host] {
			held[inbox] = host
		}
	}
	if err := store.HoldNewGroupDeliveriesTx(ctx, tx, row.ActivityID, held, e.now()); err != nil {
		return err
	}
	if len(held) > 0 {
		e.logger.Info("group deliveries held: their hosts are dropped",
			"activity", row.ActivityID, "held", len(held))
	}
	return nil
}

// stoppedFollowerHosts returns the follower hosts whose new Group deliveries
// are written held (docs/PROTOCOL.md "Dead-follower shedding"): dropped hosts whose contact lock the enqueue
// took (store.ShedFanoutHostsTx). None without HostContacts.
func (e *Enqueuer) stoppedFollowerHosts(ctx context.Context, tx *sql.Tx, inboxes []string) (map[string]bool, error) {
	if e.hostContacts == nil {
		return nil, nil
	}
	hosts := make([]string, 0, len(inboxes))
	for _, inbox := range inboxes {
		hosts = append(hosts, hostOf(inbox))
	}
	stopped, err := store.ShedFanoutHostsTx(ctx, tx, hosts)
	if err != nil {
		return nil, fmt.Errorf("decide follower hosts: %w", err)
	}
	return stopped, nil
}

// groupOrderingKey is a Group delivery's serial line: the Group's actor id and
// the target inbox, joined by a space, which neither URL can contain.
func groupOrderingKey(groupActorID, inbox string) string {
	return groupActorID + " " + inbox
}
