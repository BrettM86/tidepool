package fanout

import (
	"context"
	"database/sql"
	stderrors "errors"
	"expvar"
	"fmt"
	"log/slog"

	"github.com/lib/pq"

	"tidepool/internal/ap"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// MetricStoredInboundRefusals counts acceptances of a remote author's post
// that announce nothing, by reason: no_stored_activity (no stored activity
// of the action's type produced the accepted CID), already_announced (the
// Announce of that activity was enqueued before: peers would ignore it
// again), body_unstorable (Postgres refuses the stored body as jsonb).
const MetricStoredInboundRefusals = "tidepool_fanout_stored_inbound_refusals"

var storedInboundRefusals = expvar.NewMap(MetricStoredInboundRefusals)

// announceStoredInbound announces, for a remote author's post in group (one
// Tidepool wrote into the author's repo from an activity the author
// delivered to the Group), the stored activity that produced the
// accepted record version: Announce{<stored Create>} for an ActionCreate,
// Announce{<stored Update>} for an ActionUpdate, chosen by acceptedCID and
// the action's type, never by recency alone (StoredInboundForRecordTx: of
// several activities of that type producing the CID, the latest). The
// activity is embedded as the author sent it; nothing is translated,
// fetched or minted. The inner author is the post's author DID and the
// object the post's at-uri, as for a native post. A Create's Announce is
// the subject's outbox item; an Update leaves the outbox item as it was.
// The author's delete is announced by the direct write path, in the
// transaction that deletes the record, so a Delete decided here announces
// nothing.
//
// announced=false means nothing was enqueued, and the caller leaves
// LastAnnouncedCID where it was: the author opted out (a persona's
// federation preference, or the bridged actor's withdrawn consent); no stored activity
// of the action's type produced the CID (Coves moved its acceptance back to
// a version only the Create produced, say); the Announce of that activity
// was enqueued before, so peers, who apply an activity id once, would
// ignore it; or Postgres refuses its body as jsonb. The last three are
// counted (MetricStoredInboundRefusals) and logged, never retried.
//
// replaying is the resume replay of an owed Update whose Announce was
// cancelled at claim while the Group did not federate: the Announce enqueued
// before is not refused but sent again under its id (store.ReviveGroupNotFederatingTx).
func (s *Service) announceStoredInbound(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity,
	next *store.AnnounceState, action Action, acceptedCID string, replaying bool) (bool, error) {
	var activityType string
	switch action {
	case ActionCreate:
		activityType = ap.TypeCreate
	case ActionUpdate:
		activityType = ap.TypeUpdate
	default:
		s.logger.DebugContext(ctx, "fanout: remote post's delete is announced by the direct write path",
			slog.String("group", group.DID), slog.String("subject", next.SubjectURI))
		return false, nil
	}
	// The author is a bridged actor, not a persona: ap_actors holds no
	// opt-out for them, their bridged_actors consent does.
	federates, err := s.bridgedAuthorMayFederateTx(ctx, tx, next.AuthorDID)
	if err != nil {
		return false, err
	}
	if !federates {
		s.logger.InfoContext(ctx, "fanout: author opted out, not announced",
			slog.String("group", group.DID), slog.String("subject", next.SubjectURI))
		return false, nil
	}
	refuse := func(reason, message string, attrs ...any) (bool, error) {
		storedInboundRefusals.Add(reason, 1)
		s.logger.WarnContext(ctx, message, append([]any{slog.String("group", group.DID),
			slog.String("subject", next.SubjectURI), slog.String("accepted_cid", acceptedCID)}, attrs...)...)
		return false, nil
	}
	stored, err := store.StoredInboundForRecordTx(ctx, tx, group.DID, next.SubjectURI, activityType, acceptedCID)
	if err != nil {
		return false, err
	}
	if stored == nil {
		return refuse("no_stored_activity",
			"fanout: no stored activity of the remote post produced the accepted version, not announced",
			slog.String("activity_type", activityType))
	}
	announceID, err := GroupReannounceID(group.ActorID, stored.ActivityID)
	if err != nil {
		return false, fmt.Errorf("re-announce of %s: %w", stored.ActivityID, err)
	}
	sent, err := store.OutboundActivityExistsTx(ctx, tx, announceID)
	if err != nil {
		return false, err
	}
	if sent && !replaying {
		return refuse("already_announced",
			"fanout: the accepted version's activity was announced before, peers would not apply it again; not announced",
			slog.String("activity", stored.ActivityID))
	}
	payload, err := GroupReannouncePayload(group.ActorID, announceID, stored.Body)
	if err != nil {
		return refuse("body_unstorable", "fanout: stored activity cannot be embedded, not announced",
			slog.String("activity", stored.ActivityID), slog.Any("error", err))
	}
	if err := store.ProbeJSONBTx(ctx, tx, payload); err != nil {
		if !permanentStoreRefusal(err) {
			return false, err
		}
		return refuse("body_unstorable", "fanout: Postgres refuses the stored activity as jsonb, not announced",
			slog.String("activity", stored.ActivityID), slog.Any("error", err))
	}
	inboxes, err := s.followers.AcceptedInboxesTx(ctx, tx, group.DID)
	if err != nil {
		return false, err
	}
	// The author's own host is sent nothing (ReannounceInboxes).
	inboxes = ReannounceInboxes(stored.ActivityID, inboxes)
	if err := s.enqueuer.EnqueueGroupAnnounce(ctx, tx, group.DID, group.ActorID, next.AuthorDID,
		&outbound.TranslatedActivity{
			ActivityID:  announceID,
			Kind:        ap.TypeAnnounce,
			Payload:     payload,
			InnerKind:   stored.ActivityType,
			ObjectATURI: next.SubjectURI,
		}, inboxes); err != nil {
		return false, err
	}
	if replaying {
		if err := store.ReviveGroupNotFederatingTx(ctx, tx, announceID, inboxes); err != nil {
			return false, err
		}
	}
	next.AnnounceSeq++
	if action == ActionCreate {
		next.OutboxItem = payload
	}
	return true, nil
}

// permanentStoreRefusal reports whether err carries SQLSTATE class 22 (data
// exception) or 54 (program limit exceeded): deterministic for the same
// value, so a retry fails the same way.
func permanentStoreRefusal(err error) bool {
	var pqErr *pq.Error
	if stderrors.As(err, &pqErr) {
		class := pqErr.Code.Class()
		return class == "22" || class == "54"
	}
	return false
}
