package fanout

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	stderrors "errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"

	"tidepool/internal/outbound"
	"tidepool/internal/personas"
	"tidepool/internal/store"
)

// authorAccountDeleteIDVersionTag versions the preimage of the ids of a
// Group's Announce of the service Person's Delete of a subject whose remote
// author deleted their account.
const authorAccountDeleteIDVersionTag = "tidepool:group-author-account-delete:v1"

// AuthorAccountDeletedSummary is the summary of the service Person's Delete
// of a subject whose remote author deleted their account.
const AuthorAccountDeletedSummary = "Author account deleted"

// AuthorBannedByInstanceSummary is the summary of the service Person's Delete
// of a subject whose remote author their home instance site-banned with
// removeData.
const AuthorBannedByInstanceSummary = "Author banned by their instance"

// AuthorOptedOutSummary is the summary of the service Person's Delete of a
// subject whose remote author withdrew bridging consent (#nobridge/#nobot),
// which scrubbed their records.
const AuthorOptedOutSummary = "Author withdrew consent to bridging"

// AuthorAccountDeleteAnnounce is the Group's Announce of the service
// moderation Person's Delete of objectID, the AP id of subjectURI, a remote
// author's post or comment, once that author deleted their account
// (Delete{Person}). Nothing of the author's names the subject to re-announce
// (Lemmy 0.19 rejects an Announce of the Delete{Person}: the Person is not
// part of the community) and Tidepool cannot sign as the author, so the
// Group announces a moderation Delete, as for an author account takedown.
// summary says why (AuthorAccountDeletedSummary,
// AuthorBannedByInstanceSummary for a site ban with removeData, or
// AuthorOptedOutSummary for a #nobridge opt-out); peers' public modlogs
// show it.
// Both ids are deterministic per (Group actor id, subject), on the Group
// actor id's origin, so the resume replay re-sends the same activity. The
// row records the subject (ObjectATURI), so a claim-time cancel records the
// subject's Delete owed (store.RecordOwedFromCancelledAnnounceTx).
func AuthorAccountDeleteAnnounce(groupActorID, serviceActorID, objectID, subjectURI, summary string) (*outbound.TranslatedActivity, error) {
	parsed, err := url.Parse(groupActorID)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("the Group actor id %q is not an absolute URL", groupActorID)
	}
	id := func(part string) string {
		digest := sha256.Sum256([]byte(strings.Join([]string{authorAccountDeleteIDVersionTag, groupActorID, subjectURI, part}, "\n")))
		return parsed.Scheme + "://" + parsed.Host + "/ap/activity/" + hex.EncodeToString(digest[:])
	}
	activity, err := outbound.GroupAnnounceRemoval(outbound.GroupRemoval{
		GroupActorID: groupActorID,
		ActorID:      serviceActorID,
		ObjectID:     objectID,
		Summary:      summary,
		DeleteID:     id("delete"),
	}, id("announce"))
	if err != nil {
		return nil, fmt.Errorf("build the author account Delete of %s: %w", subjectURI, err)
	}
	activity.ObjectATURI = subjectURI
	return activity, nil
}

// replayAuthorAccountDeleteTx enqueues, on tx, the owed Delete of next, a
// remote author's subject with no stored Delete (the author deleted their
// account): AuthorAccountDeleteAnnounce, with the deliveries of an earlier
// enqueue under the same id cancelled at claim while the Group did not
// federate revived. With the service Person absent nothing is sent and the
// Delete stays owed.
func (s *Service) replayAuthorAccountDeleteTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity,
	next *store.AnnounceState, objectID string) (bool, error) {
	serviceActorID, err := personas.ServiceModeratorActorID(ctx, s.apActors)
	if err != nil {
		return false, err
	}
	if serviceActorID == "" {
		// Warned once while the Person stays absent: every RetryOwed pass
		// comes back here until it is minted.
		log := s.logger.DebugContext
		if s.serviceModeratorAbsentLogged.CompareAndSwap(false, true) {
			log = s.logger.WarnContext
		}
		log(ctx, "fanout: the service moderation Person is absent, author account Delete still owed",
			slog.String("group", group.DID), slog.String("subject", next.SubjectURI))
		return false, nil
	}
	s.serviceModeratorAbsentLogged.Store(false)
	summary, err := s.authorRetractionSummaryTx(ctx, tx, next)
	if err != nil {
		return false, err
	}
	activity, err := AuthorAccountDeleteAnnounce(group.ActorID, serviceActorID, objectID, next.SubjectURI, summary)
	if err != nil {
		return false, err
	}
	inboxes, err := s.followers.AcceptedInboxesTx(ctx, tx, group.DID)
	if err != nil {
		return false, fmt.Errorf("followers of %s: %w", group.DID, err)
	}
	if err := s.enqueuer.EnqueueGroupAnnounce(ctx, tx, group.DID, group.ActorID, "", activity, inboxes); err != nil {
		return false, fmt.Errorf("enqueue the author account Delete of %s: %w", next.SubjectURI, err)
	}
	if err := store.ReviveGroupNotFederatingTx(ctx, tx, activity.ActivityID, inboxes); err != nil {
		return false, fmt.Errorf("revive the author account Delete of %s: %w", next.SubjectURI, err)
	}
	next.OutboxItem = nil
	return true, nil
}

// authorRetractionSummaryTx is the summary of the owed Delete of next, a
// remote author's subject with no stored Delete: the reason recorded when
// the retraction was applied (store.AnnounceStates.RecordAuthorRetractionSummaryTx),
// so a consent restore before the replay cannot change it (final review r11
// S10). A row recorded before migration 114 has none, and the author's
// consent decides, read now: AuthorAccountDeletedSummary when the author's
// bridged account is deleted, AuthorOptedOutSummary when they withdrew
// bridging consent, else AuthorBannedByInstanceSummary (their home instance
// site-banned them with removeData, the other path that retracts such a
// subject).
func (s *Service) authorRetractionSummaryTx(ctx context.Context, tx *sql.Tx, next *store.AnnounceState) (string, error) {
	recorded, err := s.states.AuthorRetractionSummaryTx(ctx, tx, next.GroupDID, next.SubjectURI)
	if err != nil {
		return "", err
	}
	if recorded != "" {
		return recorded, nil
	}
	authorDID := next.AuthorDID
	var consent string
	err = tx.QueryRowContext(ctx, `SELECT consent_state FROM bridged_actors WHERE did = $1`, authorDID).Scan(&consent)
	if err != nil && !stderrors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("consent of %s: %w", authorDID, err)
	}
	switch consent {
	case string(store.ConsentStateDeleted):
		return AuthorAccountDeletedSummary, nil
	case string(store.ConsentStateNoBridge):
		return AuthorOptedOutSummary, nil
	}
	return AuthorBannedByInstanceSummary, nil
}
