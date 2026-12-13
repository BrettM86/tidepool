package fanout

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"tidepool/internal/acceptrec"
	"tidepool/internal/consume"
	"tidepool/internal/moderationactor"
	"tidepool/internal/outbound"
	"tidepool/internal/personas"
	"tidepool/internal/store"
)

// removalEvent is one community removal commit, parsed.
type removalEvent struct {
	groupDID  string
	sourceKey string
	operation string
	// source is the record's source row (a create or update); a delete finds
	// its row by sourceKey.
	source store.RemovalSource
}

// HandleRemovalRecord consumes one social.coves.community.removal commit in
// a community repo (repoDID). rkey is acceptrec.SubjectRKey of the removed
// subject's at-uri. A delete carries no CID and a nil record.
//
// The record is one removal source of its subject in the Group (keyed by
// the record's at-uri): when the subject's source set becomes non-empty the
// Group announces a Delete with the record's code as summary, acted by the
// moderator the record names when they can act (moderationactor.Resolve),
// else by the service Person; when the set empties, the service Person's
// Undo of that Delete (Decide holds the post rules). A subject the Group
// never announced records the source and announces nothing, as does a Group
// that does not federate (the transition is recorded, for its replay). With
// the switch off it is applied all the same: nothing federates, so the
// transition is recorded for the owed-transition retry to send once the
// switch is back on, and the subject is not served meanwhile. It returns
// consume.ErrSkipUnclaimed when the repo is not a minted hosted Group, and
// consume.ErrPermanentEvent for a malformed record.
func (s *Service) HandleRemovalRecord(ctx context.Context, repoDID, rkey, operation, cid string, record map[string]any) error {
	minted, err := s.hosted.IsMintedGroup(ctx, repoDID)
	if err != nil {
		return err
	}
	if !minted {
		return consume.ErrSkipUnclaimed
	}
	event := removalEvent{
		groupDID:  repoDID,
		sourceKey: "at://" + repoDID + "/" + consume.CollectionRemoval + "/" + rkey,
		operation: operation,
	}
	switch operation {
	case operationCreate, operationUpdate:
		source, err := parseRemoval(repoDID, rkey, event.sourceKey, cid, record)
		if err != nil {
			return err
		}
		event.source = source
	case operationDelete:
	default:
		return fmt.Errorf("%w: removal operation %s", consume.ErrPermanentEvent, strconv.Quote(operation))
	}
	return s.applyRemovalTx(ctx, event)
}

// parseRemoval reads the removal source a removal record stands for: its
// subject (a post or comment, at the subject's removal key), code and
// moderator.
func parseRemoval(groupDID, rkey, sourceKey, cid string, record map[string]any) (store.RemovalSource, error) {
	subject, _ := record["subject"].(map[string]any)
	uri, _ := subject["uri"].(string)
	parsed, err := syntax.ParseATURI(uri)
	if err != nil || parsed.RecordKey() == "" {
		return store.RemovalSource{}, fmt.Errorf("%w: removal %s names no subject", consume.ErrPermanentEvent, strconv.Quote(rkey))
	}
	if collection := parsed.Collection().String(); collection != consume.CollectionPostV2 && collection != consume.CollectionComment {
		return store.RemovalSource{}, fmt.Errorf("%w: removal %s names %s, not a post or comment",
			consume.ErrPermanentEvent, strconv.Quote(rkey), strconv.Quote(uri))
	}
	if acceptrec.SubjectRKey(uri) != rkey {
		return store.RemovalSource{}, fmt.Errorf("%w: removal %s is not at its subject's key", consume.ErrPermanentEvent, strconv.Quote(rkey))
	}
	code, _ := record["code"].(string)
	moderatorDID, _ := record["moderator"].(string)
	return store.RemovalSource{
		GroupDID:     groupDID,
		SourceKind:   store.RemovalSourceCommunityRemoval,
		SourceKey:    sourceKey,
		SubjectURI:   uri,
		Code:         code,
		ModeratorDID: moderatorDID,
		RecordCID:    cid,
	}, nil
}

// applyRemovalTx applies one removal commit in one transaction. Lock order:
// hosted_communities row, the subject's state row (a comment's thread
// ancestors first, lockThreadTx), for a restore the held replies it may
// announce (lockHeldThreadTx), the author's and the moderator's ap_actors
// rows (shared), the held replies' authors' (DID order), the subject locks
// (the subject's and the held replies', one call), then delivery rows.
func (s *Service) applyRemovalTx(ctx context.Context, event removalEvent) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin removal in %s: %w", event.groupDID, err)
	}
	defer func() { _ = tx.Rollback() }()

	federation, err := s.lockGroup(ctx, tx, event.groupDID)
	if err != nil {
		return err
	}
	source := event.source
	if event.operation == operationDelete {
		standing, err := store.CommunityRemovalSourceTx(ctx, tx, event.groupDID, event.sourceKey)
		if err != nil {
			return err
		}
		if standing == nil {
			// A removal never recorded, or its delete consumed again.
			return nil
		}
		source = *standing
	}
	current, err := s.lockRemovalSubjectTx(ctx, tx, event.groupDID, source.SubjectURI)
	if err != nil {
		return err
	}
	kind, err := writeRemovalSourceTx(ctx, tx, source, event.operation != operationDelete)
	if err != nil {
		return err
	}
	if current == nil || kind == "" {
		// A subject the Group never held, or a source set that stays
		// non-empty (another source, or this record consumed again): the
		// source is recorded and nothing is announced.
		return s.commitRemoval(tx, event.groupDID, source.SubjectURI)
	}

	var heldAuthors, heldSubjects []string
	if kind == EventRemovalDelete {
		if heldAuthors, heldSubjects, err = s.lockHeldThreadTx(ctx, tx, current); err != nil {
			return err
		}
	}
	if _, err := store.LockActorConsentTx(ctx, tx, current.AuthorDID); err != nil {
		return err
	}
	if kind == EventRemovalCreate && source.ModeratorDID != "" && source.ModeratorDID != current.AuthorDID {
		if _, err := store.LockActorConsentTx(ctx, tx, source.ModeratorDID); err != nil {
			return err
		}
	}
	if err := lockActorsTx(ctx, tx, heldAuthors); err != nil {
		return err
	}
	if err := store.LockTakedownSubjectsTx(ctx, tx, append(heldSubjects, current.SubjectURI)...); err != nil {
		return err
	}
	if err := s.applyRemovalTransitionTx(ctx, tx, federation, current, source, kind, event.operation); err != nil {
		return err
	}
	return s.commitRemoval(tx, event.groupDID, current.SubjectURI)
}

// writeRemovalSourceTx adds (add) or removes source on tx and returns the
// transition of its subject's source set: EventRemovalCreate when it went
// from empty to non-empty, EventRemovalDelete when it emptied, "" when it
// stayed either.
func writeRemovalSourceTx(ctx context.Context, tx *sql.Tx, source store.RemovalSource, add bool) (EventKind, error) {
	before, err := store.RemovalSourceCountTx(ctx, tx, source.GroupDID, source.SubjectURI)
	if err != nil {
		return "", err
	}
	if add {
		err = store.UpsertRemovalSourceTx(ctx, tx, source)
	} else {
		err = store.DeleteRemovalSourceTx(ctx, tx, source.GroupDID, source.SourceKind, source.SourceKey, source.SubjectURI)
	}
	if err != nil {
		return "", err
	}
	after, err := store.RemovalSourceCountTx(ctx, tx, source.GroupDID, source.SubjectURI)
	if err != nil {
		return "", err
	}
	switch {
	case before == 0 && after > 0:
		return EventRemovalCreate, nil
	case before > 0 && after == 0:
		return EventRemovalDelete, nil
	}
	return "", nil
}

// applyRemovalTransitionTx applies to current, on tx, the transition kind
// of its source set that source's write caused: the removal (a Delete acted
// by the moderator source names when they can act, else by the service
// Person) or the restore (the service Person's Undo of it, then the
// current version when it changed: catchUpRestoreTx, then the replies held
// in the thread while it was removed: flushHeldThreadTx), as Decide holds.
// The caller holds the Group's row lock, current's state row lock, for a
// restore the held replies' rows (lockHeldThreadTx), the authors' (and
// source moderator's) ap_actors rows and the subject locks. A subject never
// announced (create_withheld, or a held reply) announces nothing; a held
// reply's restore announces its Create once its root post is announced. A
// Group that does not federate records the transition for its replay,
// except that a removed Group (removedGroupAnnouncesRemovalTx) still
// announces a removal of a subject its peers may hold.
func (s *Service) applyRemovalTransitionTx(ctx context.Context, tx *sql.Tx, federation store.FederationState,
	current *store.AnnounceState, source store.RemovalSource, kind EventKind, operation string) error {
	decision := Decide(subjectOf(current), Event{Kind: kind, Code: source.Code, SourceKey: source.SourceKey})
	next := *current
	next.State = string(decision.Next.State)
	next.RemovalHold = removalHoldOf(decision.Next)
	if kind == EventRemovalCreate && decision.Next.State == StateRemoved {
		serviceActorID, err := personas.ServiceModeratorActorID(ctx, s.apActors)
		if err != nil {
			return err
		}
		actor, err := moderationactor.Resolve(ctx, moderationactor.NewStoreLookup(tx), source.GroupDID,
			operation, source.ModeratorDID, serviceActorID, s.disabledActors)
		if err != nil {
			return err
		}
		// The source's own code: a re-removal that announces no Delete (a
		// held post whose restore is still owed) has no decision summary,
		// and the restore's Undo embeds the Delete peers hold.
		// An edit owed from a freeze (update_owed) is kept: it is not sent
		// while the subject is removed, and its restore sends it once after
		// the Undo{Delete} (catchUpRestoreTx, or the replay of a Group that
		// federates again).
		next.RemovalCode, next.RemovalActorID, next.RemovalAuthorDID = source.Code, actor.ActorID, actor.AuthorDID
	}
	action := decision.Action
	switch {
	case action == ActionNone:
	case neverSent(current):
		// Never announced: neither is its removal or restore.
		action = ActionNone
	case !federation.Federates(s.switchOn):
		announce, err := s.removedGroupAnnouncesRemovalTx(ctx, tx, federation, current, action)
		if err != nil {
			return err
		}
		if !announce {
			// Recorded, not sent: the Group's replay compares the source
			// set with the removal state last announced (AnnouncedRemoval).
			s.logger.InfoContext(ctx, "fanout: Group does not federate, removal transition recorded unsent",
				slog.String("action", string(action)),
				slog.String("group", source.GroupDID), slog.String("subject", current.SubjectURI))
			action = ActionNone
		}
	}
	if action != ActionNone {
		if err := s.announceModerationTx(ctx, tx, federation.Community, &next, action); err != nil {
			return err
		}
	}
	// One round for the catch-up Update and the thread flush after it: a
	// root Update refused for good does not hold the thread.
	round := &replayRound{}
	if decision.Action == ActionRestore {
		if err := s.catchUpRestoreTx(ctx, tx, federation.Community, &next, action == ActionRestore, round); err != nil {
			return err
		}
	}
	if err := s.states.UpsertTx(ctx, tx, next); err != nil {
		return err
	}
	if State(current.State) != StateAnnounced && decision.Next.State == StateAnnounced {
		// The restore lifts the removal: a delivery held on the subject is
		// released, read against the announced state written above.
		if _, err := s.deliveries.ReleaseHeldTx(ctx, tx, current.SubjectURI); err != nil {
			return fmt.Errorf("release deliveries held on %s: %w", current.SubjectURI, err)
		}
	}
	if decision.Action == ActionRestore && federation.Federates(s.switchOn) {
		if root := heldThreadRoot(&next); root != "" {
			return s.flushHeldThreadTx(ctx, tx, federation.Community, root, round)
		}
	}
	return nil
}

// removedGroupAnnouncesRemovalTx reports whether a Group that does not
// federate still announces action for current now (docs/PROTOCOL.md "Coves instance takedowns"): only a removal
// (a Delete) by a Group the shared predicate
// store.FederationState.AnnouncesRemovalsOnly holds for (removed by status
// or label; public, minted, neither frozen nor deleted; the switch on), of a
// subject some peer may hold (store.LockSubjectAnnouncesTx). Its Delete
// passes the worker's claim check while the Group is removed. The removal of
// a subject no peer may hold enqueues nothing and is recorded unsent; the
// removed Group's replay sends its Delete if a peer may hold it by then, and
// otherwise settles it with none (store.SettleUnheldRemovalTx). A restore of
// a removed Group would be cancelled at claim, so it is recorded too.
func (s *Service) removedGroupAnnouncesRemovalTx(ctx context.Context, tx *sql.Tx, federation store.FederationState,
	current *store.AnnounceState, action Action) (bool, error) {
	if action != ActionRemove || !federation.AnnouncesRemovalsOnly(s.switchOn) {
		return false, nil
	}
	return store.LockSubjectAnnouncesTx(ctx, tx, current.GroupDID, current.SubjectURI)
}

// removedBeforeFirstAnnounceTx reports, on tx, whether subjectURI (by
// authorDID) already has a removal source in groupDID when it is about to be
// announced for the first time. The removal record lives in the community's
// repo and the subject in its author's, so the firehose may deliver the
// removal first (or the subject's event may be parked, retried or
// deferred); a `!takedown` label standing on the subject, its author or the
// community, or a PDS takedown of its author's account, standing before the
// subject was in the Group, is honored here too, as the bridged label path
// honors stored labels, and recorded as the subject's source so its negation
// finds it. Such a subject is recorded removed and never announced
// (create_withheld): no Create, no 200 for its object, and no Delete or Undo
// of a subject peers never received.
//
// Each source kind is serialized with this read by a lock the caller holds:
// the Group's hosted_communities row lock for a removal record and a
// community label (both take it before writing), the author's account lock
// (store.LockAccountTx) for an account label or account status, and the
// subject's record label lock (store.LockRecordLabelTx) for a record label;
// the caller takes the last two before the Group's row. So a source either
// committed before this read, or its transaction lists the subject after
// this one commits.
func (s *Service) removedBeforeFirstAnnounceTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI, authorDID string) (bool, error) {
	if err := s.recordStandingLabelSourcesTx(ctx, tx, groupDID, subjectURI, authorDID); err != nil {
		return false, err
	}
	count, err := store.RemovalSourceCountTx(ctx, tx, groupDID, subjectURI)
	if err != nil {
		return false, err
	}
	if count > 0 {
		s.logger.InfoContext(ctx, "fanout: subject removed before its first announce, recorded removed and never announced",
			slog.String("group", groupDID), slog.String("subject", subjectURI))
	}
	return count > 0, nil
}

// commitRemoval commits a removal transaction and drops the Group's cached
// serving state.
func (s *Service) commitRemoval(tx *sql.Tx, groupDID, subjectURI string) error {
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit removal of %s in %s: %w", subjectURI, groupDID, err)
	}
	s.invalidateGroup(groupDID)
	return nil
}

// lockRemovalSubjectTx locks, on tx, the state row of subjectURI in groupDID
// and returns it (nil when the Group holds none). A comment's thread
// ancestors are locked first, as every comment path locks them.
func (s *Service) lockRemovalSubjectTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI string) (*store.AnnounceState, error) {
	// The thread references are immutable, so an unlocked read finds them.
	unlocked, err := s.states.Get(ctx, groupDID, subjectURI)
	if err != nil {
		return nil, err
	}
	if unlocked != nil && unlocked.SubjectKind == store.AnnounceSubjectComment && len(unlocked.Record) > 0 {
		var record map[string]any
		if err := json.Unmarshal(unlocked.Record, &record); err != nil {
			return nil, fmt.Errorf("decode comment %s: %w", subjectURI, err)
		}
		thread := commentEvent{groupDID: groupDID, rootURI: replyURI(record, "root"), parentURI: replyURI(record, "parent")}
		if thread.rootURI != "" && thread.parentURI != "" {
			if err := s.lockThreadTx(ctx, tx, thread); err != nil {
				return nil, err
			}
		}
	}
	return s.states.GetForUpdateTx(ctx, tx, groupDID, subjectURI)
}

// subjectOf is the rule input of a stored announce state.
func subjectOf(state *store.AnnounceState) Subject {
	return Subject{
		State:             State(state.State),
		LastAnnouncedCID:  state.LastAnnouncedCID,
		AcceptedCID:       state.AcceptedCID,
		Comment:           state.SubjectKind == store.AnnounceSubjectComment,
		acceptanceMissing: state.RemovalHold == store.RemovalHoldAcceptanceMissing,
		restoreOwed:       state.RemovalHold == store.RemovalHoldRestoreOwed,
	}
}

// removalHoldOf is the stored removal hold of a decided subject.
func removalHoldOf(subject Subject) string {
	switch {
	case subject.acceptanceMissing:
		return store.RemovalHoldAcceptanceMissing
	case subject.restoreOwed:
		return store.RemovalHoldRestoreOwed
	}
	return ""
}

// announceModerationTx enqueues on tx the Group's Announce of a removal
// (ActionRemove: a Delete of the subject with next.RemovalCode as summary,
// acted by next.RemovalActorID) or of a restore (ActionRestore: the service
// Person's Undo of that Delete, the embedded Delete acted by the service
// Person too, as Lemmy 1.0's undo_delete.rs requires the two actors to
// match). The object is the subject's AP id: a remote author's original
// object id, a native record's /ap/object URL. It records the Delete's id
// and the removal state announced on next. With no actor to act (the
// service Person absent), or no announced Delete to undo, nothing is
// enqueued, and that is logged.
func (s *Service) announceModerationTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity,
	next *store.AnnounceState, action Action) error {
	removal := outbound.GroupRemoval{
		GroupActorID: group.ActorID,
		ActorID:      next.RemovalActorID,
		Summary:      next.RemovalCode,
		DeleteID:     next.RemovalDeleteID,
	}
	innerAuthorDID := next.RemovalAuthorDID
	if action == ActionRestore {
		if !removalReachedPeers(next) {
			s.logger.WarnContext(ctx, "fanout: restore of a subject whose removal was never announced, not announced",
				slog.String("group", group.DID), slog.String("subject", next.SubjectURI))
			return nil
		}
		serviceActorID, err := personas.ServiceModeratorActorID(ctx, s.apActors)
		if err != nil {
			return err
		}
		removal.ActorID, innerAuthorDID = serviceActorID, ""
	}
	if removal.ActorID == "" {
		s.logger.WarnContext(ctx, "fanout: the service moderation Person is absent, removal transition not announced",
			slog.String("action", string(action)),
			slog.String("group", group.DID), slog.String("subject", next.SubjectURI))
		return nil
	}
	objectID, err := s.parentObjectID(ctx, next.SubjectURI)
	if err != nil {
		return err
	}
	removal.ObjectID = objectID
	next.AnnounceSeq++
	var activity *outbound.TranslatedActivity
	switch action {
	case ActionRemove:
		removal.DeleteID = consume.ActivityID(s.userOrigin, next.SubjectURI, "group removal delete", next.AnnounceSeq)
		activity, err = outbound.GroupAnnounceRemoval(removal,
			consume.ActivityID(s.userOrigin, next.SubjectURI, "group announce removal delete", next.AnnounceSeq))
	case ActionRestore:
		activity, err = outbound.GroupAnnounceRestore(removal,
			consume.ActivityID(s.userOrigin, next.SubjectURI, "group removal undo", next.AnnounceSeq),
			consume.ActivityID(s.userOrigin, next.SubjectURI, "group announce removal undo", next.AnnounceSeq))
	default:
		return fmt.Errorf("announce %s of %s: not a moderation action", action, next.SubjectURI)
	}
	if err != nil {
		return fmt.Errorf("build %s announce of %s: %w", action, next.SubjectURI, err)
	}
	inboxes, err := s.followers.AcceptedInboxesTx(ctx, tx, group.DID)
	if err != nil {
		return err
	}
	if err := s.enqueuer.EnqueueGroupAnnounce(ctx, tx, group.DID, group.ActorID, innerAuthorDID, activity, inboxes); err != nil {
		return err
	}
	if action == ActionRemove {
		next.RemovalDeleteID = removal.DeleteID
		next.AnnouncedRemoval = store.AnnouncedRemovalRemoved
	} else {
		next.AnnouncedRemoval = store.AnnouncedRemovalRestored
	}
	return nil
}

// catchUpRestoreTx brings peers, on tx, to the version Coves shows of a
// subject just restored (next, announced again): when its current version
// (AcceptedCID: a post's accepted CID, a comment's stored record) differs
// from the one peers last received (LastAnnouncedCID), one Update at it,
// built as an owed Update's replay is (replayUpdateTx), enqueued after the
// restore's Undo{Delete} on the same (Group, inbox) ordering keys. Edits made
// while the subject was removed announce nothing; this is their only
// announce. When the versions are equal, an Update owed from a freeze is
// stale (the subject was edited back to what peers hold) and is cleared,
// unless the latest Create or Update Announce of the subject was cancelled
// at its claim (store.LatestAnnounceCancelledTx): peers never received the
// version LastAnnouncedCID names, so the Update is still sent.
// sendNow is false when the restore itself was recorded unsent (the Group
// does not federate): the Update is recorded owed (update_owed) and the
// Group's replay sends it after the Undo. So is it while the subject's
// removal still stands at some peer (removalReachedPeers: its Undo was not
// enqueued, such as with the service Person absent): a peer ignores an
// Update of an object it holds removed. An Update that lacks its record or
// the author's persona is recorded owed too, for RetryOwed; one refused (the
// author opted out or banned) is not sent, as an edit's would not be. A
// comment whose thread root post may not carry it yet (threadRootMayCarry:
// still removed, its restore not yet sent, or its own Update owed) is left
// for the root's restore, which catches the thread up (flushHeldThreadTx):
// a peer refuses an Update under a removed post. A subject never announced
// (neverSent) is left as it is. A remote author's subject is caught up from
// what the author delivered (replayUpdateTx): a post's stored Update that
// produced the accepted version, such as an edit stored before the removal
// and accepted at the restore.
func (s *Service) catchUpRestoreTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity,
	next *store.AnnounceState, sendNow bool, round *replayRound) error {
	if State(next.State) != StateAnnounced || neverSent(next) || next.AcceptedCID == "" {
		return nil
	}
	if next.AcceptedCID == next.LastAnnouncedCID {
		if next.UnsentTransition != store.UnsentUpdateOwed {
			return nil
		}
		// LastAnnouncedCID advances when an Update is enqueued, so equal
		// versions mean peers hold it only when that Update reached them:
		// one cancelled at its claim (the Group stopped federating) is still
		// owed and is sent below.
		cancelled, err := store.LatestAnnounceCancelledTx(ctx, tx, next.GroupDID, next.SubjectURI)
		if err != nil {
			return err
		}
		if !cancelled {
			next.UnsentTransition = ""
			return nil
		}
	}
	if next.SubjectKind == store.AnnounceSubjectComment {
		root, err := s.states.GetTx(ctx, tx, next.GroupDID, storedReplyURI(next.Record, "root"))
		if err != nil {
			return err
		}
		if !threadRootMayCarry(root, round) {
			return nil
		}
	}
	if !sendNow || removalReachedPeers(next) {
		next.UnsentTransition = store.UnsentUpdateOwed
		return nil
	}
	sent, err := s.replayUpdateTx(ctx, tx, group, next, round)
	if err != nil {
		return err
	}
	switch {
	case sent:
		next.UnsentTransition = ""
	case round.needs[next.SubjectURI] != nil:
		next.UnsentTransition = store.UnsentUpdateOwed
	default:
		s.logger.InfoContext(ctx, "fanout: catch-up Update of a restored subject not sent (author may not federate, is banned, or the record is not stored)",
			slog.String("group", next.GroupDID), slog.String("subject", next.SubjectURI))
	}
	return nil
}

// removalReachedPeers reports whether some follower may hold state's
// removal: its Delete was announced, and its restore not to every follower
// (AnnouncedRemovalRemoved or AnnouncedRemovalPartial). Only then does a
// restore have a Delete to undo.
func removalReachedPeers(state *store.AnnounceState) bool {
	return state.RemovalDeleteID != "" && (state.AnnouncedRemoval == store.AnnouncedRemovalRemoved ||
		state.AnnouncedRemoval == store.AnnouncedRemovalPartial)
}

// resolveRemovalActorTx sets next's removal actor to the one who may act it
// now: the moderator it was decided for (RemovalAuthorDID) while they are
// still on the Group's roster with a persona and not opted out, else the
// service Person. A peer checks the actor against the community's
// moderators when the Delete arrives, so a moderator who left the roster
// since the removal cannot act it.
func (s *Service) resolveRemovalActorTx(ctx context.Context, tx *sql.Tx, groupDID string, next *store.AnnounceState) error {
	serviceActorID, err := personas.ServiceModeratorActorID(ctx, s.apActors)
	if err != nil {
		return err
	}
	actor, err := moderationactor.Resolve(ctx, moderationactor.NewStoreLookup(tx), groupDID,
		operationCreate, next.RemovalAuthorDID, serviceActorID, s.disabledActors)
	if err != nil {
		return err
	}
	next.RemovalActorID, next.RemovalAuthorDID = actor.ActorID, actor.AuthorDID
	return nil
}

var _ consume.CommunityRemovalHandler = (*Service)(nil)
