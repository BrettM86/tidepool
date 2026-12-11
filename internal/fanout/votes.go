package fanout

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strconv"

	"github.com/lib/pq"

	"tidepool/internal/consume"
	"tidepool/internal/errors"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// HandleVote applies one social.coves.feed.vote commit in a native voter repo
// to the hosted Group its subject is in. A vote on a subject no hosted Group
// holds, and the delete of a vote the bridged path recorded, are
// consume.ErrSkipUnclaimed. A create or update on a subject the Group
// announced is announced as the voter's Like or Dislike while the Group
// federates, the voter has not opted out and no ban is in force on them; a
// re-cast at the same key is a new activity. A delete announces the Undo of
// the live vote, and nothing for a vote that was never announced. With the
// switch off a cast or edit is skipped unclaimed, but a delete of a hosted
// Group's vote is still retracted here, with its Undo owed to RetryOwed: the
// bridged path would send a bare persona Undo instead of the Group's.
func (s *Service) HandleVote(ctx context.Context, voterDID, rkey, operation, cid string, record map[string]any) error {
	if !s.switchOn && operation != operationDelete {
		return consume.ErrSkipUnclaimed
	}
	voteURI := "at://" + voterDID + "/" + consume.CollectionVote + "/" + rkey
	switch operation {
	case operationCreate, operationUpdate:
		direction, _ := record["direction"].(string)
		if direction != "up" && direction != "down" {
			// An open enum: the bridged path leaves it unclaimed for a later
			// build.
			return consume.ErrSkipUnclaimed
		}
		subjectURI := refURI(record, "subject")
		if subjectURI == "" {
			return consume.ErrSkipUnclaimed
		}
		subject, err := s.states.GetBySubject(ctx, subjectURI)
		if err != nil {
			return err
		}
		if subject == nil {
			return consume.ErrSkipUnclaimed
		}
		cast := voteCast{
			groupDID: subject.GroupDID, voterDID: voterDID, voteURI: voteURI,
			subjectURI: subjectURI, direction: direction, cid: cid,
		}
		return s.withPersona(ctx, voterDID, func(actorID string) error {
			return s.castVoteTx(ctx, cast, actorID)
		})
	case operationDelete:
		stored, err := s.votes.GetByATURI(ctx, voteURI)
		if errors.IsNotFound(err) {
			// No vote was ever recorded (refused, withheld, or never in a
			// hosted Group): no Undo may be sent for it. Claimed, as the
			// bridged path claims it.
			return nil
		}
		if err != nil {
			return fmt.Errorf("read vote %s: %w", voteURI, err)
		}
		minted, err := s.hosted.IsMintedGroup(ctx, stored.CommunityDID)
		if err != nil {
			return err
		}
		if !minted {
			return consume.ErrSkipUnclaimed
		}
		return s.withPersona(ctx, voterDID, func(actorID string) error {
			return s.retractVoteTx(ctx, stored.CommunityDID, voterDID, voteURI, actorID)
		})
	default:
		return fmt.Errorf("%w: vote operation %s", consume.ErrPermanentEvent, strconv.Quote(operation))
	}
}

// refURI reads a strong-ref's uri out of a record.
func refURI(record map[string]any, name string) string {
	ref, _ := record[name].(map[string]any)
	uri, _ := ref["uri"].(string)
	return uri
}

// voteCast is one vote create or update bound to the Group its subject is
// in.
type voteCast struct {
	groupDID   string
	voterDID   string
	voteURI    string
	subjectURI string
	direction  string
	cid        string
}

// castVoteTx records and announces one vote cast in one transaction. Lock
// order: hosted_communities row, the subject's state row, the voter's
// ap_actors row (shared), the subject's takedown lock, the vote row, then
// delivery rows. A re-cast cancels the held deliveries of the Announce it
// replaces, even when the re-cast itself is refused (a ban or an opt-out).
func (s *Service) castVoteTx(ctx context.Context, cast voteCast, actorID string) error {
	groupDID, voterDID, voteURI := cast.groupDID, cast.voterDID, cast.voteURI
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin vote announce in %s: %w", groupDID, err)
	}
	defer func() { _ = tx.Rollback() }()

	federation, err := s.lockGroup(ctx, tx, groupDID)
	if err != nil {
		return err
	}
	subject, err := s.states.GetForUpdateTx(ctx, tx, groupDID, cast.subjectURI)
	if err != nil {
		return err
	}
	if !announcedSubject(subject) {
		s.logger.InfoContext(ctx, "fanout: vote's subject is not announced in its Group, not announced",
			slog.String("group", groupDID), slog.String("vote", voteURI), slog.String("subject", cast.subjectURI))
		return nil
	}
	if !federation.Federates(s.switchOn) {
		s.logger.InfoContext(ctx, "fanout: Group does not federate, vote not announced",
			slog.String("group", groupDID), slog.String("vote", voteURI))
		return nil
	}
	if _, err := store.LockActorConsentTx(ctx, tx, voterDID); err != nil {
		return err
	}
	if err := store.LockTakedownSubjectsTx(ctx, tx, cast.subjectURI); err != nil {
		return err
	}
	existing, err := store.OutboundVoteForUpdateTx(ctx, tx, voteURI)
	switch {
	case errors.IsNotFound(err):
		existing = nil
	case err != nil:
		return err
	case existing.RetractionActivityID == "" && existing.RecordCID == cast.cid:
		// A replay of the vote already announced.
		return nil
	case existing.RetractionActivityID == "":
		// A re-cast replaces the live vote, whether or not the replacement
		// is announced: a held delivery of the replaced vote's Announce must
		// never be released.
		if err := store.CancelHeldVoteTx(ctx, tx,
			outbound.GroupVoteAnnounceID(s.userOrigin, voteURI, operationCreate, existing.ActivitySeq)); err != nil {
			return err
		}
	}
	refused, err := s.refuseBanned(ctx, tx, groupDID, voterDID, voteURI)
	if err != nil {
		return err
	}
	if refused {
		return tx.Commit()
	}
	federates, err := s.states.AuthorMayFederateTx(ctx, tx, voterDID)
	if err != nil {
		return err
	}
	if !federates {
		s.logger.InfoContext(ctx, "fanout: voter opted out, vote not announced",
			slog.String("group", groupDID), slog.String("vote", voteURI))
		return tx.Commit()
	}

	var seq int
	if existing != nil {
		// The next activity of this vote: a re-cast, or a new cast after its
		// retraction. The upsert bumps the stored seq to the same value.
		seq = existing.ActivitySeq + 1
	} else if seq, err = s.unusedVoteSeqTx(ctx, tx, voteURI); err != nil {
		return err
	}
	voterActorID, err := s.personaID(ctx, voterDID, actorID)
	if err != nil {
		return err
	}
	// A remote author's subject is named by its original AP id, the object
	// peers hold, as a reply's parent is.
	subjectAPID, err := s.parentObjectID(ctx, cast.subjectURI)
	if err != nil {
		return err
	}
	// The upsert restates no unsent transition: an Undo still owed for the
	// previous vote at this key is replaced by this vote, which peers hold
	// instead (one vote per voter and subject).
	stored, err := s.votes.UpsertTx(ctx, tx, store.OutboundVote{
		VoteATURI:         voteURI,
		ActorDID:          voterDID,
		SubjectATURI:      cast.subjectURI,
		SubjectAPID:       subjectAPID,
		CommunityDID:      groupDID,
		Direction:         cast.direction,
		CurrentActivityID: consume.ActivityID(s.userOrigin, voteURI, outbound.GroupVoteOperationCast, seq),
		DeliveredState:    store.DeliveredStatePending,
		RecordCID:         cast.cid,
		ActivitySeq:       seq,
	})
	if err != nil {
		// A second live vote on one subject (errors.IsAlreadyExists) retries
		// until the first one's delete lands, as on the direct path.
		return fmt.Errorf("write vote %s: %w", voteURI, err)
	}
	group := federation.Community
	if err := s.announceVote(ctx, tx, group, voterDID, voterActorID, consume.VoteIntent{
		Op:            operationCreate,
		VoteATURI:     voteURI,
		SubjectAPID:   stored.SubjectAPID,
		Direction:     stored.Direction,
		ID:            stored.CurrentActivityID,
		CommunityAPID: group.ActorID,
	}, stored.ActivitySeq); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit vote announce of %s in %s: %w", voteURI, groupDID, err)
	}
	return nil
}

// unusedVoteSeqTx returns the first seq no Group Announce of voteURI's cast
// or Undo used. A vote whose delivered Undo cleared its row may be cast
// again at the same record key; reusing seq 0 would give it the first
// cast's activity ids, which the idempotent insert drops.
func (s *Service) unusedVoteSeqTx(ctx context.Context, tx *sql.Tx, voteURI string) (int, error) {
	// Read a batch of seqs per query: a vote cast again many times has used
	// many.
	const batch = 64
	for first := 0; ; first += batch {
		ids := make([]string, 0, 2*batch)
		for seq := first; seq < first+batch; seq++ {
			ids = append(ids,
				outbound.GroupVoteAnnounceID(s.userOrigin, voteURI, operationCreate, seq),
				outbound.GroupVoteAnnounceID(s.userOrigin, voteURI, consume.OperationUndo, seq))
		}
		rows, err := tx.QueryContext(ctx,
			`SELECT activity_id FROM outbound_activities WHERE activity_id = ANY($1)`, pq.Array(ids))
		if err != nil {
			return 0, fmt.Errorf("read used activity ids of vote %s: %w", voteURI, err)
		}
		used := map[string]bool{}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return 0, fmt.Errorf("read used activity ids of vote %s: scan: %w", voteURI, err)
			}
			used[id] = true
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("read used activity ids of vote %s: %w", voteURI, err)
		}
		if err := rows.Close(); err != nil {
			return 0, fmt.Errorf("read used activity ids of vote %s: %w", voteURI, err)
		}
		for i := range batch {
			if !used[ids[2*i]] && !used[ids[2*i+1]] {
				return first + i, nil
			}
		}
	}
}

// retractVoteTx retracts a live Group-announced vote in one transaction,
// marking the vote row retracting (which frees the voter's live-vote slot on
// the subject) and cancelling the held deliveries of the vote's Announce.
// While the Group federates it announces the Undo; while it does not, the
// Undo is owed to the resume replay (store.UnsentUndoOwed) and nothing is
// sent. Lock order: hosted_communities row, the voter's ap_actors row
// (shared), the vote row, the subject's takedown lock, then delivery rows.
// The Undo is not gated on the voter's opt-out or a ban: it only withdraws.
func (s *Service) retractVoteTx(ctx context.Context, groupDID, voterDID, voteURI, actorID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin vote retraction in %s: %w", groupDID, err)
	}
	defer func() { _ = tx.Rollback() }()

	federation, err := s.lockGroup(ctx, tx, groupDID)
	if err != nil {
		return err
	}
	if _, err := store.LockActorConsentTx(ctx, tx, voterDID); err != nil {
		return err
	}
	stored, err := store.OutboundVoteForUpdateTx(ctx, tx, voteURI)
	if errors.IsNotFound(err) {
		// Settled and cleared since it was read: nothing is left to withdraw.
		return nil
	}
	if err != nil {
		return err
	}
	if err := store.LockTakedownSubjectsTx(ctx, tx, stored.SubjectATURI); err != nil {
		return err
	}
	if stored.RetractionActivityID != "" {
		// Already retracted: a replayed delete.
		return nil
	}
	if err := store.CancelHeldVoteTx(ctx, tx,
		outbound.GroupVoteAnnounceID(s.userOrigin, voteURI, operationCreate, stored.ActivitySeq)); err != nil {
		return err
	}
	federates := federation.Federates(s.switchOn)
	var voterActorID string
	if federates {
		voterActorID, err = s.personaID(ctx, voterDID, actorID)
		if err != nil {
			return err
		}
	}
	retracting := *stored
	retracting.RetractionActivityID = consume.ActivityID(s.userOrigin, voteURI, outbound.GroupVoteOperationUndo, stored.ActivitySeq+1)
	if !federates {
		retracting.UnsentTransition = store.UnsentUndoOwed
	}
	bumped, err := s.votes.UpsertTx(ctx, tx, retracting)
	if err != nil {
		return fmt.Errorf("retract vote %s: %w", voteURI, err)
	}
	if federates {
		group := federation.Community
		if err := s.announceVote(ctx, tx, group, voterDID, voterActorID, consume.VoteIntent{
			Op:              consume.OperationUndo,
			VoteATURI:       voteURI,
			SubjectAPID:     stored.SubjectAPID,
			Direction:       stored.Direction,
			ID:              retracting.RetractionActivityID,
			InnerActivityID: stored.CurrentActivityID,
			CommunityAPID:   group.ActorID,
		}, bumped.ActivitySeq); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit vote retraction of %s in %s: %w", voteURI, groupDID, err)
	}
	if !federates {
		s.logger.InfoContext(ctx, "fanout: Group does not federate, vote retraction recorded with its Undo owed",
			slog.String("group", groupDID), slog.String("vote", voteURI))
	}
	return nil
}

// announceVote enqueues the Group's Announce of the voter's vote activity.
func (s *Service) announceVote(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity,
	voterDID, voterActorID string, intent consume.VoteIntent, seq int) error {
	activity, err := s.translator.GroupAnnounce(group.ActorID, voterActorID,
		outbound.GroupVoteAnnounceID(s.userOrigin, intent.VoteATURI, intent.Op, seq), intent)
	if err != nil {
		return fmt.Errorf("translate announce of %s: %w", intent.VoteATURI, err)
	}
	inboxes, err := s.followers.AcceptedInboxesTx(ctx, tx, group.DID)
	if err != nil {
		return err
	}
	return s.enqueuer.EnqueueGroupAnnounce(ctx, tx, group.DID, group.ActorID, voterDID, activity, inboxes)
}
