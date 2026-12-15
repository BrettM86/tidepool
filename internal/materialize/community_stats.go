package materialize

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"

	"tidepool/internal/errors"
	"tidepool/internal/repo"
	"tidepool/internal/store"
)

// CollectionCommunityBridgedStats is the community's origin-count record, at
// rkey "self" in the community's repo.
const CollectionCommunityBridgedStats = "social.coves.community.bridgedStats"

// communityStatsRKey is the bridgedStats record's only rkey.
const communityStatsRKey = "self"

// ErrCommunityStatsIneligible reports that the community's consent was not
// ok or it had no live profile mapping when the stats write committed.
var ErrCommunityStatsIneligible = stderrors.New("community stats ineligible")

// WriteCommunityStats writes due's counts as the community's bridgedStats
// record, asOf the observation time, and records them as written in the same
// transaction. The commit's side effect takes the community's account lock
// (the lock a consent flip holds) and re-checks consent and the live profile
// mapping; when either fails the commit rolls back with
// ErrCommunityStatsIneligible. A put identical to the record in the repo is
// a NoOp that still records the counts as written.
func (m *Materializer) WriteCommunityStats(ctx context.Context, due store.DueOriginStats) (*repo.CommitResult, error) {
	record := map[string]any{
		"$type":       CollectionCommunityBridgedStats,
		"subscribers": due.Counts.Subscribers,
		"asOf":        recordDatetimeMicros(due.ObservedAt),
	}
	for field, count := range map[string]*int64{
		"posts":            due.Counts.Posts,
		"comments":         due.Counts.Comments,
		"activeUsersMonth": due.Counts.ActiveUsersMonth,
	} {
		if count != nil {
			record[field] = *count
		}
	}
	if err := m.validateRecord(record); err != nil {
		return nil, err
	}
	writtenAt := m.now()
	result, err := m.repos.PutRecordTx(ctx, due.CommunityDID, CollectionCommunityBridgedStats, communityStatsRKey, record,
		func(ctx context.Context, tx *sql.Tx, _ *repo.CommitResult) error {
			if err := store.LockAccountTx(ctx, tx, due.CommunityDID); err != nil {
				return err
			}
			eligible, err := store.CommunityStatsEligibleTx(ctx, tx, due.CommunityDID)
			if err != nil {
				return err
			}
			if !eligible {
				return ErrCommunityStatsIneligible
			}
			return m.originStats.RecordWrittenTx(ctx, tx, due.CommunityDID, due.Counts, writtenAt)
		})
	if err != nil {
		return nil, fmt.Errorf("materialize: write community stats of %s: %w", due.CommunityDID, err)
	}
	return result, nil
}

// deleteCommunityStats removes a scrubbed community's bridgedStats record and
// clears its written_* columns in the same transaction. The delete always
// goes through the commit lock, so a stats write in flight either commits
// before it (and its record is deleted) or after it; with no record in the
// repo the delete is inert: no commit, no firehose event, and written_* are
// still cleared. Callers run it after the profile mapping is no longer live,
// so no stats write can follow it, and before the terminal consent state, so
// a failure leaves the scrub retryable. An actor with no escrowed signing
// key has no repo and so no record; its written_* are cleared directly.
func (m *Materializer) deleteCommunityStats(ctx context.Context, communityDID string) error {
	ops := []repo.RecordOp{{Action: repo.OpActionDelete, Collection: CollectionCommunityBridgedStats, RKey: communityStatsRKey}}
	_, err := m.repos.ApplyOpsTx(ctx, communityDID, ops, func(ctx context.Context, tx *sql.Tx, _ *repo.CommitResult) error {
		return m.originStats.ClearWrittenTx(ctx, tx, communityDID)
	})
	if errors.IsNotFound(err) {
		if err := m.originStats.ClearWritten(ctx, communityDID); err != nil {
			return fmt.Errorf("materialize: clear written stats of %s: %w", communityDID, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("materialize: delete stats record of %s: %w", communityDID, err)
	}
	return nil
}
