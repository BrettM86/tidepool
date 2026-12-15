package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/lib/pq"

	"tidepool/internal/errors"
)

// OriginCounts is one community's counts as its home instance reports them.
// A nil optional count is absent.
type OriginCounts struct {
	Subscribers      int64
	Posts            *int64
	Comments         *int64
	ActiveUsersMonth *int64
}

// CommunityOriginStats stores the origin-count observations of bridged Groups.
type CommunityOriginStats interface {
	// UpsertObservations stores counts, keyed by Group actor id, as observed
	// at observedAt. An actor id with no bridged Group is skipped. A stored
	// row is overwritten whole, so a count absent from the new observation
	// becomes NULL.
	UpsertObservations(ctx context.Context, observedAt time.Time, counts map[string]OriginCounts) error
	// SelectDue returns up to limit eligible communities whose bridgedStats
	// record is due under rule at now, never-written first, then oldest.
	SelectDue(ctx context.Context, rule OriginStatsWriteRule, now time.Time, limit int) ([]DueOriginStats, error)
	// RecordWrittenTx records inside tx the counts the stats record holds.
	RecordWrittenTx(ctx context.Context, tx *sql.Tx, communityDID string, counts OriginCounts, writtenAt time.Time) error
	// ClearWrittenTx and ClearWritten set the written_* columns to NULL, so
	// the record is written again (or stays unwritten once deleted).
	ClearWrittenTx(ctx context.Context, tx *sql.Tx, communityDID string) error
	ClearWritten(ctx context.Context, communityDID string) error
	// SelectReadEligible returns the communities the single-community read
	// owes a read at now: eligible for a stats record, with no observation
	// and no read attempt in the 24 hours before now.
	SelectReadEligible(ctx context.Context, now time.Time) ([]StatsReadCommunity, error)
	// RecordReadAttempt stores that a read of communityDID was sent to its
	// host at attemptedAt, whether or not the host answered, and gave no usable
	// answer. A stored observation is kept.
	RecordReadAttempt(ctx context.Context, communityDID string, attemptedAt time.Time) error
	// ReadOwed reports whether communityDID is still owed a read at now: its
	// observation and its read attempt are each absent or at least 24 hours
	// older than now. The single-community read rechecks it just before each
	// read, since a listing may have observed the community since the pass
	// selected it.
	ReadOwed(ctx context.Context, communityDID string, now time.Time) (bool, error)
}

// StatsReadCommunity is one community the single-community read owes a
// read: its DID, its Group actor id, and the host and name the read asks.
type StatsReadCommunity struct {
	CommunityDID, ActorID, Host, Name string
}

// statsReadStaleAfter is how old an observation or a read attempt must be
// before the single-community read asks again.
const statsReadStaleAfter = 24 * time.Hour

// OriginStatsWriteRule holds the stats writer's thresholds.
type OriginStatsWriteRule struct {
	MinDelta, MinPercent int64
	MinAge, MaxAge       time.Duration
}

// DueOriginStats is one community whose stats record is due for a write.
type DueOriginStats struct {
	CommunityDID string
	Counts       OriginCounts
	ObservedAt   time.Time
}

// NewCommunityOriginStats creates the postgres-backed observation store.
func NewCommunityOriginStats(db *sql.DB) CommunityOriginStats {
	return &postgresCommunityOriginStats{db: db}
}

type postgresCommunityOriginStats struct {
	db *sql.DB
}

func (s *postgresCommunityOriginStats) UpsertObservations(ctx context.Context, observedAt time.Time, counts map[string]OriginCounts) error {
	if len(counts) == 0 {
		return nil
	}
	actorIDs := make([]string, 0, len(counts))
	subscribers := make([]int64, 0, len(counts))
	posts := make([]sql.NullInt64, 0, len(counts))
	comments := make([]sql.NullInt64, 0, len(counts))
	activeUsersMonth := make([]sql.NullInt64, 0, len(counts))
	for actorID, count := range counts {
		actorIDs = append(actorIDs, actorID)
		subscribers = append(subscribers, count.Subscribers)
		posts = append(posts, nullInt64(count.Posts))
		comments = append(comments, nullInt64(count.Comments))
		activeUsersMonth = append(activeUsersMonth, nullInt64(count.ActiveUsersMonth))
	}
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO community_origin_stats
			(community_did, subscribers, posts, comments, active_users_month, observed_at)
		SELECT a.did, t.subscribers, t.posts, t.comments, t.active_users_month, $6
		FROM unnest($1::text[], $2::bigint[], $3::bigint[], $4::bigint[], $5::bigint[])
			AS t(ap_actor_id, subscribers, posts, comments, active_users_month)
		JOIN bridged_actors a ON a.ap_actor_id = t.ap_actor_id AND a.actor_type = 'group'
		ON CONFLICT (community_did) DO UPDATE SET
			subscribers = EXCLUDED.subscribers,
			posts = EXCLUDED.posts,
			comments = EXCLUDED.comments,
			active_users_month = EXCLUDED.active_users_month,
			observed_at = EXCLUDED.observed_at,
			read_attempted_at = NULL`,
		pq.Array(actorIDs), pq.Array(subscribers), pq.Array(posts), pq.Array(comments),
		pq.Array(activeUsersMonth), observedAt.UTC()); err != nil {
		return fmt.Errorf("upsert %d community origin observations: %w", len(counts), err)
	}
	return nil
}

// liveCommunityProfilePredicate is the SQL condition that the community
// whose DID is didExpression has a live (not soft-deleted) profile mapping.
// Shared by every check of a community's stats eligibility.
func liveCommunityProfilePredicate(didExpression string) string {
	return `EXISTS (SELECT 1 FROM ap_objects profile
		WHERE profile.did = ` + didExpression + `
			AND profile.collection = 'social.coves.community.profile'
			AND profile.rkey = 'self' AND profile.deleted_at IS NULL)`
}

// communityStatsEligiblePredicate is the SQL condition that the community
// whose DID is didExpression may hold a bridgedStats record: a bridged Group
// with consent ok and a live profile mapping.
func communityStatsEligiblePredicate(didExpression string) string {
	return `EXISTS (SELECT 1 FROM bridged_actors eligible
		WHERE eligible.did = ` + didExpression + `
			AND eligible.actor_type = 'group' AND eligible.consent_state = 'ok')
		AND ` + liveCommunityProfilePredicate(didExpression)
}

// CommunityStatsEligibleTx reports, inside tx, whether communityDID may hold
// a bridgedStats record (communityStatsEligiblePredicate). Callers take the
// community's account lock first so a consent flip cannot interleave.
func CommunityStatsEligibleTx(ctx context.Context, tx *sql.Tx, communityDID string) (bool, error) {
	var eligible bool
	if err := tx.QueryRowContext(ctx, `SELECT `+communityStatsEligiblePredicate("$1"), communityDID).Scan(&eligible); err != nil {
		return false, fmt.Errorf("check community stats eligibility of %s: %w", communityDID, err)
	}
	return eligible, nil
}

// SelectDue returns up to limit eligible communities whose stats record is
// due under rule at now: never written; or written at least MinAge ago with
// a subscriber change of at least MinDelta and MinPercent of the written
// count; or written at least MaxAge ago with any count changed. Never-written
// rows come first, then the oldest writes. Every operand of the arithmetic is
// BIGINT, so a large change cannot overflow INTEGER.
func (s *postgresCommunityOriginStats) SelectDue(ctx context.Context, rule OriginStatsWriteRule, now time.Time, limit int) ([]DueOriginStats, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT s.community_did, s.subscribers, s.posts, s.comments, s.active_users_month, s.observed_at
		FROM community_origin_stats s
		WHERE s.observed_at IS NOT NULL
			AND `+communityStatsEligiblePredicate("s.community_did")+`
			AND (
				s.written_at IS NULL
				OR (s.written_at <= $1
					AND abs(s.subscribers::bigint - s.written_subscribers::bigint) >= $3::bigint
					AND abs(s.subscribers::bigint - s.written_subscribers::bigint) * 100::bigint
						>= $4::bigint * s.written_subscribers::bigint)
				OR (s.written_at <= $2
					AND (s.subscribers IS DISTINCT FROM s.written_subscribers
						OR s.posts IS DISTINCT FROM s.written_posts
						OR s.comments IS DISTINCT FROM s.written_comments
						OR s.active_users_month IS DISTINCT FROM s.written_active_users_month))
			)
		ORDER BY s.written_at NULLS FIRST, s.community_did
		LIMIT $5`,
		now.Add(-rule.MinAge).UTC(), now.Add(-rule.MaxAge).UTC(), rule.MinDelta, rule.MinPercent, limit)
	if err != nil {
		return nil, fmt.Errorf("select due community stats: %w", err)
	}
	defer rows.Close()
	var due []DueOriginStats
	for rows.Next() {
		var row DueOriginStats
		var posts, comments, activeUsersMonth sql.NullInt64
		if err := rows.Scan(&row.CommunityDID, &row.Counts.Subscribers, &posts, &comments, &activeUsersMonth, &row.ObservedAt); err != nil {
			return nil, fmt.Errorf("scan due community stats: %w", err)
		}
		row.Counts.Posts = int64PointerOf(posts)
		row.Counts.Comments = int64PointerOf(comments)
		row.Counts.ActiveUsersMonth = int64PointerOf(activeUsersMonth)
		due = append(due, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read due community stats: %w", err)
	}
	return due, nil
}

// SelectReadEligible returns every bridged Group eligible for a stats record
// (communityStatsEligiblePredicate), followed or not, whose observation and
// read attempt are each absent or at least 24 hours older than now, ordered
// by DID. Host and Name come from the actor id: its host and last path
// segment (Lemmy and PieFed /c/{name}, Mbin /m/{name}). An actor id with no
// host or name is not returned; no read could ask for it.
func (s *postgresCommunityOriginStats) SelectReadEligible(ctx context.Context, now time.Time) ([]StatsReadCommunity, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT a.did, a.ap_actor_id
		FROM bridged_actors a
		LEFT JOIN community_origin_stats s ON s.community_did = a.did
		WHERE a.actor_type = 'group' AND a.consent_state = 'ok'
			AND `+liveCommunityProfilePredicate("a.did")+`
			AND (s.observed_at IS NULL OR s.observed_at <= $1)
			AND (s.read_attempted_at IS NULL OR s.read_attempted_at <= $1)
		ORDER BY a.did`,
		now.Add(-statsReadStaleAfter).UTC())
	if err != nil {
		return nil, fmt.Errorf("select communities owed a stats read: %w", err)
	}
	defer rows.Close()
	var eligible []StatsReadCommunity
	for rows.Next() {
		var community StatsReadCommunity
		if err := rows.Scan(&community.CommunityDID, &community.ActorID); err != nil {
			return nil, fmt.Errorf("scan community owed a stats read: %w", err)
		}
		host, name, ok := communityHostAndName(community.ActorID)
		if !ok {
			continue
		}
		community.Host, community.Name = host, name
		eligible = append(eligible, community)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read communities owed a stats read: %w", err)
	}
	return eligible, nil
}

// communityHostAndName returns a Group actor id's lowercased host and its
// last path segment, unescaped.
func communityHostAndName(actorID string) (host, name string, ok bool) {
	parsed, err := url.Parse(actorID)
	if err != nil || parsed.Host == "" {
		return "", "", false
	}
	segments := strings.Split(strings.Trim(parsed.Path, "/"), "/")
	name = segments[len(segments)-1]
	if name == "" {
		return "", "", false
	}
	return strings.ToLower(parsed.Host), name, true
}

// ReadOwed looks up communityDID's observation and read attempt by its
// primary key; a community with no row is owed.
func (s *postgresCommunityOriginStats) ReadOwed(ctx context.Context, communityDID string, now time.Time) (bool, error) {
	var notOwed bool
	err := s.db.QueryRowContext(ctx, `
		SELECT COALESCE(observed_at > $2, false) OR COALESCE(read_attempted_at > $2, false)
		FROM community_origin_stats WHERE community_did = $1`,
		communityDID, now.Add(-statsReadStaleAfter).UTC()).Scan(&notOwed)
	if stderrors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("check whether %s is owed a stats read: %w", communityDID, err)
	}
	return !notOwed, nil
}

// RecordReadAttempt stores attemptedAt as communityDID's read attempt,
// creating a row holding only the attempt when the community has no
// observation. The observed counts of an existing row are kept.
func (s *postgresCommunityOriginStats) RecordReadAttempt(ctx context.Context, communityDID string, attemptedAt time.Time) error {
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO community_origin_stats (community_did, read_attempted_at)
		VALUES ($1, $2)
		ON CONFLICT (community_did) DO UPDATE SET read_attempted_at = EXCLUDED.read_attempted_at`,
		communityDID, attemptedAt.UTC()); err != nil {
		return fmt.Errorf("record stats read attempt of %s: %w", communityDID, err)
	}
	return nil
}

// RecordWrittenTx records, inside tx, that communityDID's stats record holds
// counts as of writtenAt. A community with no observation row is an error
// satisfying errors.IsNotFound.
func (s *postgresCommunityOriginStats) RecordWrittenTx(ctx context.Context, tx *sql.Tx, communityDID string, counts OriginCounts, writtenAt time.Time) error {
	result, err := tx.ExecContext(ctx, `
		UPDATE community_origin_stats SET
			written_subscribers = $2, written_posts = $3, written_comments = $4,
			written_active_users_month = $5, written_at = $6
		WHERE community_did = $1`,
		communityDID, counts.Subscribers, nullInt64(counts.Posts), nullInt64(counts.Comments),
		nullInt64(counts.ActiveUsersMonth), writtenAt.UTC())
	if err != nil {
		return fmt.Errorf("record written community stats of %s: %w", communityDID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("record written community stats of %s: %w", communityDID, err)
	}
	if affected == 0 {
		return errors.NewNotFoundError("community_origin_stats", communityDID)
	}
	return nil
}

const clearWrittenSQL = `
	UPDATE community_origin_stats SET
		written_subscribers = NULL, written_posts = NULL, written_comments = NULL,
		written_active_users_month = NULL, written_at = NULL
	WHERE community_did = $1`

// ClearWrittenTx sets communityDID's written_* columns to NULL inside tx, so
// the stats writer writes the record again. A DID with no row is a no-op.
func (s *postgresCommunityOriginStats) ClearWrittenTx(ctx context.Context, tx *sql.Tx, communityDID string) error {
	if _, err := tx.ExecContext(ctx, clearWrittenSQL, communityDID); err != nil {
		return fmt.Errorf("clear written community stats of %s: %w", communityDID, err)
	}
	return nil
}

// ClearWritten is ClearWrittenTx outside a transaction.
func (s *postgresCommunityOriginStats) ClearWritten(ctx context.Context, communityDID string) error {
	if _, err := s.db.ExecContext(ctx, clearWrittenSQL, communityDID); err != nil {
		return fmt.Errorf("clear written community stats of %s: %w", communityDID, err)
	}
	return nil
}

// int64PointerOf maps NULL to an absent count.
func int64PointerOf(value sql.NullInt64) *int64 {
	if !value.Valid {
		return nil
	}
	return &value.Int64
}

// nullInt64 maps an absent count to NULL.
func nullInt64(value *int64) sql.NullInt64 {
	if value == nil {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: *value, Valid: true}
}
