package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/lib/pq"

	"tidepool/internal/errors"
)

// RemovalSourceCommunityRemoval is the removal source kind of a
// social.coves.community.removal record in the Group's repo, keyed by the
// record's at-uri.
const RemovalSourceCommunityRemoval = "community_removal"

// The instance takedown source kinds (docs/PROTOCOL.md "Coves instance takedowns"). A label source is keyed by
// the labeled uri: the subject's at-uri (RemovalSourceRecordLabel), its
// author's DID (RemovalSourceAccountLabel) or the Group's community DID
// (RemovalSourceCommunityLabel). An account-status source
// (RemovalSourceAccountStatus) is keyed by the author's DID. One author's or
// community's source sits on every subject it covers.
const (
	RemovalSourceRecordLabel    = "record_label"
	RemovalSourceAccountLabel   = "account_label"
	RemovalSourceAccountStatus  = "account_status"
	RemovalSourceCommunityLabel = "community_label"
)

// RemovalSource is one standing reason a subject is removed from a hosted
// Group's followers (group_removal_sources).
type RemovalSource struct {
	GroupDID   string
	SourceKind string
	SourceKey  string
	SubjectURI string
	Code       string
	// ModeratorDID is the moderator the source names, "" when none.
	ModeratorDID string
	RecordCID    string
}

// CommunityRemovalSourceTx returns, on the caller's transaction, the
// community removal source (RemovalSourceCommunityRemoval) the removal record
// recordURI is in groupDID, or (nil, nil) when there is none. A removal
// record names one subject, so it is at most one row; the other kinds key
// one source per subject and are read by RemovalSourceSubjectsTx.
func CommunityRemovalSourceTx(ctx context.Context, tx *sql.Tx, groupDID, recordURI string) (*RemovalSource, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	source := RemovalSource{GroupDID: groupDID, SourceKind: RemovalSourceCommunityRemoval, SourceKey: recordURI}
	err := tx.QueryRowContext(ctx, `
		SELECT subject_uri, code, COALESCE(moderator_did, ''), record_cid
		FROM group_removal_sources
		WHERE group_did = $1 AND source_kind = $2 AND source_key = $3`,
		groupDID, RemovalSourceCommunityRemoval, recordURI).Scan(&source.SubjectURI, &source.Code, &source.ModeratorDID, &source.RecordCID)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read removal source %q in %q: %w", recordURI, groupDID, err)
	}
	return &source, nil
}

// RemovalSourceCountTx counts, on the caller's transaction, the sources
// standing for subjectURI in groupDID.
func RemovalSourceCountTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI string) (int, error) {
	if tx == nil {
		return 0, errors.NewValidationError("tx", "must not be nil")
	}
	var count int
	if err := tx.QueryRowContext(ctx, `
		SELECT count(*) FROM group_removal_sources WHERE group_did = $1 AND subject_uri = $2`,
		groupDID, subjectURI).Scan(&count); err != nil {
		return 0, fmt.Errorf("count removal sources of %q in %q: %w", subjectURI, groupDID, err)
	}
	return count, nil
}

// UpsertRemovalSourceTx writes source on the caller's transaction, replacing
// the code, moderator and CID of a standing source with the same key.
func UpsertRemovalSourceTx(ctx context.Context, tx *sql.Tx, source RemovalSource) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if source.GroupDID == "" || source.SourceKind == "" || source.SourceKey == "" || source.SubjectURI == "" {
		return errors.NewValidationError("removal source", "group, kind, key and subject must not be empty")
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO group_removal_sources (group_did, source_kind, source_key, subject_uri, code, moderator_did, record_cid)
		VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), $7)
		ON CONFLICT (group_did, source_kind, source_key, subject_uri) DO UPDATE
		SET code = EXCLUDED.code,
		    moderator_did = EXCLUDED.moderator_did,
		    record_cid = EXCLUDED.record_cid,
		    updated_at = now()`,
		source.GroupDID, source.SourceKind, source.SourceKey, source.SubjectURI, source.Code,
		source.ModeratorDID, source.RecordCID); err != nil {
		return fmt.Errorf("upsert removal source %q in %q: %w", source.SourceKey, source.GroupDID, err)
	}
	return nil
}

// DeleteRemovalSourceTx removes, on the caller's transaction, the source of
// kind and key on subjectURI in groupDID; none standing is not an error.
func DeleteRemovalSourceTx(ctx context.Context, tx *sql.Tx, groupDID, kind, key, subjectURI string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM group_removal_sources
		WHERE group_did = $1 AND source_kind = $2 AND source_key = $3 AND subject_uri = $4`,
		groupDID, kind, key, subjectURI); err != nil {
		return fmt.Errorf("delete removal source %q in %q: %w", key, groupDID, err)
	}
	return nil
}

// GroupSubject names one subject of a hosted Group.
type GroupSubject struct {
	GroupDID   string
	SubjectURI string
}

// RemovalSourceSubjectsTx returns, on the caller's transaction, the subjects
// (Group and subject order) that carry a source of kind and key, in
// groupDID or, with groupDID empty, in every Group.
func RemovalSourceSubjectsTx(ctx context.Context, tx *sql.Tx, groupDID, kind, key string) ([]GroupSubject, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	return queryGroupSubjects(ctx, tx, `
		SELECT group_did, subject_uri FROM group_removal_sources
		WHERE source_kind = $1 AND source_key = $2 AND ($3 = '' OR group_did = $3)
		ORDER BY group_did, subject_uri`, kind, key, groupDID)
}

// RemovableSubjectFilter narrows RemovableSubjectsTx: each of GroupDID,
// AuthorDID and SubjectURI that is not empty must match, and with
// WithoutSourceKind set a subject that already carries the source of that
// kind and WithoutSourceKey is left out.
type RemovableSubjectFilter struct {
	GroupDID          string
	AuthorDID         string
	SubjectURI        string
	WithoutSourceKind string
	WithoutSourceKey  string
}

// RemovableSubjectsTx returns, on the caller's transaction, the subjects
// (Group and subject order) in state announced, held or removed of the
// minted hosted Groups that match filter.
func RemovableSubjectsTx(ctx context.Context, tx *sql.Tx, filter RemovableSubjectFilter) ([]GroupSubject, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	if filter.GroupDID == "" && filter.AuthorDID == "" && filter.SubjectURI == "" {
		return nil, errors.NewValidationError("filter", "must name a Group, an author or a subject")
	}
	return queryGroupSubjects(ctx, tx, `
		SELECT s.group_did, s.subject_uri FROM group_announce_states s
		JOIN ap_actors a ON a.did = s.group_did AND a.kind = 'group'
		WHERE s.state IN ('announced', 'held', 'removed')
		  AND ($1 = '' OR s.group_did = $1) AND ($2 = '' OR s.author_did = $2)
		  AND ($3 = '' OR s.subject_uri = $3)
		  AND ($4 = '' OR NOT EXISTS (
		      SELECT 1 FROM group_removal_sources r
		      WHERE r.group_did = s.group_did AND r.subject_uri = s.subject_uri
		        AND r.source_kind = $4 AND r.source_key = $5))
		ORDER BY s.group_did, s.subject_uri`, filter.GroupDID, filter.AuthorDID, filter.SubjectURI,
		filter.WithoutSourceKind, filter.WithoutSourceKey)
}

func queryGroupSubjects(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]GroupSubject, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read removal subjects: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var subjects []GroupSubject
	for rows.Next() {
		var subject GroupSubject
		if err := rows.Scan(&subject.GroupDID, &subject.SubjectURI); err != nil {
			return nil, fmt.Errorf("read removal subjects: scan: %w", err)
		}
		subjects = append(subjects, subject)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read removal subjects: %w", err)
	}
	return subjects, nil
}

// SetLabelRemovedTx sets, on the caller's transaction, the hosted
// community's label_removed (the community `!takedown`: set and cleared by
// the hosted-Group label applier, and set at mint or refresh by the
// reconciler when the label already stands) and reports whether the row
// changed. The
// caller holds the row's lock. A missing community changes nothing.
func SetLabelRemovedTx(ctx context.Context, tx *sql.Tx, did string, removed bool) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	result, err := tx.ExecContext(ctx, `
		UPDATE hosted_communities SET label_removed = $2, updated_at = now()
		WHERE did = $1 AND label_removed IS DISTINCT FROM $2`, did, removed)
	if err != nil {
		return false, fmt.Errorf("set label_removed of %q: %w", did, err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("set label_removed of %q: rows affected: %w", did, err)
	}
	return changed > 0, nil
}

// RecordLabelLockNamespace scopes the per-at-uri record label advisory
// locks ("rl"). The hosted-Group label applier takes it for a record label's
// at-uri, and a hosted Group's first announce of a subject takes it for the
// subject's at-uri, both before any hosted community row: a label and a
// first announce of its subject serialize, so the announce either reads the
// committed label or commits before the label lists the subject.
const RecordLabelLockNamespace = 0x726c

// LockRecordLabelTx takes uri's record label advisory lock in tx, held until
// tx ends.
func LockRecordLabelTx(ctx context.Context, tx *sql.Tx, uri string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1, $2)`,
		RecordLabelLockNamespace, AccountLockKey(uri)); err != nil {
		return fmt.Errorf("lock record label of %s: %w", uri, err)
	}
	return nil
}

// LockSubjectsAnnouncesTx locks, on the caller's transaction, the deliveries
// LockSubjectAnnouncesTx locks for each of subjectURIs, all in one statement
// in seq order, so a caller that then takes each subject's in turn
// (LockSubjectAnnouncesTx) never holds a higher-seq row while it waits on a
// lower one: a host's Drop and Restore lock that host's rows in seq order.
func LockSubjectsAnnouncesTx(ctx context.Context, tx *sql.Tx, groupDID string, subjectURIs []string) error {
	subjects := make([]GroupSubject, 0, len(subjectURIs))
	for _, subjectURI := range subjectURIs {
		subjects = append(subjects, GroupSubject{GroupDID: groupDID, SubjectURI: subjectURI})
	}
	return LockGroupSubjectsAnnouncesTx(ctx, tx, subjects)
}

// LockGroupSubjectsAnnouncesTx is LockSubjectsAnnouncesTx over subjects of
// any Groups: every subject's unsent Announce deliveries, in one statement,
// in seq order.
func LockGroupSubjectsAnnouncesTx(ctx context.Context, tx *sql.Tx, subjects []GroupSubject) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if len(subjects) == 0 {
		return nil
	}
	groupDIDs := make([]string, 0, len(subjects))
	subjectURIs := make([]string, 0, len(subjects))
	for _, subject := range subjects {
		groupDIDs = append(groupDIDs, subject.GroupDID)
		subjectURIs = append(subjectURIs, subject.SubjectURI)
	}
	if err := lockDeliveriesInSeqOrderTx(ctx, tx, `
		WHERE activity_id IN (
			SELECT a.activity_id FROM outbound_activities a
			JOIN unnest($1::text[], $2::text[]) AS s(group_did, subject_uri)
			  ON a.actor_did = s.group_did AND a.object_at_uri = s.subject_uri
			WHERE a.kind = 'Announce' AND a.inner_kind IN ('Create', 'Update'))
		  AND state = 'pending' AND attempts = 0`, pq.Array(groupDIDs), pq.Array(subjectURIs)); err != nil {
		return fmt.Errorf("lock unsent announces of %d subjects: %w", len(subjects), err)
	}
	return nil
}

// LockSubjectAnnouncesTx locks, on the caller's transaction, the deliveries
// of groupDID's Announces of subjectURI's Create or Update that were never
// attempted, so no worker claims one before the caller commits (a Group that
// stopped federating in the caller's transaction has it cancelled at claim,
// unsent). It reports whether some peer may hold the subject: a delivery
// was delivered, or was attempted in any state (a send whose answer was
// lost, a retry backing off, a claim in flight, a delivery poisoned or
// cancelled after an attempt), or groupDID stored a remote author's Create
// or Update of the subject (stored_inbound_activities) and an accepted
// follower inbox of groupDID is on that activity's host (the host of its
// id; lowercased hostname, port ignored, as ap.HostKey compares). That
// author's server holds what it authored and is sent no Announce of it
// (fanout.ReannounceInboxes), so it has no delivery row. A remote author
// whose host does not follow the Group counts for nothing: the Group
// delivers nothing to it.
func LockSubjectAnnouncesTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI string) (mayHaveReachedPeers bool, err error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	const announces = `
		SELECT a.activity_id FROM outbound_activities a
		WHERE a.actor_did = $1 AND a.object_at_uri = $2 AND a.kind = 'Announce'
		  AND a.inner_kind IN ('Create', 'Update')`
	rows, err := tx.QueryContext(ctx, `
		SELECT d.seq FROM outbound_deliveries d
		WHERE d.activity_id IN (`+announces+`) AND d.state = 'pending' AND d.attempts = 0
		ORDER BY d.seq
		FOR UPDATE OF d`, groupDID, subjectURI)
	if err != nil {
		return false, fmt.Errorf("lock unsent announces of %q in %q: %w", subjectURI, groupDID, err)
	}
	for rows.Next() {
		var seq int64
		if err := rows.Scan(&seq); err != nil {
			_ = rows.Close()
			return false, fmt.Errorf("lock unsent announces of %q in %q: scan: %w", subjectURI, groupDID, err)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return false, fmt.Errorf("lock unsent announces of %q in %q: %w", subjectURI, groupDID, err)
	}
	if err := rows.Close(); err != nil {
		return false, fmt.Errorf("lock unsent announces of %q in %q: %w", subjectURI, groupDID, err)
	}
	var storedActivityIDs, followerInboxes []string
	if err := tx.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM outbound_deliveries d
			WHERE d.activity_id IN (`+announces+`)
			  AND (d.state = 'delivered' OR d.attempts > 0)),
		ARRAY(
			SELECT i.activity_id FROM stored_inbound_activities i
			WHERE i.group_did = $1 AND i.subject_uri = $2
			  AND i.activity_type IN ('Create', 'Update')),
		ARRAY(
			SELECT DISTINCT f.follower_inbox FROM group_followers f
			WHERE f.group_did = $1 AND f.state = $3 AND f.subscription_state <> $4)`,
		groupDID, subjectURI, GroupFollowerAccepted, SubscriptionRemoving).
		Scan(&mayHaveReachedPeers, pq.Array(&storedActivityIDs), pq.Array(&followerInboxes)); err != nil {
		return false, fmt.Errorf("read whether peers may hold %q in %q: %w", subjectURI, groupDID, err)
	}
	if mayHaveReachedPeers || len(storedActivityIDs) == 0 {
		return mayHaveReachedPeers, nil
	}
	followerHosts := make(map[string]bool, len(followerInboxes))
	for _, inbox := range followerInboxes {
		if host := lowercaseHostname(inbox); host != "" {
			followerHosts[host] = true
		}
	}
	for _, activityID := range storedActivityIDs {
		if followerHosts[lowercaseHostname(activityID)] {
			return true, nil
		}
	}
	return false, nil
}

// lowercaseHostname is iri's hostname in lower case with any port dropped,
// or "" when iri has none.
func lowercaseHostname(iri string) string {
	parsed, err := url.Parse(iri)
	if err != nil {
		return ""
	}
	return strings.ToLower(parsed.Hostname())
}
