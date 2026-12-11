package store

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"time"

	"tidepool/internal/errors"
)

// Unsent transitions: a transition decided while the Group did not federate,
// which peers were not sent (group_announce_states.unsent_transition).
const (
	// UnsentCreateWithheld marks a subject first accepted while its Group did
	// not federate. It was private when posted, so it is never announced,
	// nor are its later edits and deletes. A held reply (UnsentReplyHeld)
	// that fails a check when its root's restore would announce it is
	// marked so too.
	UnsentCreateWithheld = "create_withheld"
	// UnsentUpdateOwed marks an accepted edit (AcceptedCID) of an announced
	// subject that peers are owed.
	UnsentUpdateOwed = "update_owed"
	// UnsentDeleteOwed marks the author's delete of an announced subject that
	// peers are owed.
	UnsentDeleteOwed = "delete_owed"
	// UnsentReplyHeld marks a native reply made while its thread's root post
	// is removed (or under such a held reply). Coves shows it once the post
	// is restored, so nothing is announced for it until then: its edits are
	// stored, its delete and removal announce nothing, and the root's restore
	// announces its Create, in thread order. A held reply whose parent its
	// author deleted while held is withheld at the restore (create_withheld):
	// peers never received the parent to thread it under, though Coves shows
	// it under a placeholder.
	UnsentReplyHeld = "reply_held"
	// UnsentUndoOwed marks, on a hosted Group's outbound_votes row, a vote
	// retraction recorded while the Group did not federate: peers are owed
	// the Group's Announce of the voter's Undo (RetractionActivityID).
	UnsentUndoOwed = "undo_owed"
)

// Removal holds: what a post's restore waits on
// (group_announce_states.removal_hold).
const (
	// RemovalHoldAcceptanceMissing marks a removed post whose acceptance is
	// deleted: clearing its removal holds it until the acceptance returns.
	RemovalHoldAcceptanceMissing = "acceptance_missing"
	// RemovalHoldRestoreOwed marks a held post whose removal cleared before
	// its acceptance returned: the acceptance create announces the restore.
	RemovalHoldRestoreOwed = "restore_owed"
)

// Announced removal states: the removal state last announced to followers
// (group_announce_states.announced_removal).
const (
	AnnouncedRemovalRemoved  = "removed"
	AnnouncedRemovalRestored = "restored"
	// AnnouncedRemovalPartial: a delivery of the subject's latest removal
	// Delete or restore Undo was cancelled at claim (the Group stopped
	// federating, or nobody could act it), so some peers may hold the
	// removal and others not. The replay sends the subject's current
	// removal state again, whichever it is: Delete and Undo are idempotent
	// on peers, and an Undo of a Delete a peer never received is ignored.
	AnnouncedRemovalPartial = "partial"
)

// Announce subject kinds.
const (
	AnnounceSubjectPost    = "post"
	AnnounceSubjectComment = "comment"
)

// AnnounceState is the announce state of one subject in one hosted Group.
// State "" means the author's record is stored but no acceptance event has
// been applied to it yet.
type AnnounceState struct {
	GroupDID         string
	SubjectURI       string
	SubjectKind      string
	AuthorDID        string
	AcceptanceRKey   string
	State            string
	LastAnnouncedCID string
	AcceptedCID      string
	// RecordCID and Record are the author's latest record seen for the
	// subject; empty once the subject is deleted.
	RecordCID string
	Record    json.RawMessage
	// AnnounceSeq counts the activities announced for the subject; it keeps
	// each one's id distinct.
	AnnounceSeq int
	// AnnouncedAt is when the subject was first announced (the outbox order).
	AnnouncedAt *time.Time
	// OutboxItem is the subject's Announce{Create} as the Group outbox serves
	// it; empty while nothing was announced.
	OutboxItem json.RawMessage
	// AnnouncedObject is the inner object (Page or Note) of the Group's
	// announce of a native subject as the peers were last sent it, which GET
	// /ap/object serves: set by a Create or Update announce, put back to the
	// previous version when that Update is cancelled at its claim
	// (RecordOwedFromCancelledAnnounceTx). Empty while nothing was announced,
	// once the subject is deleted, and for remote-author subjects.
	AnnouncedObject json.RawMessage
	// UnsentTransition is "" or one of the Unsent constants. LastAnnouncedCID,
	// AnnounceSeq and OutboxItem only ever record what was sent.
	UnsentTransition string
	// DeferredAcceptedCID is an accepted CID whose record the author's PDS
	// no longer serves (it holds a newer one); the acceptance is applied when
	// the record at that CID is stored.
	DeferredAcceptedCID string
	// RemovalHold is "" or one of the RemovalHold constants: what a post's
	// restore waits on.
	RemovalHold string
	// RemovalCode, RemovalActorID and RemovalAuthorDID are the code and the
	// resolved inner actor ("" DID for the service Person) of the latest
	// removal decided for the subject; RemovalDeleteID is the id of the
	// Delete last announced for it, which a restore's Undo embeds.
	RemovalCode      string
	RemovalActorID   string
	RemovalAuthorDID string
	RemovalDeleteID  string
	// AnnouncedRemoval is the removal state last announced to followers:
	// "", or one of the AnnouncedRemoval constants.
	AnnouncedRemoval string
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// AnnounceStates reads and writes group_announce_states.
type AnnounceStates struct {
	db *sql.DB
}

// NewAnnounceStates returns the announce state store.
func NewAnnounceStates(db *sql.DB) *AnnounceStates {
	return &AnnounceStates{db: db}
}

const announceStateColumns = `
	group_did, subject_uri, subject_kind, author_did, COALESCE(acceptance_rkey, ''), COALESCE(state, ''),
	last_announced_cid, accepted_cid, record_cid, record, announce_seq, announced_at,
	outbox_item, COALESCE(unsent_transition, ''), deferred_accepted_cid, announced_object,
	COALESCE(removal_hold, ''), removal_code, removal_actor_id, COALESCE(removal_author_did, ''), removal_delete_id,
	COALESCE(announced_removal, ''), created_at, updated_at`

// Get returns the state of subjectURI in groupDID, or (nil, nil) when absent.
func (s *AnnounceStates) Get(ctx context.Context, groupDID, subjectURI string) (*AnnounceState, error) {
	return getAnnounceState(ctx, s.db, `
		WHERE group_did = $1 AND subject_uri = $2`, groupDID, subjectURI)
}

// GetBySubject returns the state of subjectURI in whichever Group holds it,
// or (nil, nil) when none does. A subject belongs to one community, so it
// has at most one row (UNIQUE subject_uri).
func (s *AnnounceStates) GetBySubject(ctx context.Context, subjectURI string) (*AnnounceState, error) {
	return getAnnounceState(ctx, s.db, `
		WHERE subject_uri = $1`, subjectURI)
}

// SubjectBoundElsewhereTx reports, on the caller's transaction, whether
// subjectURI already belongs to a community other than groupDID: an announce
// state row in another Group, or a direct delivery to another community
// (outbound_objects). postv2's community is immutable, so such an event names
// a community the post is not in.
func (s *AnnounceStates) SubjectBoundElsewhereTx(ctx context.Context, tx *sql.Tx, subjectURI, groupDID string) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	var bound bool
	err := tx.QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM group_announce_states WHERE subject_uri = $1 AND group_did <> $2)
		    OR EXISTS (SELECT 1 FROM outbound_objects WHERE at_uri = $1 AND community_did <> $2)`,
		subjectURI, groupDID).Scan(&bound)
	if err != nil {
		return false, fmt.Errorf("read community binding of %q: %w", subjectURI, err)
	}
	return bound, nil
}

// GetForUpdateTx is Get, locking the row on the caller's transaction.
func (s *AnnounceStates) GetForUpdateTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI string) (*AnnounceState, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	return getAnnounceState(ctx, tx, `
		WHERE group_did = $1 AND subject_uri = $2
		FOR UPDATE`, groupDID, subjectURI)
}

// GetByAcceptanceRKeyForUpdateTx returns, locked, the state of the subject
// whose acceptance record in groupDID has key rkey, or (nil, nil) when absent.
func (s *AnnounceStates) GetByAcceptanceRKeyForUpdateTx(ctx context.Context, tx *sql.Tx, groupDID, rkey string) (*AnnounceState, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	return getAnnounceState(ctx, tx, `
		WHERE group_did = $1 AND acceptance_rkey = $2
		FOR UPDATE`, groupDID, rkey)
}

func getAnnounceState(ctx context.Context, q queryRower, where string, args ...any) (*AnnounceState, error) {
	var state AnnounceState
	var record, outboxItem, announcedObject []byte
	var announcedAt sql.NullTime
	err := q.QueryRowContext(ctx, `SELECT`+announceStateColumns+` FROM group_announce_states`+where, args...).Scan(
		&state.GroupDID, &state.SubjectURI, &state.SubjectKind, &state.AuthorDID, &state.AcceptanceRKey, &state.State,
		&state.LastAnnouncedCID, &state.AcceptedCID, &state.RecordCID, &record, &state.AnnounceSeq, &announcedAt,
		&outboxItem, &state.UnsentTransition, &state.DeferredAcceptedCID, &announcedObject,
		&state.RemovalHold, &state.RemovalCode, &state.RemovalActorID, &state.RemovalAuthorDID, &state.RemovalDeleteID,
		&state.AnnouncedRemoval, &state.CreatedAt, &state.UpdatedAt)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get announce state: %w", err)
	}
	if len(record) > 0 {
		state.Record = record
	}
	if len(outboxItem) > 0 {
		state.OutboxItem = outboxItem
	}
	if len(announcedObject) > 0 {
		state.AnnouncedObject = announcedObject
	}
	state.AnnouncedAt = timePointer(announcedAt)
	return &state, nil
}

// UpsertTx writes state on the caller's transaction, replacing every mutable
// column of a standing row. The caller holds the row's lock (GetForUpdateTx)
// or the Group's hosted community row lock, so the write is not a lost update.
func (s *AnnounceStates) UpsertTx(ctx context.Context, tx *sql.Tx, state AnnounceState) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if state.GroupDID == "" || state.SubjectURI == "" || state.AuthorDID == "" {
		return errors.NewValidationError("announce state", "group, subject and author must not be empty")
	}
	// A comment has no acceptance record, so its row carries no acceptance
	// key; a post's always does.
	if state.SubjectKind != AnnounceSubjectComment && state.AcceptanceRKey == "" {
		return errors.NewValidationError("announce state", "a post's acceptance key must not be empty")
	}
	var record, outboxItem, announcedObject any
	if len(state.AnnouncedObject) > 0 {
		announcedObject = []byte(state.AnnouncedObject)
	}
	if len(state.Record) > 0 {
		record = []byte(state.Record)
	}
	if len(state.OutboxItem) > 0 {
		outboxItem = []byte(state.OutboxItem)
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO group_announce_states (
		    group_did, subject_uri, subject_kind, author_did, acceptance_rkey, state,
		    last_announced_cid, accepted_cid, record_cid, record, announce_seq, announced_at, outbox_item,
		    unsent_transition, deferred_accepted_cid, announced_object,
		    removal_hold, removal_code, removal_actor_id, removal_author_did, removal_delete_id, announced_removal)
		VALUES ($1, $2, $3, $4, NULLIF($5, ''), NULLIF($6, ''), $7, $8, $9, $10, $11, $12, $13, NULLIF($14, ''), $15, $16,
		        NULLIF($17, ''), $18, $19, NULLIF($20, ''), $21, NULLIF($22, ''))
		ON CONFLICT (group_did, subject_uri) DO UPDATE
		SET state = EXCLUDED.state,
		    last_announced_cid = EXCLUDED.last_announced_cid,
		    accepted_cid = EXCLUDED.accepted_cid,
		    record_cid = EXCLUDED.record_cid,
		    record = EXCLUDED.record,
		    announce_seq = EXCLUDED.announce_seq,
		    announced_at = EXCLUDED.announced_at,
		    outbox_item = EXCLUDED.outbox_item,
		    unsent_transition = EXCLUDED.unsent_transition,
		    deferred_accepted_cid = EXCLUDED.deferred_accepted_cid,
		    announced_object = EXCLUDED.announced_object,
		    removal_hold = EXCLUDED.removal_hold,
		    removal_code = EXCLUDED.removal_code,
		    removal_actor_id = EXCLUDED.removal_actor_id,
		    removal_author_did = EXCLUDED.removal_author_did,
		    removal_delete_id = EXCLUDED.removal_delete_id,
		    announced_removal = EXCLUDED.announced_removal,
		    updated_at = now()`,
		state.GroupDID, state.SubjectURI, state.SubjectKind, state.AuthorDID, state.AcceptanceRKey, state.State,
		state.LastAnnouncedCID, state.AcceptedCID, state.RecordCID, record, state.AnnounceSeq,
		nullableTime(state.AnnouncedAt), outboxItem, state.UnsentTransition, state.DeferredAcceptedCID, announcedObject,
		state.RemovalHold, state.RemovalCode, state.RemovalActorID, state.RemovalAuthorDID, state.RemovalDeleteID,
		state.AnnouncedRemoval)
	if err != nil {
		return fmt.Errorf("upsert announce state of %q in %q: %w", state.SubjectURI, state.GroupDID, err)
	}
	return nil
}

// ListOutbox returns the outbox items of groupDID's limit most recently
// announced subjects, newest first: subjects in state announced with an item,
// leaving out those whose author may not federate (AuthorMayFederate: a
// disabled or tombstoned persona, or a federation opt-out) and remote authors
// whose bridged actor withdrew consent (AnnouncedAuthorMayFederate), as GET
// /ap/object and /ap/activity answer 410 for them.
func (s *AnnounceStates) ListOutbox(ctx context.Context, groupDID string, limit int) ([]json.RawMessage, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT g.outbox_item
		FROM group_announce_states g
		LEFT JOIN ap_actors author ON author.did = g.author_did
		LEFT JOIN federation_prefs preference ON preference.did = g.author_did
		WHERE g.group_did = $1
		  AND g.state = 'announced'
		  AND g.outbox_item IS NOT NULL
		  AND author.tombstoned_at IS NULL
		  AND COALESCE(author.enabled, true)
		  AND COALESCE(preference.enabled, true)
		  AND NOT EXISTS (
		      SELECT 1 FROM bridged_actors bridged
		      WHERE bridged.did = g.author_did AND bridged.consent_state <> 'ok')
		ORDER BY g.announced_at DESC, g.subject_uri DESC
		LIMIT $2`, groupDID, limit)
	if err != nil {
		return nil, fmt.Errorf("list outbox of %q: %w", groupDID, err)
	}
	defer func() { _ = rows.Close() }()
	items := []json.RawMessage{}
	for rows.Next() {
		var item []byte
		if err := rows.Scan(&item); err != nil {
			return nil, fmt.Errorf("scan outbox item of %q: %w", groupDID, err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list outbox of %q: %w", groupDID, err)
	}
	return items, nil
}

// GroupsShowingActor returns, sorted, the Groups whose served documents show
// actorDID: those whose roster holds it (the moderators collection) and those
// holding an announce state for a subject it authored (the outbox).
func (s *AnnounceStates) GroupsShowingActor(ctx context.Context, actorDID string) ([]string, error) {
	return groupsShowingActor(ctx, s.db, actorDID)
}

// GroupsShowingActorTx is GroupsShowingActor on the caller's transaction.
func (s *AnnounceStates) GroupsShowingActorTx(ctx context.Context, tx *sql.Tx, actorDID string) ([]string, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	return groupsShowingActor(ctx, tx, actorDID)
}

func groupsShowingActor(ctx context.Context, q interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}, actorDID string) ([]string, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT group_did FROM group_announce_states WHERE author_did = $1
		UNION
		SELECT community_did FROM hosted_community_roles WHERE member_did = $1
		ORDER BY 1`, actorDID)
	if err != nil {
		return nil, fmt.Errorf("list groups showing %q: %w", actorDID, err)
	}
	defer func() { _ = rows.Close() }()
	var groupDIDs []string
	for rows.Next() {
		var groupDID string
		if err := rows.Scan(&groupDID); err != nil {
			return nil, fmt.Errorf("list groups showing %q: scan: %w", actorDID, err)
		}
		groupDIDs = append(groupDIDs, groupDID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list groups showing %q: %w", actorDID, err)
	}
	return groupDIDs, nil
}

// AuthorMayFederateTx reports, on the caller's transaction, whether a native
// author may be announced: their federation preference is not an opt-out and
// their persona, if minted, is enabled and not tombstoned. It holds the
// persona row FOR SHARE, so the opt-out's consent sweep (which locks that row)
// commits either before this read or after the caller's enqueue.
func (s *AnnounceStates) AuthorMayFederateTx(ctx context.Context, tx *sql.Tx, did string) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	return authorMayFederate(ctx, tx, did, " FOR SHARE")
}

// AuthorMayFederate is AuthorMayFederateTx outside a transaction, for a
// reader that only answers with the result.
func (s *AnnounceStates) AuthorMayFederate(ctx context.Context, did string) (bool, error) {
	return authorMayFederate(ctx, s.db, did, "")
}

// AnnouncedAuthorMayFederate is AuthorMayFederate for the inner author of a
// Group's Announce, which may be remote: it also answers false when the
// author's bridged actor withdrew consent (#nobridge, or deleted upstream).
// The same predicate ListOutbox applies.
func (s *AnnounceStates) AnnouncedAuthorMayFederate(ctx context.Context, did string) (bool, error) {
	federates, err := authorMayFederate(ctx, s.db, did, "")
	if err != nil || !federates {
		return false, err
	}
	bridged, err := ReadBridgedAuthorState(ctx, s.db, did)
	if err != nil {
		return false, err
	}
	return !bridged.ConsentWithdrawn, nil
}

func authorMayFederate(ctx context.Context, q queryRower, did, lock string) (bool, error) {
	var enabled bool
	var tombstonedAt sql.NullTime
	err := q.QueryRowContext(ctx,
		`SELECT enabled, tombstoned_at FROM ap_actors WHERE did = $1`+lock, did).Scan(&enabled, &tombstonedAt)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
	case err != nil:
		return false, fmt.Errorf("read persona of %q: %w", did, err)
	case !enabled || tombstonedAt.Valid:
		return false, nil
	}
	var preference bool
	err = q.QueryRowContext(ctx, `SELECT enabled FROM federation_prefs WHERE did = $1`, did).Scan(&preference)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		// No preference means default-on.
		return true, nil
	case err != nil:
		return false, fmt.Errorf("read federation preference of %q: %w", did, err)
	}
	return preference, nil
}

// RemoteAuthorSubject reports whether subjectURI in groupDID was written by
// a remote author: authorDID is a bridged actor, or the Group stored inbound
// activities for the subject. Such a subject's origin serves its object.
func (s *AnnounceStates) RemoteAuthorSubject(ctx context.Context, groupDID, subjectURI, authorDID string) (bool, error) {
	var remote bool
	err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM bridged_actors WHERE did = $3)
		    OR EXISTS (SELECT 1 FROM stored_inbound_activities WHERE group_did = $1 AND subject_uri = $2)`,
		groupDID, subjectURI, authorDID).Scan(&remote)
	if err != nil {
		return false, fmt.Errorf("read remote authorship of %q: %w", subjectURI, err)
	}
	return remote, nil
}

// CommentDepthTx returns, on tx, the depth in groupDID's thread of a comment
// replying to parentURI: 1 under the root post, one more for each comment
// hop up from parentURI, read through each comment row's stored
// reply.parent (a deleted comment keeps its reply refs). It reads at most
// limit hops and returns limit when the chain is longer.
func (s *AnnounceStates) CommentDepthTx(ctx context.Context, tx *sql.Tx, groupDID, parentURI string, limit int) (int, error) {
	if tx == nil {
		return 0, errors.NewValidationError("tx", "must not be nil")
	}
	var depth int
	if err := tx.QueryRowContext(ctx, `
		WITH RECURSIVE chain(uri, hops) AS (
			SELECT $2::text, 1
			UNION ALL
			SELECT g.record -> 'reply' -> 'parent' ->> 'uri', c.hops + 1
			FROM chain c
			JOIN group_announce_states g
			  ON g.group_did = $1 AND g.subject_uri = c.uri AND g.subject_kind = '`+AnnounceSubjectComment+`'
			WHERE c.hops < $3
		)
		SELECT max(hops) FROM chain`, groupDID, parentURI, limit).Scan(&depth); err != nil {
		return 0, fmt.Errorf("read comment depth under %q in %q: %w", parentURI, groupDID, err)
	}
	return depth, nil
}

// OwedSubjectsForUpdateTx locks, on tx and in subject order, groupDID's state
// rows with an owed update of a subject not removed (a removed subject's
// waits for its restore) or an owed delete (UnsentUpdateOwed,
// UnsentDeleteOwed), or an owed removal transition (removalOwedSQL), and
// returns their subjects.
// removalOwedSQL matches a state row whose removal state may differ from
// the one some follower holds (AnnouncedRemoval): removed (its source set
// non-empty) without its removal announced to every follower, or announced
// (its sources cleared, its acceptance present) with its removal announced
// to some follower and its restore not to all (removed or partial). A
// subject never announced (create_withheld, reply_held) owes neither. It is
// the predicate of migration 105's partial index, spelled the same so the
// index serves it.
const removalOwedSQL = `((state = 'removed' AND announced_removal IS DISTINCT FROM 'removed'
		  AND unsent_transition IS DISTINCT FROM 'create_withheld' AND unsent_transition IS DISTINCT FROM 'reply_held')
		 OR (state = 'announced' AND announced_removal IN ('removed', 'partial')))`

func (s *AnnounceStates) OwedSubjectsForUpdateTx(ctx context.Context, tx *sql.Tx, groupDID string) ([]string, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT subject_uri FROM group_announce_states
		WHERE group_did = $1
		  AND ((unsent_transition IN ($2, $3) AND NOT (unsent_transition = $2 AND state IN ('removed', 'held')))
		       OR `+removalOwedSQL+`)
		ORDER BY subject_uri
		FOR UPDATE`, groupDID, UnsentUpdateOwed, UnsentDeleteOwed)
	if err != nil {
		return nil, fmt.Errorf("lock owed subjects of %q: %w", groupDID, err)
	}
	defer func() { _ = rows.Close() }()
	var subjects []string
	for rows.Next() {
		var subject string
		if err := rows.Scan(&subject); err != nil {
			return nil, fmt.Errorf("lock owed subjects of %q: scan: %w", groupDID, err)
		}
		subjects = append(subjects, subject)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lock owed subjects of %q: %w", groupDID, err)
	}
	return subjects, nil
}

// GetTx is Get on the caller's transaction, without a lock.
func (s *AnnounceStates) GetTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI string) (*AnnounceState, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	return getAnnounceState(ctx, tx, `
		WHERE group_did = $1 AND subject_uri = $2`, groupDID, subjectURI)
}

// RecordAuthorRetractionSummaryTx records, on tx, summary as the reason of
// the service Person's Delete retracting the remote author's subject at
// subjectURI in groupDID (a row the caller holds locked), so an owed Delete
// replayed later carries the reason at the time it was owed.
func (s *AnnounceStates) RecordAuthorRetractionSummaryTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI, summary string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if summary == "" {
		return errors.NewValidationError("summary", "must not be empty")
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE group_announce_states SET author_retraction_summary = $3, updated_at = now()
		WHERE group_did = $1 AND subject_uri = $2`, groupDID, subjectURI, summary); err != nil {
		return fmt.Errorf("record the retraction summary of %q in %q: %w", subjectURI, groupDID, err)
	}
	return nil
}

// AuthorRetractionSummaryTx returns, on tx, the reason recorded by
// RecordAuthorRetractionSummaryTx for subjectURI in groupDID, or "" when
// none was (a retraction recorded before migration 114, or no row).
func (s *AnnounceStates) AuthorRetractionSummaryTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI string) (string, error) {
	if tx == nil {
		return "", errors.NewValidationError("tx", "must not be nil")
	}
	var summary sql.NullString
	err := tx.QueryRowContext(ctx, `
		SELECT author_retraction_summary FROM group_announce_states
		WHERE group_did = $1 AND subject_uri = $2`, groupDID, subjectURI).Scan(&summary)
	if err != nil && !stderrors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("retraction summary of %q in %q: %w", subjectURI, groupDID, err)
	}
	return summary.String, nil
}

// threadCatchUpSQL is the predicate of a comment row in a thread whose root
// post's restore owes peers an announce of it: a reply held while the root
// was removed (UnsentReplyHeld, whatever its state), or an announced comment
// (not create_withheld or delete_owed) whose current version (accepted_cid)
// differs from the one peers last received, edited while the root was
// removed. Migration 105's group_announce_states_thread_root_idx serves the
// thread lookup.
const threadCatchUpSQL = `(unsent_transition = 'reply_held'
		 OR (state = 'announced' AND COALESCE(unsent_transition, '') IN ('', 'update_owed')
		     AND accepted_cid <> '' AND accepted_cid <> last_announced_cid))`

// ThreadCatchUpForUpdateTx locks, on tx and in subject order, groupDID's
// comment rows in the thread whose root post is rootURI that its restore
// owes peers (threadCatchUpSQL), and returns them.
func (s *AnnounceStates) ThreadCatchUpForUpdateTx(ctx context.Context, tx *sql.Tx, groupDID, rootURI string) ([]*AnnounceState, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT subject_uri FROM group_announce_states
		WHERE group_did = $1 AND subject_kind = $2 AND record -> 'reply' -> 'root' ->> 'uri' = $3
		  AND `+threadCatchUpSQL+`
		ORDER BY subject_uri
		FOR UPDATE`, groupDID, AnnounceSubjectComment, rootURI)
	if err != nil {
		return nil, fmt.Errorf("lock thread catch-up under %q in %q: %w", rootURI, groupDID, err)
	}
	subjects, err := scanSubjects(rows)
	if err != nil {
		return nil, fmt.Errorf("lock thread catch-up under %q in %q: %w", rootURI, groupDID, err)
	}
	owed := make([]*AnnounceState, 0, len(subjects))
	for _, subject := range subjects {
		state, err := s.GetForUpdateTx(ctx, tx, groupDID, subject)
		if err != nil {
			return nil, err
		}
		if state != nil {
			owed = append(owed, state)
		}
	}
	return owed, nil
}

// ThreadCatchUpRootsForUpdateTx locks, on tx and in subject order, groupDID's
// announced root posts (not create_withheld) with a comment in state
// announced that their restore owes peers (threadCatchUpSQL), and returns
// them: the threads a replay catches up.
func (s *AnnounceStates) ThreadCatchUpRootsForUpdateTx(ctx context.Context, tx *sql.Tx, groupDID string) ([]string, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT r.subject_uri FROM group_announce_states r
		WHERE r.group_did = $1 AND r.subject_kind = $2 AND r.state = 'announced'
		  AND r.unsent_transition IS DISTINCT FROM $3
		  AND r.subject_uri IN (
		      SELECT record -> 'reply' -> 'root' ->> 'uri' FROM group_announce_states
		      WHERE group_did = $1 AND subject_kind = $4 AND state = 'announced' AND `+threadCatchUpSQL+`)
		ORDER BY r.subject_uri
		FOR UPDATE`, groupDID, AnnounceSubjectPost, UnsentCreateWithheld, AnnounceSubjectComment)
	if err != nil {
		return nil, fmt.Errorf("lock thread catch-up roots of %q: %w", groupDID, err)
	}
	roots, err := scanSubjects(rows)
	if err != nil {
		return nil, fmt.Errorf("lock thread catch-up roots of %q: %w", groupDID, err)
	}
	return roots, nil
}

// scanSubjects reads and closes rows of one subject_uri column.
func scanSubjects(rows *sql.Rows) ([]string, error) {
	defer func() { _ = rows.Close() }()
	var subjects []string
	for rows.Next() {
		var subject string
		if err := rows.Scan(&subject); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		subjects = append(subjects, subject)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return subjects, nil
}
