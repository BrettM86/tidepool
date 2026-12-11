package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"time"

	"github.com/lib/pq"

	"tidepool/internal/errors"
)

// HostedCommunityBan is one row of the hosted community ban mirror: a
// Coves-hosted community's social.coves.moderation.ban record naming
// SubjectDID. A nil ExpiresAt is a permanent ban.
type HostedCommunityBan struct {
	CommunityDID string
	SubjectDID   string
	RecordURI    string
	RecordCID    string
	ModeratorDID string
	ExpiresAt    *time.Time
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// BanReason names why a subject may not take part in a hosted community;
// BanReasonNone means no ban is in force.
type BanReason string

// Ban reasons, in the order BanInForceTx checks them.
const (
	BanReasonNone                  BanReason = ""
	BanReasonCommunityBan          BanReason = "community_ban"
	BanReasonAccountTakedownLabel  BanReason = "account_takedown_label"
	BanReasonAccountStatusTakedown BanReason = "account_status_takedown"
)

// HostedCommunityBans reads and writes the hosted community ban mirror.
type HostedCommunityBans struct {
	db *sql.DB
}

// NewHostedCommunityBans returns the ban mirror store.
func NewHostedCommunityBans(db *sql.DB) *HostedCommunityBans {
	return &HostedCommunityBans{db: db}
}

// Upsert stores ban, replacing the row of its (community, subject) in place:
// Coves rewrites a ban at its deterministic key for an expiry change and for
// a re-ban after a lapse. It clears the record's delete tombstone: the
// record exists again.
func (b *HostedCommunityBans) Upsert(ctx context.Context, ban HostedCommunityBan) error {
	return upsertHostedCommunityBan(ctx, b.db, ban)
}

// UpsertTx is Upsert on the caller's transaction.
func (b *HostedCommunityBans) UpsertTx(ctx context.Context, tx *sql.Tx, ban HostedCommunityBan) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	return upsertHostedCommunityBan(ctx, tx, ban)
}

// upsertHostedCommunityBan writes the row at the database clock
// (clock_timestamp(), not the transaction's start): a ban write that waited
// on the hosted community's row lock must not look older than a listing
// that started meanwhile (ListingClock), or ReplaceForCommunity would drop
// it.
func upsertHostedCommunityBan(ctx context.Context, db execer, ban HostedCommunityBan) error {
	if err := checkHostedCommunityBan(ban); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, `
		WITH revived AS (
			DELETE FROM hosted_community_ban_deletes WHERE record_uri = $4
		)
		INSERT INTO hosted_community_bans (
			community_did, subject_did, expires_at, record_uri, record_cid, moderator_did,
			created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), clock_timestamp(), clock_timestamp())
		ON CONFLICT (community_did, subject_did) DO UPDATE SET
			expires_at = EXCLUDED.expires_at,
			record_uri = EXCLUDED.record_uri,
			record_cid = EXCLUDED.record_cid,
			moderator_did = EXCLUDED.moderator_did,
			updated_at = clock_timestamp()`,
		ban.CommunityDID, ban.SubjectDID, nullableTime(ban.ExpiresAt),
		ban.RecordURI, ban.RecordCID, ban.ModeratorDID); err != nil {
		return fmt.Errorf("upsert ban of %q in hosted community %q: %w", ban.SubjectDID, ban.CommunityDID, err)
	}
	return nil
}

// DeleteByRecordURI removes the row mirroring communityDID's ban record at
// uri and records the delete (a tombstone at the database clock), so that a
// listing that read the record before the delete cannot put the ban back
// (ReplaceForCommunity). No row is not an error: the record was never
// mirrored or is already gone; the tombstone is written either way.
func (b *HostedCommunityBans) DeleteByRecordURI(ctx context.Context, communityDID, uri string) error {
	return deleteHostedCommunityBan(ctx, b.db, communityDID, uri)
}

// DeleteByRecordURITx is DeleteByRecordURI on the caller's transaction.
func (b *HostedCommunityBans) DeleteByRecordURITx(ctx context.Context, tx *sql.Tx, communityDID, uri string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	return deleteHostedCommunityBan(ctx, tx, communityDID, uri)
}

func deleteHostedCommunityBan(ctx context.Context, db execer, communityDID, uri string) error {
	if communityDID == "" || uri == "" {
		return errors.NewValidationError("record_uri", "community and record uri must not be empty")
	}
	if _, err := db.ExecContext(ctx, `
		WITH gone AS (
			DELETE FROM hosted_community_bans WHERE record_uri = $2
		)
		INSERT INTO hosted_community_ban_deletes (record_uri, community_did, deleted_at)
		VALUES ($2, $1, clock_timestamp())
		ON CONFLICT (record_uri) DO UPDATE SET deleted_at = EXCLUDED.deleted_at`, communityDID, uri); err != nil {
		return fmt.Errorf("delete ban record %q from the hosted community ban mirror: %w", uri, err)
	}
	return nil
}

// ListingClock returns the database clock. The reconcile reads it before it
// starts listing a community's ban records and passes it to
// ReplaceForCommunity as listedSince.
func (b *HostedCommunityBans) ListingClock(ctx context.Context) (time.Time, error) {
	var now time.Time
	if err := b.db.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("read the database clock: %w", err)
	}
	return now, nil
}

// ReplaceForCommunity makes bans the whole mirror of communityDID, in one
// transaction, except that the rows of the record URIs in keep (listed
// records that did not parse) stay as they are: a ban Coves may enforce is
// never dropped for a record the mirror cannot read. bans is a listing of
// the community repo that started at listedSince (ListingClock), and it may
// run beside the firehose: a row written after that (a firehose create,
// update or re-ban that landed while the listing was in flight) is newer
// than the listing, so it is neither overwritten nor dropped, and a listed
// record whose firehose delete landed after listedSince (its tombstone,
// DeleteByRecordURI) is not put back. Tombstones older than listedSince are
// pruned: no later listing can have read their records.
func (b *HostedCommunityBans) ReplaceForCommunity(ctx context.Context, communityDID string, bans []HostedCommunityBan, keep []string, listedSince time.Time) error {
	if communityDID == "" {
		return errors.NewValidationError("community_did", "must not be empty")
	}
	if keep == nil {
		keep = []string{}
	}
	subjects := make([]string, 0, len(bans))
	for _, ban := range bans {
		if ban.CommunityDID != communityDID {
			return errors.NewValidationError("community_did", "ban of "+ban.SubjectDID+" is not in "+communityDID)
		}
		if err := checkHostedCommunityBan(ban); err != nil {
			return err
		}
		subjects = append(subjects, ban.SubjectDID)
	}
	tx, err := b.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("replace ban mirror of %q: begin: %w", communityDID, err)
	}
	defer func() { _ = tx.Rollback() }()
	// The hosted community's row first, as every firehose ban write takes
	// it (HandleBanRecord): a delete in flight commits its tombstone before
	// the statements below read the tombstones, so its ban is not put back.
	if _, err := tx.ExecContext(ctx, `SELECT 1 FROM hosted_communities WHERE did = $1 FOR UPDATE`, communityDID); err != nil {
		return fmt.Errorf("replace ban mirror of %q: lock hosted community: %w", communityDID, err)
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM hosted_community_bans
		WHERE community_did = $1 AND updated_at < $2 AND NOT (subject_did = ANY($3::text[]))
		  AND NOT (record_uri = ANY($4::text[]))`,
		communityDID, listedSince, pq.Array(subjects), pq.Array(keep)); err != nil {
		return fmt.Errorf("replace ban mirror of %q: drop unlisted bans: %w", communityDID, err)
	}
	for _, ban := range bans {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO hosted_community_bans (
				community_did, subject_did, expires_at, record_uri, record_cid, moderator_did)
			SELECT $1, $2, $3, $4, $5, NULLIF($6, '')
			WHERE NOT EXISTS (
				SELECT 1 FROM hosted_community_ban_deletes t
				WHERE t.record_uri = $4 AND t.deleted_at >= $7)
			ON CONFLICT (community_did, subject_did) DO UPDATE SET
				expires_at = EXCLUDED.expires_at,
				record_uri = EXCLUDED.record_uri,
				record_cid = EXCLUDED.record_cid,
				moderator_did = EXCLUDED.moderator_did,
				updated_at = now()
			WHERE hosted_community_bans.updated_at < $7`,
			ban.CommunityDID, ban.SubjectDID, nullableTime(ban.ExpiresAt),
			ban.RecordURI, ban.RecordCID, ban.ModeratorDID, listedSince); err != nil {
			return fmt.Errorf("replace ban mirror of %q: store ban of %q: %w", communityDID, ban.SubjectDID, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM hosted_community_ban_deletes WHERE community_did = $1 AND deleted_at < $2`,
		communityDID, listedSince); err != nil {
		return fmt.Errorf("replace ban mirror of %q: prune delete tombstones: %w", communityDID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("replace ban mirror of %q: commit: %w", communityDID, err)
	}
	return nil
}

// Get returns the mirror row of subjectDID in communityDID; absent is a
// NotFound error.
func (b *HostedCommunityBans) Get(ctx context.Context, communityDID, subjectDID string) (*HostedCommunityBan, error) {
	ban := HostedCommunityBan{CommunityDID: communityDID, SubjectDID: subjectDID}
	var expiresAt sql.NullTime
	var moderator sql.NullString
	err := b.db.QueryRowContext(ctx, `
		SELECT record_uri, record_cid, moderator_did, expires_at, created_at, updated_at
		FROM hosted_community_bans
		WHERE community_did = $1 AND subject_did = $2`, communityDID, subjectDID).
		Scan(&ban.RecordURI, &ban.RecordCID, &moderator, &expiresAt, &ban.CreatedAt, &ban.UpdatedAt)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil, errors.NewNotFoundError("hosted_community_ban", communityDID+" "+subjectDID)
	}
	if err != nil {
		return nil, fmt.Errorf("read ban of %q in hosted community %q: %w", subjectDID, communityDID, err)
	}
	ban.ModeratorDID = moderator.String
	ban.ExpiresAt = timePointer(expiresAt)
	return &ban, nil
}

// GetByRecordURITx returns, on tx, the mirror row of the ban record at
// recordURI, or nil when none is mirrored.
func (b *HostedCommunityBans) GetByRecordURITx(ctx context.Context, tx *sql.Tx, recordURI string) (*HostedCommunityBan, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	ban := HostedCommunityBan{RecordURI: recordURI}
	var expiresAt sql.NullTime
	var moderator sql.NullString
	err := tx.QueryRowContext(ctx, `
		SELECT community_did, subject_did, record_cid, moderator_did, expires_at, created_at, updated_at
		FROM hosted_community_bans
		WHERE record_uri = $1`, recordURI).
		Scan(&ban.CommunityDID, &ban.SubjectDID, &ban.RecordCID, &moderator, &expiresAt, &ban.CreatedAt, &ban.UpdatedAt)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read ban record %q: %w", recordURI, err)
	}
	ban.ModeratorDID = moderator.String
	ban.ExpiresAt = timePointer(expiresAt)
	return &ban, nil
}

// InForce reports, at now, why subjectDID may not take part in
// communityDID, or BanReasonNone. It reads in one read-only transaction.
func (b *HostedCommunityBans) InForce(ctx context.Context, communityDID, subjectDID string, now time.Time) (BanReason, error) {
	tx, err := b.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return BanReasonNone, fmt.Errorf("read ban of %q in %q: begin: %w", subjectDID, communityDID, err)
	}
	defer func() { _ = tx.Rollback() }()
	reason, err := BanInForceTx(ctx, tx, communityDID, subjectDID, now)
	if err != nil {
		return BanReasonNone, err
	}
	if err := tx.Commit(); err != nil {
		return BanReasonNone, fmt.Errorf("read ban of %q in %q: commit: %w", subjectDID, communityDID, err)
	}
	return reason, nil
}

// BanInForceTx is InForce read in tx. It is the one in-force predicate for a
// subject in a hosted community, for any DID (a native persona or a bridged
// actor), checked in this order:
//
//   - community_ban: the community's mirrored ban of the subject has no
//     expiry or expires after now;
//   - account_takedown_label: the subject DID's latest account `!takedown`
//     label stands at now (not negated, exp absent or after now; exp is
//     weighed against now, not the database clock);
//   - account_status_takedown: the subject's persona holds a confirmed
//     account-status pause source whose status is a takedown
//     (IsTakedownAccountStatus). Label-derived account-label pause sources
//     are not read: they linger until the lapse sweep runs, so the label
//     check above is the only label input.
func BanInForceTx(ctx context.Context, tx *sql.Tx, communityDID, subjectDID string, now time.Time) (BanReason, error) {
	if tx == nil {
		return BanReasonNone, errors.NewValidationError("tx", "must not be nil")
	}
	var reason string
	if err := tx.QueryRowContext(ctx, `
		SELECT CASE
			WHEN EXISTS (
				SELECT 1 FROM hosted_community_bans
				WHERE community_did = $1 AND subject_did = $2
				  AND (expires_at IS NULL OR expires_at > $3::timestamptz))
			THEN '`+string(BanReasonCommunityBan)+`'
			WHEN `+standingAccountTakedownSQL("$2", "$3::timestamptz")+`
			THEN '`+string(BanReasonAccountTakedownLabel)+`'
			WHEN `+accountStatusTakedownSQL("$2")+`
			THEN '`+string(BanReasonAccountStatusTakedown)+`'
			ELSE '' END`, communityDID, subjectDID, now).Scan(&reason); err != nil {
		return BanReasonNone, fmt.Errorf("read ban of %q in hosted community %q: %w", subjectDID, communityDID, err)
	}
	return BanReason(reason), nil
}

// accountStatusTakedownSQL is the SQL condition that the persona with the
// DID in didParam holds a confirmed account-status pause source whose status
// is a takedown (IsTakedownAccountStatus).
func accountStatusTakedownSQL(didParam string) string {
	return `EXISTS (
				SELECT 1 FROM ap_actors a, jsonb_each_text(a.pause_sources) s
				WHERE a.did = ` + didParam + `
				  AND starts_with(s.key, '` + PauseSourceAccountStatus + `:')
				  AND s.value IN ('` + accountStatusTakendown + `', '` + accountStatusSuspended + `'))`
}

// AccountStatusTakedownTx reports, read in tx, whether did's persona holds a
// confirmed account-status takedown (the account_status_takedown input of
// BanInForceTx).
func AccountStatusTakedownTx(ctx context.Context, tx *sql.Tx, did string) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	var takendown bool
	if err := tx.QueryRowContext(ctx, `SELECT `+accountStatusTakedownSQL("$1"), did).Scan(&takendown); err != nil {
		return false, fmt.Errorf("read account-status takedown of %q: %w", did, err)
	}
	return takendown, nil
}

// standingAccountTakedownSQL is the SQL condition that the account
// `!takedown` label on the bare DID in didParam stands at the time at: its
// latest label is not negated and has not lapsed.
func standingAccountTakedownSQL(didParam, at string) string {
	return `EXISTS (
				SELECT 1 FROM (
					SELECT neg, exp FROM coves_labels
					WHERE val = '` + takedownLabelValue + `' AND uri = ` + didParam + `
					ORDER BY reset_epoch DESC, seq DESC LIMIT 1
				) current
				WHERE ` + standingLabelConditionAt("current", at) + `)`
}

// HostedCommunityBanBlock is the Block a hosted Group last announced for one
// of its community's ban records, kept apart from the ban mirror (which a
// ban listing replaces) until the record's delete announces its Undo.
type HostedCommunityBanBlock struct {
	RecordURI    string
	CommunityDID string
	SubjectDID   string
	// ObjectID is the banned actor's AP id, the Block's object.
	ObjectID string
	// BlockID is the Block's id.
	BlockID string
	// RecordCID is the ban record CID the Block was announced for.
	RecordCID string
	// EndTime is the Block's endTime; nil is a permanent ban.
	EndTime *time.Time
}

// AnnouncedBlockForUpdateTx returns, locked on tx, the Block last announced
// for the ban record at recordURI, or nil when none is kept.
func (b *HostedCommunityBans) AnnouncedBlockForUpdateTx(ctx context.Context, tx *sql.Tx, recordURI string) (*HostedCommunityBanBlock, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	block := HostedCommunityBanBlock{RecordURI: recordURI}
	var endTime sql.NullTime
	err := tx.QueryRowContext(ctx, `
		SELECT community_did, subject_did, object_id, block_id, record_cid, end_time
		FROM hosted_community_ban_blocks
		WHERE record_uri = $1
		FOR UPDATE`, recordURI).
		Scan(&block.CommunityDID, &block.SubjectDID, &block.ObjectID, &block.BlockID, &block.RecordCID, &endTime)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the Block announced for ban record %q: %w", recordURI, err)
	}
	block.EndTime = timePointer(endTime)
	return &block, nil
}

// RecordAnnouncedBlockTx keeps block as the Block last announced for its
// ban record, replacing the one kept before.
func (b *HostedCommunityBans) RecordAnnouncedBlockTx(ctx context.Context, tx *sql.Tx, block HostedCommunityBanBlock) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	switch {
	case block.RecordURI == "":
		return errors.NewValidationError("record_uri", "must not be empty")
	case block.CommunityDID == "" || block.SubjectDID == "":
		return errors.NewValidationError("ban_block", "community and subject must not be empty")
	case block.ObjectID == "" || block.BlockID == "":
		return errors.NewValidationError("ban_block", "object and Block id must not be empty")
	case block.RecordCID == "":
		return errors.NewValidationError("record_cid", "must not be empty")
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO hosted_community_ban_blocks (
			record_uri, community_did, subject_did, object_id, block_id, record_cid, end_time)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (record_uri) DO UPDATE SET
			object_id = EXCLUDED.object_id,
			block_id = EXCLUDED.block_id,
			record_cid = EXCLUDED.record_cid,
			end_time = EXCLUDED.end_time,
			updated_at = now()`,
		block.RecordURI, block.CommunityDID, block.SubjectDID, block.ObjectID, block.BlockID,
		block.RecordCID, nullableTime(block.EndTime)); err != nil {
		return fmt.Errorf("keep the Block announced for ban record %q: %w", block.RecordURI, err)
	}
	return nil
}

// DeleteAnnouncedBlockTx drops the Block kept for the ban record at
// recordURI (its Undo was announced). No row is not an error.
func (b *HostedCommunityBans) DeleteAnnouncedBlockTx(ctx context.Context, tx *sql.Tx, recordURI string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM hosted_community_ban_blocks WHERE record_uri = $1`, recordURI); err != nil {
		return fmt.Errorf("drop the Block announced for ban record %q: %w", recordURI, err)
	}
	return nil
}

// BanSubjectActorIDTx returns the AP actor id a ban of subjectDID blocks:
// the bridged actor's id for a bridged DID, else the native account's
// enabled, untombstoned persona actor id, else "" (the account has no AP
// actor peers can know; none is minted).
func (b *HostedCommunityBans) BanSubjectActorIDTx(ctx context.Context, tx *sql.Tx, subjectDID string) (string, error) {
	if tx == nil {
		return "", errors.NewValidationError("tx", "must not be nil")
	}
	var actorID string
	if err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(
			(SELECT ap_actor_id FROM bridged_actors WHERE did = $1),
			(SELECT actor_id FROM ap_actors
			 WHERE did = $1 AND kind = 'person' AND enabled AND tombstoned_at IS NULL),
			'')`, subjectDID).Scan(&actorID); err != nil {
		return "", fmt.Errorf("read the AP actor of ban subject %q: %w", subjectDID, err)
	}
	return actorID, nil
}

func checkHostedCommunityBan(ban HostedCommunityBan) error {
	switch {
	case ban.CommunityDID == "":
		return errors.NewValidationError("community_did", "must not be empty")
	case ban.SubjectDID == "":
		return errors.NewValidationError("subject_did", "must not be empty")
	case ban.RecordURI == "":
		return errors.NewValidationError("record_uri", "must not be empty")
	}
	return nil
}
