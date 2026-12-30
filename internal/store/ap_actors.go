package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"time"

	"tidepool/internal/errors"
)

// APActor is an ActivityPub identity on a user origin: a Coves user's Person
// actor keyed by the user's DID (or the service moderation Person), whose RSA
// signing key is sealed under BRIDGE_KEK (task 13).
type APActor struct {
	// DID is the Coves user's atproto DID; it is the row's primary key.
	DID string
	// Kind is person or group. Local parts are unique per kind (migration
	// 085), so a Person and a Group may share a name on one origin.
	Kind ActorType
	// ActorID is the FULL actor URL, origin included (decision 10: every
	// derived URL — webfinger href, keyId, signing identity — comes from
	// this stored value, never from AP_USER_ORIGIN at read time).
	ActorID string
	// NormalizedOrigin and LocalPart are the webfinger lookup key
	// (lowercased). They are UNIQUE TOGETHER with Kind, not globally: vanity
	// origins must be able to host the same local part, and a Person and a
	// Group may share one.
	NormalizedOrigin string
	LocalPart        string
	// RSAKeySealed is the AP signing key sealed by identity.Custodian's RSA
	// surface, AAD-bound to DID. RSAKeyVersion makes rotation definable.
	RSAKeySealed  []byte
	RSAKeyVersion int
	// PublicKeyPEM is the actor's published RSA public key (SPKI PEM). The
	// PRIVATE half is never stored in the clear.
	PublicKeyPEM string
	// Enabled gates webfinger resolution (disabled actors' local parts do
	// not resolve; their actor documents stay fetchable — task 17 owns
	// scrub semantics). EnabledAt/DisabledAt record the last transition.
	Enabled    bool
	EnabledAt  *time.Time
	DisabledAt *time.Time
	// DeliveryPaused is derived from the pause source set (an account
	// label, the transient #account state; decision 19): delivery stops,
	// identity stays.
	DeliveryPaused bool
	// TakedownPaused reports that a takedown source is among the pause
	// sources (an account label, or a takendown or suspended #account
	// status): the persona's work waits for the pause to clear instead of
	// being cancelled. A deactivated or throttled pause alone leaves it false.
	TakedownPaused bool
	// TombstonedAt is set when the DESTRUCTIVE tier withdrew this identity
	// (task 17d): the actor document answers 410 Gone from then on. It is
	// TERMINAL — no path clears it — because peers that honoured the Delete
	// cannot restore what they dropped, so nothing here may promise
	// resurrection.
	TombstonedAt *time.Time
	// Profile cache, refreshed from the appview/PDS (task 14 owns sync).
	DisplayName   string
	Summary       string
	AvatarURL     string
	AvatarChecked bool
	Aggregator    bool

	CreatedAt time.Time
	UpdatedAt time.Time
}

// APActorProfile is the mutable profile cache of an APActor.
type APActorProfile struct {
	DisplayName string
	Summary     string
	AvatarURL   string
}

type postgresAPActors struct {
	db *sql.DB
}

// NewAPActors creates the postgres-backed ap_actors repository.
func NewAPActors(db *sql.DB) APActors {
	return &postgresAPActors{db: db}
}

var apActorColumns = `
	did, kind, actor_id, normalized_origin, local_part,
	rsa_key_sealed, rsa_key_version, public_key_pem,
	enabled, enabled_at, disabled_at, delivery_paused,
	` + takedownPauseSourceCondition("pause_sources") + `, tombstoned_at,
	display_name, summary, avatar_url, avatar_checked, aggregator, created_at, updated_at`

func (r *postgresAPActors) Create(ctx context.Context, actor APActor) (*APActor, error) {
	// The lifecycle and profile columns are deliberately absent from the
	// insert list: federation is default-on (decision 11), so a created
	// actor is always enabled and, unless a standing account label pauses
	// it (below), unpaused, taking those values from the schema defaults. Reading them off the argument would let a caller
	// that merely forgot to set Enabled mint a silently dead actor — the
	// zero value of a bool is exactly the dangerous direction here.
	// Disabling is an explicit SetEnabled call, never a side effect of
	// creation.
	//
	// A person minted under a standing account `!takedown` is minted paused,
	// in the same tx and under the DID's account lock: the label applier takes
	// that lock too, so a label committed before the mint is read here and
	// one committed after finds the persona.
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("create ap_actor %q: begin: %w", actor.DID, err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := LockAccountTx(ctx, tx, actor.DID); err != nil {
		return nil, err
	}
	query := `
		INSERT INTO ap_actors (
			did, kind, actor_id, normalized_origin, local_part,
			rsa_key_sealed, rsa_key_version, public_key_pem
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING` + apActorColumns

	row := tx.QueryRowContext(ctx, query,
		actor.DID, string(actor.Kind), actor.ActorID,
		actor.NormalizedOrigin, actor.LocalPart,
		actor.RSAKeySealed, actor.RSAKeyVersion, actor.PublicKeyPEM,
	)
	stored, err := scanAPActor(row)
	if err == nil && stored.Kind == ActorTypePerson {
		if err := pauseUnderStandingAccountLabelTx(ctx, tx, actor.DID); err != nil {
			return nil, err
		}
		stored, err = scanAPActor(tx.QueryRowContext(ctx,
			`SELECT`+apActorColumns+` FROM ap_actors WHERE did = $1`, actor.DID))
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		// Mapped from the constraint name rather than pre-checked: a
		// SELECT-then-INSERT pre-check races with a concurrent mint.
		if constraint, ok := uniqueViolation(err); ok {
			switch constraint {
			case "ap_actors_pkey":
				return nil, errors.NewConflictError("ap_actor", "did", actor.DID)
			case "ap_actors_actor_id_key":
				return nil, errors.NewConflictError("ap_actor", "actor_id", actor.ActorID)
			case "ap_actors_origin_kind_local_part_key":
				return nil, errors.NewConflictError("ap_actor", "local_part", actor.LocalPart)
			}
		}
		return nil, fmt.Errorf("create ap_actor %q: %w", actor.DID, err)
	}
	return stored, nil
}

func (r *postgresAPActors) GetByDID(ctx context.Context, did string) (*APActor, error) {
	query := `SELECT` + apActorColumns + ` FROM ap_actors WHERE did = $1`
	actor, err := scanAPActor(r.db.QueryRowContext(ctx, query, did))
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return nil, errors.NewNotFoundError("ap_actor", did)
		}
		return nil, fmt.Errorf("get ap_actor by did %q: %w", did, err)
	}
	return actor, nil
}

func (r *postgresAPActors) GetByOriginLocalPart(ctx context.Context, normalizedOrigin, localPart string) (*APActor, error) {
	// Both halves of the key are in the WHERE: the lookup is scoped to the
	// routed Host, so alice@vanity.example never answers for
	// alice@coves.social. kind = 'person' completes the unique key: a Group
	// of the same name is a different actor.
	query := `SELECT` + apActorColumns + `
		FROM ap_actors WHERE normalized_origin = $1 AND local_part = $2 AND kind = 'person'`
	actor, err := scanAPActor(r.db.QueryRowContext(ctx, query, normalizedOrigin, localPart))
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return nil, errors.NewNotFoundError("ap_actor", localPart+"@"+normalizedOrigin)
		}
		return nil, fmt.Errorf("get ap_actor by origin/local_part %q@%q: %w", localPart, normalizedOrigin, err)
	}
	return actor, nil
}

func (r *postgresAPActors) ListByOriginLocalPart(ctx context.Context, normalizedOrigin, localPart string) ([]APActor, error) {
	// The order is stated, not left to the alphabet ('group' sorts before
	// 'person'): WebFinger lists the Person first.
	query := `SELECT` + apActorColumns + `
		FROM ap_actors WHERE normalized_origin = $1 AND local_part = $2
		ORDER BY CASE kind WHEN 'person' THEN 0 ELSE 1 END, did`
	rows, err := r.db.QueryContext(ctx, query, normalizedOrigin, localPart)
	if err != nil {
		return nil, fmt.Errorf("list ap_actors by origin/local_part %q@%q: %w", localPart, normalizedOrigin, err)
	}
	defer func() { _ = rows.Close() }()
	var actors []APActor
	for rows.Next() {
		actor, err := scanAPActor(rows)
		if err != nil {
			return nil, fmt.Errorf("list ap_actors by origin/local_part %q@%q: scan: %w", localPart, normalizedOrigin, err)
		}
		actors = append(actors, *actor)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list ap_actors by origin/local_part %q@%q: %w", localPart, normalizedOrigin, err)
	}
	return actors, nil
}

func (r *postgresAPActors) SetEnabled(ctx context.Context, did string, enabled bool) error {
	return r.setEnabled(ctx, r.db, did, enabled)
}

func (r *postgresAPActors) SetEnabledTx(ctx context.Context, tx *sql.Tx, did string, enabled bool) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	return r.setEnabled(ctx, tx, did, enabled)
}

func (r *postgresAPActors) setEnabled(ctx context.Context, ex execer, did string, enabled bool) error {
	// Both transitions are stamped, and disabled_at is CLEARED on re-enable
	// so the column answers "is this actor currently disabled, and since
	// when" rather than "was it ever disabled". enabled_at is not cleared on
	// disable: the last enable is history worth keeping.
	//
	// A TOMBSTONED ACTOR CAN NEVER BE RE-ENABLED, and the refusal is in the
	// statement rather than in the callers because forgetting it is silent and
	// unrecoverable. The destructive tier told every peer this identity was
	// withdrawn and its document answers 410 forever; an enable arriving
	// afterwards — enabled=true, or a DELETE of the opt-out record, which under
	// default-on means the same thing — would resume signing new content as an
	// actor peers were explicitly told is gone. "Irreversible" has to mean the
	// identity cannot be brought back by writing a record.
	//
	// The row still MATCHES (so the caller gets a normal one-row result rather
	// than a spurious NotFound); it is the VALUE that is forced. For an actor
	// that was never tombstoned every branch below is exactly the old
	// behaviour.
	query := `
		UPDATE ap_actors SET
			enabled = ($2 AND tombstoned_at IS NULL),
			enabled_at = CASE WHEN ($2 AND tombstoned_at IS NULL) THEN now() ELSE enabled_at END,
			disabled_at = CASE WHEN ($2 AND tombstoned_at IS NULL) THEN NULL ELSE now() END,
			updated_at = now()
		WHERE did = $1`
	return execOneRow(ctx, ex, "set enabled", did, query, did, enabled)
}

// IsTombstoned reports whether the destructive tier withdrew this identity.
func (a *APActor) IsTombstoned() bool { return a.TombstonedAt != nil }

func (r *postgresAPActors) Tombstone(ctx context.Context, did string) error {
	return r.tombstone(ctx, r.db, did)
}

func (r *postgresAPActors) TombstoneTx(ctx context.Context, tx *sql.Tx, did string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	return r.tombstone(ctx, tx, did)
}

func (r *postgresAPActors) tombstone(ctx context.Context, ex execer, did string) error {
	// COALESCE keeps the ORIGINAL withdrawal time on a re-run, which makes the
	// whole thing one idempotent statement: affected == 0 can only mean the
	// actor does not exist. A destructive tier that re-stamped would lose the
	// only record of when the user was actually withdrawn.
	//
	// enabled is set false in the same statement, because a tombstoned actor
	// that still resolved through webfinger would be discoverable after being
	// withdrawn — the two say the same thing from different sides and must not
	// be able to disagree.
	query := `
		UPDATE ap_actors SET
			tombstoned_at = COALESCE(tombstoned_at, now()),
			enabled = FALSE,
			disabled_at = COALESCE(disabled_at, now()),
			updated_at = now()
		WHERE did = $1`
	return execOneRow(ctx, ex, "tombstone", did, query, did)
}

func (r *postgresAPActors) SetPaused(ctx context.Context, did string, paused bool) error {
	// The account-status pause source alone: pausing delivery must not
	// disable the actor, and it leaves an account label's pause in place.
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("set paused for ap_actor %q: begin: %w", did, err)
	}
	defer func() { _ = tx.Rollback() }()
	src := PauseSource{Kind: PauseSourceAccountStatus, Key: did}
	if paused {
		err = AddPauseSourceTx(ctx, tx, did, src)
	} else {
		err = RemovePauseSourceTx(ctx, tx, did, src)
	}
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("set paused for ap_actor %q: commit: %w", did, err)
	}
	return nil
}

func (r *postgresAPActors) UpdateProfile(ctx context.Context, did string, profile APActorProfile) error {
	// Mark even a removal as checked so a slower backfill can't restore it.
	query := `
		UPDATE ap_actors SET
			display_name = $2, summary = $3, avatar_url = $4, avatar_checked = true, updated_at = now()
		WHERE did = $1`
	return r.execOne(ctx, "update profile", did, query,
		did, profile.DisplayName, profile.Summary, profile.AvatarURL)
}

func (r *postgresAPActors) SetFallbackName(ctx context.Context, did, handle string) error {
	return r.execOne(ctx, "set fallback name", did, `UPDATE ap_actors SET display_name = $2, updated_at = now()
		WHERE did = $1 AND display_name = ''`, did, handle)
}

func (r *postgresAPActors) SetAggregator(ctx context.Context, did string, aggregator bool) error {
	_, err := r.db.ExecContext(ctx, `UPDATE ap_actors SET aggregator = $2, updated_at = now()
		WHERE did = $1 AND aggregator <> $2 AND enabled AND NOT delivery_paused AND tombstoned_at IS NULL`, did, aggregator)
	if err != nil {
		return fmt.Errorf("cache aggregator status for %s: %w", did, err)
	}
	return nil
}

func (r *postgresAPActors) BackfillAvatar(ctx context.Context, did, avatarURL string) error {
	_, err := r.db.ExecContext(ctx, `UPDATE ap_actors SET avatar_url = $2, avatar_checked = true, updated_at = now()
		WHERE did = $1 AND NOT avatar_checked AND enabled AND tombstoned_at IS NULL AND NOT delivery_paused`, did, avatarURL)
	if err != nil {
		return fmt.Errorf("backfill avatar for %s: %w", did, err)
	}
	return nil
}

// execOne runs a single-row mutator and reports a missed DID as NotFound.
func (r *postgresAPActors) execOne(ctx context.Context, what, did, query string, args ...any) error {
	return execOneRow(ctx, r.db, what, did, query, args...)
}

// execOneRow runs a single-row UPDATE on either the pool or a caller's
// transaction, mapping "matched nothing" to NotFound.
func execOneRow(ctx context.Context, ex execer, what, did, query string, args ...any) error {
	result, err := ex.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("%s for ap_actor %q: %w", what, did, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s for ap_actor %q: rows affected: %w", what, did, err)
	}
	if affected == 0 {
		return errors.NewNotFoundError("ap_actor", did)
	}
	return nil
}

func scanAPActor(row rowScanner) (*APActor, error) {
	var actor APActor
	var kind string
	var enabledAt, disabledAt, tombstonedAt sql.NullTime
	err := row.Scan(
		&actor.DID, &kind, &actor.ActorID,
		&actor.NormalizedOrigin, &actor.LocalPart,
		&actor.RSAKeySealed, &actor.RSAKeyVersion, &actor.PublicKeyPEM,
		&actor.Enabled, &enabledAt, &disabledAt, &actor.DeliveryPaused, &actor.TakedownPaused, &tombstonedAt,
		&actor.DisplayName, &actor.Summary, &actor.AvatarURL, &actor.AvatarChecked, &actor.Aggregator,
		&actor.CreatedAt, &actor.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	actor.Kind = ActorType(kind)
	if enabledAt.Valid {
		actor.EnabledAt = &enabledAt.Time
	}
	if disabledAt.Valid {
		actor.DisabledAt = &disabledAt.Time
	}
	if tombstonedAt.Valid {
		actor.TombstonedAt = &tombstonedAt.Time
	}
	return &actor, nil
}
