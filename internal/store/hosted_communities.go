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

// HostedCommunity is a Coves community hosted by the configured Coves
// instance that federates as a Group (docs/PROTOCOL.md "Hosted community Groups").
type HostedCommunity struct {
	DID                      string
	ActorID                  string
	Name                     string
	Handle                   string
	DisplayName              string
	Description              string
	AvatarURL                string
	BannerURL                string
	Visibility               string
	Sensitive                bool
	SubscriberCount          int64
	SubscriberCountFetchedAt *time.Time
	FrozenAt                 *time.Time
	StatusRemoved            bool
	LabelRemoved             bool
	DeletedAt                *time.Time
	CreatedAt                time.Time
	UpdatedAt                time.Time
}

// HostedCommunityRole is one roster record of a hosted community.
type HostedCommunityRole struct {
	CommunityDID    string
	MemberDID       string
	Role            string
	RecordURI       string
	RecordCreatedAt time.Time
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// HostedCommunities stores hosted communities and their rosters. Only an
// instance built by NewHostedCommunitiesWithResume replays owed transitions
// when a federation-state setter makes a Group federate again; a new
// unfreeze path must go through such an instance (or call the hook itself).
type HostedCommunities interface {
	// Upsert writes a hosted community's identity and profile. A new row takes
	// the subscriber count and fetch time from the argument; an existing row
	// keeps its own (SetSubscriberCount moves them) and its freeze, removal
	// and deletion state, and its updated_at moves only when a written column
	// changed, so re-reconciling an unchanged community writes nothing.
	Upsert(ctx context.Context, community HostedCommunity) error

	// UpsertTx is Upsert on the caller's transaction, except that an
	// existing row keeps its visibility: the caller writes it with
	// SetVisibilityAndFrozenTx, whose change runs the resume hook.
	UpsertTx(ctx context.Context, tx *sql.Tx, community HostedCommunity) error

	// GetFederating returns the hosted community when it federates: the
	// switch is on, its Group is minted, it is public, and it is not frozen,
	// removed by status or label, or deleted (FederationState.Federates, THE
	// federating predicate). WebFinger discovery asks it (the actor document and collections ask
	// GetServable). A community that does not federate is an error
	// satisfying errors.IsNotFound.
	GetFederating(ctx context.Context, did string, switchOn bool) (*HostedCommunity, error)

	// GetFederatingForShareTx is GetFederating on the caller's transaction,
	// holding a share lock on the hosted community's row, federating or not,
	// until the transaction ends: a concurrent freeze, resume, removal or
	// deletion of the community waits for it. A nil tx is an error satisfying
	// errors.IsValidation.
	GetFederatingForShareTx(ctx context.Context, tx *sql.Tx, did string, switchOn bool) (*HostedCommunity, error)

	// GetFederationStateForUpdateTx locks the hosted community's row, federating
	// or not, exclusively on the caller's transaction until it ends, and
	// returns what the federating predicate reads from it: any other writer
	// or locker of the row (a freeze or resume, GetFederatingForShareTx)
	// waits for it. A community with no row is an error satisfying
	// errors.IsNotFound; a nil tx one satisfying errors.IsValidation.
	GetFederationStateForUpdateTx(ctx context.Context, tx *sql.Tx, did string) (FederationState, error)

	// GetFederationState is GetFederationStateForUpdateTx without a lock or
	// a transaction: a snapshot of the row, federating or not, deleted or
	// not. A community with no row is an error satisfying errors.IsNotFound.
	GetFederationState(ctx context.Context, did string) (FederationState, error)

	// MarkDeletedTx sets deleted_at to at on the caller's transaction unless
	// it is already set, keeping the first deletion time. It reports whether
	// it set it. A deleted community stops federating, and its actor and
	// collections answer 410 with a Tombstone; its row, Group actor and key
	// are kept. A nil tx is an error satisfying
	// errors.IsValidation.
	MarkDeletedTx(ctx context.Context, tx *sql.Tx, did string, at time.Time) (bool, error)

	// IsMintedGroup reports whether did is a hosted community whose Group is
	// minted, whatever its federation state.
	IsMintedGroup(ctx context.Context, did string) (bool, error)

	// MintedGroupDIDs returns which of dids are hosted communities whose
	// Group is minted, whatever their federation state, in one query.
	MintedGroupDIDs(ctx context.Context, dids []string) (map[string]bool, error)

	// GetServable returns the hosted community when its Group's actor
	// document, key and collections are served: the switch is on, its Group
	// is minted, and it is not deleted. Unlike GetFederating it ignores
	// visibility, freezing and removal, because a frozen or removed Group
	// keeps its actor and key so peers can verify what it signed. A community
	// that is not served is an error satisfying errors.IsNotFound.
	GetServable(ctx context.Context, did string, switchOn bool) (*HostedCommunity, error)

	// SetSubscriberCount stores Coves's subscriber count and when it was read.
	// It leaves updated_at alone: the count is not part of the profile. A
	// missing community is an error satisfying errors.IsNotFound.
	SetSubscriberCount(ctx context.Context, did string, count int64, fetchedAt time.Time) error

	// ListSubscriberCountsDue returns the DIDs of hosted communities with a
	// minted Group, not deleted, whose subscriber count was never read or was
	// read at or before cutoff, stalest first.
	ListSubscriberCountsDue(ctx context.Context, cutoff time.Time) ([]string, error)

	// UpsertWithRoster writes the community as Upsert does and makes roles its
	// whole roster, in one transaction: members not in roles are removed, and
	// a member whose row is unchanged is not rewritten. A failure writes
	// neither, so a community is never stored without the roster read with it.
	UpsertWithRoster(ctx context.Context, community HostedCommunity, roles []HostedCommunityRole) error

	// UpsertWithRosterTx is UpsertWithRoster on the caller's transaction. A
	// nil tx is an error satisfying errors.IsValidation.
	UpsertWithRosterTx(ctx context.Context, tx *sql.Tx, community HostedCommunity, roles []HostedCommunityRole) error

	// ListRoster returns the community's roster rows ordered by member DID.
	ListRoster(ctx context.Context, communityDID string) ([]HostedCommunityRole, error)

	// SetFrozen sets frozen_at to at, or clears it when at is nil. A row
	// already in the requested state (frozen when at is set, unfrozen when it
	// is nil) is not rewritten, so the first freeze time is kept. A missing
	// community is an error satisfying errors.IsNotFound.
	SetFrozen(ctx context.Context, did string, at *time.Time) error

	// SetVisibilityAndFrozen writes visibility and the freeze in one
	// statement: frozen_at is set to at (the first freeze time is kept), or
	// cleared when at is nil. An unchanged row is not rewritten. A missing
	// community is an error satisfying errors.IsNotFound.
	SetVisibilityAndFrozen(ctx context.Context, did, visibility string, at *time.Time) error

	// SetVisibilityAndFrozenTx is SetVisibilityAndFrozen on the caller's
	// transaction.
	SetVisibilityAndFrozenTx(ctx context.Context, tx *sql.Tx, did, visibility string, at *time.Time) error

	// SetVisibilityFrozenAndStatusRemoved writes visibility, the freeze (as
	// SetVisibilityAndFrozen does) and status_removed, Coves's status:
	// removed, in one statement, so no state between them is ever stored.
	// label_removed is never touched. An unchanged row is not rewritten. A
	// missing community is an error satisfying errors.IsNotFound.
	SetVisibilityFrozenAndStatusRemoved(ctx context.Context, did, visibility string, at *time.Time, statusRemoved bool) error

	// ListMinted returns, ordered by DID, the hosted communities with a
	// minted Group that are not deleted.
	ListMinted(ctx context.Context) ([]string, error)

	// UpsertRole writes one roster row, keyed by community and member. An
	// unchanged row is not rewritten.
	UpsertRole(ctx context.Context, role HostedCommunityRole) error

	// DeleteRoleByRecordURITx removes, on the caller's transaction, the
	// roster row carrying recordURI. A missing row is not an error.
	DeleteRoleByRecordURITx(ctx context.Context, tx *sql.Tx, communityDID, recordURI string) error
}

type postgresHostedCommunities struct {
	db *sql.DB
	// resume, when set, runs after a federation-state setter changed the
	// row, in the setter's transaction.
	resume ResumeHook
}

// NewHostedCommunities creates the postgres-backed hosted communities store.
func NewHostedCommunities(db *sql.DB) HostedCommunities {
	return &postgresHostedCommunities{db: db}
}

// ResumeHook runs in the transaction of a hosted-community state change that
// can make the Group federate again (frozen_at, status_removed or visibility changed).
// The hook (fanout.Service.ReplayOwedTx) can change what the Group serves,
// such as the object GET /ap/object serves for a replayed Update, and the
// store does not touch the Group cache: whoever commits the state change must
// invalidate the Group's cache after the commit, since a reader that filled
// the cache before the commit read the replaced state.
type ResumeHook func(ctx context.Context, tx *sql.Tx, groupDID string) error

// NewHostedCommunitiesWithResume creates the postgres-backed hosted
// communities store whose federation-state setters run hook. SetFrozen,
// SetVisibilityAndFrozen, SetVisibilityAndFrozenTx and
// SetVisibilityFrozenAndStatusRemoved then lock the row (FOR UPDATE), write
// it and, when the write changed it, call hook in the same transaction (the
// caller's for the Tx variant, otherwise their own). A hook error is
// returned and, for the setters with their own transaction, rolls the
// change back. A nil hook is NewHostedCommunities.
func NewHostedCommunitiesWithResume(db *sql.DB, hook ResumeHook) HostedCommunities {
	return &postgresHostedCommunities{db: db, resume: hook}
}

const hostedCommunityColumns = `
	hc.did, hc.actor_id, hc.name, hc.handle, hc.display_name, hc.description,
	hc.avatar_url, hc.banner_url, hc.visibility, hc.sensitive,
	hc.subscriber_count, hc.subscriber_count_fetched_at,
	hc.frozen_at, hc.status_removed, hc.label_removed, hc.deleted_at,
	hc.created_at, hc.updated_at`

func (s *postgresHostedCommunities) Upsert(ctx context.Context, community HostedCommunity) error {
	return upsertHostedCommunity(ctx, s.db, community, false)
}

func (s *postgresHostedCommunities) UpsertTx(ctx context.Context, tx *sql.Tx, community HostedCommunity) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	return upsertHostedCommunity(ctx, tx, community, true)
}

// upsertHostedCommunity writes community; with keepVisibility an existing
// row's visibility is left as it is.
func upsertHostedCommunity(ctx context.Context, exec execer, community HostedCommunity, keepVisibility bool) error {
	_, err := exec.ExecContext(ctx, `
		INSERT INTO hosted_communities (
			did, actor_id, name, handle, display_name, description,
			avatar_url, banner_url, visibility, sensitive,
			subscriber_count, subscriber_count_fetched_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		ON CONFLICT (did) DO UPDATE SET
			actor_id = EXCLUDED.actor_id,
			name = EXCLUDED.name,
			handle = EXCLUDED.handle,
			display_name = EXCLUDED.display_name,
			description = EXCLUDED.description,
			avatar_url = EXCLUDED.avatar_url,
			banner_url = EXCLUDED.banner_url,
			visibility = CASE WHEN $13 THEN hosted_communities.visibility ELSE EXCLUDED.visibility END,
			sensitive = EXCLUDED.sensitive,
			updated_at = now()
		WHERE (hosted_communities.actor_id, hosted_communities.name, hosted_communities.handle,
				hosted_communities.display_name, hosted_communities.description,
				hosted_communities.avatar_url, hosted_communities.banner_url,
				hosted_communities.visibility, hosted_communities.sensitive)
			IS DISTINCT FROM
			(EXCLUDED.actor_id, EXCLUDED.name, EXCLUDED.handle,
				EXCLUDED.display_name, EXCLUDED.description,
				EXCLUDED.avatar_url, EXCLUDED.banner_url,
				CASE WHEN $13 THEN hosted_communities.visibility ELSE EXCLUDED.visibility END, EXCLUDED.sensitive)`,
		community.DID, community.ActorID, community.Name, community.Handle,
		community.DisplayName, community.Description,
		community.AvatarURL, community.BannerURL, community.Visibility, community.Sensitive,
		community.SubscriberCount, nullableTime(community.SubscriberCountFetchedAt), keepVisibility,
	)
	if err != nil {
		return fmt.Errorf("upsert hosted community %q: %w", community.DID, err)
	}
	return nil
}

// FederationState is what the federating predicate reads: a hosted
// community's row and whether its Group is minted.
type FederationState struct {
	Community   *HostedCommunity
	GroupMinted bool
}

// Federates is THE federating predicate (GetFederating): the switch is on, the
// Group is minted, and the community is public and not frozen, removed by
// status or label, or deleted.
func (s FederationState) Federates(switchOn bool) bool {
	c := s.Community
	return switchOn && s.GroupMinted && c != nil &&
		c.Visibility == "public" &&
		c.FrozenAt == nil &&
		!c.StatusRemoved &&
		!c.LabelRemoved &&
		c.DeletedAt == nil
}

// AnnouncesRemovalsOnly is the removed Group's exception to Federates (docs/PROTOCOL.md "Coves instance takedowns"): the switch is on, the Group is minted, public, neither frozen nor
// deleted, and removed by status or label. Such a Group does not federate,
// but it still announces its moderation Deletes of subjects peers may hold,
// and the outbound worker lets those, and only those, out at claim. The
// fan-out's decision to announce and the worker's claim check both read
// this one predicate, so a Delete recorded as announced is never cancelled
// at claim for a Group state the two read differently.
func (s FederationState) AnnouncesRemovalsOnly(switchOn bool) bool {
	c := s.Community
	return switchOn && s.GroupMinted && c != nil &&
		c.Visibility == "public" &&
		c.FrozenAt == nil &&
		(c.StatusRemoved || c.LabelRemoved) &&
		c.DeletedAt == nil
}

// federatesSQL is Federates in SQL, on a hosted_communities row hc, for a
// caller whose switch is on: the Group is minted, and the community is
// public and not frozen, removed by status or label, or deleted. Change it
// with Federates.
const federatesSQL = `(EXISTS (SELECT 1 FROM ap_actors ga WHERE ga.did = hc.did AND ga.kind = 'group')
		AND hc.visibility = 'public' AND hc.frozen_at IS NULL
		AND NOT hc.status_removed AND NOT hc.label_removed AND hc.deleted_at IS NULL)`

// announcesRemovalsOnlySQL is AnnouncesRemovalsOnly in SQL, on a
// hosted_communities row hc, for a caller whose switch is on: the Group is
// minted, public, neither frozen nor deleted, and removed by status or
// label. Change it with AnnouncesRemovalsOnly.
const announcesRemovalsOnlySQL = `(EXISTS (SELECT 1 FROM ap_actors ga WHERE ga.did = hc.did AND ga.kind = 'group')
		AND hc.visibility = 'public' AND hc.frozen_at IS NULL
		AND (hc.status_removed OR hc.label_removed) AND hc.deleted_at IS NULL)`

// federationStateQuery reads a hosted community's row by DID, whatever its
// state, and whether its Group is minted. A lock clause locks only the
// hosted community's row.
const federationStateQuery = `
		SELECT` + hostedCommunityColumns + `, a.did IS NOT NULL
		FROM hosted_communities hc
		LEFT JOIN ap_actors a ON a.did = hc.did AND a.kind = 'group'
		WHERE hc.did = $1`

func getFederationState(ctx context.Context, q queryRower, lockClause, did string) (FederationState, error) {
	var state FederationState
	community, err := scanHostedCommunityWith(q.QueryRowContext(ctx, federationStateQuery+lockClause, did),
		&state.GroupMinted)
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return FederationState{}, errors.NewNotFoundError("hosted_community", did)
		}
		return FederationState{}, fmt.Errorf("get hosted community %q federation state: %w", did, err)
	}
	state.Community = community
	return state, nil
}

func getFederating(ctx context.Context, q queryRower, lockClause, did string, switchOn bool) (*HostedCommunity, error) {
	if !switchOn {
		return nil, errors.NewNotFoundError("hosted_community", did)
	}
	state, err := getFederationState(ctx, q, lockClause, did)
	if err != nil {
		return nil, err
	}
	if !state.Federates(switchOn) {
		return nil, errors.NewNotFoundError("hosted_community", did)
	}
	return state.Community, nil
}

func (s *postgresHostedCommunities) GetFederating(ctx context.Context, did string, switchOn bool) (*HostedCommunity, error) {
	return getFederating(ctx, s.db, "", did, switchOn)
}

func (s *postgresHostedCommunities) GetFederatingForShareTx(ctx context.Context, tx *sql.Tx, did string, switchOn bool) (*HostedCommunity, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	return getFederating(ctx, tx, `
		FOR SHARE OF hc`, did, switchOn)
}

func (s *postgresHostedCommunities) GetFederationStateForUpdateTx(ctx context.Context, tx *sql.Tx, did string) (FederationState, error) {
	if tx == nil {
		return FederationState{}, errors.NewValidationError("tx", "must not be nil")
	}
	return getFederationState(ctx, tx, `
		FOR UPDATE OF hc`, did)
}

func (s *postgresHostedCommunities) GetFederationState(ctx context.Context, did string) (FederationState, error) {
	return getFederationState(ctx, s.db, "", did)
}

func (s *postgresHostedCommunities) MarkDeletedTx(ctx context.Context, tx *sql.Tx, did string, at time.Time) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	result, err := tx.ExecContext(ctx, `
		UPDATE hosted_communities
		SET deleted_at = $2, updated_at = now()
		WHERE did = $1 AND deleted_at IS NULL`, did, at)
	if err != nil {
		return false, fmt.Errorf("mark hosted community %q deleted: %w", did, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("mark hosted community %q deleted: rows affected: %w", did, err)
	}
	return affected > 0, nil
}

func (s *postgresHostedCommunities) GetServable(ctx context.Context, did string, switchOn bool) (*HostedCommunity, error) {
	if !switchOn {
		return nil, errors.NewNotFoundError("hosted_community", did)
	}
	community, err := scanHostedCommunity(s.db.QueryRowContext(ctx, `
		SELECT`+hostedCommunityColumns+`
		FROM hosted_communities hc
		JOIN ap_actors a ON a.did = hc.did AND a.kind = 'group'
		WHERE hc.did = $1
			AND hc.deleted_at IS NULL`, did))
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return nil, errors.NewNotFoundError("hosted_community", did)
		}
		return nil, fmt.Errorf("get servable hosted community %q: %w", did, err)
	}
	return community, nil
}

func (s *postgresHostedCommunities) SetSubscriberCount(ctx context.Context, did string, count int64, fetchedAt time.Time) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE hosted_communities
		SET subscriber_count = $2, subscriber_count_fetched_at = $3
		WHERE did = $1`, did, count, fetchedAt)
	if err != nil {
		return fmt.Errorf("set subscriber count for hosted community %q: %w", did, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("set subscriber count for hosted community %q: rows affected: %w", did, err)
	}
	if affected == 0 {
		return errors.NewNotFoundError("hosted_community", did)
	}
	return nil
}

func (s *postgresHostedCommunities) ListSubscriberCountsDue(ctx context.Context, cutoff time.Time) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT hc.did
		FROM hosted_communities hc
		JOIN ap_actors a ON a.did = hc.did AND a.kind = 'group'
		WHERE hc.deleted_at IS NULL
			AND (hc.subscriber_count_fetched_at IS NULL OR hc.subscriber_count_fetched_at <= $1)
		ORDER BY hc.subscriber_count_fetched_at NULLS FIRST, hc.did`, cutoff)
	if err != nil {
		return nil, fmt.Errorf("list hosted communities due a subscriber count: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var dids []string
	for rows.Next() {
		var did string
		if err := rows.Scan(&did); err != nil {
			return nil, fmt.Errorf("list hosted communities due a subscriber count: scan: %w", err)
		}
		dids = append(dids, did)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list hosted communities due a subscriber count: %w", err)
	}
	return dids, nil
}

// upsertRoleSQL writes one roster row and leaves an unchanged row alone.
const upsertRoleSQL = `
	INSERT INTO hosted_community_roles (community_did, member_did, role, record_uri, record_created_at)
	VALUES ($1, $2, $3, $4, $5)
	ON CONFLICT (community_did, member_did) DO UPDATE SET
		role = EXCLUDED.role,
		record_uri = EXCLUDED.record_uri,
		record_created_at = EXCLUDED.record_created_at,
		updated_at = now()
	WHERE (hosted_community_roles.role, hosted_community_roles.record_uri, hosted_community_roles.record_created_at)
		IS DISTINCT FROM (EXCLUDED.role, EXCLUDED.record_uri, EXCLUDED.record_created_at)`

func (s *postgresHostedCommunities) UpsertWithRoster(ctx context.Context, community HostedCommunity, roles []HostedCommunityRole) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("upsert hosted community %q with roster: begin: %w", community.DID, err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := upsertWithRoster(ctx, tx, community, roles); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("upsert hosted community %q with roster: commit: %w", community.DID, err)
	}
	return nil
}

func (s *postgresHostedCommunities) UpsertWithRosterTx(ctx context.Context, tx *sql.Tx, community HostedCommunity, roles []HostedCommunityRole) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	return upsertWithRoster(ctx, tx, community, roles)
}

// upsertWithRoster writes the community and makes roles its whole roster on
// tx.
func upsertWithRoster(ctx context.Context, tx *sql.Tx, community HostedCommunity, roles []HostedCommunityRole) error {
	if err := upsertHostedCommunity(ctx, tx, community, false); err != nil {
		return err
	}
	communityDID := community.DID
	members := make([]string, 0, len(roles))
	for _, role := range roles {
		members = append(members, role.MemberDID)
		if _, err := tx.ExecContext(ctx, upsertRoleSQL,
			communityDID, role.MemberDID, role.Role, role.RecordURI, role.RecordCreatedAt,
		); err != nil {
			return fmt.Errorf("replace roster of hosted community %q: upsert %q: %w", communityDID, role.MemberDID, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM hosted_community_roles
		WHERE community_did = $1 AND NOT (member_did = ANY($2::text[]))`,
		communityDID, pq.Array(members),
	); err != nil {
		return fmt.Errorf("replace roster of hosted community %q: remove departed members: %w", communityDID, err)
	}
	return nil
}

func (s *postgresHostedCommunities) ListRoster(ctx context.Context, communityDID string) ([]HostedCommunityRole, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT community_did, member_did, role, record_uri, record_created_at, created_at, updated_at
		FROM hosted_community_roles
		WHERE community_did = $1
		ORDER BY member_did`, communityDID)
	if err != nil {
		return nil, fmt.Errorf("list roster of hosted community %q: %w", communityDID, err)
	}
	defer func() { _ = rows.Close() }()
	var roster []HostedCommunityRole
	for rows.Next() {
		var role HostedCommunityRole
		if err := rows.Scan(&role.CommunityDID, &role.MemberDID, &role.Role, &role.RecordURI,
			&role.RecordCreatedAt, &role.CreatedAt, &role.UpdatedAt); err != nil {
			return nil, fmt.Errorf("list roster of hosted community %q: scan: %w", communityDID, err)
		}
		roster = append(roster, role)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list roster of hosted community %q: %w", communityDID, err)
	}
	return roster, nil
}

const setFrozenSQL = `
		UPDATE hosted_communities
		SET frozen_at = $2, updated_at = now()
		WHERE did = $1 AND (frozen_at IS NULL) = ($2::timestamptz IS NOT NULL)`

const setVisibilityAndFrozenSQL = `
		UPDATE hosted_communities
		SET visibility = $2,
			frozen_at = CASE WHEN $3::timestamptz IS NULL THEN NULL ELSE COALESCE(frozen_at, $3::timestamptz) END,
			updated_at = now()
		WHERE did = $1
			AND (visibility IS DISTINCT FROM $2 OR (frozen_at IS NULL) = ($3::timestamptz IS NOT NULL))`

const setVisibilityFrozenAndStatusRemovedSQL = `
		UPDATE hosted_communities
		SET visibility = $2,
			frozen_at = CASE WHEN $3::timestamptz IS NULL THEN NULL ELSE COALESCE(frozen_at, $3::timestamptz) END,
			status_removed = $4,
			updated_at = now()
		WHERE did = $1
			AND (visibility IS DISTINCT FROM $2
				OR (frozen_at IS NULL) = ($3::timestamptz IS NOT NULL)
				OR status_removed IS DISTINCT FROM $4)`

func (s *postgresHostedCommunities) SetFrozen(ctx context.Context, did string, at *time.Time) error {
	return s.setFederationState(ctx, nil, did, "set frozen state", setFrozenSQL, did, nullableTime(at))
}

func (s *postgresHostedCommunities) SetVisibilityAndFrozen(ctx context.Context, did, visibility string, at *time.Time) error {
	return s.setFederationState(ctx, nil, did, "set visibility and frozen state", setVisibilityAndFrozenSQL,
		did, visibility, nullableTime(at))
}

func (s *postgresHostedCommunities) SetVisibilityAndFrozenTx(ctx context.Context, tx *sql.Tx, did, visibility string, at *time.Time) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	return s.setFederationState(ctx, tx, did, "set visibility and frozen state", setVisibilityAndFrozenSQL,
		did, visibility, nullableTime(at))
}

func (s *postgresHostedCommunities) SetVisibilityFrozenAndStatusRemoved(ctx context.Context, did, visibility string, at *time.Time, statusRemoved bool) error {
	return s.setFederationState(ctx, nil, did, "set visibility, frozen state and status removal",
		setVisibilityFrozenAndStatusRemovedSQL, did, visibility, nullableTime(at), statusRemoved)
}

// setFederationState runs a conditional UPDATE of did's federation state on
// tx, or on its own: without a resume hook directly on the database, with
// one in a transaction of its own that it commits. With a hook, the row is
// locked first and the hook runs on the same transaction when the UPDATE
// changed it.
func (s *postgresHostedCommunities) setFederationState(ctx context.Context, tx *sql.Tx, did, what, query string, args ...any) error {
	if tx == nil && s.resume == nil {
		result, err := s.db.ExecContext(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("%s of hosted community %q: %w", what, did, err)
		}
		return s.requireRowChangedOrPresent(ctx, result, did, what)
	}
	if tx != nil {
		return s.setFederationStateTx(ctx, tx, did, what, query, args...)
	}
	own, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%s of hosted community %q: begin: %w", what, did, err)
	}
	defer func() { _ = own.Rollback() }()
	if err := s.setFederationStateTx(ctx, own, did, what, query, args...); err != nil {
		return err
	}
	if err := own.Commit(); err != nil {
		return fmt.Errorf("%s of hosted community %q: commit: %w", what, did, err)
	}
	return nil
}

func (s *postgresHostedCommunities) setFederationStateTx(ctx context.Context, tx *sql.Tx, did, what, query string, args ...any) error {
	if s.resume != nil {
		var locked int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM hosted_communities WHERE did = $1 FOR UPDATE`, did).Scan(&locked)
		if stderrors.Is(err, sql.ErrNoRows) {
			return errors.NewNotFoundError("hosted_community", did)
		}
		if err != nil {
			return fmt.Errorf("%s of hosted community %q: lock: %w", what, did, err)
		}
	}
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("%s of hosted community %q: %w", what, did, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s of hosted community %q: rows affected: %w", what, did, err)
	}
	if affected == 0 {
		return requireRowChangedOrPresent(ctx, tx, result, did, what)
	}
	if s.resume == nil {
		return nil
	}
	if err := s.resume(ctx, tx, did); err != nil {
		return fmt.Errorf("%s of hosted community %q: resume: %w", what, did, err)
	}
	return nil
}

func (s *postgresHostedCommunities) IsMintedGroup(ctx context.Context, did string) (bool, error) {
	var minted bool
	err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS (
		    SELECT 1 FROM hosted_communities hc
		    JOIN ap_actors a ON a.did = hc.did AND a.kind = 'group'
		    WHERE hc.did = $1)`, did).Scan(&minted)
	if err != nil {
		return false, fmt.Errorf("read whether %q is a minted hosted Group: %w", did, err)
	}
	return minted, nil
}

func (s *postgresHostedCommunities) MintedGroupDIDs(ctx context.Context, dids []string) (map[string]bool, error) {
	minted := map[string]bool{}
	if len(dids) == 0 {
		return minted, nil
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT hc.did
		FROM hosted_communities hc
		JOIN ap_actors a ON a.did = hc.did AND a.kind = 'group'
		WHERE hc.did = ANY($1)`, pq.Array(dids))
	if err != nil {
		return nil, fmt.Errorf("read minted hosted Groups: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var did string
		if err := rows.Scan(&did); err != nil {
			return nil, fmt.Errorf("read minted hosted Groups: %w", err)
		}
		minted[did] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read minted hosted Groups: %w", err)
	}
	return minted, nil
}

func (s *postgresHostedCommunities) ListMinted(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT hc.did
		FROM hosted_communities hc
		JOIN ap_actors a ON a.did = hc.did AND a.kind = 'group'
		WHERE hc.deleted_at IS NULL
		ORDER BY hc.did`)
	if err != nil {
		return nil, fmt.Errorf("list minted hosted communities: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var dids []string
	for rows.Next() {
		var did string
		if err := rows.Scan(&did); err != nil {
			return nil, fmt.Errorf("list minted hosted communities: scan: %w", err)
		}
		dids = append(dids, did)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list minted hosted communities: %w", err)
	}
	return dids, nil
}

// requireRowChangedOrPresent turns a conditional UPDATE that changed nothing
// into errors.IsNotFound when the row does not exist; an existing row already
// in the requested state is not an error.
func (s *postgresHostedCommunities) requireRowChangedOrPresent(ctx context.Context, result sql.Result, did, what string) error {
	return requireRowChangedOrPresent(ctx, s.db, result, did, what)
}

// requireRowChangedOrPresent is the method of that name over q, so a write on
// a transaction checks the row on that transaction.
func requireRowChangedOrPresent(ctx context.Context, q queryRower, result sql.Result, did, what string) error {
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s of hosted community %q: rows affected: %w", what, did, err)
	}
	if affected > 0 {
		return nil
	}
	var exists bool
	if err := q.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM hosted_communities WHERE did = $1)`, did).Scan(&exists); err != nil {
		return fmt.Errorf("%s of hosted community %q: check row: %w", what, did, err)
	}
	if !exists {
		return errors.NewNotFoundError("hosted_community", did)
	}
	return nil
}

func (s *postgresHostedCommunities) UpsertRole(ctx context.Context, role HostedCommunityRole) error {
	if _, err := s.db.ExecContext(ctx, upsertRoleSQL,
		role.CommunityDID, role.MemberDID, role.Role, role.RecordURI, role.RecordCreatedAt,
	); err != nil {
		return fmt.Errorf("upsert role of %q in hosted community %q: %w", role.MemberDID, role.CommunityDID, err)
	}
	return nil
}

func (s *postgresHostedCommunities) DeleteRoleByRecordURITx(ctx context.Context, tx *sql.Tx, communityDID, recordURI string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM hosted_community_roles
		WHERE community_did = $1 AND record_uri = $2`, communityDID, recordURI,
	); err != nil {
		return fmt.Errorf("delete role %q of hosted community %q: %w", recordURI, communityDID, err)
	}
	return nil
}

func scanHostedCommunity(row rowScanner) (*HostedCommunity, error) {
	return scanHostedCommunityWith(row)
}

// scanHostedCommunityWith scans hostedCommunityColumns followed by extra.
func scanHostedCommunityWith(row rowScanner, extra ...any) (*HostedCommunity, error) {
	var community HostedCommunity
	var fetchedAt, frozenAt, deletedAt sql.NullTime
	err := row.Scan(append([]any{
		&community.DID, &community.ActorID, &community.Name, &community.Handle,
		&community.DisplayName, &community.Description,
		&community.AvatarURL, &community.BannerURL, &community.Visibility, &community.Sensitive,
		&community.SubscriberCount, &fetchedAt,
		&frozenAt, &community.StatusRemoved, &community.LabelRemoved, &deletedAt,
		&community.CreatedAt, &community.UpdatedAt,
	}, extra...)...)
	if err != nil {
		return nil, err
	}
	community.SubscriberCountFetchedAt = timePointer(fetchedAt)
	community.FrozenAt = timePointer(frozenAt)
	community.DeletedAt = timePointer(deletedAt)
	return &community, nil
}

func timePointer(value sql.NullTime) *time.Time {
	if !value.Valid {
		return nil
	}
	return &value.Time
}

func nullableTime(value *time.Time) sql.NullTime {
	if value == nil {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: *value, Valid: true}
}
