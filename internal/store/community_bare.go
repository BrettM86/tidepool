package store

import (
	"context"
	"fmt"

	"github.com/lib/pq"
)

// CommunityBareSet names one candidate set of the community-bare migration
// and its rollback.
type CommunityBareSet int

const (
	// CommunityBarePersons are live persons whose new-format handle is the
	// bare label of a live group holding the legacy "c-" form of it, plus
	// persons with a u- displacement in flight.
	CommunityBarePersons CommunityBareSet = iota + 1
	// CommunityBareGroups are live groups whose new-format handle is "c-L"
	// with L not starting "c-" or "u-", plus groups with L in flight.
	CommunityBareGroups
	// CommunityBareRollbackGroups are live groups renamed from "c-L" to L, or
	// with either direction of that rename in flight.
	CommunityBareRollbackGroups
	// CommunityBareRollbackPersons are live persons displaced to a u- handle
	// whose previous new-format handle no actor holds, other than a group
	// the group rollback returns to "c-"; plus either direction in flight.
	CommunityBareRollbackPersons
)

// communityBarePredicate is shared by ListCommunityBareCandidates and
// Progress so the counts describe the listed sets (before the DID filter).
// It reads $2, the new-format handle suffix, and expects the outer table to
// be bridged_actors without an alias.
func communityBarePredicate(set CommunityBareSet) string {
	const (
		handleLabel   = `split_part(handle, '.', 1)`
		pendingLabel  = `split_part(pending_handle, '.', 1)`
		unprefixed    = handleLabel + ` NOT LIKE 'c-%' AND ` + handleLabel + ` NOT LIKE 'u-%'`
		strippedLabel = `substr(` + handleLabel + `, 3)`
		// A group that the group rollback moves back to "c-", so it gives
		// up the label it holds.
		returningGroup = `(other.actor_type = 'group' AND other.consent_state <> 'deleted' AND
			(other.previous_handle IS NOT DISTINCT FROM 'c-' || other.handle
				OR other.handle IS NOT DISTINCT FROM 'c-' || other.pending_handle))`
	)
	live := func(actorType ActorType) string {
		return `actor_type = '` + string(actorType) + `' AND consent_state <> 'deleted' AND ` + newFormatHandlePredicate("handle")
	}
	switch set {
	case CommunityBarePersons:
		return `(` + live(ActorTypePerson) + ` AND (
			(pending_handle IS NULL AND ` + unprefixed + ` AND EXISTS (SELECT 1 FROM bridged_actors other
				WHERE other.handle = 'c-' || bridged_actors.handle AND other.actor_type = 'group'
				AND other.consent_state <> 'deleted'))
			OR (` + newFormatHandlePredicate("pending_handle") + ` AND ` + pendingLabel + ` LIKE 'u-%'
				AND ` + handleLabel + ` NOT LIKE 'u-%')))`
	case CommunityBareGroups:
		return `(` + live(ActorTypeGroup) + ` AND ` + handleLabel + ` LIKE 'c-%' AND (
			(pending_handle IS NULL AND length(` + handleLabel + `) > 2
				AND ` + strippedLabel + ` NOT LIKE 'c-%' AND ` + strippedLabel + ` NOT LIKE 'u-%')
			OR pending_handle = substr(handle, 3)))`
	case CommunityBareRollbackGroups:
		return `(` + live(ActorTypeGroup) + ` AND (
			(pending_handle IS NULL AND previous_handle = 'c-' || handle)
			OR pending_handle = 'c-' || handle
			OR handle = 'c-' || pending_handle))`
	case CommunityBareRollbackPersons:
		return `(` + live(ActorTypePerson) + ` AND (
			(pending_handle IS NULL AND ` + handleLabel + ` LIKE 'u-%' AND ` + newFormatHandlePredicate("previous_handle") + `
				AND NOT EXISTS (SELECT 1 FROM bridged_actors other
					WHERE other.id <> bridged_actors.id
					AND (other.handle = bridged_actors.previous_handle OR EXISTS (SELECT 1 FROM handle_claims
						WHERE handle_claims.handle = bridged_actors.previous_handle AND handle_claims.actor_id = other.id))
					AND NOT ` + returningGroup + `))
			OR (` + newFormatHandlePredicate("pending_handle") + ` AND ` + pendingLabel + ` LIKE 'u-%'
				AND ` + handleLabel + ` NOT LIKE 'u-%')
			OR (` + handleLabel + ` LIKE 'u-%' AND pending_handle = previous_handle
				AND ` + newFormatHandlePredicate("pending_handle") + `)))`
	}
	panic(fmt.Sprintf("store: unknown community-bare set %d", set))
}

func (r *postgresBridgedActors) ListCommunityBareCandidates(ctx context.Context, set CommunityBareSet, bridgeHostname, handleZoneRoot string, dids []string) ([]string, error) {
	bridge, zone := handleFormatSuffixes(bridgeHostname, handleZoneRoot)
	// The predicates read only $2; $1 is typed here because Progress shares
	// the $1/$2 parameter positions.
	rows, err := r.db.QueryContext(ctx, `SELECT did FROM bridged_actors WHERE $1::text IS NOT NULL AND `+communityBarePredicate(set)+`
		AND ($3::text[] IS NULL OR did = ANY($3::text[])) ORDER BY id`, bridge, zone, pq.Array(dids))
	if err != nil {
		return nil, fmt.Errorf("list community-bare candidates: %w", err)
	}
	defer rows.Close()
	var candidates []string
	for rows.Next() {
		var did string
		if err := rows.Scan(&did); err != nil {
			return nil, fmt.Errorf("scan community-bare candidate: %w", err)
		}
		candidates = append(candidates, did)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read community-bare candidates: %w", err)
	}
	return candidates, nil
}
