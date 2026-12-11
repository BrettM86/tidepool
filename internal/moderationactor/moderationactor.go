// Package moderationactor resolves the actor of a community moderation
// activity from the moderation record alone: it never calls Coves.
package moderationactor

import (
	"context"
	"database/sql"
	"fmt"
)

// Standing is what Tidepool knows of a moderator DID in one community.
type Standing struct {
	OnRoster bool
	// ListedToPeers reports that the Group's peers know the moderator as
	// listed in its moderators collection: their role record keeps a
	// hosted_community_moderator_listings row (an Add was announced, or the
	// collection served them while the Group had no follower). PieFed
	// accepts a moderation action only from an actor already listed.
	ListedToPeers bool
	// ActorID is the moderator's persona actor id, "" if none or if the
	// persona cannot send now (disabled, delivery-paused or tombstoned).
	ActorID  string
	OptedOut bool
}

// CanAct reports whether the moderator may act a moderation activity of the
// community now: on its roster and listed to its peers, with a persona that
// can send, not opted out of federation. The fan-out (Resolve, at enqueue and at replay) and the
// delivery worker (at claim) share it, so both agree on who acts.
func (s Standing) CanAct() bool {
	return s.OnRoster && s.ListedToPeers && s.ActorID != "" && !s.OptedOut
}

// Lookup reads a moderator's standing in a community.
type Lookup interface {
	Standing(ctx context.Context, communityDID, moderatorDID string) (Standing, error)
}

// Actor is the resolved inner actor of a moderation activity.
type Actor struct {
	ActorID string
	// AuthorDID is the moderator's DID, "" for the service Person.
	AuthorDID string
}

// Resolve picks the actor of a moderation record's activity. operation is
// "create", "update" or "delete"; moderatorDID is the record's moderator (""
// when absent).
//
// Only a record written (create or update) naming a member of the
// community's roster, listed to its peers, who has a persona and has not
// opted out of federation is acted by that persona. Every other record, and every record delete (a
// restore names nobody), is acted by the service Person (serviceActorID).
// disabledActors is OUTBOUND_DISABLED_ACTORS (nil: none): a moderator in it
// is acted by the service Person too, so an operator switch aimed at one
// actor never stops that actor's moderation work.
func Resolve(ctx context.Context, lookup Lookup, communityDID, operation, moderatorDID, serviceActorID string,
	disabledActors map[string]struct{}) (Actor, error) {
	servicePerson := Actor{ActorID: serviceActorID}
	if operation == "delete" || moderatorDID == "" {
		return servicePerson, nil
	}
	if _, disabled := disabledActors[moderatorDID]; disabled {
		return servicePerson, nil
	}
	standing, err := lookup.Standing(ctx, communityDID, moderatorDID)
	if err != nil {
		return Actor{}, fmt.Errorf("moderationactor: standing of %s in %s: %w", moderatorDID, communityDID, err)
	}
	if !standing.CanAct() {
		return servicePerson, nil
	}
	return Actor{ActorID: standing.ActorID, AuthorDID: moderatorDID}, nil
}

// Querier runs one query; *sql.DB and *sql.Tx both satisfy it.
type Querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// StoreLookup reads a moderator's standing from the bridge database: roster
// membership from hosted_community_roles, the listing to peers from
// hosted_community_moderator_listings, the persona from ap_actors (only a
// person that is enabled, not delivery-paused and not tombstoned) and the
// opt-out from federation_prefs (a row with enabled false).
type StoreLookup struct {
	db Querier
}

// NewStoreLookup builds a StoreLookup over db.
func NewStoreLookup(db Querier) StoreLookup {
	return StoreLookup{db: db}
}

// Standing implements Lookup.
func (l StoreLookup) Standing(ctx context.Context, communityDID, moderatorDID string) (Standing, error) {
	var standing Standing
	err := l.db.QueryRowContext(ctx, `
		SELECT
			EXISTS (SELECT 1 FROM hosted_community_roles WHERE community_did = $1 AND member_did = $2),
			EXISTS (SELECT 1 FROM hosted_community_moderator_listings WHERE community_did = $1 AND member_did = $2),
			COALESCE((SELECT actor_id FROM ap_actors WHERE did = $2 AND kind = 'person'
				AND enabled AND NOT delivery_paused AND tombstoned_at IS NULL), ''),
			COALESCE((SELECT NOT enabled FROM federation_prefs WHERE did = $2), false)`,
		communityDID, moderatorDID).Scan(&standing.OnRoster, &standing.ListedToPeers, &standing.ActorID, &standing.OptedOut)
	if err != nil {
		return Standing{}, fmt.Errorf("moderationactor: read standing of %s in %s: %w", moderatorDID, communityDID, err)
	}
	return standing, nil
}
