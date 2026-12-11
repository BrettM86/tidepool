package personas

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/groupcache"
	"tidepool/internal/store"
)

// servableCommunity is the store half of the gate the Group's actor document
// and collections pass, run after the served-actor gate (host binding, actor
// id integrity): GetServable. A Group that does not federate but is not
// deleted (not public, frozen, removed) keeps its document and key so peers
// can verify what it signed. A deleted Group, with the switch on, is a
// *groupDeletedError (answered with a Tombstone); the switch off answers as
// an unknown actor.
func (s *Service) servableCommunity(ctx context.Context, actor *store.APActor) (*store.HostedCommunity, error) {
	community, err := s.hostedCommunities.GetServable(ctx, actor.DID, s.nativeCommunityFederation)
	if errors.IsNotFound(err) && s.nativeCommunityFederation {
		state, stateErr := s.hostedCommunities.GetFederationState(ctx, actor.DID)
		if stateErr != nil && !errors.IsNotFound(stateErr) {
			return nil, stateErr
		}
		if stateErr == nil && state.GroupMinted && state.Community.DeletedAt != nil {
			return nil, &groupDeletedError{deletedAt: *state.Community.DeletedAt}
		}
	}
	if err != nil {
		return nil, err
	}
	return community, nil
}

// groupDeletedError is servableCommunity's answer for a deleted Group.
type groupDeletedError struct {
	deletedAt time.Time
}

func (e *groupDeletedError) Error() string {
	return "personas: the Group is deleted"
}

// groupWithheld reports whether actor is a Group that does not federate, so
// WebFinger leaves it out: a name held only by such a Group answers as an
// unknown name. A Person is never withheld here.
func (s *Service) groupWithheld(ctx context.Context, actor *store.APActor) (bool, error) {
	if actor.Kind != store.ActorTypeGroup {
		return false, nil
	}
	_, err := s.hostedCommunities.GetFederating(ctx, actor.DID, s.nativeCommunityFederation)
	if errors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return false, nil
}

// writeGroupGateError answers a Group the gate refused: a deleted Group is
// 410 with a Tombstone, a miss is 404, a corrupt row or a failed read is ours
// and logged.
func (s *Service) writeGroupGateError(w http.ResponseWriter, r *http.Request, actor *store.APActor, err error) {
	var deleted *groupDeletedError
	if stderrors.As(err, &deleted) {
		writeGroupTombstone(w, actor, r.URL.Path, deleted.deletedAt)
		return
	}
	if errors.IsNotFound(err) {
		http.NotFound(w, r)
		return
	}
	s.logger.Error("failed to serve a Group actor", "did", actor.DID, "path", r.URL.Path, "error", err)
	http.Error(w, "internal error", http.StatusInternalServerError)
}

// writeGroupTombstone answers 410 for a deleted Group's actor document or
// one of its collections. The actor's Tombstone keeps the Group's public key,
// so peers can still verify the Announce of its Delete{Group}; a collection's
// Tombstone names the collection's own type.
func writeGroupTombstone(w http.ResponseWriter, actor *store.APActor, path string, deletedAt time.Time) {
	id, formerType := actor.ActorID, ap.TypeGroup
	for _, collection := range []struct{ suffix, kind string }{
		{outboxSuffix, ap.TypeOrderedCollection},
		{featuredSuffix, ap.TypeOrderedCollection},
		{followersSuffix, ap.TypeCollection},
		{moderatorsSuffix, ap.TypeOrderedCollection},
	} {
		if strings.HasSuffix(path, collection.suffix) {
			id, formerType = actor.ActorID+collection.suffix, collection.kind
			break
		}
	}
	doc := map[string]any{
		"@context":   []any{asNamespace, securityNamespace},
		"id":         id,
		"type":       ap.TypeTombstone,
		"formerType": formerType,
		"deleted":    deletedAt.UTC().Format(time.RFC3339),
	}
	if formerType == ap.TypeGroup {
		doc["publicKey"] = map[string]any{
			"id":           actor.ActorID + "#main-key",
			"owner":        actor.ActorID,
			"publicKeyPem": actor.PublicKeyPEM,
		}
	}
	w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
	w.WriteHeader(http.StatusGone)
	_ = json.NewEncoder(w).Encode(doc)
}

// groupOutboxSize is how many announced posts the Group outbox serves (docs/PROTOCOL.md "Hosted community Groups").
const groupOutboxSize = 50

// groupDocument names the Group's actor document where a collection suffix
// would otherwise go.
const groupDocument = ""

// serveCachedGroup answers a Group request (the document, or collection) from
// the cache and reports whether it did. A hit still passes the served-actor
// gate, which depends on the routed Host.
func (s *Service) serveCachedGroup(w http.ResponseWriter, r *http.Request, did, collection string) bool {
	if s.groupCache == nil {
		return false
	}
	entry, ok := s.groupCache.Get(did)
	if !ok {
		return false
	}
	if _, err := s.servedActor(&entry.Actor, normalizeHost(r.Host)); err != nil {
		s.writeGroupGateError(w, r, &entry.Actor, err)
		return true
	}
	s.serveGroupEntry(w, r, entry, collection)
	return true
}

// beginGroupFill takes the cache's fill token; it is taken before the first
// store read so an Invalidate racing the read keeps the result out of the
// cache.
func (s *Service) beginGroupFill(groupDID string) groupcache.Fill {
	if s.groupCache == nil {
		return groupcache.Fill{}
	}
	return s.groupCache.BeginFill(groupDID)
}

// handleGroup serves a Group's document or collection from the store and,
// with a cache, stores what it read: a servable or deleted Group only, never
// a gate miss, a failed read or an entry missing a collection. The cached
// actor leaves out the sealed signing key, which no served document needs.
func (s *Service) handleGroup(w http.ResponseWriter, r *http.Request, fill groupcache.Fill, actor *store.APActor, collection string) {
	if _, err := s.servedActor(actor, normalizeHost(r.Host)); err != nil {
		s.writeGroupGateError(w, r, actor, err)
		return
	}
	entry, complete, err := s.loadGroupEntry(r.Context(), actor, collection)
	if err != nil {
		s.writeGroupGateError(w, r, actor, err)
		return
	}
	if s.groupCache != nil && complete {
		cached := entry
		cached.Actor.RSAKeySealed = nil
		s.groupCache.Put(fill, actor.DID, cached)
	}
	s.serveGroupEntry(w, r, entry, collection)
}

// loadGroupEntry reads what a Group serves and reports whether the entry is
// complete. With a cache it reads every collection, so any request fills a
// complete entry; without one it reads only what collection needs. A failed
// read of a collection the request does not serve leaves the entry
// incomplete instead of failing the request: the actor document, which
// peers need for the Group's key, does not depend on the roster.
func (s *Service) loadGroupEntry(ctx context.Context, actor *store.APActor, collection string) (groupcache.Entry, bool, error) {
	entry := groupcache.Entry{Actor: *actor}
	community, err := s.servableCommunity(ctx, actor)
	var deleted *groupDeletedError
	if stderrors.As(err, &deleted) {
		entry.Deleted, entry.DeletedAt = true, deleted.deletedAt
		return entry, true, nil
	}
	if err != nil {
		return groupcache.Entry{}, false, err
	}
	entry.Community = *community
	readAll := s.groupCache != nil
	complete := true
	if readAll || collection == outboxSuffix {
		entry.Outbox, err = s.announceStates.ListOutbox(ctx, actor.DID, groupOutboxSize)
		switch {
		case err != nil && collection == outboxSuffix:
			return groupcache.Entry{}, false, err
		case err != nil:
			s.logger.Warn("Group outbox not read; serving uncached", "did", actor.DID, "error", err)
			complete = false
		}
	}
	if readAll || collection == moderatorsSuffix {
		entry.Moderators, err = s.moderatorsDocument(ctx, actor)
		switch {
		case err != nil && collection == moderatorsSuffix:
			return groupcache.Entry{}, false, err
		case err != nil:
			s.logger.Warn("Group moderators not read; serving uncached", "did", actor.DID, "error", err)
			complete = false
		}
	}
	return entry, complete, nil
}

// moderatorsDocument is the encoded moderators collection of group.
func (s *Service) moderatorsDocument(ctx context.Context, group *store.APActor) (json.RawMessage, error) {
	doc, err := s.moderatorsCollection(ctx, group)
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("personas: encode moderators of %s: %w", group.DID, err)
	}
	return encoded, nil
}

// serveGroupEntry answers a Group that passed the gate. A deleted Group is
// 410 with a Tombstone. The document goes to a browser (an Accept naming HTML
// and no ActivityPub type) as a redirect to the community's page on the Coves
// web client, and to everything else as the Group document. The outbox holds
// the groupOutboxSize most recently announced posts as
// Announce{Create{Page}}, newest first, so a new follower backfills; featured
// is empty; followers carries Coves's subscriber count and an empty items
// array, as a Collection because PieFed ignores the count on an
// OrderedCollection (Lemmy needs items present to read it at all); moderators
// lists the roster's personas.
func (s *Service) serveGroupEntry(w http.ResponseWriter, r *http.Request, entry groupcache.Entry, collection string) {
	actor := &entry.Actor
	if entry.Deleted {
		writeGroupTombstone(w, actor, r.URL.Path, entry.DeletedAt)
		return
	}
	id := actor.ActorID + collection
	switch collection {
	case groupDocument:
		w.Header().Add("Vary", "Accept")
		if wantsHTML(r.Header.Values("Accept")) && entry.Community.Handle != "" {
			http.Redirect(w, r, s.userOrigin+communityPagePath+url.PathEscape(entry.Community.Handle), http.StatusFound)
			return
		}
		writeJSON(w, ap.ContentTypeActivityJSON, BuildGroupDocument(GroupDocumentInput{
			Actor:     *actor,
			Community: entry.Community,
		}))
	case outboxSuffix:
		writeJSON(w, ap.ContentTypeActivityJSON, map[string]any{
			"@context":     asNamespace,
			"id":           id,
			"type":         ap.TypeOrderedCollection,
			"totalItems":   len(entry.Outbox),
			"orderedItems": entry.Outbox,
		})
	case featuredSuffix:
		writeJSON(w, ap.ContentTypeActivityJSON, map[string]any{
			"@context":     asNamespace,
			"id":           id,
			"type":         ap.TypeOrderedCollection,
			"totalItems":   0,
			"orderedItems": []any{},
		})
	case followersSuffix:
		writeJSON(w, ap.ContentTypeActivityJSON, map[string]any{
			"@context":   asNamespace,
			"id":         id,
			"type":       ap.TypeCollection,
			"totalItems": entry.Community.SubscriberCount,
			"items":      []any{},
		})
	case moderatorsSuffix:
		writeJSON(w, ap.ContentTypeActivityJSON, entry.Moderators)
	default:
		http.NotFound(w, r)
	}
}

// moderatorsCollection reads a Group's roster, its members' personas and the
// service moderation Person, and builds the moderators collection. A member
// with no persona is left out; so is the service Person when it is not minted.
func (s *Service) moderatorsCollection(ctx context.Context, group *store.APActor) (map[string]any, error) {
	roster, err := s.hostedCommunities.ListRoster(ctx, group.DID)
	if err != nil {
		return nil, err
	}
	personas := make(map[string]store.APActor, len(roster))
	for _, member := range roster {
		persona, err := s.actors.GetByDID(ctx, member.MemberDID)
		if errors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("personas: read moderator persona %s: %w", member.MemberDID, err)
		}
		if persona.Kind != store.ActorTypePerson {
			continue
		}
		personas[member.MemberDID] = *persona
	}
	var servicePerson store.APActor
	service, err := s.actors.GetByDID(ctx, ModerationPersonDID)
	switch {
	case err == nil:
		servicePerson = *service
	case !errors.IsNotFound(err):
		return nil, fmt.Errorf("personas: read moderation person: %w", err)
	}
	return BuildModeratorsCollection(ModeratorsCollectionInput{
		Group:         *group,
		Roster:        roster,
		Personas:      personas,
		ServicePerson: servicePerson,
	}), nil
}

// wantsHTML reports whether an Accept header asks for HTML and names no
// ActivityPub media type: a browser, not a peer.
func wantsHTML(accept []string) bool {
	html := false
	for _, header := range accept {
		for _, part := range strings.Split(header, ",") {
			mediaType, _, err := mime.ParseMediaType(strings.TrimSpace(part))
			if err != nil {
				continue
			}
			switch mediaType {
			case "text/html", "application/xhtml+xml":
				html = true
			case ap.ContentTypeActivityJSON, "application/ld+json":
				return false
			}
		}
	}
	return html
}
