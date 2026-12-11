package personas

import (
	"context"
	stderrors "errors"
	"fmt"
	"html"
	"sort"
	"strings"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// The collection URLs a Group names, each the Group's actor id plus a suffix.
const (
	followersSuffix  = "/followers"
	featuredSuffix   = "/featured"
	moderatorsSuffix = "/moderators"
)

// Coves roster roles (social.coves.community.moderator records).
const (
	RoleOwner     = "owner"
	RoleModerator = "moderator"
)

// communityPagePath is where the Coves web client shows a community, under
// the user origin: <userOrigin>/c/<community handle>.
const communityPagePath = "/c/"

// groupContext is the Group document's @context: ActivityStreams, the security
// vocabulary publicKey needs, and the Lemmy terms the document uses.
var groupContext = []any{
	asNamespace,
	securityNamespace,
	map[string]any{
		"lemmy":                   "https://join-lemmy.org/ns#",
		"as":                      "https://www.w3.org/ns/activitystreams#",
		"toot":                    "http://joinmastodon.org/ns#",
		"postingRestrictedToMods": "lemmy:postingRestrictedToMods",
		"sensitive":               "as:sensitive",
		"featured":                map[string]any{"@id": "toot:featured", "@type": "@id"},
	},
}

// GroupDocumentInput is what BuildGroupDocument renders a Group from.
type GroupDocumentInput struct {
	Actor     store.APActor
	Community store.HostedCommunity
}

// BuildGroupDocument renders a hosted community's Group actor document (docs/PROTOCOL.md "Hosted community Groups"). preferredUsername, name, outbox and publicKey.publicKeyPem are always
// present: Lemmy and Mbin reject a Group without them. Empty profile fields
// (summary, source, icon, image) are omitted rather than served blank.
// attributedTo names the moderators collection, which is how Lemmy finds a
// community's moderators.
func BuildGroupDocument(in GroupDocumentInput) map[string]any {
	actorID := in.Actor.ActorID
	inbox := groupInbox(actorID)
	name := in.Community.DisplayName
	if name == "" {
		name = in.Community.Name
	}
	if name == "" {
		name = in.Actor.LocalPart
	}
	updated := in.Community.UpdatedAt
	if updated.IsZero() {
		updated = in.Actor.UpdatedAt
	}

	doc := map[string]any{
		"@context":          groupContext,
		"id":                actorID,
		"type":              ap.TypeGroup,
		"preferredUsername": in.Actor.LocalPart,
		"name":              name,
		"inbox":             inbox,
		"endpoints":         map[string]any{"sharedInbox": inbox},
		"outbox":            actorID + outboxSuffix,
		"followers":         GroupFollowersURL(actorID),
		"featured":          actorID + featuredSuffix,
		"attributedTo":      actorID + moderatorsSuffix,
		"publicKey": map[string]any{
			"id":           actorID + "#main-key",
			"owner":        actorID,
			"publicKeyPem": in.Actor.PublicKeyPEM,
		},
		"sensitive":               in.Community.Sensitive,
		"postingRestrictedToMods": false,
		"published":               in.Actor.CreatedAt.UTC().Format(time.RFC3339),
		"updated":                 updated.UTC().Format(time.RFC3339),
	}
	if in.Community.Description != "" {
		doc["summary"] = plainTextHTML(in.Community.Description)
		doc["source"] = map[string]any{
			"content":   in.Community.Description,
			"mediaType": "text/markdown",
		}
	}
	if in.Community.AvatarURL != "" {
		doc["icon"] = map[string]any{"type": ap.TypeImage, "url": in.Community.AvatarURL}
	}
	if in.Community.BannerURL != "" {
		doc["image"] = map[string]any{"type": ap.TypeImage, "url": in.Community.BannerURL}
	}
	return doc
}

// GroupFollowersURL is the followers collection of the Group whose actor id
// is actorID.
func GroupFollowersURL(actorID string) string {
	return actorID + followersSuffix
}

// groupInbox is the shared inbox on the origin the Group's actor id sits on.
// The actor id has passed actorOrigin when served; a document built from an
// id that does not parse falls back to the id itself as the prefix base.
func groupInbox(actorID string) string {
	if prefix, _, ok := strings.Cut(actorID, actorPathPrefix); ok {
		return prefix + inboxPath
	}
	return actorID + inboxPath
}

// plainTextHTML renders a plain-text description as HTML paragraphs: the text
// is escaped, blank lines split paragraphs and single newlines become breaks.
func plainTextHTML(text string) string {
	var b strings.Builder
	for _, paragraph := range strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n\n") {
		paragraph = strings.TrimSpace(paragraph)
		if paragraph == "" {
			continue
		}
		b.WriteString("<p>")
		b.WriteString(strings.ReplaceAll(html.EscapeString(paragraph), "\n", "<br>"))
		b.WriteString("</p>")
	}
	return b.String()
}

// ModeratorsCollectionInput is what BuildModeratorsCollection renders from.
type ModeratorsCollectionInput struct {
	Group         store.APActor
	Roster        []store.HostedCommunityRole
	Personas      map[string]store.APActor
	ServicePerson store.APActor
}

// BuildModeratorsCollection renders a Group's moderators collection: the owner
// first under Coves's owner rule, then the moderators by record key, then the
// service moderation Person. A member with no persona, or whose persona is
// disabled (opted out of federation) or withdrawn, is left out.
func BuildModeratorsCollection(in ModeratorsCollectionInput) map[string]any {
	items := []any{}
	for _, member := range effectiveRoster(in.Roster) {
		persona, ok := in.Personas[member.MemberDID]
		if !ok || !persona.Enabled || persona.IsTombstoned() || persona.ActorID == "" {
			continue
		}
		items = append(items, persona.ActorID)
	}
	if in.ServicePerson.ActorID != "" {
		items = append(items, in.ServicePerson.ActorID)
	}
	return map[string]any{
		"@context":     asNamespace,
		"id":           in.Group.ActorID + moderatorsSuffix,
		"type":         ap.TypeOrderedCollection,
		"totalItems":   len(items),
		"orderedItems": items,
	}
}

// effectiveRoster orders roster rows by Coves's owner rule (coves
// internal/core/communities/community_role.go EffectiveRoster): among the
// owner rows the latest record createdAt is the owner, equal createdAt broken
// by the greatest record key; every other owner row reads as a moderator;
// moderators are ordered by record key. Rows with any other role are dropped.
// The owner comes first.
func effectiveRoster(rows []store.HostedCommunityRole) []store.HostedCommunityRole {
	var owner *store.HostedCommunityRole
	var moderators []store.HostedCommunityRole
	for i := range rows {
		switch rows[i].Role {
		case RoleOwner:
			if owner == nil || ownerOutranks(rows[i], *owner) {
				if owner != nil {
					moderators = append(moderators, *owner)
				}
				owner = &rows[i]
				continue
			}
			moderators = append(moderators, rows[i])
		case RoleModerator:
			moderators = append(moderators, rows[i])
		}
	}
	sort.SliceStable(moderators, func(i, j int) bool {
		return recordKeyOf(moderators[i].RecordURI) < recordKeyOf(moderators[j].RecordURI)
	})
	if owner == nil {
		return moderators
	}
	return append([]store.HostedCommunityRole{*owner}, moderators...)
}

// ownerOutranks reports whether owner row a takes the owner role from b.
func ownerOutranks(a, b store.HostedCommunityRole) bool {
	if !a.RecordCreatedAt.Equal(b.RecordCreatedAt) {
		return a.RecordCreatedAt.After(b.RecordCreatedAt)
	}
	return recordKeyOf(a.RecordURI) > recordKeyOf(b.RecordURI)
}

// recordKeyOf is a roster record's key: the last segment of its at-URI.
func recordKeyOf(recordURI string) string {
	if i := strings.LastIndex(recordURI, "/"); i >= 0 {
		return recordURI[i+1:]
	}
	return recordURI
}

// CreateGroupForCommunity get-or-creates the Group actor for a hosted
// community: kind group, local part the lowercased community name (which
// never carries Coves's "c-" handle prefix), an RSA key sealed by the custodian with the community DID as AAD,
// and the actor id <userOrigin>/ap/actor/<community DID>. An existing Group
// for the DID is returned unchanged: its name and key are frozen at mint.
// Another Group already holding the name is a conflict, not a suffixed name: a
// community's handle is unique on Coves, so the clash needs an operator.
func (s *Service) CreateGroupForCommunity(ctx context.Context, communityDID, name string) (*store.APActor, error) {
	if err := validateActorDID(communityDID); err != nil {
		return nil, err
	}
	existing, err := s.actors.GetByDID(ctx, communityDID)
	if err == nil {
		if existing.Kind != store.ActorTypeGroup {
			return nil, errors.NewConflictError("ap_actor", "did", communityDID)
		}
		return existing, nil
	}
	if !errors.IsNotFound(err) {
		return nil, fmt.Errorf("personas: look up group for %s: %w", communityDID, err)
	}

	localPart, err := groupLocalPart(name)
	if err != nil {
		return nil, err
	}
	actor, err := s.newPersonRecord(communityDID)
	if err != nil {
		return nil, err
	}
	actor.Kind = store.ActorTypeGroup
	actor.LocalPart = localPart

	created, createErr := s.actors.Create(ctx, actor)
	if createErr == nil {
		return created, nil
	}
	var conflict errors.ConflictError
	if stderrors.As(createErr, &conflict) && (conflict.Field == "did" || conflict.Field == "actor_id") {
		winner, getErr := s.actors.GetByDID(ctx, communityDID)
		if getErr != nil {
			return nil, fmt.Errorf("personas: reload group for %s after mint race: %w", communityDID, getErr)
		}
		if winner.Kind != store.ActorTypeGroup {
			return nil, errors.NewConflictError("ap_actor", "did", communityDID)
		}
		return winner, nil
	}
	return nil, fmt.Errorf("personas: create group for %s: %w", communityDID, createErr)
}

// groupLocalPart is a community's Group name: its Coves name, lowercased,
// and valid as a local part. The "c-" handle prefix is never part of a Coves
// name (community "tech" has the handle c-tech.<domain> and the Group name
// tech). Coves now refuses a new name that starts with "c-"; a legacy
// community whose name does (created before Coves refused them, such as
// "c-sharp", handle c-c-sharp.<domain>) keeps it, as Coves's own !name@
// display does.
func groupLocalPart(name string) (string, error) {
	localPart := strings.ToLower(strings.TrimSpace(name))
	if localPart == "" || len(localPart) > MaxLocalPartLen {
		return "", errors.NewValidationError("name", fmt.Sprintf("%q does not make a Group name", name))
	}
	for _, r := range localPart {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' && r != '_' {
			return "", errors.NewValidationError("name", fmt.Sprintf("%q does not make a Group name", name))
		}
	}
	return localPart, nil
}
