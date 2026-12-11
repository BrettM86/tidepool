package personas

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"tidepool/internal/ap"
	"tidepool/internal/apobject"
	"tidepool/internal/errors"
	"tidepool/internal/groupcache"
	"tidepool/internal/store"
)

// The group_announce_states state of a subject peers were sent and may see:
// the value of fanout.StateAnnounced.
const announceStateAnnounced = "announced"

// serveHostedObject answers GET /ap/object for a subject a hosted Group holds
// an announce state for (state): the Page or Note as the Group last
// announced it. The first match wins:
//   - the switch off: 404;
//   - a remote author's subject: 404 (its origin serves the object);
//   - a subject never announced (no last announced CID), whatever its later
//     state: 404, so the answer does not reveal it exists;
//   - the Group deleted, the author's delete, or the community's hold or
//     removal: 410 Tombstone;
//   - the author withdrawn from federation: plain 410, no body;
//   - announced, with its announced object: 200 with that object, or for a
//     browser (wantsHTML) a 302 to the subject's Coves web page when its
//     community handle and, for a comment, its root post are known;
//   - otherwise 404.
//
// The 200 and the Tombstones are cached under the Group, through fill, which
// the caller took before its first store read; handleObject serves a cached
// entry before reading the store. The 404s and the plain 410 are not cached.
func (s *Service) serveHostedObject(w http.ResponseWriter, r *http.Request, rest, collection string,
	state *store.AnnounceState, fill groupcache.ObjectFill) {
	if !s.nativeCommunityFederation {
		http.NotFound(w, r)
		return
	}
	ctx := r.Context()
	remote, err := s.announceStates.RemoteAuthorSubject(ctx, state.GroupDID, state.SubjectURI, state.AuthorDID)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	if remote || state.LastAnnouncedCID == "" {
		http.NotFound(w, r)
		return
	}
	objectID := s.userOrigin + objectPathPrefix + rest
	groupDeleted, handle, err := s.hostedGroup(ctx, state.GroupDID)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	if groupDeleted || state.State == announceStateDeleted || state.State == announceStateHeld ||
		state.State == announceStateRemoved {
		body, err := objectTombstoneBody(objectID, formerObjectType(collection))
		if err != nil {
			s.logger.ErrorContext(ctx, "failed to serve hosted object tombstone", "at_uri", state.SubjectURI, "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		s.writeCachedObject(w, r, fill, state.GroupDID, objectID, groupcache.ObjectEntry{Status: http.StatusGone, Body: body})
		return
	}
	federates, err := s.announceStates.AuthorMayFederate(ctx, state.AuthorDID)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	if !federates {
		http.Error(w, "gone", http.StatusGone)
		return
	}
	if state.State != announceStateAnnounced || len(state.AnnouncedObject) == 0 {
		http.NotFound(w, r)
		return
	}
	body, err := servedAnnouncedObject(state.AnnouncedObject)
	if err != nil {
		s.logger.ErrorContext(ctx, "failed to serve announced object", "at_uri", state.SubjectURI, "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	s.writeCachedObject(w, r, fill, state.GroupDID, objectID, groupcache.ObjectEntry{
		Status: http.StatusOK, Body: body, WebURL: s.subjectWebURL(handle, rest, collection, state.Record),
	})
}

// hostedGroup reports whether the hosted Group groupDID is deleted
// (hosted_communities.deleted_at set), and its community handle. A deleted
// Group's actor answers a 410 Tombstone, and so do the posts and comments it
// announced. A Group with no hosted community row is not deleted and has no
// handle.
func (s *Service) hostedGroup(ctx context.Context, groupDID string) (deleted bool, handle string, err error) {
	state, err := s.hostedCommunities.GetFederationState(ctx, groupDID)
	if errors.IsNotFound(err) {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	return state.Community.DeletedAt != nil, state.Community.Handle, nil
}

// subjectWebURL is the Coves web page of the native subject rest
// (did/collection/rkey) in the community handle:
// <userOrigin>/c/<handle>/post/<author DID>/<rkey> for a post, and for a
// comment <userOrigin>/c/<handle>/post/<root author DID>/<root rkey>/comment/
// <commenter DID>/<rkey>, the root read from the comment record's reply.root
// (never reply.parent: a nested reply's parent is a comment). Empty when the
// handle or the root is unknown, so the JSON is served instead.
func (s *Service) subjectWebURL(handle, rest, collection string, record json.RawMessage) string {
	if handle == "" {
		return ""
	}
	parts := strings.SplitN(rest, "/", 3)
	page := s.userOrigin + communityPagePath + url.PathEscape(handle) + "/post/"
	if collection != commentCollection {
		return page + url.PathEscape(parts[0]) + "/" + url.PathEscape(parts[2])
	}
	var comment struct {
		Reply struct {
			Root struct {
				URI string `json:"uri"`
			} `json:"root"`
		} `json:"reply"`
	}
	if err := json.Unmarshal(record, &comment); err != nil {
		return ""
	}
	root := strings.SplitN(strings.TrimPrefix(comment.Reply.Root.URI, "at://"), "/", 3)
	if !strings.HasPrefix(comment.Reply.Root.URI, "at://") || len(root) != 3 || root[0] == "" || root[2] == "" {
		return ""
	}
	return page + url.PathEscape(root[0]) + "/" + url.PathEscape(root[2]) +
		"/comment/" + url.PathEscape(parts[0]) + "/" + url.PathEscape(parts[2])
}

// servedAnnouncedObject is the announced inner object served standalone, so
// it carries its own context, as RenderObject's documents do.
func servedAnnouncedObject(announced []byte) ([]byte, error) {
	var object map[string]any
	if err := json.Unmarshal(announced, &object); err != nil {
		return nil, fmt.Errorf("decode announced object: %w", err)
	}
	if object == nil {
		return nil, stderrors.New("announced object is JSON null")
	}
	object["@context"] = apobject.ContextActivityStreams
	body, err := json.Marshal(object)
	if err != nil {
		return nil, fmt.Errorf("encode announced object: %w", err)
	}
	return append(body, '\n'), nil
}

func (s *Service) writeCachedObject(w http.ResponseWriter, r *http.Request, fill groupcache.ObjectFill,
	groupDID, objectID string, entry groupcache.ObjectEntry) {
	s.groupCache.PutObject(fill, groupDID, objectID, entry)
	writeObjectEntry(w, r, entry)
}

// writeObjectEntry writes a served object entry. A 200 varies on Accept: a
// browser is redirected to the entry's web page when it has one.
func writeObjectEntry(w http.ResponseWriter, r *http.Request, entry groupcache.ObjectEntry) {
	if entry.Status == http.StatusOK {
		w.Header().Add("Vary", "Accept")
		if entry.WebURL != "" && wantsHTML(r.Header.Values("Accept")) {
			http.Redirect(w, r, entry.WebURL, http.StatusFound)
			return
		}
	}
	w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
	w.WriteHeader(entry.Status)
	_, _ = w.Write(entry.Body)
}

// servicePersonActs reports whether the service moderation Person is the
// actor of activity or of the activity it embeds: the row's actor or inner
// author, or the payload's actor or its embedded object's actor (a Group's
// Announce of the service Person's Update of the Group stores no inner
// author). A payload or embedded object that does not decode counts as the
// service Person's, so it is withheld with the switch off.
func (s *Service) servicePersonActs(activity *store.OutboundActivity) bool {
	if activity.ActorDID == ModerationPersonDID ||
		(activity.InnerAuthorDID.Valid && activity.InnerAuthorDID.String == ModerationPersonDID) {
		return true
	}
	var payload struct {
		Actor  string          `json:"actor"`
		Object json.RawMessage `json:"object"`
	}
	if err := json.Unmarshal(activity.Payload, &payload); err != nil {
		// Fail closed: an activity whose actor cannot be read is withheld
		// with the switch off.
		s.logger.Warn("activity payload does not decode; withheld while the switch is off",
			"activity", activity.ActivityID, "error", err)
		return true
	}
	servicePersonActorID := s.userOrigin + actorPathPrefix + ModerationPersonDID
	if payload.Actor == servicePersonActorID {
		return true
	}
	var inner struct {
		Actor string `json:"actor"`
	}
	if len(payload.Object) == 0 || payload.Object[0] != '{' {
		return false
	}
	if err := json.Unmarshal(payload.Object, &inner); err != nil {
		s.logger.Warn("activity's embedded object does not decode; withheld while the switch is off",
			"activity", activity.ActivityID, "error", err)
		return true
	}
	return inner.Actor == servicePersonActorID
}
