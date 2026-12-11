package outbound

import (
	"encoding/json"
	"fmt"
	"strings"

	"tidepool/internal/ap"
	"tidepool/internal/apobject"
	"tidepool/internal/consume"
	"tidepool/internal/errors"
)

// contextActivityStreams is the AS2 context every activity we emit carries at
// its top level. The Note/Page/vote shapes use only core AS2 terms
// (attributedTo, source, mediaType, audience, Like/Dislike/Undo), so the plain
// context is sufficient for Lemmy 0.19.20 to parse them.
const contextActivityStreams = apobject.ContextActivityStreams

// TranslatedActivity is a rendered AP activity ready to persist and deliver:
// its canonical wire form (Payload, byte-stable once stored) plus the coarse
// facts the queue indexes on.
type TranslatedActivity struct {
	// ActivityID is the deterministic id the intent carries (consume.ActivityID).
	ActivityID string
	// Kind is the AP activity type: Create, Update, Delete, Like, Dislike, Undo,
	// or Announce for a Group-signed Announce.
	Kind string
	// Payload is the canonical wire activity JSON.
	Payload []byte
	// ParentATURI is the causal dependency copied onto the activity row.
	ParentATURI string
	// InnerKind is the wrapped activity's type on a Group-signed Announce.
	InnerKind string
	// ObjectATURI is, on a Group-signed Announce of a Create/Update, the
	// at-uri of the post it publishes, so GET /ap/activity stops serving the
	// Announce once that subject is deleted or held; empty otherwise.
	ObjectATURI string
}

// Translator renders a consume.Intent into an AP activity. It owns the wire
// format and every Lemmy quirk (verified against Lemmy 0.19.20): a Note's `to`
// MUST include as:Public with the community in cc, a Page carries the community
// in `to`, `attributedTo` is a SINGLE STRING, HTML `content` AND
// `source:{content,mediaType:text/markdown}` are both carried, `audience` is
// the community AP id, a Delete carries NO `summary`, and an Undo embeds the
// full inner vote object.
type Translator struct {
	userOrigin   string
	mediaBaseURL string
}

// NewTranslator builds a Translator that mints ids and self-references under
// userOrigin (AP_USER_ORIGIN) and builds gallery image URLs under
// mediaBaseURL (COVES_MEDIA_BASE_URL).
func NewTranslator(userOrigin, mediaBaseURL string) *Translator {
	return &Translator{userOrigin: userOrigin, mediaBaseURL: mediaBaseURL}
}

// Translate renders one intent into a canonical activity, addressed and signed
// as actorID (the persona's AP actor id, a single string). It hand-builds the
// wire JSON from the intent's already-resolved ids and its snapshot's raw
// record — no DB lookups and no round-trip through ap.Object, so the byte shape
// is exactly what Lemmy demanded.
func (t *Translator) Translate(actorID string, intent consume.Intent) (*TranslatedActivity, error) {
	if actorID == "" {
		return nil, errors.NewValidationError("actorID", "must not be empty")
	}
	switch typed := intent.(type) {
	case consume.CommentIntent:
		return t.comment(actorID, typed)
	case consume.PostIntent:
		return t.post(actorID, typed)
	case consume.VoteIntent:
		return t.vote(actorID, typed)
	case consume.PersonDeleteIntent:
		return t.personDelete(actorID, typed)
	default:
		return nil, errors.NewValidationError("intent", fmt.Sprintf("no translation for %T", intent))
	}
}

// comment renders a native comment as Create/Update{Note} (create/update) or a
// bare Delete (delete).
func (t *Translator) comment(actorID string, intent consume.CommentIntent) (*TranslatedActivity, error) {
	kind, parentATURI, activity, err := t.commentActivity(actorID, intent)
	if err != nil {
		return nil, err
	}
	return t.finish(intent.ID, kind, parentATURI, activity)
}

// commentActivity builds a native comment's Create/Update{Note} or bare
// Delete and returns its type and the comment's causal parent with it.
func (t *Translator) commentActivity(actorID string, intent consume.CommentIntent) (kind, parentATURI string, activity map[string]any, err error) {
	if intent.CommunityAPID == "" {
		return "", "", nil, errors.NewValidationError("communityApId", "must not be empty")
	}
	snap, err := apobject.ParseSnapshot(intent.Snapshot)
	if err != nil {
		return "", "", nil, err
	}
	atURI, _ := snap["atUri"].(string)
	if atURI == "" {
		return "", "", nil, errors.NewValidationError("snapshot.atUri", "must not be empty")
	}
	objectURL := t.objectURL(atURI)
	parentATURI, _ = snap["parentAtUri"].(string)

	if intent.Op == "delete" {
		return "Delete", parentATURI, t.deleteActivity(intent.ID, actorID, intent.CommunityAPID, objectURL), nil
	}

	record, _ := snap["record"].(map[string]any)
	if err := apobject.CheckCommentRecordLimits(record); err != nil {
		return "", "", nil, err
	}
	note := apobject.BuildNote(actorID, intent.CommunityAPID, intent.ParentAPID, objectURL, t.mediaSource(atURI), record)
	kind = "Create"
	if intent.Op == "update" {
		kind = "Update"
		apobject.SetUpdated(note, snap)
	}
	return kind, parentATURI, t.wrapActivity(kind, intent.ID, actorID, intent.CommunityAPID, note), nil
}

// groupFollowersSuffix is appended to a Group's actor id to name its
// followers collection (the Group document's `followers`).
const groupFollowersSuffix = "/followers"

// GroupAnnounce wraps the inner activity of a post intent (Create/Update{Page}
// or Delete), a comment intent (Create/Update{Note} or Delete) or a vote
// intent (Like/Dislike, or the Undo embedding the original one), with actor =
// authorActorID (the author, commenter or voter persona), in an Announce from
// groupActorID. The inner activity is the one Translate renders for that
// persona, so the Page or Note stays attributed to it and names the Group
// (intent.CommunityAPID) in its addressing and `audience`; the Group signs
// only the outer Announce, addressed like Lemmy's own community Announce: the
// Group and Public in `to`, its followers in `cc`. InnerKind is the inner
// activity's type.
func (t *Translator) GroupAnnounce(groupActorID, authorActorID, announceID string, intent consume.Intent) (*TranslatedActivity, error) {
	if groupActorID == "" {
		return nil, errors.NewValidationError("groupActorID", "must not be empty")
	}
	if authorActorID == "" {
		return nil, errors.NewValidationError("authorActorID", "must not be empty")
	}
	if announceID == "" {
		return nil, errors.NewValidationError("announceID", "must not be empty")
	}
	var innerKind string
	var inner map[string]any
	var err error
	switch typed := intent.(type) {
	case consume.PostIntent:
		innerKind, inner, err = t.postActivity(authorActorID, typed)
	case consume.CommentIntent:
		innerKind, _, inner, err = t.commentActivity(authorActorID, typed)
	case consume.VoteIntent:
		innerKind, inner, err = t.voteActivity(authorActorID, typed)
	default:
		return nil, errors.NewValidationError("intent", fmt.Sprintf("no Group Announce for %T", intent))
	}
	if err != nil {
		return nil, err
	}
	// The embedded activity inherits the Announce's context.
	delete(inner, "@context")
	announced, err := t.finish(announceID, "Announce", "", map[string]any{
		"@context": contextActivityStreams,
		"id":       announceID,
		"type":     "Announce",
		"actor":    groupActorID,
		"to":       []string{groupActorID, ap.PublicAudience},
		"cc":       []string{groupActorID + groupFollowersSuffix},
		"object":   inner,
	})
	if err != nil {
		return nil, err
	}
	announced.InnerKind = innerKind
	announced.ObjectATURI = linkedObjectATURI(innerKind, intent)
	return announced, nil
}

// post renders a native post as Create/Update{Page} or a bare Delete.
func (t *Translator) post(actorID string, intent consume.PostIntent) (*TranslatedActivity, error) {
	kind, activity, err := t.postActivity(actorID, intent)
	if err != nil {
		return nil, err
	}
	// A post has no causal parent, so the activity row carries none.
	return t.finish(intent.ID, kind, "", activity)
}

// postActivity builds a native post's Create/Update{Page} or bare Delete and
// returns its type with it.
func (t *Translator) postActivity(actorID string, intent consume.PostIntent) (string, map[string]any, error) {
	if intent.CommunityAPID == "" {
		return "", nil, errors.NewValidationError("communityApId", "must not be empty")
	}
	snap, err := apobject.ParseSnapshot(intent.Snapshot)
	if err != nil {
		return "", nil, err
	}
	atURI, _ := snap["atUri"].(string)
	if atURI == "" {
		return "", nil, errors.NewValidationError("snapshot.atUri", "must not be empty")
	}
	objectURL := t.objectURL(atURI)

	if intent.Op == "delete" {
		return "Delete", t.deleteActivity(intent.ID, actorID, intent.CommunityAPID, objectURL), nil
	}

	record, _ := snap["record"].(map[string]any)
	page, err := apobject.BuildPage(actorID, intent.CommunityAPID, objectURL, t.mediaSource(atURI), record)
	if err != nil {
		return "", nil, err
	}
	kind := "Create"
	if intent.Op == "update" {
		kind = "Update"
		apobject.SetUpdated(page, snap)
	}
	return kind, t.wrapActivity(kind, intent.ID, actorID, intent.CommunityAPID, page), nil
}

// vote renders a Like/Dislike (create) or the Undo of one (undo). An Undo
// embeds the FULL inner vote object reconstructed from state — a bare-URL inner
// object fails Lemmy's parse, so the inner {type, id, actor, object} is spelled
// out.
func (t *Translator) vote(actorID string, intent consume.VoteIntent) (*TranslatedActivity, error) {
	kind, activity, err := t.voteActivity(actorID, intent)
	if err != nil {
		return nil, err
	}
	return t.finish(intent.ID, kind, "", activity)
}

// voteActivity builds a vote's Like/Dislike or the Undo of one and returns
// its type with it.
func (t *Translator) voteActivity(actorID string, intent consume.VoteIntent) (string, map[string]any, error) {
	if intent.CommunityAPID == "" {
		return "", nil, errors.NewValidationError("communityApId", "must not be empty")
	}
	if intent.SubjectAPID == "" {
		return "", nil, errors.NewValidationError("subjectApId", "must not be empty")
	}
	voteType, err := voteActivityType(intent.Direction)
	if err != nil {
		return "", nil, err
	}
	community := intent.CommunityAPID

	if intent.Op == "undo" {
		if intent.InnerActivityID == "" {
			return "", nil, errors.NewValidationError("innerActivityId", "an Undo must name the activity it withdraws")
		}
		activity := map[string]any{
			"@context": contextActivityStreams,
			"id":       intent.ID,
			"type":     "Undo",
			"actor":    actorID,
			"to":       []string{ap.PublicAudience},
			"cc":       []string{community},
			"audience": community,
			"object": map[string]any{
				"type":     voteType,
				"id":       intent.InnerActivityID,
				"actor":    actorID,
				"object":   intent.SubjectAPID,
				"audience": community,
			},
		}
		return "Undo", activity, nil
	}

	activity := map[string]any{
		"@context": contextActivityStreams,
		"id":       intent.ID,
		"type":     voteType,
		"actor":    actorID,
		"object":   intent.SubjectAPID,
		"to":       []string{ap.PublicAudience},
		"cc":       []string{community},
		"audience": community,
	}
	return voteType, activity, nil
}

// wrapActivity wraps a rendered object (Note/Page) in the outer Create/Update
// activity, addressed to Public with the community cc'd and set as audience.
func (t *Translator) wrapActivity(kind, id, actorID, communityAPID string, object map[string]any) map[string]any {
	return map[string]any{
		"@context": contextActivityStreams,
		"id":       id,
		"type":     kind,
		"actor":    actorID,
		"to":       []string{ap.PublicAudience},
		"cc":       []string{communityAPID},
		"audience": communityAPID,
		"object":   object,
	}
}

// personDelete renders the destructive opt-out: Delete{Person, removeData:true}.
//
// The ACTOR AND THE OBJECT ARE THE SAME ID, because this is the user withdrawing
// themselves — the one activity this bridge sends that is about its own sender.
//
// removeData is what makes it a purge rather than a marker. Verified against
// Lemmy 0.19: without it, Delete{Person} marks the person deleted and KEEPS
// their content; with it, the content is purged. A destructive tier that omitted
// it would leave every post standing while reporting success.
//
// It carries NO cc and NO audience, unlike every other activity here. Those name
// the one community an activity is for, and this one is for every instance the
// user ever reached — one canonical payload, fanned out over many inboxes, so it
// cannot name any of them. `to` is Public, which is what the addressing means
// when the audience is "everyone who holds this identity".
func (t *Translator) personDelete(actorID string, intent consume.PersonDeleteIntent) (*TranslatedActivity, error) {
	if intent.ActorDID == "" {
		return nil, errors.NewValidationError("actorDid", "must not be empty")
	}
	return t.finish(intent.ID, "Delete", "", map[string]any{
		"@context":   contextActivityStreams,
		"id":         intent.ID,
		"type":       "Delete",
		"actor":      actorID,
		"object":     actorID,
		"removeData": true,
		"to":         []string{ap.PublicAudience},
	})
}

// deleteActivity is a self-delete: a Delete of the bare object URL and NOTHING
// else. Lemmy reads a `summary` on a Delete as a MOD-REMOVAL reason, so a
// self-delete must omit it or it looks like moderation.
func (t *Translator) deleteActivity(id, actorID, communityAPID, objectURL string) map[string]any {
	return map[string]any{
		"@context": contextActivityStreams,
		"id":       id,
		"type":     "Delete",
		"actor":    actorID,
		"to":       []string{ap.PublicAudience},
		"cc":       []string{communityAPID},
		"audience": communityAPID,
		"object":   objectURL,
	}
}

// finish marshals the built activity into the canonical payload.
func (t *Translator) finish(activityID, kind, parentATURI string, activity map[string]any) (*TranslatedActivity, error) {
	payload, err := json.Marshal(activity)
	if err != nil {
		return nil, fmt.Errorf("translate %s: encode activity: %w", activityID, err)
	}
	return &TranslatedActivity{
		ActivityID:  activityID,
		Kind:        kind,
		Payload:     payload,
		ParentATURI: parentATURI,
	}, nil
}

// objectURL is the AP id a native record federates as: the served
// /ap/object/{did}/{collection}/{rkey} URL, which is exactly the at-uri's three
// parts hung under the origin.
func (t *Translator) objectURL(atURI string) string {
	return t.userOrigin + "/ap/object/" + strings.TrimPrefix(atURI, "at://")
}

// mediaSource says where the record at atURI has its gallery images served:
// under the media base, in the repo the at-uri names.
func (t *Translator) mediaSource(atURI string) apobject.MediaSource {
	repo, _, _ := strings.Cut(strings.TrimPrefix(atURI, "at://"), "/")
	return apobject.MediaSource{BaseURL: t.mediaBaseURL, AuthorDID: repo}
}

// voteActivityType maps a vote direction to its AP activity type.
func voteActivityType(direction string) (string, error) {
	switch direction {
	case "up":
		return "Like", nil
	case "down":
		return "Dislike", nil
	default:
		return "", errors.NewValidationError("direction", "must be up or down, got "+direction)
	}
}
