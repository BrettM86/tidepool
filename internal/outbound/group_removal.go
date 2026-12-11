package outbound

import (
	"encoding/json"
	"fmt"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// GroupModeratorAnnounce encodes the Group's Announce of inner, a
// moderator's activity in the Group (its own Update or Delete, or a
// removal or restore of a subject): actor the Group, addressed to Public
// with the Group's followers in cc, as Lemmy 0.19 announces a community
// activity (crates/apub/src/activities/community/announce.rs
// AnnounceActivity::new).
func GroupModeratorAnnounce(groupActorID, announceID string, inner map[string]any) (json.RawMessage, error) {
	payload, err := json.Marshal(map[string]any{
		"@context": contextActivityStreams,
		"id":       announceID,
		"type":     ap.TypeAnnounce,
		"actor":    groupActorID,
		"to":       []string{ap.PublicAudience},
		"cc":       []string{groupActorID + groupFollowersSuffix},
		"object":   inner,
	})
	if err != nil {
		return nil, fmt.Errorf("outbound: encode Announce %s: %w", announceID, err)
	}
	return payload, nil
}

// Inner kinds of a Group's moderation Announces (outbound_activities
// inner_kind). They differ from an author's Delete and Undo, so no author
// rule (a retraction, an owed author Delete, a vote Undo) reads a
// moderator's removal or restore as the author's own.
const (
	// InnerKindModerationDelete is a removal: a moderator's Delete with a
	// summary.
	InnerKindModerationDelete = store.InnerKindModerationDelete
	// InnerKindModerationUndoDelete is a restore: the Undo of that Delete.
	InnerKindModerationUndoDelete = store.InnerKindModerationUndoDelete
)

// GroupModerationAnnounceAs re-renders payload, a Group's moderation
// Announce, with actorID as the inner actor: of a removal's Delete, a ban's
// Block or a roster Add or Remove, or of an Undo and the Delete or Block it
// embeds, as Lemmy 1.0 (undo_delete.rs, undo_block_user.rs) requires the two
// to match. The ids, object, target, summary, expiry and addressing are
// kept, so the result is the same activity acted by another moderator. The
// worker and the admin actor cancel rebuild only activities with an inner
// author: a restore's or an
// unban's Undo and a roster Remove are enqueued as the service Person's.
func GroupModerationAnnounceAs(payload []byte, actorID string) ([]byte, error) {
	if actorID == "" {
		return nil, errors.NewValidationError("actorID", "must not be empty")
	}
	var announce map[string]any
	if err := json.Unmarshal(payload, &announce); err != nil {
		return nil, fmt.Errorf("outbound: decode moderation Announce: %w", err)
	}
	inner, ok := announce["object"].(map[string]any)
	if !ok {
		return nil, errors.NewValidationError("payload", "the moderation Announce embeds no activity")
	}
	inner["actor"] = actorID
	if inner["type"] == ap.TypeUndo {
		undone, ok := inner["object"].(map[string]any)
		if !ok {
			return nil, errors.NewValidationError("payload", "the moderation Undo embeds no activity")
		}
		undone["actor"] = actorID
	}
	rebuilt, err := json.Marshal(announce)
	if err != nil {
		return nil, fmt.Errorf("outbound: encode moderation Announce: %w", err)
	}
	return rebuilt, nil
}

// GroupRemoval is a community removal of one subject, announced by its Group.
type GroupRemoval struct {
	// GroupActorID is the Group that announces the removal.
	GroupActorID string
	// ActorID is the inner actor: the acting moderator's persona or the
	// service Person.
	ActorID string
	// ObjectID is the removed subject's AP id.
	ObjectID string
	// Summary is the removal code, which makes the Delete a moderator
	// removal for Lemmy (delete.rs reads a summary as a remove).
	Summary string
	// DeleteID is the inner Delete's id, kept so a restore embeds the same
	// Delete.
	DeleteID string
}

// GroupAnnounceRemoval renders the Group's Announce{Delete} with a summary.
func GroupAnnounceRemoval(removal GroupRemoval, announceID string) (*TranslatedActivity, error) {
	inner, err := removal.deleteActivity()
	if err != nil {
		return nil, err
	}
	return groupModeratorActivity(removal.GroupActorID, announceID, InnerKindModerationDelete, inner)
}

// GroupAnnounceRestore renders the Group's Announce{Undo{Delete}}.
// removal.ActorID is the actor of both the Undo and its embedded Delete:
// Lemmy 1.0 (undo_delete.rs) requires the two to match, and a restore is
// acted by the service Person.
func GroupAnnounceRestore(removal GroupRemoval, undoID, announceID string) (*TranslatedActivity, error) {
	if undoID == "" {
		return nil, errors.NewValidationError("undoID", "must not be empty")
	}
	removed, err := removal.deleteActivity()
	if err != nil {
		return nil, err
	}
	return groupModeratorActivity(removal.GroupActorID, announceID, InnerKindModerationUndoDelete, map[string]any{
		"id":       undoID,
		"type":     ap.TypeUndo,
		"actor":    removal.ActorID,
		"to":       []string{ap.PublicAudience},
		"cc":       []string{removal.GroupActorID},
		"audience": removal.GroupActorID,
		"object":   removed,
	})
}

// deleteActivity is the moderator Delete of the removal: addressed to
// Public with the Group in cc and audience, carrying the code as summary.
func (removal GroupRemoval) deleteActivity() (map[string]any, error) {
	for _, field := range []struct{ name, value string }{
		{"groupActorID", removal.GroupActorID},
		{"actorID", removal.ActorID},
		{"objectID", removal.ObjectID},
		{"deleteID", removal.DeleteID},
	} {
		if field.value == "" {
			return nil, errors.NewValidationError(field.name, "must not be empty")
		}
	}
	return map[string]any{
		"id":       removal.DeleteID,
		"type":     ap.TypeDelete,
		"actor":    removal.ActorID,
		"to":       []string{ap.PublicAudience},
		"cc":       []string{removal.GroupActorID},
		"audience": removal.GroupActorID,
		"object":   removal.ObjectID,
		"summary":  removal.Summary,
	}, nil
}

// groupModeratorActivity wraps inner in the Group's Announce as a queue row
// of innerKind.
func groupModeratorActivity(groupActorID, announceID, innerKind string, inner map[string]any) (*TranslatedActivity, error) {
	if announceID == "" {
		return nil, errors.NewValidationError("announceID", "must not be empty")
	}
	payload, err := GroupModeratorAnnounce(groupActorID, announceID, inner)
	if err != nil {
		return nil, err
	}
	return &TranslatedActivity{ActivityID: announceID, Kind: ap.TypeAnnounce, Payload: payload, InnerKind: innerKind}, nil
}
