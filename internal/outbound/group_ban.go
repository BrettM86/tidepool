package outbound

import (
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// Inner kinds of a Group's ban and roster Announces (outbound_activities
// inner_kind), moderation kinds like a removal's: never cancelled or held
// for the acting moderator's consent, and sent as the service Person's when
// the moderator cannot act.
const (
	// InnerKindModerationBlock is a ban: a moderator's Block of a user in
	// the Group.
	InnerKindModerationBlock = store.InnerKindModerationBlock
	// InnerKindModerationUndoBlock is an unban: the Undo of that Block.
	InnerKindModerationUndoBlock = store.InnerKindModerationUndoBlock
	// InnerKindModerationAdd is an Add of a persona to the Group's
	// moderators collection.
	InnerKindModerationAdd = store.InnerKindModerationAdd
	// InnerKindModerationRemove is a Remove of a persona from it.
	InnerKindModerationRemove = store.InnerKindModerationRemove
)

// moderatorsCollectionSuffix turns a Group actor id into its moderators
// collection (Lemmy 1.0 collection_add.rs reads the target as it).
const moderatorsCollectionSuffix = "/moderators"

// GroupBan is a community ban the Group announces as a moderator's Block of
// a user (and lifts as an Undo of that Block).
type GroupBan struct {
	// GroupActorID is the Group the user is banned from: the Block's target.
	GroupActorID string
	// ActorID is the inner actor: the acting moderator's persona or the
	// service Person.
	ActorID string
	// ObjectID is the banned user's AP actor id.
	ObjectID string
	// BlockID is the inner Block's id, kept so an unban embeds the same
	// Block.
	BlockID string
	// EndTime is when the ban expires; nil is a permanent ban.
	EndTime *time.Time
}

// GroupAnnounceBlock is the Group's Announce of ban's Block.
func GroupAnnounceBlock(ban GroupBan, announceID string) (*TranslatedActivity, error) {
	block, err := ban.blockActivity()
	if err != nil {
		return nil, err
	}
	return groupModeratorActivity(ban.GroupActorID, announceID, InnerKindModerationBlock, block)
}

// GroupAnnounceUnblock is the Group's Announce of an Undo of ban's Block.
// ban.ActorID is the actor of the Undo and of its embedded Block (the
// service Person, Q6): Lemmy 1.0 (undo_block_user.rs) requires the two to
// match.
func GroupAnnounceUnblock(ban GroupBan, undoID, announceID string) (*TranslatedActivity, error) {
	if undoID == "" {
		return nil, errors.NewValidationError("undoID", "must not be empty")
	}
	block, err := ban.blockActivity()
	if err != nil {
		return nil, err
	}
	return groupModeratorActivity(ban.GroupActorID, announceID, InnerKindModerationUndoBlock, map[string]any{
		"id":       undoID,
		"type":     ap.TypeUndo,
		"actor":    ban.ActorID,
		"to":       []string{ap.PublicAudience},
		"cc":       []string{ban.GroupActorID},
		"audience": ban.GroupActorID,
		"object":   block,
	})
}

// blockActivity is the moderator Block of the ban, with no summary (Coves
// keeps a ban's reason visible only to the banned account): addressed to Public with
// the Group in cc and audience, the Group as target, removeData false (a
// ban keeps the user's content), and the expiry as both endTime (Lemmy 1.0)
// and expires (Mbin 1.11 BlockHandler.php reads only expires).
func (ban GroupBan) blockActivity() (map[string]any, error) {
	if err := requireFields(
		field{"groupActorID", ban.GroupActorID},
		field{"actorID", ban.ActorID},
		field{"objectID", ban.ObjectID},
		field{"blockID", ban.BlockID},
	); err != nil {
		return nil, err
	}
	block := map[string]any{
		"id":         ban.BlockID,
		"type":       ap.TypeBlock,
		"actor":      ban.ActorID,
		"to":         []string{ap.PublicAudience},
		"cc":         []string{ban.GroupActorID},
		"audience":   ban.GroupActorID,
		"object":     ban.ObjectID,
		"target":     ban.GroupActorID,
		"removeData": false,
	}
	if ban.EndTime != nil {
		expiry := ban.EndTime.UTC().Format(time.RFC3339)
		block["endTime"] = expiry
		block["expires"] = expiry
	}
	return block, nil
}

// GroupRosterChange is a change to the Group's moderators collection; its
// target is GroupActorID + "/moderators".
type GroupRosterChange struct {
	// GroupActorID is the Group whose moderators collection changes.
	GroupActorID string
	// ActorID is the inner actor: the acting moderator's persona or the
	// service Person.
	ActorID string
	// ObjectID is the persona added to or removed from the collection.
	ObjectID string
	// ActivityID is the inner Add or Remove's id.
	ActivityID string
}

// GroupAnnounceAddModerator is the Group's Announce of an Add of
// change.ObjectID to its moderators collection.
func GroupAnnounceAddModerator(change GroupRosterChange, announceID string) (*TranslatedActivity, error) {
	inner, err := change.activity(ap.TypeAdd)
	if err != nil {
		return nil, err
	}
	return groupModeratorActivity(change.GroupActorID, announceID, InnerKindModerationAdd, inner)
}

// GroupAnnounceRemoveModerator is the Group's Announce of a Remove of
// change.ObjectID from its moderators collection.
func GroupAnnounceRemoveModerator(change GroupRosterChange, announceID string) (*TranslatedActivity, error) {
	inner, err := change.activity(ap.TypeRemove)
	if err != nil {
		return nil, err
	}
	return groupModeratorActivity(change.GroupActorID, announceID, InnerKindModerationRemove, inner)
}

// activity is the change as an activity of activityType (Add or Remove) on
// the Group's moderators collection, addressed as a Block is.
func (change GroupRosterChange) activity(activityType string) (map[string]any, error) {
	if err := requireFields(
		field{"groupActorID", change.GroupActorID},
		field{"actorID", change.ActorID},
		field{"objectID", change.ObjectID},
		field{"activityID", change.ActivityID},
	); err != nil {
		return nil, err
	}
	return map[string]any{
		"id":       change.ActivityID,
		"type":     activityType,
		"actor":    change.ActorID,
		"to":       []string{ap.PublicAudience},
		"cc":       []string{change.GroupActorID},
		"audience": change.GroupActorID,
		"object":   change.ObjectID,
		"target":   change.GroupActorID + moderatorsCollectionSuffix,
	}, nil
}

// field is a named required value of a Group moderation activity.
type field struct{ name, value string }

// requireFields fails on the first empty field.
func requireFields(fields ...field) error {
	for _, required := range fields {
		if required.value == "" {
			return errors.NewValidationError(required.name, "must not be empty")
		}
	}
	return nil
}
