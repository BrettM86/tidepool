// Package fanout announces native content accepted into a Coves-hosted
// community to the Group's followers.
package fanout

// State is the announce state of one subject in one Group.
type State string

const (
	StateNone      State = ""
	StateAnnounced State = "announced"
	StateHeld      State = "held"
	StateDeleted   State = "deleted"
	StateRemoved   State = "removed"
)

// EventKind names a state-rule event.
type EventKind string

const (
	EventAcceptanceCreate EventKind = "acceptance_create"
	EventAcceptanceUpdate EventKind = "acceptance_update"
	EventAcceptanceDelete EventKind = "acceptance_delete"
	EventAuthorDelete     EventKind = "author_delete"
	EventRemovalCreate    EventKind = "removal_create"
	EventRemovalDelete    EventKind = "removal_delete"
)

// Event is one rule input. CID is the accepted CID for an acceptance create
// or update and "" otherwise.
type Event struct {
	Kind EventKind
	CID  string
	// Code is a removal create's record code (the Delete's summary).
	Code string
	// SourceKey names the removal source a removal event adds or clears.
	SourceKey string
	// deferred marks the acceptance update storePost replays once the
	// author's record at a deferred acceptance's CID is stored. It applies
	// only while that CID is still the subject's deferred acceptance.
	deferred bool
}

// Subject is the announce state of one subject.
type Subject struct {
	State            State
	LastAnnouncedCID string
	AcceptedCID      string
	// Comment marks a comment subject, which has no acceptance condition.
	Comment bool
	// acceptanceMissing marks a removed post whose acceptance record is
	// deleted: its restore waits for the acceptance create.
	acceptanceMissing bool
	// restoreOwed marks a held post whose removal was cleared before its
	// acceptance came back: the acceptance create sends the Undo{Delete}.
	restoreOwed bool
}

// Action is the activity a decision sends inside the Group's Announce.
type Action string

const (
	ActionNone   Action = ""
	ActionCreate Action = "Create"
	ActionUpdate Action = "Update"
	ActionDelete Action = "Delete"
	// ActionRemove is a moderator Delete with a summary.
	ActionRemove Action = "Remove"
	// ActionRestore is an Undo of that Delete.
	ActionRestore Action = "Restore"
)

// Decision is the next subject state and the action to announce.
type Decision struct {
	Next   Subject
	Action Action
	// Summary is an ActionRemove's Delete summary (the removal code).
	Summary string
}

// Decide applies one event to the current subject state.
//
// A subject is announced (Create) once, on its first acceptance. An acceptance
// delete holds it without a retraction, and a later acceptance restores it
// without a second Create; an acceptance update announces an Update only when
// the subject is announced and the CID differs from the last one announced.
// The author's delete retracts an announced, held or removed subject
// (Delete) and tombstones it either way, and nothing follows a tombstone.
//
// A removal event reports its source set becoming non-empty (create) or
// empty (delete). A removal of an announced or held subject announces a
// Delete with the code as summary (Remove) and leaves it removed; an
// acceptance delete or create of a removed post is recorded and announces
// nothing. Clearing the removal restores (Undo{Delete}) a comment, or a post
// whose acceptance is present; a post without one is held until the
// acceptance create, which then announces that restore (and the service
// sends the catch-up Update after it: catchUpRestoreTx). A subject never
// announced announces nothing for a removal.
func Decide(current Subject, e Event) Decision {
	if current.State == StateDeleted {
		return Decision{Next: current}
	}
	switch e.Kind {
	case EventAuthorDelete:
		if current.State == StateNone {
			return Decision{Next: Subject{State: StateDeleted}}
		}
		next := current
		next.State = StateDeleted
		next.acceptanceMissing, next.restoreOwed = false, false
		return Decision{Next: next, Action: ActionDelete}
	case EventRemovalCreate:
		return decideRemovalCreate(current, e)
	case EventRemovalDelete:
		return decideRemovalDelete(current)
	case EventAcceptanceCreate, EventAcceptanceUpdate:
		switch current.State {
		case StateRemoved:
			next := current
			next.AcceptedCID = e.CID
			next.acceptanceMissing = false
			return Decision{Next: next}
		case StateHeld:
			if current.restoreOwed {
				next := current
				next.State = StateAnnounced
				next.AcceptedCID = e.CID
				next.restoreOwed = false
				return Decision{Next: next, Action: ActionRestore}
			}
		}
		switch current.State {
		case StateNone:
			return Decision{
				Next:   Subject{State: StateAnnounced, LastAnnouncedCID: e.CID, AcceptedCID: e.CID},
				Action: ActionCreate,
			}
		case StateHeld:
			next := current
			next.State = StateAnnounced
			next.AcceptedCID = e.CID
			return Decision{Next: next}
		}
		if e.Kind == EventAcceptanceCreate {
			return Decision{Next: current}
		}
		if e.CID == current.LastAnnouncedCID {
			// Accepted back to what was announced: nothing to send.
			next := current
			next.AcceptedCID = e.CID
			return Decision{Next: next}
		}
		return Decision{
			Next:   Subject{State: StateAnnounced, LastAnnouncedCID: e.CID, AcceptedCID: e.CID},
			Action: ActionUpdate,
		}
	case EventAcceptanceDelete:
		switch current.State {
		case StateAnnounced:
			next := current
			next.State = StateHeld
			return Decision{Next: next}
		case StateRemoved:
			next := current
			next.acceptanceMissing = true
			return Decision{Next: next}
		}
	}
	return Decision{Next: current}
}

// decideRemovalCreate applies a removal source set becoming non-empty.
func decideRemovalCreate(current Subject, e Event) Decision {
	next := current
	switch current.State {
	case StateAnnounced:
		next.State = StateRemoved
		return Decision{Next: next, Action: ActionRemove, Summary: e.Code}
	case StateHeld:
		// A held post's acceptance is deleted. A held post whose restore is
		// still owed was never restored to peers: it is removed again
		// without a second Delete.
		next.State = StateRemoved
		next.acceptanceMissing = !current.Comment
		if current.restoreOwed {
			next.restoreOwed = false
			return Decision{Next: next}
		}
		return Decision{Next: next, Action: ActionRemove, Summary: e.Code}
	}
	return Decision{Next: current}
}

// decideRemovalDelete applies a removal source set becoming empty.
func decideRemovalDelete(current Subject) Decision {
	if current.State != StateRemoved {
		return Decision{Next: current}
	}
	next := current
	if !current.Comment && current.acceptanceMissing {
		next.State = StateHeld
		next.acceptanceMissing = false
		next.restoreOwed = true
		return Decision{Next: next}
	}
	next.State = StateAnnounced
	next.acceptanceMissing = false
	return Decision{Next: next, Action: ActionRestore}
}
