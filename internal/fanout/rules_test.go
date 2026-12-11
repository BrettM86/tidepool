package fanout

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Chunk 06: the per-(Group, subject) announce rules. A subject's events come
// from two repos (the community's acceptance records and the author's post
// record) whose relative order Tidepool cannot know, so the rules must reach
// the same outcome under every interleaving that keeps each repo's own order.

const (
	cidA = "bafyreiaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	cidB = "bafyreibbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

// interleavings returns every merge of community and author that keeps the
// order of each.
func interleavings(community, author []Event) [][]Event {
	if len(community) == 0 {
		return [][]Event{append([]Event(nil), author...)}
	}
	if len(author) == 0 {
		return [][]Event{append([]Event(nil), community...)}
	}
	var out [][]Event
	for _, rest := range interleavings(community[1:], author) {
		out = append(out, append([]Event{community[0]}, rest...))
	}
	for _, rest := range interleavings(community, author[1:]) {
		out = append(out, append([]Event{author[0]}, rest...))
	}
	return out
}

// positionOf reports the index of the first event of kind in history, or -1.
func positionOf(history []Event, kind EventKind) int {
	for i, e := range history {
		if e.Kind == kind {
			return i
		}
	}
	return -1
}

func describe(history []Event) string {
	parts := make([]string, len(history))
	for i, e := range history {
		parts[i] = string(e.Kind)
	}
	return strings.Join(parts, ",")
}

func TestDecide_Interleavings(t *testing.T) {
	histories := []struct {
		name      string
		community []Event
		author    []Event
	}{
		{
			name: "a: create, update, acceptance delete / author delete",
			community: []Event{
				{Kind: EventAcceptanceCreate, CID: cidA},
				{Kind: EventAcceptanceUpdate, CID: cidB},
				{Kind: EventAcceptanceDelete},
			},
			author: []Event{{Kind: EventAuthorDelete}},
		},
		{
			name: "b: create, acceptance delete, create again / no author events",
			community: []Event{
				{Kind: EventAcceptanceCreate, CID: cidA},
				{Kind: EventAcceptanceDelete},
				{Kind: EventAcceptanceCreate, CID: cidB},
			},
		},
		{
			name: "c: create, acceptance delete / author delete",
			community: []Event{
				{Kind: EventAcceptanceCreate, CID: cidA},
				{Kind: EventAcceptanceDelete},
			},
			author: []Event{{Kind: EventAuthorDelete}},
		},
	}

	for _, h := range histories {
		for _, history := range interleavings(h.community, h.author) {
			t.Run(fmt.Sprintf("%s [%s]", h.name, describe(history)), func(t *testing.T) {
				var actions []Action
				var actionAt []int
				current := Subject{}
				for i, e := range history {
					d := Decide(current, e)
					current = d.Next
					if d.Action != ActionNone {
						actions = append(actions, d.Action)
						actionAt = append(actionAt, i)
					}
				}

				authorDeleteAt := positionOf(history, EventAuthorDelete)
				counts := map[Action]int{}
				for n, action := range actions {
					counts[action]++
					switch action {
					case ActionCreate:
						assert.Equal(t, 1, counts[ActionCreate], "at most one Create")
						assert.Zero(t, counts[ActionDelete], "no Create after a Delete")
						if authorDeleteAt >= 0 {
							assert.Greater(t, authorDeleteAt, actionAt[n],
								"no Create once the author deleted the post")
						}
					case ActionUpdate:
						assert.Equal(t, 1, counts[ActionCreate], "an Update only after the Create")
						assert.Zero(t, counts[ActionDelete], "no Update after the Delete")
					}
				}

				switch h.name[0] {
				case 'a', 'c':
					acceptanceCreateAt := positionOf(history, EventAcceptanceCreate)
					if authorDeleteAt > acceptanceCreateAt {
						assert.Equal(t, 1, counts[ActionCreate],
							"the acceptance create before the author delete announces once")
						assert.Equal(t, 1, counts[ActionDelete],
							"an author delete after the acceptance create retracts once")
					} else {
						assert.Empty(t, actions,
							"an author delete before the acceptance create leaves nothing to announce")
					}
					if h.name[0] == 'a' {
						updateAt := positionOf(history, EventAcceptanceUpdate)
						acceptanceDeleteAt := positionOf(history, EventAcceptanceDelete)
						wantUpdates := 0
						if acceptanceCreateAt < updateAt && updateAt < authorDeleteAt && updateAt < acceptanceDeleteAt {
							wantUpdates = 1
						}
						assert.Equal(t, wantUpdates, counts[ActionUpdate],
							"the acceptance update announces only while the post is announced")
					}
				case 'b':
					assert.Equal(t, []Action{ActionCreate}, actions,
						"a held-then-restored acceptance announces exactly one Create and nothing else")
				}
			})
		}
	}
}

func TestDecide_Rules(t *testing.T) {
	announcedA := Subject{State: StateAnnounced, LastAnnouncedCID: cidA, AcceptedCID: cidA}
	heldA := Subject{State: StateHeld, LastAnnouncedCID: cidA, AcceptedCID: cidA}
	restoredB := Subject{State: StateAnnounced, LastAnnouncedCID: cidA, AcceptedCID: cidB}
	deleted := Subject{State: StateDeleted}

	rows := []struct {
		name    string
		current Subject
		event   Event
		want    Decision
	}{
		{
			name:    "acceptance create with no state announces a Create",
			current: Subject{},
			event:   Event{Kind: EventAcceptanceCreate, CID: cidA},
			want: Decision{
				Next:   Subject{State: StateAnnounced, LastAnnouncedCID: cidA, AcceptedCID: cidA},
				Action: ActionCreate,
			},
		},
		{
			name:    "replayed acceptance create on announced does nothing",
			current: announcedA,
			event:   Event{Kind: EventAcceptanceCreate, CID: cidA},
			want:    Decision{Next: announcedA, Action: ActionNone},
		},
		{
			name:    "acceptance update at the last announced CID does nothing",
			current: announcedA,
			event:   Event{Kind: EventAcceptanceUpdate, CID: cidA},
			want:    Decision{Next: announcedA, Action: ActionNone},
		},
		{
			name:    "acceptance update at a new CID announces an Update",
			current: announcedA,
			event:   Event{Kind: EventAcceptanceUpdate, CID: cidB},
			want: Decision{
				Next:   Subject{State: StateAnnounced, LastAnnouncedCID: cidB, AcceptedCID: cidB},
				Action: ActionUpdate,
			},
		},
		{
			name:    "acceptance delete on announced holds without a retraction",
			current: announcedA,
			event:   Event{Kind: EventAcceptanceDelete},
			want:    Decision{Next: heldA, Action: ActionNone},
		},
		{
			name:    "acceptance create at a new CID on held restores without announcing",
			current: heldA,
			event:   Event{Kind: EventAcceptanceCreate, CID: cidB},
			want:    Decision{Next: restoredB, Action: ActionNone},
		},
		{
			// A hold from an acceptance delete (no removal): re-acceptance at
			// a new CID restores without announcing, whichever acceptance
			// operation carries it.
			name:    "acceptance update at a new CID on held restores without announcing",
			current: heldA,
			event:   Event{Kind: EventAcceptanceUpdate, CID: cidB},
			want:    Decision{Next: restoredB, Action: ActionNone},
		},
		{
			name:    "acceptance update at the restored CID announces the Update",
			current: restoredB,
			event:   Event{Kind: EventAcceptanceUpdate, CID: cidB},
			want: Decision{
				Next:   Subject{State: StateAnnounced, LastAnnouncedCID: cidB, AcceptedCID: cidB},
				Action: ActionUpdate,
			},
		},
		{
			name:    "author delete on announced announces a Delete",
			current: announcedA,
			event:   Event{Kind: EventAuthorDelete},
			want: Decision{
				Next:   Subject{State: StateDeleted, LastAnnouncedCID: cidA, AcceptedCID: cidA},
				Action: ActionDelete,
			},
		},
		{
			name:    "author delete on held announces a Delete",
			current: heldA,
			event:   Event{Kind: EventAuthorDelete},
			want: Decision{
				Next:   Subject{State: StateDeleted, LastAnnouncedCID: cidA, AcceptedCID: cidA},
				Action: ActionDelete,
			},
		},
		{
			name:    "author delete with no state records a tombstone only",
			current: Subject{},
			event:   Event{Kind: EventAuthorDelete},
			want:    Decision{Next: deleted, Action: ActionNone},
		},
		{
			name:    "acceptance create on deleted does nothing",
			current: deleted,
			event:   Event{Kind: EventAcceptanceCreate, CID: cidA},
			want:    Decision{Next: deleted, Action: ActionNone},
		},
		{
			name:    "acceptance update on deleted does nothing",
			current: deleted,
			event:   Event{Kind: EventAcceptanceUpdate, CID: cidB},
			want:    Decision{Next: deleted, Action: ActionNone},
		},
		{
			name:    "acceptance delete on deleted does nothing",
			current: deleted,
			event:   Event{Kind: EventAcceptanceDelete},
			want:    Decision{Next: deleted, Action: ActionNone},
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			assert.Equal(t, row.want, Decide(row.current, row.event))
		})
	}
}

// Chunk 14: a community removal record adds a removal source to a subject; its
// delete clears it. A post removal is an acceptance delete plus a removal
// create, a post restore a removal delete plus an acceptance create, each pair
// in either order. A comment has no acceptance record.

const removalSourceKey = "at://did:plc:hostedcommunity000000001/social.coves.community.removal/3mremovalrkey0aa"

var (
	removalCreateSpam = Event{Kind: EventRemovalCreate, Code: "spam", SourceKey: removalSourceKey}
	removalDelete     = Event{Kind: EventRemovalDelete, SourceKey: removalSourceKey}
)

// removalStep is one event and the state, action and summary it must give.
// anyState skips the state check for a step whose state the contract leaves
// open.
type removalStep struct {
	event       Event
	wantState   State
	wantAction  Action
	wantSummary string
	anyState    bool
}

func TestDecide_RemovalAndRestore(t *testing.T) {
	announcedPost := Subject{State: StateAnnounced, LastAnnouncedCID: cidA, AcceptedCID: cidA}
	announcedComment := Subject{State: StateAnnounced, LastAnnouncedCID: cidA, AcceptedCID: cidA, Comment: true}

	postRemovals := []struct {
		name  string
		steps []removalStep
	}{
		{
			name: "acceptance delete then removal create",
			steps: []removalStep{
				{event: Event{Kind: EventAcceptanceDelete}, wantState: StateHeld, wantAction: ActionNone},
				{event: removalCreateSpam, wantState: StateRemoved, wantAction: ActionRemove, wantSummary: "spam"},
			},
		},
		{
			name: "removal create then acceptance delete",
			steps: []removalStep{
				{event: removalCreateSpam, wantState: StateRemoved, wantAction: ActionRemove, wantSummary: "spam"},
				{event: Event{Kind: EventAcceptanceDelete}, wantState: StateRemoved, wantAction: ActionNone},
			},
		},
	}
	postRestores := []struct {
		name  string
		steps []removalStep
	}{
		{
			name: "removal delete then acceptance create",
			steps: []removalStep{
				{event: removalDelete, wantState: StateHeld, wantAction: ActionNone},
				{event: Event{Kind: EventAcceptanceCreate, CID: cidB}, wantState: StateAnnounced, wantAction: ActionRestore},
			},
		},
		{
			name: "acceptance create then removal delete",
			steps: []removalStep{
				{event: Event{Kind: EventAcceptanceCreate, CID: cidB}, wantState: StateRemoved, wantAction: ActionNone},
				{event: removalDelete, wantState: StateAnnounced, wantAction: ActionRestore},
			},
		},
	}

	type sequence struct {
		name    string
		current Subject
		steps   []removalStep
	}
	var sequences []sequence
	for _, removal := range postRemovals {
		sequences = append(sequences, sequence{
			name:    "post removal: " + removal.name,
			current: announcedPost,
			steps:   removal.steps,
		})
		for _, restore := range postRestores {
			steps := append(append([]removalStep(nil), removal.steps...), restore.steps...)
			sequences = append(sequences, sequence{
				name:    "post removal: " + removal.name + "; restore: " + restore.name,
				current: announcedPost,
				steps:   steps,
			})
		}
	}
	sequences = append(sequences,
		sequence{
			name:    "plain held post: an acceptance re-create at a new CID still announces nothing",
			current: announcedPost,
			steps: []removalStep{
				{event: Event{Kind: EventAcceptanceDelete}, wantState: StateHeld, wantAction: ActionNone},
				{event: Event{Kind: EventAcceptanceCreate, CID: cidB}, wantState: StateAnnounced, wantAction: ActionNone},
			},
		},
		sequence{
			name:    "comment: removal create then removal delete, no acceptance",
			current: announcedComment,
			steps: []removalStep{
				{event: removalCreateSpam, wantState: StateRemoved, wantAction: ActionRemove, wantSummary: "spam"},
				{event: removalDelete, wantState: StateAnnounced, wantAction: ActionRestore},
			},
		},
		sequence{
			name:    "never-announced post: a removal and its delete announce nothing",
			current: Subject{},
			steps: []removalStep{
				{event: removalCreateSpam, wantAction: ActionNone, anyState: true},
				{event: removalDelete, wantAction: ActionNone, anyState: true},
			},
		},
		sequence{
			name:    "never-announced comment: a removal and its delete announce nothing",
			current: Subject{Comment: true},
			steps: []removalStep{
				{event: removalCreateSpam, wantAction: ActionNone, anyState: true},
				{event: removalDelete, wantAction: ActionNone, anyState: true},
			},
		},
		sequence{
			name:    "removed post: the author's delete announces the Delete, then the removal delete nothing",
			current: announcedPost,
			steps: []removalStep{
				{event: removalCreateSpam, wantState: StateRemoved, wantAction: ActionRemove, wantSummary: "spam"},
				{event: Event{Kind: EventAcceptanceDelete}, wantState: StateRemoved, wantAction: ActionNone},
				{event: Event{Kind: EventAuthorDelete}, wantState: StateDeleted, wantAction: ActionDelete},
				{event: removalDelete, wantState: StateDeleted, wantAction: ActionNone},
			},
		},
		sequence{
			name:    "removed comment: the author's delete announces the Delete, then the removal delete nothing",
			current: announcedComment,
			steps: []removalStep{
				{event: removalCreateSpam, wantState: StateRemoved, wantAction: ActionRemove, wantSummary: "spam"},
				{event: Event{Kind: EventAuthorDelete}, wantState: StateDeleted, wantAction: ActionDelete},
				{event: removalDelete, wantState: StateDeleted, wantAction: ActionNone},
			},
		},
	)

	for _, seq := range sequences {
		t.Run(seq.name, func(t *testing.T) {
			current := seq.current
			for i, step := range seq.steps {
				d := Decide(current, step.event)
				if !step.anyState {
					assert.Equal(t, step.wantState, d.Next.State, "step %d (%s): state", i, step.event.Kind)
				}
				assert.Equal(t, step.wantAction, d.Action, "step %d (%s): action", i, step.event.Kind)
				assert.Equal(t, step.wantSummary, d.Summary, "step %d (%s): summary", i, step.event.Kind)
				current = d.Next
			}
		})
	}
}
