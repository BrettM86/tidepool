package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/testutil"
)

// idWalkState is what a host's stored walk holds, in literal form.
type idWalkState struct {
	nextID    int64
	endID     int64
	completed bool
	found     []IDWalkCommunity
}

// TestInstanceIDWalks_StartAdvanceFound pins the walk bookkeeping the reconciler
// relies on: a walk is created once and a later Start never resets it, completed
// or not; Advance stores the next id, the communities found with their name,
// title and nsfw flag (a community found again takes its new flag) and the
// completion; Found lists one host's communities only, by actor id. The steps
// run in order against one database; each step's state is what the previous
// steps left.
func TestInstanceIDWalks_StartAdvanceFound(t *testing.T) {
	database := testutil.DB(t)
	testutil.Truncate(t, database, "instance_id_walks", "instance_id_walk_communities")
	repo := NewInstanceIDWalks(database)
	ctx := context.Background()

	const (
		walkedHost = "lemmy.world"
		otherHost  = "lemmy.ml"
	)
	plain := IDWalkCommunity{ActorID: "https://lemmy.world/c/plain", Name: "plain", Title: "Plain Talk"}
	flagged := IDWalkCommunity{ActorID: "https://lemmy.world/c/flagged", Name: "flagged", Title: "After Dark", NSFW: true}
	plainNowFlagged := IDWalkCommunity{ActorID: "https://lemmy.world/c/plain", Name: "plain", Title: "Plain Talk", NSFW: true}
	later := IDWalkCommunity{ActorID: "https://lemmy.world/c/later", Name: "later", Title: "Found Later"}
	elsewhere := IDWalkCommunity{ActorID: "https://lemmy.ml/c/elsewhere", Name: "elsewhere", Title: "Elsewhere"}

	_, err := repo.Get(ctx, walkedHost)
	assert.True(t, errors.IsNotFound(err), "a host with no walk is not found: got %v", err)

	steps := []struct {
		name string
		act  func() error
		host string
		want idWalkState
	}{
		{
			name: "Start creates the walk at its first id",
			act:  func() error { return repo.Start(ctx, walkedHost, 5001, 5250) },
			host: walkedHost,
			want: idWalkState{nextID: 5001, endID: 5250, found: []IDWalkCommunity{}},
		},
		{
			name: "a second Start leaves the walk as it is",
			act:  func() error { return repo.Start(ctx, walkedHost, 1, 9) },
			host: walkedHost,
			want: idWalkState{nextID: 5001, endID: 5250, found: []IDWalkCommunity{}},
		},
		{
			name: "Advance stores the next id and the communities found",
			act: func() error {
				return repo.Advance(ctx, walkedHost, 5101, []IDWalkCommunity{plain, flagged}, false)
			},
			host: walkedHost,
			want: idWalkState{nextID: 5101, endID: 5250, found: []IDWalkCommunity{flagged, plain}},
		},
		{
			name: "Start on a walk in progress does not reset it",
			act:  func() error { return repo.Start(ctx, walkedHost, 5001, 5250) },
			host: walkedHost,
			want: idWalkState{nextID: 5101, endID: 5250, found: []IDWalkCommunity{flagged, plain}},
		},
		{
			name: "a community found again takes its new nsfw flag",
			act: func() error {
				return repo.Advance(ctx, walkedHost, 5201, []IDWalkCommunity{plainNowFlagged, later}, false)
			},
			host: walkedHost,
			want: idWalkState{nextID: 5201, endID: 5250, found: []IDWalkCommunity{flagged, later, plainNowFlagged}},
		},
		{
			name: "Advance with completed marks the walk done",
			act:  func() error { return repo.Advance(ctx, walkedHost, 5251, nil, true) },
			host: walkedHost,
			want: idWalkState{nextID: 5251, endID: 5250, completed: true, found: []IDWalkCommunity{flagged, later, plainNowFlagged}},
		},
		{
			name: "Start never restarts a completed walk",
			act:  func() error { return repo.Start(ctx, walkedHost, 5001, 5250) },
			host: walkedHost,
			want: idWalkState{nextID: 5251, endID: 5250, completed: true, found: []IDWalkCommunity{flagged, later, plainNowFlagged}},
		},
		{
			name: "another host's walk keeps its own communities",
			act: func() error {
				if err := repo.Start(ctx, otherHost, 10, 20); err != nil {
					return err
				}
				return repo.Advance(ctx, otherHost, 11, []IDWalkCommunity{elsewhere}, false)
			},
			host: otherHost,
			want: idWalkState{nextID: 11, endID: 20, found: []IDWalkCommunity{elsewhere}},
		},
		{
			name: "the first host's walk is untouched by the other's",
			act:  func() error { return nil },
			host: walkedHost,
			want: idWalkState{nextID: 5251, endID: 5250, completed: true, found: []IDWalkCommunity{flagged, later, plainNowFlagged}},
		},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			require.NoError(t, step.act())

			walk, err := repo.Get(ctx, step.host)
			require.NoError(t, err)
			require.NotNil(t, walk, "the stored walk of %s", step.host)
			found, err := repo.Found(ctx, step.host)
			require.NoError(t, err)
			if found == nil {
				found = []IDWalkCommunity{}
			}
			assert.Equal(t, step.host, walk.Host)
			assert.Equal(t, step.want, idWalkState{
				nextID: walk.NextID, endID: walk.EndID, completed: walk.CompletedAt != nil, found: found,
			})
		})
	}
}
