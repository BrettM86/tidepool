package handlemigration

import (
	"context"
	"database/sql"
	stderrors "errors"
	"net/http"
	"sync"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/stretchr/testify/require"

	"tidepool/internal/identity"
	"tidepool/internal/store"
)

const (
	reviewHeld      = "foo.lemmy.world.ap.tidepool.test"
	reviewDisplaced = "u-foo.lemmy.world.ap.tidepool.test"
)

// plcHeadHandles returns the alsoKnownAs of did's current PLC head.
func plcHeadHandles(h *renameHarness, did string) any {
	h.plc.mutex.Lock()
	defer h.plc.mutex.Unlock()
	head := h.plc.last
	if sequence := h.plc.heads["/"+did]; len(sequence) > 0 {
		head = sequence[len(sequence)-1]
	}
	return head["alsoKnownAs"]
}

// claimOwner returns the actor id holding handle's claim, or 0 when none does.
func claimOwner(t *testing.T, h *renameHarness, handle string) int64 {
	t.Helper()
	owner, claimed := h.claim(t, handle)
	if !claimed {
		return 0
	}
	return owner
}

// A rollback that reaches a person while that person's displacement is in
// flight waits for the displacement to finish, so PLC and the database agree.
func TestRollback_WaitsForInFlightDisplacement(t *testing.T) {
	for _, tc := range []struct {
		name     string
		rollback func(context.Context, *Runner) error
		// The person's PLC head, handle, previous handle and claims after
		// both finish.
		wantPLC                  []any
		wantHandle, wantPrevious string
		heldClaim, releasedClaim string
	}{
		{
			name:         "community-bare rollback restores the person after the displacement lands",
			rollback:     func(ctx context.Context, r *Runner) error { return r.CommunityBareRollback(ctx, nil) },
			wantPLC:      []any{"at://" + reviewHeld},
			wantHandle:   reviewHeld,
			wantPrevious: reviewDisplaced,
			heldClaim:    reviewHeld, releasedClaim: reviewDisplaced,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRenameHarness(t)
			person := h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", reviewHeld, "foo")
			h.plc.heads = map[string][]map[string]any{"/" + barePersonFoo: {
				signedHead(t, h.rotationKey, h.plc.last, map[string]any{"alsoKnownAs": []any{"at://" + reviewHeld}}),
			}}

			hookCalled := make(chan struct{})
			var hookOnce sync.Once
			testHookBeforePersonLock = func(did string) {
				if did == barePersonFoo {
					hookOnce.Do(func() { close(hookCalled) })
				}
			}
			t.Cleanup(func() { testHookBeforePersonLock = nil })

			// Hold the displacement's POST, and only it, before PLC applies it.
			postHeld := make(chan struct{})
			release := make(chan struct{})
			var holdOnce, releaseOnce sync.Once
			releasePOST := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(releasePOST)
			h.plc.mutex.Lock()
			h.plc.onRequest = func(request plcRequest, r *http.Request) error {
				if request.Method != http.MethodPost || request.Path != "/"+barePersonFoo {
					return nil
				}
				first := false
				holdOnce.Do(func() { first = true })
				if !first {
					return nil
				}
				close(postHeld)
				select {
				case <-release:
				case <-r.Context().Done():
				}
				return nil
			}
			h.plc.mutex.Unlock()

			displaceDone := make(chan error, 1)
			go func() { displaceDone <- h.runner.DisplacePerson(t.Context(), barePersonFoo, reviewHeld) }()
			select {
			case <-postHeld:
			case err := <-displaceDone:
				t.Fatalf("displacement returned before its PLC POST: %v", err)
			}
			row := h.row(t, barePersonFoo)
			require.Equal(t, reviewHeld, row.Handle)
			require.Equal(t, reviewDisplaced, row.PendingHandle)

			rollbackDone := make(chan error, 1)
			go func() { rollbackDone <- tc.rollback(t.Context(), h.runner) }()
			var rollbackErr error
			rollbackReturned := false
			select {
			case <-hookCalled:
			case rollbackErr = <-rollbackDone:
				rollbackReturned = true
			}
			releasePOST()
			displaceErr := <-displaceDone
			if !rollbackReturned {
				rollbackErr = <-rollbackDone
			}

			require.Equal(t, tc.wantPLC, plcHeadHandles(h, barePersonFoo), "PLC head")
			row = h.row(t, barePersonFoo)
			require.Equal(t, tc.wantHandle, row.Handle)
			require.Empty(t, row.PendingHandle)
			require.Equal(t, tc.wantPrevious, row.PreviousHandle)
			require.Equal(t, person.ID, claimOwner(t, h, tc.heldClaim))
			require.Zero(t, claimOwner(t, h, tc.releasedClaim))
			require.NoError(t, displaceErr)
			require.NoError(t, rollbackErr)
		})
	}
}

// A displacement PLC refuses because Tidepool does not control the head
// releases the u- reservation and keeps the recorded error.
func TestRunner_DisplacePersonNotControlledReleasesReservation(t *testing.T) {
	h := newRenameHarness(t)
	h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", reviewHeld, "foo")
	foreign, err := atcrypto.GeneratePrivateKeyK256()
	require.NoError(t, err)
	public, err := foreign.PublicKey()
	require.NoError(t, err)
	h.plc.heads = map[string][]map[string]any{"/" + barePersonFoo: {
		signedHead(t, foreign, h.plc.last, map[string]any{"rotationKeys": []any{public.DIDKey()}}),
	}}

	require.Error(t, h.runner.DisplacePerson(t.Context(), barePersonFoo, reviewHeld))

	row := h.row(t, barePersonFoo)
	require.Equal(t, reviewHeld, row.Handle)
	require.Empty(t, row.PendingHandle)
	require.Zero(t, claimOwner(t, h, reviewDisplaced), "the u- reservation must be released")
	code, _ := migrationFailure(t, h, barePersonFoo)
	require.Equal(t, sql.NullString{String: "plc_not_controlled", Valid: true}, code)
}

// A person whose PLC update already failed is not sent another PLC write by
// a group mint or a forward run; the explicit community-bare run retries it.
func TestDisplacePerson_RecordedPLCFailureIsNotResent(t *testing.T) {
	for _, recorded := range []struct {
		name string
		code store.HandleMigrationErrorCode
	}{
		{"plc_rejected", store.HandleMigrationPLCRejected},
		{"plc_not_controlled", store.HandleMigrationPLCNotControlled},
	} {
		seed := func(t *testing.T) *renameHarness {
			h := newRenameHarness(t)
			h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", reviewHeld, "foo")
			require.NoError(t, h.actors.RecordHandleMigrationError(t.Context(), barePersonFoo, recorded.code, "seeded failure"))
			return h
		}
		requireUnchanged := func(t *testing.T, h *renameHarness, before renameRow) {
			t.Helper()
			require.Equal(t, before, h.row(t, barePersonFoo))
			code, _ := migrationFailure(t, h, barePersonFoo)
			require.Equal(t, sql.NullString{String: string(recorded.code), Valid: true}, code)
			requests, _ := h.plc.snapshot()
			require.Empty(t, plcRequestsFor(requests, http.MethodPost, "/"+barePersonFoo))
		}
		t.Run(recorded.name+"/group mint displacement", func(t *testing.T) {
			h := seed(t)
			before := h.row(t, barePersonFoo)
			err := h.runner.DisplacePerson(t.Context(), barePersonFoo, reviewHeld)
			require.ErrorIs(t, err, ErrDisplacementFailed)
			require.False(t, stderrors.Is(err, identity.ErrPLCWritesPaused), "a recorded failure is not a pause: %v", err)
			requireUnchanged(t, h, before)
		})
		t.Run(recorded.name+"/forward run of a group whose bare label the person holds", func(t *testing.T) {
			h := seed(t)
			h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "foo.lemmy-world.tidepool.test", "foo")
			before := h.row(t, barePersonFoo)
			require.NoError(t, h.runner.Run(t.Context(), []string{bareGroupFoo}))
			requireUnchanged(t, h, before)
		})
		t.Run(recorded.name+"/explicit community-bare run retries", func(t *testing.T) {
			h := seed(t)
			h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "c-foo.lemmy.world.ap.tidepool.test", "foo")
			require.NoError(t, h.runner.CommunityBare(t.Context(), []string{barePersonFoo}))
			assertFinalizedRename(t, h, barePersonFoo, reviewHeld, reviewDisplaced)
			require.Equal(t, []any{"at://" + reviewDisplaced}, plcHeadHandles(h, barePersonFoo))
			code, _ := migrationFailure(t, h, barePersonFoo)
			require.Equal(t, sql.NullString{}, code)
		})
	}
}

// An old-format pending handle that happens to start with "u-" (under the
// bridge hostname, not the handle zone) is not a displacement in flight.
func TestDisplacement_OldFormatUPendingIsNotADisplacement(t *testing.T) {
	const oldPending = "u-foo.lemmy-world.tidepool.test"
	seed := func(t *testing.T) *renameHarness {
		h := newRenameHarness(t)
		h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", reviewHeld, "foo")
		require.NoError(t, h.actors.SetPendingHandle(t.Context(), barePersonFoo, oldPending))
		return h
	}
	t.Run("displacement does not resume the old-format pending handle", func(t *testing.T) {
		h := seed(t)
		before := h.row(t, barePersonFoo)
		require.Equal(t, oldPending, before.PendingHandle)

		require.Error(t, h.runner.DisplacePerson(t.Context(), barePersonFoo, reviewHeld))

		require.Equal(t, before, h.row(t, barePersonFoo))
		requests, _ := h.plc.snapshot()
		require.Empty(t, plcRequestsFor(requests, http.MethodPost, "/"+barePersonFoo))
	})
	t.Run("community-bare run blocks the group", func(t *testing.T) {
		h := seed(t)
		h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "c-foo.lemmy.world.ap.tidepool.test", "foo")
		before := h.row(t, barePersonFoo)

		plan, err := h.runner.CommunityBarePlan(t.Context(), nil)
		require.NoError(t, err)
		require.Equal(t, CommunityBarePlan{Persons: []PlannedRename{}, Groups: []PlannedRename{}}, plan)

		require.NoError(t, h.runner.CommunityBare(t.Context(), nil))

		code, _ := migrationFailure(t, h, bareGroupFoo)
		require.Equal(t, sql.NullString{String: "handle_invalid", Valid: true}, code)
		group := h.row(t, bareGroupFoo)
		require.Equal(t, "c-foo.lemmy.world.ap.tidepool.test", group.Handle)
		require.Empty(t, group.PendingHandle)
		require.Equal(t, before, h.row(t, barePersonFoo))
		requests, _ := h.plc.snapshot()
		requireNoPLC(t, requests, barePersonFoo, bareGroupFoo)
	})
}

// pendingRaceActors makes the first SetPendingHandle for did lose a race:
// another actor claims the handle just before the reservation.
type pendingRaceActors struct {
	store.BridgedActors
	db      *sql.DB
	did     string
	rivalID int64
	once    sync.Once
}

func (a *pendingRaceActors) SetPendingHandle(ctx context.Context, did, handle string) error {
	if did == a.did {
		var raceErr error
		a.once.Do(func() {
			_, raceErr = a.db.ExecContext(ctx, `INSERT INTO handle_claims (handle, actor_id) VALUES ($1, $2)`, handle, a.rivalID)
		})
		if raceErr != nil {
			return raceErr
		}
	}
	return a.BridgedActors.SetPendingHandle(ctx, did, handle)
}

func TestRunner_DisplacePersonRetriesReservationRace(t *testing.T) {
	h := newRenameHarness(t)
	person := h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", reviewHeld, "foo")
	rival := h.insertActor(t, store.ActorTypePerson, barePersonOther, "https://garden.example.com/u/foo", "foo.garden.example.com.ap.tidepool.test", "foo")
	runner := h.runnerWithActors(t, &pendingRaceActors{BridgedActors: h.actors, db: h.db, did: barePersonFoo, rivalID: rival.ID})

	require.NoError(t, runner.DisplacePerson(t.Context(), barePersonFoo, reviewHeld))

	assertFinalizedRename(t, h, barePersonFoo, reviewHeld, "u-foo-2.lemmy.world.ap.tidepool.test")
	require.Equal(t, []any{"at://u-foo-2.lemmy.world.ap.tidepool.test"}, plcHeadHandles(h, barePersonFoo))
	require.Equal(t, rival.ID, claimOwner(t, h, reviewDisplaced))
	require.Equal(t, person.ID, claimOwner(t, h, "u-foo-2.lemmy.world.ap.tidepool.test"))
}

func TestAdminMigrate_RejectsNonObjectBody(t *testing.T) {
	h := newRenameHarness(t)
	router, admin := migrationRouter(t, h, t.Context())
	const did = "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
	h.insertOldActor(t, did, "https://example.com/u/alice", "alice.example-com.tidepool.test", "alice")
	for _, body := range []string{`null`, `[]`, `1`, `"x"`} {
		t.Run(body, func(t *testing.T) {
			require.Equal(t, http.StatusBadRequest, migrationRequest(router, body, true, t.Context()).Code)
			waitForAdmin(t, admin)
		})
	}
	var runCount int
	require.NoError(t, h.db.QueryRowContext(t.Context(), `SELECT count(*) FROM handle_migration_runs`).Scan(&runCount))
	require.Zero(t, runCount, "a rejected body must not persist a run")
	requests, _ := h.plc.snapshot()
	require.Empty(t, requests, "a rejected body must not start a run")
	require.Equal(t, "alice.example-com.tidepool.test", h.row(t, did).Handle)
}

// cancelAfterAbandonActors cancels the caller's context once the u-
// reservation release has committed, as a request deadline expiring at that
// point would.
type cancelAfterAbandonActors struct {
	store.BridgedActors
	did    string
	cancel context.CancelFunc
}

func (a *cancelAfterAbandonActors) AbandonPendingHandle(ctx context.Context, did, expectedPending string, lockCommits func(context.Context, *sql.Tx) error, onPLCReverted func(context.Context, *sql.Tx, *store.BridgedActor) error) (*store.BridgedActor, error) {
	actor, err := a.BridgedActors.AbandonPendingHandle(ctx, did, expectedPending, lockCommits, onPLCReverted)
	if did == a.did {
		a.cancel()
	}
	return actor, err
}

// A displacement PLC refuses still records the failure when the caller's
// context ends after the reservation is released, so the next mint-path
// displacement is refused without another PLC request.
func TestDisplacePerson_RecordsPLCFailureAfterCallerContextEnds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    store.HandleMigrationErrorCode
		arrange func(t *testing.T, h *renameHarness)
	}{
		{
			name: "plc_not_controlled",
			code: store.HandleMigrationPLCNotControlled,
			arrange: func(t *testing.T, h *renameHarness) {
				foreign, err := atcrypto.GeneratePrivateKeyK256()
				require.NoError(t, err)
				public, err := foreign.PublicKey()
				require.NoError(t, err)
				h.plc.heads = map[string][]map[string]any{"/" + barePersonFoo: {
					signedHead(t, foreign, h.plc.last, map[string]any{"rotationKeys": []any{public.DIDKey()}}),
				}}
			},
		},
		{
			name: "plc_rejected",
			code: store.HandleMigrationPLCRejected,
			arrange: func(t *testing.T, h *renameHarness) {
				h.plc.postStatuses = map[string]int{"/" + barePersonFoo: http.StatusBadRequest}
				h.plc.postBodies = map[string]string{"/" + barePersonFoo: `{"message":"Invalid signature"}`}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRenameHarness(t)
			h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", reviewHeld, "foo")
			tc.arrange(t, h)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			runner := h.runnerWithActors(t, &cancelAfterAbandonActors{BridgedActors: h.actors, did: barePersonFoo, cancel: cancel})

			require.Error(t, runner.DisplacePerson(ctx, barePersonFoo, reviewHeld))
			require.Error(t, ctx.Err(), "the caller's context must have ended after the release")

			row := h.row(t, barePersonFoo)
			require.Equal(t, reviewHeld, row.Handle)
			require.Empty(t, row.PendingHandle)
			require.Zero(t, claimOwner(t, h, reviewDisplaced), "the u- reservation must be released")
			code, _ := migrationFailure(t, h, barePersonFoo)
			require.Equal(t, sql.NullString{String: string(tc.code), Valid: true}, code)

			requests, _ := h.plc.snapshot()
			postsBefore := len(plcRequestsFor(requests, http.MethodPost, "/"+barePersonFoo))
			err := h.runner.DisplacePerson(t.Context(), barePersonFoo, reviewHeld)
			require.ErrorIs(t, err, ErrDisplacementFailed)
			requests, _ = h.plc.snapshot()
			require.Len(t, plcRequestsFor(requests, http.MethodPost, "/"+barePersonFoo), postsBefore,
				"a recorded PLC failure must not be sent again")
		})
	}
}
