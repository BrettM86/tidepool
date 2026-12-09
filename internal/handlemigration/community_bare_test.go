package handlemigration

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/stretchr/testify/require"

	internalerrors "tidepool/internal/errors"
	"tidepool/internal/identity"
	"tidepool/internal/store"
)

// requirePostsInOrder checks that each DID in first got a PLC POST and that
// every one of them arrived before the first POST for any DID in then.
func requirePostsInOrder(t *testing.T, requests []plcRequest, first, then []string) {
	t.Helper()
	posts := postPaths(requests)
	lastFirst, firstThen := -1, len(posts)
	for _, did := range first {
		seen := false
		for index, path := range posts {
			if path == "/"+did {
				seen = true
				lastFirst = max(lastFirst, index)
			}
		}
		require.True(t, seen, "no PLC POST for %s; posts %v", did, posts)
	}
	for _, did := range then {
		seen := false
		for index, path := range posts {
			if path == "/"+did {
				seen = true
				firstThen = min(firstThen, index)
			}
		}
		require.True(t, seen, "no PLC POST for %s; posts %v", did, posts)
	}
	require.Less(t, lastFirst, firstThen, "PLC POST order %v", posts)
}

// requireNoPLC checks that no PLC request names any of dids.
func requireNoPLC(t *testing.T, requests []plcRequest, dids ...string) {
	t.Helper()
	for _, request := range requests {
		for _, did := range dids {
			require.NotEqual(t, "/"+did, request.Path)
			require.NotEqual(t, "/"+did+"/log/last", request.Path)
		}
	}
}

func resolveHandle(t *testing.T, h *renameHarness, handle string) (string, error) {
	t.Helper()
	return identity.NewStoreResolver(h.actors, "tidepool.test", "did:web:tidepool.test").ResolveHandle(t.Context(), handle)
}

// personsFinalizedAtGroupPOST makes every group POST check, through a
// separate connection, that each person already holds its u- handle.
func personsFinalizedAtGroupPOST(h *renameHarness, groups []string, persons map[string]string) {
	h.plc.mutex.Lock()
	previous := h.plc.onArrival
	h.plc.onArrival = func(request plcRequest) error {
		if previous != nil {
			if err := previous(request); err != nil {
				return err
			}
		}
		if request.Method != http.MethodPost {
			return nil
		}
		isGroup := false
		for _, did := range groups {
			isGroup = isGroup || request.Path == "/"+did
		}
		if !isGroup {
			return nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), finalizeTimeout)
		defer cancel()
		for did, want := range persons {
			var handle, pending string
			if err := h.db.QueryRowContext(ctx, `SELECT handle, COALESCE(pending_handle, '') FROM bridged_actors WHERE did = $1`, did).
				Scan(&handle, &pending); err != nil {
				return err
			}
			if handle != want || pending != "" {
				return fmt.Errorf("at group POST %s: person %s has handle %q pending %q, want %q finalized", request.Path, did, handle, pending, want)
			}
		}
		return nil
	}
	h.plc.mutex.Unlock()
}

const (
	bareGroupFoo    = "did:plc:baregroupfoo"
	bareGroupBar    = "did:plc:baregroupbar"
	bareGroupQux    = "did:plc:baregroupqux"
	bareGroupCX     = "did:plc:baregroupcx"
	bareGroupUZed   = "did:plc:baregroupuzed"
	barePersonFoo   = "did:plc:barepersonfoo"
	barePersonQux   = "did:plc:barepersonqux"
	barePersonBaz   = "did:plc:barepersonbaz"
	barePersonUZed  = "did:plc:barepersonuzed"
	barePersonOther = "did:plc:barepersonother"
	barePersonBar   = "did:plc:barepersonbar"
	bareGroupHolder = "did:plc:baregroupholder"
)

func TestCommunityBare_MovesClashingPersonsThenGroupsToBareLabels(t *testing.T) {
	h := newRenameHarness(t)
	groupFoo := h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "c-foo.lemmy.world.ap.tidepool.test", "foo")
	h.insertActor(t, store.ActorTypeGroup, bareGroupBar, "https://lemmy.world/c/bar", "c-bar.lemmy.world.ap.tidepool.test", "bar")
	h.insertActor(t, store.ActorTypeGroup, bareGroupQux, "https://lemmy.world/c/qux", "c-qux.lemmy.world.ap.tidepool.test", "qux")
	h.insertActor(t, store.ActorTypeGroup, bareGroupCX, "https://lemmy.world/c/c_x", "c-c-x.lemmy.world.ap.tidepool.test", "c_x")
	h.insertActor(t, store.ActorTypeGroup, bareGroupUZed, "https://lemmy.world/c/u_zed", "c-u-zed.lemmy.world.ap.tidepool.test", "u_zed")
	h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", "foo.lemmy.world.ap.tidepool.test", "foo")
	h.insertActor(t, store.ActorTypePerson, barePersonQux, "https://lemmy.world/u/qux", "qux.lemmy.world.ap.tidepool.test", "qux")
	h.insertActor(t, store.ActorTypePerson, barePersonBaz, "https://lemmy.world/u/baz", "baz.lemmy.world.ap.tidepool.test", "baz")
	h.insertActor(t, store.ActorTypePerson, barePersonUZed, "https://lemmy.world/u/u_zed", "u-zed.lemmy.world.ap.tidepool.test", "u_zed")
	h.insertActor(t, store.ActorTypePerson, barePersonOther, "https://garden.example.com/u/foo", "foo.garden.example.com.ap.tidepool.test", "foo")
	untouched := []string{barePersonBaz, bareGroupCX, bareGroupUZed, barePersonUZed, barePersonOther}
	before := make(map[string]renameRow, len(untouched))
	for _, did := range untouched {
		before[did] = h.row(t, did)
	}
	h.reservationAtPLCWithResolution(bareGroupFoo, "foo.lemmy.world.ap.tidepool.test", groupFoo.ID,
		[]string{"c-foo.lemmy.world.ap.tidepool.test", "foo.lemmy.world.ap.tidepool.test"})
	personsFinalizedAtGroupPOST(h, []string{bareGroupFoo, bareGroupBar, bareGroupQux}, map[string]string{
		barePersonFoo: "u-foo.lemmy.world.ap.tidepool.test",
		barePersonQux: "u-qux.lemmy.world.ap.tidepool.test",
	})

	require.NoError(t, h.runner.CommunityBare(t.Context(), nil))

	assertFinalizedRename(t, h, barePersonFoo, "foo.lemmy.world.ap.tidepool.test", "u-foo.lemmy.world.ap.tidepool.test")
	assertFinalizedRename(t, h, barePersonQux, "qux.lemmy.world.ap.tidepool.test", "u-qux.lemmy.world.ap.tidepool.test")
	assertFinalizedRename(t, h, bareGroupFoo, "c-foo.lemmy.world.ap.tidepool.test", "foo.lemmy.world.ap.tidepool.test")
	assertFinalizedRename(t, h, bareGroupBar, "c-bar.lemmy.world.ap.tidepool.test", "bar.lemmy.world.ap.tidepool.test")
	assertFinalizedRename(t, h, bareGroupQux, "c-qux.lemmy.world.ap.tidepool.test", "qux.lemmy.world.ap.tidepool.test")
	for _, did := range untouched {
		require.Equal(t, before[did], h.row(t, did), did)
		require.Empty(t, h.identityHandles(t, did), did)
	}
	requests, hookErrors := h.plc.snapshot()
	require.Empty(t, hookErrors)
	requireNoPLC(t, requests, untouched...)
	requirePostsInOrder(t, requests, []string{barePersonFoo, barePersonQux}, []string{bareGroupFoo, bareGroupBar, bareGroupQux})
	require.ElementsMatch(t, []string{"/" + barePersonFoo, "/" + barePersonQux, "/" + bareGroupFoo, "/" + bareGroupBar, "/" + bareGroupQux},
		postPaths(requests))

	resolved, err := resolveHandle(t, h, "foo.lemmy.world.ap.tidepool.test")
	require.NoError(t, err)
	require.Equal(t, bareGroupFoo, resolved)
	resolved, err = resolveHandle(t, h, "u-foo.lemmy.world.ap.tidepool.test")
	require.NoError(t, err)
	require.Equal(t, barePersonFoo, resolved)
	_, err = resolveHandle(t, h, "c-foo.lemmy.world.ap.tidepool.test")
	require.True(t, internalerrors.IsNotFound(err), "c-foo must stop resolving, got %v", err)
}

func TestCommunityBare_DisplacesPersonHoldingTheBareLabelFirst(t *testing.T) {
	for _, tc := range []struct {
		name        string
		groupHandle string
		run         func(context.Context, *Runner) error
	}{
		{
			name:        "DID-limited community-bare run on the group",
			groupHandle: "c-foo.lemmy.world.ap.tidepool.test",
			run: func(ctx context.Context, runner *Runner) error {
				return runner.CommunityBare(ctx, []string{bareGroupFoo})
			},
		},
		{
			name:        "legacy forward run of an old-format group",
			groupHandle: "foo.lemmy-world.tidepool.test",
			run:         func(ctx context.Context, runner *Runner) error { return runner.Run(ctx, nil) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRenameHarness(t)
			h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", tc.groupHandle, "foo")
			h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", "foo.lemmy.world.ap.tidepool.test", "foo")
			require.NoError(t, tc.run(t.Context(), h.runner))
			assertFinalizedRename(t, h, barePersonFoo, "foo.lemmy.world.ap.tidepool.test", "u-foo.lemmy.world.ap.tidepool.test")
			assertFinalizedRename(t, h, bareGroupFoo, tc.groupHandle, "foo.lemmy.world.ap.tidepool.test")
			requests, hookErrors := h.plc.snapshot()
			require.Empty(t, hookErrors)
			requirePostsInOrder(t, requests, []string{barePersonFoo}, []string{bareGroupFoo})
		})
	}
}

func TestCommunityBare_BareLabelHeldByAnotherGroupIsRecordedAndSkipped(t *testing.T) {
	h := newRenameHarness(t)
	h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "c-foo.lemmy.world.ap.tidepool.test", "foo")
	h.insertActor(t, store.ActorTypeGroup, bareGroupHolder, "https://lemmy.world/c/Foo", "foo.lemmy.world.ap.tidepool.test", "Foo")
	h.insertActor(t, store.ActorTypeGroup, bareGroupQux, "https://lemmy.world/c/qux", "c-qux.lemmy.world.ap.tidepool.test", "qux")
	holder := h.row(t, bareGroupHolder)

	require.NoError(t, h.runner.CommunityBare(t.Context(), nil))

	code, _ := migrationFailure(t, h, bareGroupFoo)
	require.Equal(t, sql.NullString{String: "handle_invalid", Valid: true}, code)
	row := h.row(t, bareGroupFoo)
	require.Equal(t, "c-foo.lemmy.world.ap.tidepool.test", row.Handle)
	require.Empty(t, row.PendingHandle)
	require.Equal(t, holder, h.row(t, bareGroupHolder))
	requests, _ := h.plc.snapshot()
	requireNoPLC(t, requests, bareGroupFoo, bareGroupHolder)
	assertFinalizedRename(t, h, bareGroupQux, "c-qux.lemmy.world.ap.tidepool.test", "qux.lemmy.world.ap.tidepool.test")
}

func TestCommunityBare_FreedLabelStaysReservedBetweenPhases(t *testing.T) {
	h := newRenameHarness(t)
	h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "c-foo.lemmy.world.ap.tidepool.test", "foo")
	h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", "foo.lemmy.world.ap.tidepool.test", "foo")

	// Phase one only: the group is outside the DID filter.
	require.NoError(t, h.runner.CommunityBare(t.Context(), []string{barePersonFoo}))
	assertFinalizedRename(t, h, barePersonFoo, "foo.lemmy.world.ap.tidepool.test", "u-foo.lemmy.world.ap.tidepool.test")
	require.Equal(t, "c-foo.lemmy.world.ap.tidepool.test", h.row(t, bareGroupFoo).Handle)

	person, err := h.minter.MintActor(t.Context(), identity.MintRequest{
		ActorType: store.ActorTypePerson, PreferredUsername: "foo", Instance: "lemmy.world",
	})
	require.NoError(t, err)
	require.Equal(t, "u-foo-2.lemmy.world.ap.tidepool.test", person.Handle)
	_, err = h.actors.UpsertActor(t.Context(), store.BridgedActor{APActorID: "https://lemmy.world/u/FOO", ActorType: store.ActorTypePerson,
		DID: person.DID, Handle: person.Handle, PreferredUsername: "FOO", ConsentState: store.ConsentStateOK})
	require.NoError(t, err)
	group, err := h.minter.MintActor(t.Context(), identity.MintRequest{
		ActorType: store.ActorTypeGroup, PreferredUsername: "Foo", Instance: "lemmy.world",
	})
	require.NoError(t, err)
	require.Equal(t, "foo-2.lemmy.world.ap.tidepool.test", group.Handle)
	_, err = h.actors.UpsertActor(t.Context(), store.BridgedActor{APActorID: "https://lemmy.world/c/Foo", ActorType: store.ActorTypeGroup,
		DID: group.DID, Handle: group.Handle, PreferredUsername: "Foo", ConsentState: store.ConsentStateOK})
	require.NoError(t, err)

	require.NoError(t, h.runner.CommunityBare(t.Context(), nil))
	assertFinalizedRename(t, h, bareGroupFoo, "c-foo.lemmy.world.ap.tidepool.test", "foo.lemmy.world.ap.tidepool.test")
	require.Equal(t, "u-foo.lemmy.world.ap.tidepool.test", h.row(t, barePersonFoo).Handle)
	require.Equal(t, "u-foo-2.lemmy.world.ap.tidepool.test", h.row(t, person.DID).Handle)
	require.Equal(t, "foo-2.lemmy.world.ap.tidepool.test", h.row(t, group.DID).Handle)
}

func TestCommunityBare_ResumesStoredPersonTarget(t *testing.T) {
	h := newRenameHarness(t)
	h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "c-foo.lemmy.world.ap.tidepool.test", "foo")
	h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", "foo.lemmy.world.ap.tidepool.test", "foo")
	// An interrupted run stored u-foo-2; u-foo is free now, so recomputing
	// would pick a different handle.
	require.NoError(t, h.actors.SetPendingHandle(t.Context(), barePersonFoo, "u-foo-2.lemmy.world.ap.tidepool.test"))

	require.NoError(t, h.runner.CommunityBare(t.Context(), nil))

	assertFinalizedRename(t, h, barePersonFoo, "foo.lemmy.world.ap.tidepool.test", "u-foo-2.lemmy.world.ap.tidepool.test")
	assertFinalizedRename(t, h, bareGroupFoo, "c-foo.lemmy.world.ap.tidepool.test", "foo.lemmy.world.ap.tidepool.test")
	requests, _ := h.plc.snapshot()
	posts := plcRequestsFor(requests, http.MethodPost, "/"+barePersonFoo)
	require.Len(t, posts, 1)
	require.Equal(t, []any{"at://u-foo-2.lemmy.world.ap.tidepool.test"}, posts[0].Body["alsoKnownAs"])
}

func TestRunner_DisplacePerson(t *testing.T) {
	const (
		held      = "foo.lemmy.world.ap.tidepool.test"
		displaced = "u-foo.lemmy.world.ap.tidepool.test"
	)
	seed := func(t *testing.T) *renameHarness {
		h := newRenameHarness(t)
		h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", held, "foo")
		return h
	}
	t.Run("renames the person to u- and releases the label", func(t *testing.T) {
		h := seed(t)
		require.NoError(t, h.runner.DisplacePerson(t.Context(), barePersonFoo, held))
		assertFinalizedRename(t, h, barePersonFoo, held, displaced)
		_, claimed := h.claim(t, held)
		require.False(t, claimed, "the displaced label must be free for the group")
		requests, _ := h.plc.snapshot()
		posts := plcRequestsFor(requests, http.MethodPost, "/"+barePersonFoo)
		require.Len(t, posts, 1)
		require.Equal(t, []any{"at://" + displaced}, posts[0].Body["alsoKnownAs"])

		// The person no longer holds the label: a second call is a no-op.
		require.NoError(t, h.runner.DisplacePerson(t.Context(), barePersonFoo, held))
		again, _ := h.plc.snapshot()
		require.Len(t, again, len(requests))
		assertFinalizedRename(t, h, barePersonFoo, held, displaced)
	})
	t.Run("reuses a stored pending handle", func(t *testing.T) {
		h := seed(t)
		require.NoError(t, h.actors.SetPendingHandle(t.Context(), barePersonFoo, "u-foo-2.lemmy.world.ap.tidepool.test"))
		require.NoError(t, h.runner.DisplacePerson(t.Context(), barePersonFoo, held))
		assertFinalizedRename(t, h, barePersonFoo, held, "u-foo-2.lemmy.world.ap.tidepool.test")
		requests, _ := h.plc.snapshot()
		posts := plcRequestsFor(requests, http.MethodPost, "/"+barePersonFoo)
		require.Len(t, posts, 1)
		require.Equal(t, []any{"at://u-foo-2.lemmy.world.ap.tidepool.test"}, posts[0].Body["alsoKnownAs"])
	})
	for _, tc := range []struct {
		name     string
		setup    func(t *testing.T, h *renameHarness)
		wantCode string
		posts    int
	}{
		{
			name: "PLC rejects the update",
			setup: func(t *testing.T, h *renameHarness) {
				h.plc.postStatuses = map[string]int{"/" + barePersonFoo: http.StatusBadRequest}
				h.plc.postBodies = map[string]string{"/" + barePersonFoo: `{"message":"Invalid signature"}`}
			},
			wantCode: "plc_rejected", posts: 1,
		},
		{
			name: "PLC head is not controlled",
			setup: func(t *testing.T, h *renameHarness) {
				foreign, err := atcrypto.GeneratePrivateKeyK256()
				require.NoError(t, err)
				public, err := foreign.PublicKey()
				require.NoError(t, err)
				h.plc.heads = map[string][]map[string]any{"/" + barePersonFoo: {
					signedHead(t, foreign, h.plc.last, map[string]any{"rotationKeys": []any{public.DIDKey()}}),
				}}
			},
			wantCode: "plc_not_controlled",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := seed(t)
			tc.setup(t, h)
			require.Error(t, h.runner.DisplacePerson(t.Context(), barePersonFoo, held))
			code, _ := migrationFailure(t, h, barePersonFoo)
			require.Equal(t, sql.NullString{String: tc.wantCode, Valid: true}, code)
			require.Equal(t, held, h.row(t, barePersonFoo).Handle)
			requests, _ := h.plc.snapshot()
			require.Len(t, plcRequestsFor(requests, http.MethodPost, "/"+barePersonFoo), tc.posts)
		})
	}
}

func TestCommunityBareRollback_RestoresGroupsThenPersons(t *testing.T) {
	const (
		mintedGroup     = "did:plc:baremintedgroup"
		mintedDisplaced = "did:plc:baremintedperson"
	)
	h := newRenameHarness(t)
	h.insertRenamedActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo",
		"foo.lemmy.world.ap.tidepool.test", "c-foo.lemmy.world.ap.tidepool.test", "foo")
	h.insertRenamedActor(t, store.ActorTypeGroup, bareGroupBar, "https://lemmy.world/c/bar",
		"bar.lemmy.world.ap.tidepool.test", "c-bar.lemmy.world.ap.tidepool.test", "bar")
	h.insertRenamedActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo",
		"u-foo.lemmy.world.ap.tidepool.test", "foo.lemmy.world.ap.tidepool.test", "foo")
	// Displaced to a suffixed label.
	h.insertRenamedActor(t, store.ActorTypePerson, barePersonBar, "https://lemmy.world/u/bar",
		"u-bar-2.lemmy.world.ap.tidepool.test", "bar.lemmy.world.ap.tidepool.test", "bar")
	// Displaced at mint: the group was minted bare and has no previous handle.
	h.insertActor(t, store.ActorTypeGroup, mintedGroup, "https://lemmy.world/c/baz", "baz.lemmy.world.ap.tidepool.test", "baz")
	h.insertRenamedActor(t, store.ActorTypePerson, mintedDisplaced, "https://lemmy.world/u/baz",
		"u-baz.lemmy.world.ap.tidepool.test", "baz.lemmy.world.ap.tidepool.test", "baz")
	untouched := map[string]renameRow{mintedGroup: h.row(t, mintedGroup), mintedDisplaced: h.row(t, mintedDisplaced)}
	router, _ := migrationRouter(t, h, t.Context())
	require.Equal(t, communityBareProgress{RollbackRemaining: 4},
		readCommunityBareProgress(t, migrationGetRequest(router, true, t.Context())))

	require.NoError(t, h.runner.CommunityBareRollback(t.Context(), nil))

	for _, restored := range []struct{ did, want string }{
		{bareGroupFoo, "c-foo.lemmy.world.ap.tidepool.test"},
		{bareGroupBar, "c-bar.lemmy.world.ap.tidepool.test"},
		{barePersonFoo, "foo.lemmy.world.ap.tidepool.test"},
		{barePersonBar, "bar.lemmy.world.ap.tidepool.test"},
	} {
		did, want := restored.did, restored.want
		row := h.row(t, did)
		require.Equal(t, want, row.Handle, did)
		require.Empty(t, row.PendingHandle, did)
		require.Equal(t, []string{want}, h.identityHandles(t, did), did)
	}
	for did, before := range untouched {
		require.Equal(t, before, h.row(t, did), did)
		code, _ := migrationFailure(t, h, did)
		require.Equal(t, sql.NullString{}, code, "%s: a mint-displaced pair is not a rollback candidate and records no failure", did)
	}
	// The reverted pairs are forward candidates again; nothing is left to roll back.
	require.Equal(t, communityBareProgress{PersonsRemaining: 2, GroupsRemaining: 2},
		readCommunityBareProgress(t, migrationGetRequest(router, true, t.Context())))
	requests, hookErrors := h.plc.snapshot()
	require.Empty(t, hookErrors)
	requireNoPLC(t, requests, mintedGroup, mintedDisplaced)
	requirePostsInOrder(t, requests, []string{bareGroupFoo, bareGroupBar}, []string{barePersonFoo, barePersonBar})
}

func TestCommunityBareRollback_FinishesInterruptedRenames(t *testing.T) {
	t.Run("forward group rename in flight is reverted and abandoned", func(t *testing.T) {
		h := newRenameHarness(t)
		h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "c-foo.lemmy.world.ap.tidepool.test", "foo")
		require.NoError(t, h.actors.SetPendingHandle(t.Context(), bareGroupFoo, "foo.lemmy.world.ap.tidepool.test"))

		require.NoError(t, h.runner.CommunityBareRollback(t.Context(), nil))

		row := h.row(t, bareGroupFoo)
		require.Equal(t, "c-foo.lemmy.world.ap.tidepool.test", row.Handle)
		require.Empty(t, row.PendingHandle)
		_, claimed := h.claim(t, "foo.lemmy.world.ap.tidepool.test")
		require.False(t, claimed)
		requests, _ := h.plc.snapshot()
		posts := plcRequestsFor(requests, http.MethodPost, "/"+bareGroupFoo)
		require.Len(t, posts, 1)
		require.Equal(t, []any{"at://c-foo.lemmy.world.ap.tidepool.test"}, posts[0].Body["alsoKnownAs"])
	})
	t.Run("person rollback in flight finishes", func(t *testing.T) {
		h := newRenameHarness(t)
		h.insertRenamedActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo",
			"c-foo.lemmy.world.ap.tidepool.test", "foo.lemmy.world.ap.tidepool.test", "foo")
		h.insertRenamedActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo",
			"u-foo.lemmy.world.ap.tidepool.test", "foo.lemmy.world.ap.tidepool.test", "foo")
		require.NoError(t, h.actors.SetPendingHandle(t.Context(), barePersonFoo, "foo.lemmy.world.ap.tidepool.test"))

		require.NoError(t, h.runner.CommunityBareRollback(t.Context(), nil))

		row := h.row(t, barePersonFoo)
		require.Equal(t, "foo.lemmy.world.ap.tidepool.test", row.Handle)
		require.Empty(t, row.PendingHandle)
		require.Equal(t, []string{"foo.lemmy.world.ap.tidepool.test"}, h.identityHandles(t, barePersonFoo))
		require.Equal(t, "c-foo.lemmy.world.ap.tidepool.test", h.row(t, bareGroupFoo).Handle)
	})
}

func TestCommunityBareRollback_TwiceRenamedPersonIsScopedToCommunityBare(t *testing.T) {
	h := newRenameHarness(t)
	// old format → foo (forward run) → u-foo (community-bare): previous_handle keeps foo only.
	h.insertRenamedActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo",
		"u-foo.lemmy.world.ap.tidepool.test", "foo.lemmy.world.ap.tidepool.test", "foo")
	h.insertRenamedActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo",
		"foo.lemmy.world.ap.tidepool.test", "c-foo.lemmy.world.ap.tidepool.test", "foo")
	before := map[string]renameRow{barePersonFoo: h.row(t, barePersonFoo), bareGroupFoo: h.row(t, bareGroupFoo)}

	require.NoError(t, h.runner.Rollback(t.Context(), nil))
	for did, row := range before {
		require.Equal(t, row, h.row(t, did), "legacy rollback must leave community-bare renames alone")
	}
	requests, _ := h.plc.snapshot()
	require.Empty(t, requests)

	require.NoError(t, h.runner.CommunityBareRollback(t.Context(), nil))
	require.Equal(t, "c-foo.lemmy.world.ap.tidepool.test", h.row(t, bareGroupFoo).Handle)
	require.Equal(t, "foo.lemmy.world.ap.tidepool.test", h.row(t, barePersonFoo).Handle)
	require.Equal(t, []string{"foo.lemmy.world.ap.tidepool.test"}, h.identityHandles(t, barePersonFoo))
}

// blockedBareLabel is a person holding or claiming group foo's bare label in
// a way the run must not displace, or cannot displace.
type blockedBareLabel struct {
	name string
	// seed adds the person holding or claiming foo.
	seed func(t *testing.T, h *renameHarness)
	// dids limits the run, nil for a full run.
	dids []string
	// wantMessage is the group's handle_migration_message; empty means any
	// non-empty message.
	wantMessage string
	// wantPersonCode is the person's handle_migration_error after the run.
	wantPersonCode sql.NullString
	// personPosts is the number of PLC POSTs for the person.
	personPosts int
}

func blockedBareLabelCases() []blockedBareLabel {
	rejectPerson := func(h *renameHarness) {
		h.plc.postStatuses = map[string]int{"/" + barePersonFoo: http.StatusBadRequest}
		h.plc.postBodies = map[string]string{"/" + barePersonFoo: `{"message":"Invalid signature"}`}
	}
	return []blockedBareLabel{
		{
			name: "deleted person holds the bare label",
			seed: func(t *testing.T, h *renameHarness) {
				person := h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", "foo.lemmy.world.ap.tidepool.test", "foo")
				require.NoError(t, h.actors.SetConsentState(t.Context(), person.APActorID, store.ConsentStateDeleted))
			},
			wantMessage: "bare handle is held by a deleted person",
		},
		{
			name: "person holds the bare label only as the pending handle of a stuck legacy rename",
			seed: func(t *testing.T, h *renameHarness) {
				h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", "foo-2.lemmy-world.tidepool.test", "foo")
				require.NoError(t, h.actors.SetPendingHandle(t.Context(), barePersonFoo, "foo.lemmy.world.ap.tidepool.test"))
			},
		},
		{
			name: "person holding the bare label has another rename pending",
			seed: func(t *testing.T, h *renameHarness) {
				h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", "foo.lemmy.world.ap.tidepool.test", "foo")
				require.NoError(t, h.actors.SetPendingHandle(t.Context(), barePersonFoo, "zed.lemmy.world.ap.tidepool.test"))
			},
		},
		{
			name: "PLC rejects the person's displacement in phase one",
			seed: func(t *testing.T, h *renameHarness) {
				h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", "foo.lemmy.world.ap.tidepool.test", "foo")
				rejectPerson(h)
			},
			wantPersonCode: sql.NullString{String: "plc_rejected", Valid: true},
			personPosts:    1,
		},
		{
			name: "PLC rejects the person's displacement in phase two of a DID-limited run",
			seed: func(t *testing.T, h *renameHarness) {
				h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", "foo.lemmy.world.ap.tidepool.test", "foo")
				rejectPerson(h)
			},
			dids:           []string{bareGroupFoo},
			wantPersonCode: sql.NullString{String: "plc_rejected", Valid: true},
			personPosts:    1,
		},
	}
}

// A community whose bare label is held by a person the run must not or
// cannot displace keeps c-L and records handle_invalid with a message; a
// person whose displacement already failed is not sent a second PLC write.
func TestCommunityBare_BlockedBareLabelIsRecordedOnTheGroup(t *testing.T) {
	for _, tc := range blockedBareLabelCases() {
		t.Run(tc.name, func(t *testing.T) {
			h := newRenameHarness(t)
			h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "c-foo.lemmy.world.ap.tidepool.test", "foo")
			tc.seed(t, h)
			person := h.row(t, barePersonFoo)

			require.NoError(t, h.runner.CommunityBare(t.Context(), tc.dids))

			code, message := migrationFailure(t, h, bareGroupFoo)
			require.Equal(t, sql.NullString{String: "handle_invalid", Valid: true}, code)
			if tc.wantMessage != "" {
				require.Equal(t, sql.NullString{String: tc.wantMessage, Valid: true}, message)
			} else {
				require.True(t, message.Valid && message.String != "", "the group needs a message, got %+v", message)
			}
			group := h.row(t, bareGroupFoo)
			require.Equal(t, "c-foo.lemmy.world.ap.tidepool.test", group.Handle)
			require.Empty(t, group.PendingHandle)
			require.Empty(t, h.identityHandles(t, bareGroupFoo))
			personCode, _ := migrationFailure(t, h, barePersonFoo)
			require.Equal(t, tc.wantPersonCode, personCode)
			require.Equal(t, person, h.row(t, barePersonFoo), "the person keeps its handles")
			requests, _ := h.plc.snapshot()
			requireNoPLC(t, requests, bareGroupFoo)
			require.Len(t, plcRequestsFor(requests, http.MethodPost, "/"+barePersonFoo), tc.personPosts)
		})
	}
}

// The legacy forward run builds a group's target with the mint label rules:
// a bare label held by a deleted person, or only as a person's pending
// handle, is an ordinary collision and the group takes a suffix.
func TestRunner_LegacyForwardGroupWithBlockedBareLabelTakesSuffix(t *testing.T) {
	for _, tc := range blockedBareLabelCases()[:2] {
		t.Run(tc.name, func(t *testing.T) {
			h := newRenameHarness(t)
			h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "foo.lemmy-world.tidepool.test", "foo")
			tc.seed(t, h)
			person := h.row(t, barePersonFoo)

			require.NoError(t, h.runner.Run(t.Context(), []string{bareGroupFoo}))

			assertFinalizedRename(t, h, bareGroupFoo, "foo.lemmy-world.tidepool.test", "foo-2.lemmy.world.ap.tidepool.test")
			require.Equal(t, person, h.row(t, barePersonFoo))
			requests, _ := h.plc.snapshot()
			requireNoPLC(t, requests, barePersonFoo)
		})
	}
}

// A group forward rename whose PLC POST landed before a crash completes on
// the next community-bare run without a second POST.
func TestCommunityBare_ResumesGroupRenameAcceptedBeforeCrash(t *testing.T) {
	h := newRenameHarness(t)
	h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "c-foo.lemmy.world.ap.tidepool.test", "foo")
	require.NoError(t, h.actors.SetPendingHandle(t.Context(), bareGroupFoo, "foo.lemmy.world.ap.tidepool.test"))
	h.plc.heads = map[string][]map[string]any{"/" + bareGroupFoo: {
		signedHead(t, h.rotationKey, h.plc.last, map[string]any{"alsoKnownAs": []any{"at://foo.lemmy.world.ap.tidepool.test"}}),
	}}

	require.NoError(t, h.runner.CommunityBare(t.Context(), nil))

	assertFinalizedRename(t, h, bareGroupFoo, "c-foo.lemmy.world.ap.tidepool.test", "foo.lemmy.world.ap.tidepool.test")
	requests, hookErrors := h.plc.snapshot()
	require.Empty(t, hookErrors)
	require.Empty(t, plcRequestsFor(requests, http.MethodPost, "/"+bareGroupFoo), "an applied head is not POSTed again")
}

// Renames left in flight: the community-bare rollback reverts a forward
// displacement (even one repeated after an earlier rollback), finishes a
// group's reverse rename, and leaves an interrupted legacy rollback alone.
func TestCommunityBareRollback_InFlightRenames(t *testing.T) {
	for _, tc := range []struct {
		name string
		seed func(t *testing.T, h *renameHarness)
		did  string
		// wantHandle is the actor's handle after the rollback; wantPost the
		// alsoKnownAs of its single PLC POST, empty when the actor is untouched.
		wantHandle, wantPost string
		// released is a handle no claim may hold afterwards.
		released string
	}{
		{
			name: "person forward displacement in flight is reverted",
			seed: func(t *testing.T, h *renameHarness) {
				h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "c-foo.lemmy.world.ap.tidepool.test", "foo")
				h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", "foo.lemmy.world.ap.tidepool.test", "foo")
				require.NoError(t, h.actors.SetPendingHandle(t.Context(), barePersonFoo, "u-foo.lemmy.world.ap.tidepool.test"))
			},
			did:        barePersonFoo,
			wantHandle: "foo.lemmy.world.ap.tidepool.test",
			wantPost:   "at://foo.lemmy.world.ap.tidepool.test",
			released:   "u-foo.lemmy.world.ap.tidepool.test",
		},
		{
			name: "person displaced again after a rollback is reverted",
			seed: func(t *testing.T, h *renameHarness) {
				// foo → u-foo, rolled back to foo (previous u-foo), then a
				// second run was interrupted with u-foo pending.
				h.insertRenamedActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo",
					"c-foo.lemmy.world.ap.tidepool.test", "foo.lemmy.world.ap.tidepool.test", "foo")
				h.insertRenamedActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo",
					"foo.lemmy.world.ap.tidepool.test", "u-foo.lemmy.world.ap.tidepool.test", "foo")
				require.NoError(t, h.actors.SetPendingHandle(t.Context(), barePersonFoo, "u-foo.lemmy.world.ap.tidepool.test"))
			},
			did:        barePersonFoo,
			wantHandle: "foo.lemmy.world.ap.tidepool.test",
			wantPost:   "at://foo.lemmy.world.ap.tidepool.test",
			released:   "u-foo.lemmy.world.ap.tidepool.test",
		},
		{
			name: "group rollback in flight finishes",
			seed: func(t *testing.T, h *renameHarness) {
				h.insertRenamedActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo",
					"foo.lemmy.world.ap.tidepool.test", "c-foo.lemmy.world.ap.tidepool.test", "foo")
				require.NoError(t, h.actors.SetPendingHandle(t.Context(), bareGroupFoo, "c-foo.lemmy.world.ap.tidepool.test"))
			},
			did:        bareGroupFoo,
			wantHandle: "c-foo.lemmy.world.ap.tidepool.test",
			wantPost:   "at://c-foo.lemmy.world.ap.tidepool.test",
			released:   "foo.lemmy.world.ap.tidepool.test",
		},
		{
			name: "interrupted legacy rollback of a u-c- person is left alone",
			seed: func(t *testing.T, h *renameHarness) {
				h.insertRenamedActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/c_foo",
					"u-c-foo.lemmy.world.ap.tidepool.test", "c-foo.lemmy-world.tidepool.test", "c_foo")
				require.NoError(t, h.actors.SetPendingHandle(t.Context(), barePersonFoo, "c-foo.lemmy-world.tidepool.test"))
			},
			did:        barePersonFoo,
			wantHandle: "u-c-foo.lemmy.world.ap.tidepool.test",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRenameHarness(t)
			tc.seed(t, h)
			before := h.row(t, tc.did)
			router, _ := migrationRouter(t, h, t.Context())
			if tc.wantPost == "" {
				require.Zero(t, readCommunityBareProgress(t, migrationGetRequest(router, true, t.Context())).RollbackRemaining,
					"not a community-bare rollback candidate")
			}

			require.NoError(t, h.runner.CommunityBareRollback(t.Context(), nil))

			row := h.row(t, tc.did)
			require.Equal(t, tc.wantHandle, row.Handle)
			requests, hookErrors := h.plc.snapshot()
			require.Empty(t, hookErrors)
			if tc.wantPost == "" {
				require.Equal(t, before, row)
				requireNoPLC(t, requests, tc.did)
				return
			}
			require.Empty(t, row.PendingHandle)
			posts := plcRequestsFor(requests, http.MethodPost, "/"+tc.did)
			require.Len(t, posts, 1)
			require.Equal(t, []any{tc.wantPost}, posts[0].Body["alsoKnownAs"])
			_, claimed := h.claim(t, tc.released)
			require.False(t, claimed, "%s must be released", tc.released)
		})
	}
}
