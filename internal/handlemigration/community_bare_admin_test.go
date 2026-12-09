package handlemigration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

type communityBareProgress struct {
	PersonsRemaining  int `json:"persons_remaining"`
	GroupsRemaining   int `json:"groups_remaining"`
	RollbackRemaining int `json:"rollback_remaining"`
}

func readCommunityBareProgress(t *testing.T, recorder *httptest.ResponseRecorder) communityBareProgress {
	t.Helper()
	readMigrationProgress(t, recorder)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &fields))
	_, reported := fields["community_bare"]
	require.True(t, reported, "progress lacks community_bare: %s", recorder.Body.String())
	var progress communityBareProgress
	require.NoError(t, json.Unmarshal(fields["community_bare"], &progress))
	return progress
}

// seedCommunityBareClash seeds group foo (c-foo) whose bare label person foo
// holds, and group bar (c-bar) with no clash.
func seedCommunityBareClash(t *testing.T, h *renameHarness) {
	t.Helper()
	h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "c-foo.lemmy.world.ap.tidepool.test", "foo")
	h.insertActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo", "foo.lemmy.world.ap.tidepool.test", "foo")
	h.insertActor(t, store.ActorTypeGroup, bareGroupBar, "https://lemmy.world/c/bar", "c-bar.lemmy.world.ap.tidepool.test", "bar")
}

func handleMigrationRunModes(t *testing.T, h *renameHarness) []string {
	t.Helper()
	rows, err := h.db.QueryContext(t.Context(), `SELECT mode || CASE WHEN finished_at IS NULL THEN ' active' ELSE '' END
		FROM handle_migration_runs ORDER BY id`)
	require.NoError(t, err)
	defer rows.Close()
	var modes []string
	for rows.Next() {
		var mode string
		require.NoError(t, rows.Scan(&mode))
		modes = append(modes, mode)
	}
	require.NoError(t, rows.Err())
	return modes
}

func handleClaimRows(t *testing.T, h *renameHarness) []string {
	t.Helper()
	rows, err := h.db.QueryContext(t.Context(), `SELECT handle || ' ' || actor_id FROM handle_claims ORDER BY handle`)
	require.NoError(t, err)
	defer rows.Close()
	var claims []string
	for rows.Next() {
		var claim string
		require.NoError(t, rows.Scan(&claim))
		claims = append(claims, claim)
	}
	require.NoError(t, rows.Err())
	return claims
}

func TestAdminMigrate_CommunityBareDryRunListsTargetsWithoutWrites(t *testing.T) {
	h := newRenameHarness(t)
	seedCommunityBareClash(t, h)
	dids := []string{bareGroupFoo, barePersonFoo, bareGroupBar}
	before := make(map[string]renameRow, len(dids))
	for _, did := range dids {
		before[did] = h.row(t, did)
	}
	claims := handleClaimRows(t, h)
	router, _ := migrationRouter(t, h, t.Context())

	response := migrationRequest(router, `{"mode":"community-bare","dry_run":true}`, true, t.Context())

	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	var plan struct {
		Persons     []map[string]string `json:"persons"`
		Groups      []map[string]string `json:"groups"`
		PersonCount int                 `json:"person_count"`
		GroupCount  int                 `json:"group_count"`
	}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &plan))
	require.Equal(t, []map[string]string{
		{"did": barePersonFoo, "handle": "foo.lemmy.world.ap.tidepool.test", "target": "u-foo.lemmy.world.ap.tidepool.test"},
	}, plan.Persons)
	require.ElementsMatch(t, []map[string]string{
		{"did": bareGroupFoo, "handle": "c-foo.lemmy.world.ap.tidepool.test", "target": "foo.lemmy.world.ap.tidepool.test", "displaces": barePersonFoo},
		{"did": bareGroupBar, "handle": "c-bar.lemmy.world.ap.tidepool.test", "target": "bar.lemmy.world.ap.tidepool.test"},
	}, plan.Groups)
	require.Equal(t, 1, plan.PersonCount)
	require.Equal(t, 2, plan.GroupCount)

	for _, did := range dids {
		require.Equal(t, before[did], h.row(t, did), did)
		require.Empty(t, h.identityHandles(t, did), did)
	}
	require.Equal(t, claims, handleClaimRows(t, h))
	require.Empty(t, handleMigrationRunModes(t, h))
	requests, _ := h.plc.snapshot()
	require.Empty(t, requests)
}

// The dry run agrees with the run: a group the run would leave at c-L with
// handle_invalid (its bare label held by a person it must not or cannot
// displace) is not listed as a rename.
func TestAdminMigrate_CommunityBareDryRunOmitsBlockedGroups(t *testing.T) {
	for _, tc := range blockedBareLabelCases()[:3] {
		t.Run(tc.name, func(t *testing.T) {
			h := newRenameHarness(t)
			h.insertActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo", "c-foo.lemmy.world.ap.tidepool.test", "foo")
			h.insertActor(t, store.ActorTypeGroup, bareGroupBar, "https://lemmy.world/c/bar", "c-bar.lemmy.world.ap.tidepool.test", "bar")
			tc.seed(t, h)
			router, _ := migrationRouter(t, h, t.Context())

			response := migrationRequest(router, `{"mode":"community-bare","dry_run":true}`, true, t.Context())

			require.Equal(t, http.StatusOK, response.Code, response.Body.String())
			var plan struct {
				Persons     []map[string]string `json:"persons"`
				Groups      []map[string]string `json:"groups"`
				PersonCount int                 `json:"person_count"`
				GroupCount  int                 `json:"group_count"`
			}
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &plan))
			require.Equal(t, []map[string]string{
				{"did": bareGroupBar, "handle": "c-bar.lemmy.world.ap.tidepool.test", "target": "bar.lemmy.world.ap.tidepool.test"},
			}, plan.Groups)
			require.Equal(t, 1, plan.GroupCount)
			require.Empty(t, plan.Persons)
			require.Zero(t, plan.PersonCount)
		})
	}
}

func TestAdminMigrate_CommunityBareRequestModes(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
	}{
		{"community-bare dry run", `{"mode":"community-bare","dry_run":true}`, http.StatusOK},
		{"unknown mode", `{"mode":"bogus"}`, http.StatusBadRequest},
		{"dry run without community-bare", `{"dry_run":true}`, http.StatusBadRequest},
		{"dry run of a legacy rollback", `{"dry_run":true,"rollback":true}`, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRenameHarness(t)
			seedCommunityBareClash(t, h)
			router, _ := migrationRouter(t, h, t.Context())
			response := migrationRequest(router, tc.body, true, t.Context())
			require.Equal(t, tc.status, response.Code, response.Body.String())
			require.Empty(t, handleMigrationRunModes(t, h))
		})
	}
}

func TestAdminMigrate_CommunityBareRunReportsModeAndCounts(t *testing.T) {
	h := newRenameHarness(t)
	seedCommunityBareClash(t, h)
	router, admin := migrationRouter(t, h, t.Context())
	require.Equal(t, communityBareProgress{PersonsRemaining: 1, GroupsRemaining: 2},
		readCommunityBareProgress(t, migrationGetRequest(router, true, t.Context())))
	entered, release := holdAtPLC(t, h, barePersonFoo)

	response := migrationRequest(router, `{"mode":"community-bare"}`, true, t.Context())
	require.Equal(t, http.StatusAccepted, response.Code, response.Body.String())
	awaitPLC(t, entered)
	running := readMigrationProgress(t, migrationGetRequest(router, true, t.Context()))
	require.True(t, running.Running)
	require.NotNil(t, running.Mode)
	require.Equal(t, "community-bare", *running.Mode)
	release()
	waitForAdmin(t, admin)

	require.Equal(t, communityBareProgress{RollbackRemaining: 3},
		readCommunityBareProgress(t, migrationGetRequest(router, true, t.Context())))
	require.Equal(t, "u-foo.lemmy.world.ap.tidepool.test", h.row(t, barePersonFoo).Handle)
	require.Equal(t, "foo.lemmy.world.ap.tidepool.test", h.row(t, bareGroupFoo).Handle)
	require.Equal(t, "bar.lemmy.world.ap.tidepool.test", h.row(t, bareGroupBar).Handle)
	require.Equal(t, []string{"community-bare"}, handleMigrationRunModes(t, h))
}

func TestAdminMigrate_CommunityBareRollbackRunsRollbackMode(t *testing.T) {
	h := newRenameHarness(t)
	h.insertRenamedActor(t, store.ActorTypeGroup, bareGroupFoo, "https://lemmy.world/c/foo",
		"foo.lemmy.world.ap.tidepool.test", "c-foo.lemmy.world.ap.tidepool.test", "foo")
	h.insertRenamedActor(t, store.ActorTypePerson, barePersonFoo, "https://lemmy.world/u/foo",
		"u-foo.lemmy.world.ap.tidepool.test", "foo.lemmy.world.ap.tidepool.test", "foo")
	router, admin := migrationRouter(t, h, t.Context())

	response := migrationRequest(router, `{"mode":"community-bare","rollback":true}`, true, t.Context())
	require.Equal(t, http.StatusAccepted, response.Code, response.Body.String())
	waitForAdmin(t, admin)

	require.Equal(t, []string{"community-bare-rollback"}, handleMigrationRunModes(t, h))
	require.Equal(t, "c-foo.lemmy.world.ap.tidepool.test", h.row(t, bareGroupFoo).Handle)
	require.Equal(t, "foo.lemmy.world.ap.tidepool.test", h.row(t, barePersonFoo).Handle)
}

func TestAdminMigrate_InterruptedCommunityBareRunResumesAtBoot(t *testing.T) {
	h := newRenameHarness(t)
	seedCommunityBareClash(t, h)
	base, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := cancelAtPLC(t, h, barePersonFoo, cancel)
	router, admin := migrationRouter(t, h, base)
	response := migrationRequest(router, `{"mode":"community-bare"}`, true, t.Context())
	require.Equal(t, http.StatusAccepted, response.Code, response.Body.String())
	awaitPLC(t, entered)
	waitForAdmin(t, admin)
	require.Equal(t, []string{"community-bare active"}, handleMigrationRunModes(t, h))
	require.Equal(t, "c-foo.lemmy.world.ap.tidepool.test", h.row(t, bareGroupFoo).Handle)
	clearPLCHook(h)

	_, resumed := bootMigration(t, h, t.Context())
	waitForAdmin(t, resumed)

	assertFinalizedRename(t, h, barePersonFoo, "foo.lemmy.world.ap.tidepool.test", "u-foo.lemmy.world.ap.tidepool.test")
	assertFinalizedRename(t, h, bareGroupFoo, "c-foo.lemmy.world.ap.tidepool.test", "foo.lemmy.world.ap.tidepool.test")
	assertFinalizedRename(t, h, bareGroupBar, "c-bar.lemmy.world.ap.tidepool.test", "bar.lemmy.world.ap.tidepool.test")
	require.Equal(t, []string{"community-bare"}, handleMigrationRunModes(t, h))
}
