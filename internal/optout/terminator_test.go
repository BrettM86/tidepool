package optout_test

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"tidepool/internal/optout"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

type stubConfirmer struct{ deleted bool }

func (c *stubConfirmer) AccountStatus(context.Context, string) (bool, error) {
	return c.deleted, nil
}

type failingDeleter struct{}

func (failingDeleter) DeleteRemoteContent(context.Context, string) error {
	return fmt.Errorf("transport: connection refused")
}

// racingPrefs commits the user's own opt-out (source=record, enabled=false)
// once, inside TerminateAccount's read-then-write window: after the read in
// Get, or just before the atomic RecordAccountDeletionRequest.
type racingPrefs struct {
	store.FederationPrefs
	raceDID  string
	injected bool
	t        *testing.T
}

func (p *racingPrefs) injectUserOptOut(ctx context.Context, did string) {
	if did != p.raceDID || p.injected {
		return
	}
	p.injected = true
	_, err := p.Upsert(ctx, store.FederationPref{
		DID: did, Enabled: false, Source: store.FederationPrefSourceRecord,
	})
	require.NoError(p.t, err)
}

func (p *racingPrefs) Get(ctx context.Context, did string) (*store.FederationPref, error) {
	pref, err := p.FederationPrefs.Get(ctx, did)
	p.injectUserOptOut(ctx, did)
	return pref, err
}

func (p *racingPrefs) RecordAccountDeletionRequest(ctx context.Context, did string) error {
	p.injectUserOptOut(ctx, did)
	return p.FederationPrefs.RecordAccountDeletionRequest(ctx, did)
}

func TestTerminateAccount_RecordsRequestWithoutRepaintingUserOptOut(t *testing.T) {
	const did = "did:plc:terminatorrace"
	tests := []struct {
		name         string
		seed         *store.FederationPref
		race         bool
		wantSource   store.FederationPrefSource
		wantDelete   bool
		thenLiveKeep bool
	}{
		{
			name:         "user opt-out commits during the read-write window",
			race:         true,
			wantSource:   store.FederationPrefSourceRecord,
			wantDelete:   false,
			thenLiveKeep: true,
		},
		{
			name:       "absent row becomes the account request",
			wantSource: store.FederationPrefSourceAccount,
			wantDelete: true,
		},
		{
			name:       "user-sourced enabled=true row becomes the account request",
			seed:       &store.FederationPref{DID: did, Enabled: true, Source: store.FederationPrefSourceRecord},
			wantSource: store.FederationPrefSourceAccount,
			wantDelete: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			database := testutil.DB(t)
			testutil.Truncate(t, database, "federation_prefs")
			realPrefs := store.NewFederationPrefs(database)
			if tt.seed != nil {
				_, err := realPrefs.Upsert(ctx, *tt.seed)
				require.NoError(t, err)
			}
			prefs := &racingPrefs{FederationPrefs: realPrefs, t: t}
			if tt.race {
				prefs.raceDID = did
			}
			confirmer := &stubConfirmer{deleted: true}
			terminator, err := optout.NewTerminator(optout.Options{
				Confirmer: confirmer,
				Prefs:     prefs,
				Deleter:   failingDeleter{},
				Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			require.NoError(t, err)

			require.Error(t, terminator.TerminateAccount(ctx, did))
			got := readPref(t, database, did)
			require.Equal(t, tt.wantSource, got.Source)
			require.False(t, got.Enabled)
			require.Equal(t, tt.wantDelete, got.DeleteRemote)

			if tt.thenLiveKeep {
				confirmer.deleted = false
				require.NoError(t, terminator.TerminateAccount(ctx, did))
				got = readPref(t, database, did)
				require.Equal(t, store.FederationPrefSourceRecord, got.Source)
				require.False(t, got.Enabled)
			}
		})
	}
}

func readPref(t *testing.T, database *sql.DB, did string) *store.FederationPref {
	t.Helper()
	pref, err := store.NewFederationPrefs(database).Get(context.Background(), did)
	require.NoError(t, err, "read the federation preference for %s", did)
	return pref
}
