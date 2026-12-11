package store

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// ListOutbox lists only subjects whose author may federate, the predicate
// GET /ap/object answers 410 by: an author whose persona is disabled or
// tombstoned, who opted out in federation_prefs, or a remote author whose
// bridged actor withdrew consent (#nobridge), is left out. An author with no
// persona row and no preference is listed.
func TestAnnounceStates_ListOutboxLeavesOutAuthorsWhoMayNotFederate(t *testing.T) {
	db := testDB(t)
	testutil.Truncate(t, db, "group_announce_states", "ap_actors", "federation_prefs", "bridged_actors")
	ctx := t.Context()
	const groupDID = "did:plc:outboxprefgroup00000001"

	authors := []struct {
		did    string
		seed   string
		listed bool
	}{
		{did: "did:plc:outboxauthorfederates01", listed: true},
		{did: "did:plc:outboxauthornopersona1", seed: "none", listed: true},
		{did: "did:plc:outboxauthordisabled01", seed: "disabled"},
		{did: "did:plc:outboxauthortombstone1", seed: "tombstoned"},
		{did: "did:plc:outboxauthoroptedout01", seed: "opted out"},
		{did: "did:plc:outboxremoteconsenting1", seed: "remote ok", listed: true},
		{did: "did:plc:outboxremotenobridge001", seed: "remote nobridge"},
	}
	var want []string
	for i, author := range authors {
		if author.seed != "none" {
			seedPersona(t, db, author.did, "https://coves.social/ap/actor/"+author.did)
		}
		switch author.seed {
		case "disabled":
			_, err := db.ExecContext(ctx, `UPDATE ap_actors SET enabled = false WHERE did = $1`, author.did)
			require.NoError(t, err)
		case "tombstoned":
			_, err := db.ExecContext(ctx, `UPDATE ap_actors SET tombstoned_at = now() WHERE did = $1`, author.did)
			require.NoError(t, err)
		case "remote ok", "remote nobridge":
			consent := "ok"
			if author.seed == "remote nobridge" {
				consent = "nobridge"
			}
			_, err := db.ExecContext(ctx, `
				INSERT INTO bridged_actors (ap_actor_id, actor_type, did, handle, consent_state)
				VALUES ('https://lemmy.test/u/' || $1, 'person', $1, $1 || '.lemmy-test.tidepool.test', $2)`,
				author.did, consent)
			require.NoError(t, err)
		case "opted out":
			_, err := db.ExecContext(ctx,
				`INSERT INTO federation_prefs (did, enabled, source) VALUES ($1, false, 'record')`, author.did)
			require.NoError(t, err)
		}
		subject := "at://" + author.did + "/social.coves.community.postv2/3moutbox0" + string(rune('a'+i))
		item := `{"id":"` + subject + `"}`
		_, err := db.ExecContext(ctx, `
			INSERT INTO group_announce_states (group_did, subject_uri, subject_kind, author_did, acceptance_rkey, state,
			                                   outbox_item, announced_at)
			VALUES ($1, $2, 'post', $3, '3macceptance' || $5::text, 'announced', $4, now() - make_interval(secs => $5::int))`,
			groupDID, subject, author.did, item, i)
		require.NoError(t, err)
		if author.listed {
			want = append(want, subject)
		}
	}

	items, err := NewAnnounceStates(db).ListOutbox(ctx, groupDID, 50)
	require.NoError(t, err)
	var got []string
	for _, item := range items {
		var decoded struct {
			ID string `json:"id"`
		}
		require.NoError(t, json.Unmarshal(item, &decoded))
		got = append(got, decoded.ID)
	}
	assert.Equal(t, want, got)
}
