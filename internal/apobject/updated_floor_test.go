package apobject

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Lemmy applies an Update only when its `updated` is strictly later than the
// copy it holds, so an edit whose rev time is at or before
// max(record.createdAt, previously delivered updated) is floored to that max
// plus 1 ms, and a chain of floored edits keeps advancing.
func TestSetUpdatedFloorsEditsAfterPreviousDelivery(t *testing.T) {
	const (
		cidA      = "bafyreia"
		cidB      = "bafyreib"
		rev0959   = "3mzake3acc22b" // 2026-11-01T09:59:00Z
		rev095930 = "3mzakextt622b" // 2026-11-01T09:59:30Z
		rev1005   = "3mzakoskms22b" // 2026-11-01T10:05:00Z
	)
	snapshot := func(cid, rev string, edited bool, previousUpdated string) map[string]any {
		snap := map[string]any{
			"cid":    cid,
			"rev":    rev,
			"record": map[string]any{"createdAt": "2026-11-01T10:00:00Z"},
		}
		if edited {
			snap[SnapshotEditedKey] = true
		}
		if previousUpdated != "" {
			snap[SnapshotPreviousUpdatedKey] = previousUpdated
		}
		return snap
	}
	encode := func(t *testing.T, snap map[string]any) []byte {
		raw, err := json.Marshal(snap)
		require.NoError(t, err)
		return raw
	}
	rendered := func(snap map[string]any) any {
		object := map[string]any{}
		SetUpdated(object, snap)
		return object["updated"]
	}

	rows := []struct {
		name string
		got  func(t *testing.T) []any
		want []any
	}{
		{
			name: "chain of floored edits advances by 1 ms each",
			got: func(t *testing.T) []any {
				edit1 := snapshot(cidA, rev0959, true, "")
				previous := PreviousUpdated(encode(t, edit1), cidB, rev095930)
				edit2 := snapshot(cidB, rev095930, true, previous)
				return []any{rendered(edit1), previous, rendered(edit2)}
			},
			want: []any{"2026-11-01T10:00:00.001Z", "2026-11-01T10:00:00.001Z", "2026-11-01T10:00:00.002Z"},
		},
		{
			name: "rev later than createdAt and previousUpdated is used as is",
			got: func(t *testing.T) []any {
				return []any{rendered(snapshot(cidB, rev1005, true, "2026-11-01T10:00:00.001Z"))}
			},
			want: []any{"2026-11-01T10:05:00Z"},
		},
		{
			name: "edit time after createdAt but before previousUpdated is floored past previousUpdated",
			got: func(t *testing.T) []any {
				snap := snapshot(cidB, "not-a-tid", true, "2026-11-01T10:00:00.002Z")
				snap["timeUs"] = float64(1793527200001000) // 2026-11-01T10:00:00.001Z
				return []any{rendered(snap)}
			},
			want: []any{"2026-11-01T10:00:00.003Z"},
		},
		{
			name: "edit time equal to previousUpdated is floored past it",
			got: func(t *testing.T) []any {
				snap := snapshot(cidB, "not-a-tid", true, "2026-11-01T10:00:00.002Z")
				snap["timeUs"] = float64(1793527200002000) // 2026-11-01T10:00:00.002Z
				return []any{rendered(snap)}
			},
			want: []any{"2026-11-01T10:00:00.003Z"},
		},
		{
			name: "redelivery of the same commit keeps prior's previousUpdated",
			got: func(t *testing.T) []any {
				prior := snapshot(cidB, rev095930, true, "2026-11-01T10:00:00.001Z")
				return []any{PreviousUpdated(encode(t, prior), cidB, rev095930)}
			},
			want: []any{"2026-11-01T10:00:00.001Z"},
		},
		{
			name: "same cid under a new rev is an edit and yields prior's rendered updated",
			got: func(t *testing.T) []any {
				prior := snapshot(cidB, rev095930, true, "2026-11-01T10:00:00.001Z")
				return []any{PreviousUpdated(encode(t, prior), cidB, rev1005)}
			},
			want: []any{"2026-11-01T10:00:00.002Z"},
		},
		{
			name: "empty prior and incoming cids under different revs is not a redelivery",
			got: func(t *testing.T) []any {
				prior := snapshot("", rev095930, true, "2026-11-01T10:00:00.005Z")
				return []any{PreviousUpdated(encode(t, prior), "", rev1005)}
			},
			want: []any{"2026-11-01T10:00:00.006Z"},
		},
		{
			name: "non-edited prior carrying previousUpdated (restore create) carries it to the next edit",
			got: func(t *testing.T) []any {
				restore := snapshot(cidB, rev095930, false, "2026-11-01T10:00:00.001Z")
				return []any{PreviousUpdated(encode(t, restore), cidA, rev1005)}
			},
			want: []any{"2026-11-01T10:00:00.001Z"},
		},
		{
			name: "prior create without previousUpdated yields empty",
			got: func(t *testing.T) []any {
				return []any{PreviousUpdated(encode(t, snapshot(cidA, rev0959, false, "")), cidB, rev095930)}
			},
			want: []any{""},
		},
		{
			name: "empty prior yields empty",
			got: func(t *testing.T) []any {
				return []any{PreviousUpdated(nil, cidB, rev095930)}
			},
			want: []any{""},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			assert.Equal(t, row.want, row.got(t))
		})
	}
}
