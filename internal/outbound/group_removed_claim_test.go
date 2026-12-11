package outbound

import (
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// Chunk 16 B0: the claim-time exception for a removed Group. While a Group
// is removed (status_removed or label_removed) and neither frozen nor
// deleted, with the switch on, its Group-signed Announce of a moderation
// Delete passes the claim check; nothing else of a removed Group does, and a
// federating Group's work is left to the normal path.
func TestGroupModerationDeleteWhileRemoved(t *testing.T) {
	const (
		groupDID      = "did:plc:gdgroupone000000000000000"
		groupActorID  = "https://coves.social/ap/actor/did:plc:gdgroupone000000000000000"
		servicePerson = "https://coves.social/ap/actor/did:tidepool:moderation"
		pageID        = "https://coves.social/ap/object/did:plc:gdauthor0000000000000000/social.coves.community.postv2/3kpage"
	)
	frozenAt := time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC)
	deletedAt := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)

	type community struct {
		statusRemoved, labelRemoved bool
		frozenAt, deletedAt         *time.Time
		visibility                  string
	}
	state := func(c community) store.FederationState {
		if c.visibility == "" {
			c.visibility = "public"
		}
		return store.FederationState{
			GroupMinted: true,
			Community: &store.HostedCommunity{
				DID:           groupDID,
				ActorID:       groupActorID,
				Name:          "gdgroupone",
				Visibility:    c.visibility,
				StatusRemoved: c.statusRemoved,
				LabelRemoved:  c.labelRemoved,
				FrozenAt:      c.frozenAt,
				DeletedAt:     c.deletedAt,
			},
		}
	}
	announce := func(t *testing.T, innerKind string, inner *ap.Object) *store.OutboundActivity {
		t.Helper()
		payload, err := json.Marshal(&ap.Object{
			Context: json.RawMessage(`"https://www.w3.org/ns/activitystreams"`),
			ID:      "https://coves.social/ap/activity/announce-1",
			Type:    ap.TypeAnnounce,
			Actor:   &ap.Object{ID: groupActorID},
			To:      ap.Audience{"https://www.w3.org/ns/activitystreams#Public"},
			Cc:      ap.Audience{groupActorID + "/followers"},
			Object:  inner,
		})
		require.NoError(t, err)
		return &store.OutboundActivity{
			ActivityID: "https://coves.social/ap/activity/announce-1",
			ActorDID:   groupDID,
			Kind:       ap.TypeAnnounce,
			Payload:    payload,
			InnerKind:  sql.NullString{String: innerKind, Valid: true},
		}
	}
	moderationDelete := &ap.Object{
		ID: "https://coves.social/ap/activity/delete-1", Type: ap.TypeDelete,
		Actor: &ap.Object{ID: servicePerson}, Object: &ap.Object{ID: pageID},
	}
	moderationUndo := &ap.Object{
		ID: "https://coves.social/ap/activity/undo-1", Type: ap.TypeUndo,
		Actor: &ap.Object{ID: servicePerson}, Object: moderationDelete,
	}
	create := &ap.Object{
		ID: "https://coves.social/ap/activity/create-1", Type: ap.TypeCreate,
		Actor:  &ap.Object{ID: "https://coves.social/ap/actor/did:plc:gdauthor0000000000000000"},
		Object: &ap.Object{ID: pageID, Type: ap.TypePage},
	}

	for _, tc := range []struct {
		name      string
		community community
		innerKind string
		inner     *ap.Object
		switchOff bool
		// mutate edits the claimed activity before the check.
		mutate func(*store.OutboundActivity)
		want   bool
	}{
		{
			name:      "label_removed Group's moderation Delete passes",
			community: community{labelRemoved: true},
			innerKind: store.InnerKindModerationDelete, inner: moderationDelete,
			want: true,
		},
		{
			name:      "status_removed Group's moderation Delete passes",
			community: community{statusRemoved: true},
			innerKind: store.InnerKindModerationDelete, inner: moderationDelete,
			want: true,
		},
		{
			name:      "removed and frozen Group's moderation Delete is cancelled",
			community: community{labelRemoved: true, frozenAt: &frozenAt},
			innerKind: store.InnerKindModerationDelete, inner: moderationDelete,
			want: false,
		},
		{
			name:      "removed and deleted Group's moderation Delete is cancelled",
			community: community{labelRemoved: true, deletedAt: &deletedAt},
			innerKind: store.InnerKindModerationDelete, inner: moderationDelete,
			want: false,
		},
		{
			name:      "removed Group's moderation Undo{Delete} is cancelled",
			community: community{labelRemoved: true},
			innerKind: store.InnerKindModerationUndoDelete, inner: moderationUndo,
			want: false,
		},
		{
			name:      "removed Group's Announce{Create} is cancelled",
			community: community{labelRemoved: true},
			innerKind: ap.TypeCreate, inner: create,
			want: false,
		},
		{
			name:      "federating Group's moderation Delete is left to the normal path",
			community: community{},
			innerKind: store.InnerKindModerationDelete, inner: moderationDelete,
			want: false,
		},
		{
			name:      "removed Group that is not public: moderation Delete is cancelled",
			community: community{labelRemoved: true, visibility: "unlisted"},
			innerKind: store.InnerKindModerationDelete, inner: moderationDelete,
			want: false,
		},
		{
			name:      "an Announce whose actor is not the Group is cancelled",
			community: community{labelRemoved: true},
			innerKind: store.InnerKindModerationDelete, inner: moderationDelete,
			mutate: func(a *store.OutboundActivity) {
				payload, err := json.Marshal(&ap.Object{
					Context: json.RawMessage(`"https://www.w3.org/ns/activitystreams"`),
					ID:      a.ActivityID,
					Type:    ap.TypeAnnounce,
					Actor:   &ap.Object{ID: "https://coves.social/ap/actor/did:plc:gdother0000000000000000"},
					To:      ap.Audience{"https://www.w3.org/ns/activitystreams#Public"},
					Object:  moderationDelete,
				})
				require.NoError(t, err)
				a.Payload = payload
			},
			want: false,
		},
		{
			name:      "an unparseable payload is cancelled",
			community: community{labelRemoved: true},
			innerKind: store.InnerKindModerationDelete, inner: moderationDelete,
			mutate: func(a *store.OutboundActivity) { a.Payload = []byte(`{"type":`) },
			want:   false,
		},
		{
			name:      "a moderation Delete of the Group's own actor is cancelled",
			community: community{labelRemoved: true},
			innerKind: store.InnerKindModerationDelete,
			inner: &ap.Object{
				ID: "https://coves.social/ap/activity/delete-2", Type: ap.TypeDelete,
				Actor: &ap.Object{ID: servicePerson}, Object: &ap.Object{ID: groupActorID},
			},
			want: false,
		},
		{
			// A remote author's account deletion (chunk 21) records its
			// subject; a removed Group owes it to the resume replay.
			name:      "removed Group's account-deletion Delete of a subject is cancelled",
			community: community{labelRemoved: true},
			innerKind: store.InnerKindModerationDelete, inner: moderationDelete,
			mutate: func(a *store.OutboundActivity) {
				a.ObjectATURI = "at://did:plc:remoteauthor000000000001/social.coves.community.postv2/3mpost"
			},
			want: false,
		},
		{
			name:      "switch off, removed Group's moderation Delete is cancelled",
			community: community{labelRemoved: true},
			innerKind: store.InnerKindModerationDelete, inner: moderationDelete,
			switchOff: true,
			want:      false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &Worker{
				nativeCommunityFederation: !tc.switchOff,
				logger:                    slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			activity := announce(t, tc.innerKind, tc.inner)
			if tc.mutate != nil {
				tc.mutate(activity)
			}
			got := w.groupModerationDeleteWhileRemoved(state(tc.community), activity)
			assert.Equal(t, tc.want, got)
		})
	}
}
