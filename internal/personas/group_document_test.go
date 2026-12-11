package personas

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

const (
	groupTestCommunityDID = "did:plc:communitytech00000000000"
	groupTestActorID      = "https://coves.social/ap/actor/did:plc:communitytech00000000000"
	groupTestPEM          = "-----BEGIN PUBLIC KEY-----\nGROUPTESTKEY\n-----END PUBLIC KEY-----\n"
)

// asJSONObject renders a built document the way it goes on the wire and reads
// it back, so assertions see JSON kinds rather than Go types.
func asJSONObject(t *testing.T, doc map[string]any) map[string]any {
	t.Helper()
	require.NotNil(t, doc, "the builder must return a document")
	raw, err := json.Marshal(doc)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}

func groupTestActor() store.APActor {
	at := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	return store.APActor{
		DID:              groupTestCommunityDID,
		Kind:             store.ActorTypeGroup,
		ActorID:          groupTestActorID,
		NormalizedOrigin: "coves.social",
		LocalPart:        "tech",
		RSAKeyVersion:    1,
		PublicKeyPEM:     groupTestPEM,
		Enabled:          true,
		CreatedAt:        at,
		UpdatedAt:        time.Date(2026, 11, 2, 12, 30, 0, 0, time.UTC),
	}
}

// TestBuildGroupDocument_R2Fields: the Group document carries every R2 field
// for a sparse community (name falls back to the community name, profile
// fields may be empty) and for a populated one (profile fields carried).
func TestBuildGroupDocument_R2Fields(t *testing.T) {
	created := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	updated := time.Date(2026, 11, 2, 12, 30, 0, 0, time.UTC)
	for _, tc := range []struct {
		name          string
		community     store.HostedCommunity
		wantName      string
		wantSensitive bool
		// wantProfile is false for the sparse case: summary, source, icon and
		// image may then be absent, null or empty.
		wantProfile     bool
		wantDescription string
		wantIcon        string
		wantImage       string
	}{
		{
			name: "sparse",
			community: store.HostedCommunity{
				DID:        groupTestCommunityDID,
				ActorID:    groupTestActorID,
				Name:       "tech",
				Handle:     "c-tech.coves.social",
				Visibility: "public",
				CreatedAt:  created,
				UpdatedAt:  updated,
			},
			wantName: "tech",
		},
		{
			name: "populated",
			community: store.HostedCommunity{
				DID:         groupTestCommunityDID,
				ActorID:     groupTestActorID,
				Name:        "tech",
				Handle:      "c-tech.coves.social",
				DisplayName: "Technology",
				Description: "News and talk about technology.",
				AvatarURL:   "https://coves.social/img/avatar/tech.webp",
				BannerURL:   "https://coves.social/img/banner/tech.jpg",
				Visibility:  "public",
				Sensitive:   true,
				CreatedAt:   created,
				UpdatedAt:   updated,
			},
			wantName:        "Technology",
			wantSensitive:   true,
			wantProfile:     true,
			wantDescription: "News and talk about technology.",
			wantIcon:        "https://coves.social/img/avatar/tech.webp",
			wantImage:       "https://coves.social/img/banner/tech.jpg",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := asJSONObject(t, BuildGroupDocument(GroupDocumentInput{
				Actor:     groupTestActor(),
				Community: tc.community,
			}))

			assert.Equal(t, "https://coves.social/ap/actor/did:plc:communitytech00000000000", doc["id"])
			assert.Equal(t, "Group", doc["type"])
			assert.Equal(t, "tech", doc["preferredUsername"])
			assert.Equal(t, tc.wantName, doc["name"])
			assert.Equal(t, "https://coves.social/ap/inbox", doc["inbox"])
			assert.Equal(t, map[string]any{"sharedInbox": "https://coves.social/ap/inbox"}, doc["endpoints"])
			assert.Equal(t, "https://coves.social/ap/actor/did:plc:communitytech00000000000/outbox", doc["outbox"])
			assert.Equal(t, "https://coves.social/ap/actor/did:plc:communitytech00000000000/followers", doc["followers"])
			assert.Equal(t, "https://coves.social/ap/actor/did:plc:communitytech00000000000/featured", doc["featured"])
			assert.Equal(t, "https://coves.social/ap/actor/did:plc:communitytech00000000000/moderators", doc["attributedTo"],
				"attributedTo is the moderators collection")
			assert.Equal(t, map[string]any{
				"id":           "https://coves.social/ap/actor/did:plc:communitytech00000000000#main-key",
				"owner":        "https://coves.social/ap/actor/did:plc:communitytech00000000000",
				"publicKeyPem": "-----BEGIN PUBLIC KEY-----\nGROUPTESTKEY\n-----END PUBLIC KEY-----\n",
			}, doc["publicKey"])
			assert.Equal(t, tc.wantSensitive, doc["sensitive"])
			assert.Equal(t, false, doc["postingRestrictedToMods"])
			assert.Equal(t, "2026-11-01T10:00:00Z", doc["published"])
			assert.Equal(t, "2026-11-02T12:30:00Z", doc["updated"])

			if !tc.wantProfile {
				for _, key := range []string{"summary", "source", "icon", "image"} {
					assert.Empty(t, doc[key], "a sparse community has no %s to publish", key)
				}
				return
			}
			summary, _ := doc["summary"].(string)
			assert.Contains(t, summary, tc.wantDescription, "summary carries the description")
			assert.Equal(t, map[string]any{
				"content":   tc.wantDescription,
				"mediaType": "text/markdown",
			}, doc["source"])
			assert.Equal(t, map[string]any{"type": "Image", "url": tc.wantIcon}, doc["icon"])
			assert.Equal(t, map[string]any{"type": "Image", "url": tc.wantImage}, doc["image"])
		})
	}
}

// TestBuildModeratorsCollection_OwnerFirstServiceLast: the owner leads even
// when its record key sorts after a moderator's, the service Person closes the
// list, and a member who opted out of federation is left out.
func TestBuildModeratorsCollection_OwnerFirstServiceLast(t *testing.T) {
	const (
		ownerDID     = "did:plc:owner0000000000000000000"
		moderatorDID = "did:plc:moderator00000000000000"
		optedOutDID  = "did:plc:optedout000000000000000"
	)
	recordAt := time.Date(2026, 10, 1, 9, 0, 0, 0, time.UTC)
	roster := []store.HostedCommunityRole{
		{
			CommunityDID:    groupTestCommunityDID,
			MemberDID:       optedOutDID,
			Role:            "moderator",
			RecordURI:       "at://did:plc:communitytech00000000000/social.coves.community.moderator/aaoptedoutkey",
			RecordCreatedAt: recordAt,
		},
		{
			CommunityDID:    groupTestCommunityDID,
			MemberDID:       ownerDID,
			Role:            "owner",
			RecordURI:       "at://did:plc:communitytech00000000000/social.coves.community.moderator/zzownerkey",
			RecordCreatedAt: recordAt,
		},
		{
			CommunityDID:    groupTestCommunityDID,
			MemberDID:       moderatorDID,
			Role:            "moderator",
			RecordURI:       "at://did:plc:communitytech00000000000/social.coves.community.moderator/bbmoderatorkey",
			RecordCreatedAt: recordAt,
		},
	}
	personas := map[string]store.APActor{
		ownerDID: {
			DID: ownerDID, Kind: store.ActorTypePerson, Enabled: true,
			ActorID: "https://coves.social/ap/actor/did:plc:owner0000000000000000000", LocalPart: "owner",
		},
		moderatorDID: {
			DID: moderatorDID, Kind: store.ActorTypePerson, Enabled: true,
			ActorID: "https://coves.social/ap/actor/did:plc:moderator00000000000000", LocalPart: "mod",
		},
		optedOutDID: {
			DID: optedOutDID, Kind: store.ActorTypePerson, Enabled: false,
			ActorID: "https://coves.social/ap/actor/did:plc:optedout000000000000000", LocalPart: "quiet",
		},
	}
	service := store.APActor{
		DID: ModerationPersonDID, Kind: store.ActorTypePerson, Enabled: true,
		ActorID: "https://coves.social/ap/actor/did:tidepool:moderation", LocalPart: "moderation",
	}

	doc := asJSONObject(t, BuildModeratorsCollection(ModeratorsCollectionInput{
		Group:         groupTestActor(),
		Roster:        roster,
		Personas:      personas,
		ServicePerson: service,
	}))

	assert.Equal(t, "OrderedCollection", doc["type"])
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:communitytech00000000000/moderators", doc["id"])
	assert.Equal(t, []any{
		"https://coves.social/ap/actor/did:plc:owner0000000000000000000",
		"https://coves.social/ap/actor/did:plc:moderator00000000000000",
		"https://coves.social/ap/actor/did:tidepool:moderation",
	}, doc["orderedItems"])
}
