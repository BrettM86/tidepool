package personas

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// groupFieldKind is the JSON kind a peer needs a Group field to have.
type groupFieldKind string

const (
	kindString groupFieldKind = "string"
	kindObject groupFieldKind = "object"
	kindBool   groupFieldKind = "bool"
	kindArray  groupFieldKind = "array"
)

// groupRequiredField names one field a peer requires to accept a Group actor.
// path is dot-separated for nested fields.
type groupRequiredField struct {
	path string
	kind groupFieldKind
}

// Required fields per peer, read from upstream source (each fixture dir's
// MANIFEST.md names the upstream checkout and commit). Optional fields are
// not listed: only what makes the peer reject or fail on the actor is.
var groupRequiredFields = map[string][]groupRequiredField{
	// Lemmy 1.0.0-beta.3 (`~/Code/lemmy-1.0`, commit dff7956):
	// crates/apub/objects/src/protocol/group.rs:25-73, the non-Option,
	// non-defaulted fields of `Group`: `type` (`kind: GroupType` :27), `id`
	// (:28), `preferredUsername` (`String` :30), `inbox` (`Url` :31),
	// `publicKey` (`PublicKey` :33), `outbox` (`Url` :55). `language` and
	// `tag` are `#[serde(default)]`.
	"lemmy-1.0.0-beta.3": {
		{path: "type", kind: kindString},
		{path: "id", kind: kindString},
		{path: "preferredUsername", kind: kindString},
		{path: "inbox", kind: kindString},
		{path: "publicKey", kind: kindObject},
		{path: "publicKey.publicKeyPem", kind: kindString},
		{path: "outbox", kind: kindString},
	},
	// Mbin 1.11.0 (`~/Code/mbin`, tag v1.11.0): src/Service/ActivityPubManager.php
	// `findActorOrCreate` branches on `type` == 'Group' (:243);
	// `buildHandle` throws without `preferredUsername` (:325-327);
	// `updateMagazine` imports only when `endpoints.sharedInbox` or `inbox` is
	// set (:652), reads `name` unguarded (:683) and `id` for the domain (:701);
	// the key is read from `publicKey.publicKeyPem` (:743-750, and
	// src/Service/ActivityPub/SignatureValidator.php:121 to verify).
	"mbin-1.11.0": {
		{path: "type", kind: kindString},
		{path: "id", kind: kindString},
		{path: "preferredUsername", kind: kindString},
		{path: "name", kind: kindString},
		{path: "inbox", kind: kindString},
		{path: "endpoints.sharedInbox", kind: kindString},
		{path: "publicKey", kind: kindObject},
		{path: "publicKey.publicKeyPem", kind: kindString},
	},
}

// jsonKindAt returns the JSON kind of the value at a dot-separated path, or
// "" when the path is absent or null.
func jsonKindAt(doc map[string]any, path string) groupFieldKind {
	var value any = doc
	for _, part := range strings.Split(path, ".") {
		object, ok := value.(map[string]any)
		if !ok {
			return ""
		}
		value, ok = object[part]
		if !ok {
			return ""
		}
	}
	switch value.(type) {
	case string:
		return kindString
	case map[string]any:
		return kindObject
	case bool:
		return kindBool
	case []any:
		return kindArray
	default:
		return ""
	}
}

// TestBuildGroupDocument_PeerRequiredFields: Tidepool's Group document has
// every field Lemmy 1.0.0-beta.3 and Mbin 1.11.0 require to accept a Group,
// with the JSON kind the peer reads. Each peer's own Group fixture is checked
// against the same table first, so the table is a real oracle.
func TestBuildGroupDocument_PeerRequiredFields(t *testing.T) {
	// Round-tripped without the nil guard, so the oracle checks below run
	// even before the builder exists.
	builtRaw, err := json.Marshal(BuildGroupDocument(GroupDocumentInput{
		Actor: groupTestActor(),
		Community: store.HostedCommunity{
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
			CreatedAt:   time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC),
			UpdatedAt:   time.Date(2026, 11, 2, 12, 30, 0, 0, time.UTC),
		},
	}))
	require.NoError(t, err)
	var built map[string]any
	require.NoError(t, json.Unmarshal(builtRaw, &built))

	for peer, fields := range groupRequiredFields {
		t.Run(peer, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("..", "ap", "testdata", peer, "actor_group.json"))
			require.NoError(t, err)
			var fixture map[string]any
			require.NoError(t, json.Unmarshal(raw, &fixture))

			for _, field := range fields {
				require.Equal(t, field.kind, jsonKindAt(fixture, field.path),
					"oracle: %s's own Group must have %s as %s", peer, field.path, field.kind)
				assert.Equal(t, field.kind, jsonKindAt(built, field.path),
					"%s requires %s as %s", peer, field.path, field.kind)
			}
		})
	}
}
