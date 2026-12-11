package hostedcommunities

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	banSubjectDID   = "did:plc:bannednative00000000001"
	banModeratorDID = "did:plc:moderatornative000000001"
	// banSubjectRKey is lowercase unpadded base32 of SHA-256(banSubjectDID),
	// computed in a shell:
	// printf %s did:plc:bannednative00000000001 | sha256sum | xxd -r -p | base32 -w0 | tr -d = | tr A-Z a-z
	banSubjectRKey = "tgbtpx2f3pgi4wge6uc4so34cejqq5fktllzryqjymgcr33h2cua"
	// banOtherRKey is the same key for did:plc:otheruser000000000000001.
	banOtherRKey = "nsyhupjobqnmkpmur57nmfx2hllzlpgfyvdws7i3bl64wwgv7nbq"
)

func TestBanRecordKey(t *testing.T) {
	assert.Equal(t, banSubjectRKey, BanRecordKey(banSubjectDID))
}

// banRecord is a social.coves.moderation.ban record of banSubjectDID with
// the given fields overriding or (nil value) removing the defaults.
func banRecord(overrides map[string]any) map[string]any {
	record := map[string]any{
		"$type":     "social.coves.moderation.ban",
		"subject":   banSubjectDID,
		"createdAt": "2026-12-01T09:00:00.000Z",
	}
	for key, value := range overrides {
		if value == nil {
			delete(record, key)
			continue
		}
		record[key] = value
	}
	return record
}

func TestParseBanRecord(t *testing.T) {
	expiry := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

	t.Run("expiring ban with a moderator", func(t *testing.T) {
		ban, err := parseBanRecord(banSubjectRKey, banRecord(map[string]any{
			"expiresAt": "2026-12-31T12:00:00.000Z",
			"moderator": banModeratorDID,
			"reason":    "spam",
		}))
		require.NoError(t, err)
		assert.Equal(t, banSubjectDID, ban.SubjectDID)
		assert.Equal(t, banModeratorDID, ban.ModeratorDID)
		require.NotNil(t, ban.ExpiresAt, "an expiresAt is mirrored")
		assert.True(t, expiry.Equal(*ban.ExpiresAt), "expiresAt = %s, want %s", ban.ExpiresAt, expiry)
	})

	t.Run("permanent ban", func(t *testing.T) {
		ban, err := parseBanRecord(banSubjectRKey, banRecord(nil))
		require.NoError(t, err)
		assert.Equal(t, banSubjectDID, ban.SubjectDID)
		assert.Nil(t, ban.ExpiresAt, "no expiresAt is a permanent ban")
		assert.Empty(t, ban.ModeratorDID)
	})

	invalid := []struct {
		name   string
		rkey   string
		record map[string]any
	}{
		{name: "rkey of another subject", rkey: banOtherRKey, record: banRecord(nil)},
		{name: "missing subject", rkey: banSubjectRKey, record: banRecord(map[string]any{"subject": nil})},
		{name: "subject not a DID", rkey: banSubjectRKey, record: banRecord(map[string]any{"subject": "bannednative.example"})},
		{name: "unparsable expiresAt", rkey: banSubjectRKey, record: banRecord(map[string]any{"expiresAt": "next tuesday"})},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseBanRecord(tc.rkey, tc.record)
			assert.Error(t, err, "an invalid ban record is rejected")
		})
	}
}
