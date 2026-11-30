package ap

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Fixture provenance: every file under testdata/piefed-1.8.8/ is hand-derived
// from PieFed v1.8.8 (c30e4e5) serializers; MANIFEST.md in that directory
// cites the upstream file:line for each. These tests pin parse tolerance and
// only the fields the PieFed conformance rows rely on (PRD §1.4).

const piefedFixtureDir = "piefed-1.8.8"

func parsePiefedFixture(t *testing.T, name string) *Object {
	t.Helper()
	return parseFixture(t, filepath.Join(piefedFixtureDir, name))
}

// announcedActivity unwraps Announce{Create or Block} to the activity the
// community announced.
func announcedActivity(t *testing.T, announce *Object) *Object {
	t.Helper()
	require.Equal(t, TypeAnnounce, announce.Type)
	require.NotNil(t, announce.Object, "the Announce carries its activity inline")
	return announce.Object
}

// Every PieFed fixture must parse; the tests below check the fields each one
// is relied on for.
func TestPiefedFixturesParse(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("testdata", piefedFixtureDir, "*.json"))
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		name := filepath.Base(path)
		if isPeerAPIResponse(name) {
			continue
		}
		t.Run(name, func(t *testing.T) {
			parsePiefedFixture(t, name)
		})
	}
}

// models.py:2592-2604 sends the flair as lemmy:CommunityTag (display_name, no
// href or name) and the hashtag as Hashtag; pages.py:171-174 adds the Mention.
func TestPiefedAnnouncedPageTags(t *testing.T) {
	create := announcedActivity(t, parsePiefedFixture(t, "in_announce_create_page_tags.json"))
	require.Equal(t, TypeCreate, create.Type)
	page := create.Object
	require.NotNil(t, page)

	assert.Equal(t, Tags{
		{Type: "lemmy:CommunityTag"},
		{Type: "Hashtag", Href: "https://piefed.test/tag/tides", Name: "#tides"},
		{Type: "Mention", Href: "https://piefed.test/u/bob", Name: "@bob@piefed.test"},
	}, page.Tag)
}

// routes.py:503 sends sensitive for an nsfw/nsfl community and :511 sends
// postingRestrictedToMods; lemmy:tagsForPosts (:528) and postUrlType (:530)
// are extra keys that must not fail the parse.
func TestPiefedGroupActor(t *testing.T) {
	group := parsePiefedFixture(t, "actor_group.json")

	assert.Equal(t, TypeGroup, group.Type)
	assert.Equal(t, "https://piefed.test/c/tidetest", group.ID)
	require.NotNil(t, group.Sensitive, "PieFed always sends sensitive on a Group")
	assert.True(t, *group.Sensitive)
	require.NotNil(t, group.PostingRestrictedToMods, "PieFed always sends postingRestrictedToMods on a Group")
	assert.True(t, *group.PostingRestrictedToMods)
	require.NotNil(t, group.Source)
	assert.Equal(t, "text/markdown", group.Source.MediaType)
}

// pages.py:176 sends the post body as a text/markdown source on every Page.
func TestPiefedAnnouncedLinkPage(t *testing.T) {
	create := announcedActivity(t, parsePiefedFixture(t, "in_announce_create_page_link.json"))
	require.Equal(t, TypeCreate, create.Type)
	page := create.Object
	require.NotNil(t, page)

	assert.Equal(t, TypePage, page.Type)
	assert.Equal(t, "https://piefed.test/post/42", page.ID)
	require.NotNil(t, page.Source)
	assert.Equal(t, "text/markdown", page.Source.MediaType)
	assert.Equal(t, "Read **this** article.", page.Source.Content)
}

// pages.py:180-181 sends an image post's attachment as {type: Image, url,
// name} with the alt text in name.
func TestPiefedAnnouncedImagePageAttachmentName(t *testing.T) {
	create := announcedActivity(t, parsePiefedFixture(t, "in_announce_create_page_image.json"))
	require.Equal(t, TypeCreate, create.Type)
	page := create.Object
	require.NotNil(t, page)

	assert.Equal(t, TypePage, page.Type)
	require.NotNil(t, page.Source)
	assert.Equal(t, "text/markdown", page.Source.MediaType)
	require.Len(t, page.Attach, 1)
	assert.Equal(t, "Image", page.Attach[0].Type)
	assert.Equal(t, "https://fixtures.test/tidepool-dawn.png", page.Attach[0].URL)
	assert.Equal(t, "Rock pools at low tide under an orange sky", page.Attach[0].Name)
}

// notes.py:162 sends the comment body as a text/markdown source.
func TestPiefedAnnouncedNote(t *testing.T) {
	create := announcedActivity(t, parsePiefedFixture(t, "in_announce_create_note.json"))
	require.Equal(t, TypeCreate, create.Type)
	note := create.Object
	require.NotNil(t, note)

	assert.Equal(t, TypeNote, note.Type)
	assert.Equal(t, "https://piefed.test/comment/7", note.ID)
	require.NotNil(t, note.InReplyTo)
	assert.Equal(t, "https://piefed.test/post/42", note.InReplyTo.ID)
	require.NotNil(t, note.Source)
	assert.Equal(t, "text/markdown", note.Source.MediaType)
}

// blocks.py:125-126 sends the ban expiry under both endTime and expires.
func TestPiefedAnnouncedBlockBothExpirySpellings(t *testing.T) {
	block := announcedActivity(t, parsePiefedFixture(t, "in_announce_block_person_both_expiry.json"))
	require.Equal(t, TypeBlock, block.Type)

	want := time.Date(2036, time.December, 1, 0, 0, 0, 0, time.UTC)
	require.NotNil(t, block.EndTime, "endTime must be read")
	assert.True(t, block.EndTime.Valid)
	assert.True(t, want.Equal(block.EndTime.Time), "endTime = %s", block.EndTime.Time)
	require.NotNil(t, block.Expires, "expires must be read")
	assert.True(t, block.Expires.Valid)
	assert.True(t, want.Equal(block.Expires.Time), "expires = %s", block.Expires.Time)

	expiry := block.BanExpiry()
	require.NotNil(t, expiry)
	assert.True(t, expiry.OK())
	assert.True(t, want.Equal(expiry.Time), "BanExpiry = %s", expiry.Time)

	require.NotNil(t, block.RemoveData)
	assert.False(t, *block.RemoveData)
	assert.Equal(t, "Repeated spam", block.Summary)
}

// The web ban form's ban_until is a date (app/community/forms.py:201,
// community/routes.py:1674-1675), so ap_datetime sends "2036-12-01+00:00".
// apTimeLayouts reads the date-plus-offset spelling as midnight at that
// offset, so both spellings and BanExpiry are the real 2036-12-01 expiry.
// Gap piefed-web-ban-date-only-expiry-unparsed, fixed in chunk 29.
func TestPiefedAnnouncedBlockDateOnlyExpiryParsed(t *testing.T) {
	block := announcedActivity(t, parsePiefedFixture(t, "in_announce_block_person_date_only_expiry.json"))
	require.Equal(t, TypeBlock, block.Type)
	want := time.Date(2036, 12, 1, 0, 0, 0, 0, time.UTC)

	require.NotNil(t, block.EndTime, "endTime is present")
	assert.True(t, block.EndTime.Valid, "endTime %q must parse", "2036-12-01+00:00")
	assert.True(t, want.Equal(block.EndTime.Time), "endTime = %s", block.EndTime.Time)
	require.NotNil(t, block.Expires, "expires is present")
	assert.True(t, block.Expires.Valid, "expires %q must parse", "2036-12-01+00:00")
	assert.True(t, want.Equal(block.Expires.Time), "expires = %s", block.Expires.Time)
	expiry := block.BanExpiry()
	require.NotNil(t, expiry)
	assert.True(t, expiry.Valid)
	assert.True(t, want.Equal(expiry.Time), "BanExpiry = %s", expiry.Time)
}

// The date-plus-offset spelling honours a non-zero offset: midnight at +02:00
// is 22:00 UTC the day before.
func TestPiefedDateOnlyTimeHonoursOffset(t *testing.T) {
	var parsed Time
	require.NoError(t, json.Unmarshal([]byte(`"2036-12-01+02:00"`), &parsed))
	assert.True(t, parsed.Valid, "a date-plus-offset timestamp must parse")
	assert.True(t, time.Date(2036, 11, 30, 22, 0, 0, 0, time.UTC).Equal(parsed.Time), "parsed = %s", parsed.Time)
}
