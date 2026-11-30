package ingest

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/materialize"
	"tidepool/internal/outbound"
	"tidepool/internal/personas"
	"tidepool/internal/store"
)

// Peer conformance rows for the ingest path (docs/PRD_PEER_INTEROP_TESTS.md
// §1.4). Each row is named "<peer>/<cell>/<case>", builds its own harness and
// drives the real inbox. Fixtures live in internal/ap/testdata/<peer>-<version>/
// with their upstream derivation in that directory's MANIFEST.md. Later peers
// and cells add rows to peerConformanceRows.

// PieFed 1.8.8 ids used by the fixtures in testdata/piefed-1.8.8.
const (
	piefedGroupID  = "https://piefed.test/c/tidetest"
	piefedOutbox   = "https://piefed.test/c/tidetest/outbox"
	piefedAliceID  = "https://piefed.test/u/alice"
	piefedLinkPost = "https://piefed.test/post/42"
	piefedImgPost  = "https://piefed.test/post/43"
)

// PyLova 0.3.0 ids used by the fixtures in testdata/pylova-0.3.0 (see its
// MANIFEST.md). Post ids are PyLova's friendly form with no @domain
// (pylova app/models.py:2369-2380).
const (
	pylovaGroupID  = "https://pylova.test/c/gardening"
	pylovaOutbox   = "https://pylova.test/c/gardening/outbox"
	pylovaAliceID  = "https://pylova.test/u/alice"
	pylovaLinkPost = "https://pylova.test/c/gardening/p/42/slug"
)

// Mbin 1.11.0 ids used by the fixtures in testdata/mbin-1.11.0 (see its
// MANIFEST.md). Actors are /m/<name> and /u/<name> (mbin
// src/Factory/ActivityPub/GroupFactory.php:113-124, PersonFactory.php:98-109);
// entries are /m/<magazine>/t/<id> (EntryPageFactory.php:111-122).
const (
	mbinGroupID     = "https://mbin.test/m/tech"
	mbinSharedInbox = "https://mbin.test/f/inbox"
	mbinAliceID     = "https://mbin.test/u/alice"
	mbinOwnerID     = "https://mbin.test/u/owner"
	mbinNewsbotID   = "https://mbin.test/u/newsbot"
	mbinErinID      = "https://mbin.test/u/erin"
	mbinBobID       = "https://mbin.test/u/bob"
	mbinEntry       = "https://mbin.test/m/tech/t/42"
	mbinServicePost = "https://mbin.test/m/tech/t/44"
	mbinCarolID     = "https://lemmy3.test/u/carol"
	mbinMicroblog   = "https://mbin.test/m/tech/p/43"
	mbinComment     = "https://mbin.test/m/tech/t/42/-/comment/7"
	// carol's comment on /t/42, on her own (third) host.
	mbinThirdHostComment = "https://lemmy3.test/comment/9"
	// mbinActivity is the prefix of the fixtures' activity ids
	// /f/object/{uuid} (config/mbin_routes/activity_pub.yaml:50-54); the
	// MANIFEST numbers them 01-32.
	mbinActivity = "https://mbin.test/f/object/6a1f0c2e-4b7d-4e19-9a3c-0000000000"
)

// mbinBareContentReason is dropBareContent's skip reason for a bare
// Create/Update of content (internal/ingest/handler.go:519-525).
const mbinBareContentReason = "bare delivery of a non-profile object; content is materialized only from its community's Announce"

// peerFixtures is what the shared row bodies need to know about one peer's
// fixture directory: the directory, the ids its fixtures use, and the literal
// titles and ids those fixtures carry.
type peerFixtures struct {
	dir        string // directory under internal/ap/testdata
	host       string // the peer instance's host, the profile's origin
	groupID    string
	groupName  string // the Group's preferredUsername
	outbox     string
	aliceID    string
	mediaPaths []string // mux patterns ("host/path/") that serve the fixtures' images
	// The announced post in announceFixture (in_announce_create_page_link.json
	// when empty).
	announceFixture string
	linkPost        string
	linkTitle       string
	linkAnnounceID  string
	// outbox.json: each post id with its title, and the fixture each post's
	// replies collection IRI serves.
	outboxPosts   map[string]string
	outboxReplies map[string]string
	// The comments the served replies collections carry, which a backfill
	// materializes.
	outboxComments []string
	// outboxFixture is the outbox document the follow-accept walk serves
	// (outbox.json when empty).
	outboxFixture string
	// acceptInnerTo is the "to" the Accept's inner Follow carries: nil for
	// to:null.
	acceptInnerTo any
	// groupUnlabelled is set for a peer whose Group is sensitive:false, so its
	// community profile carries no contentWarnings; otherwise the Group is
	// sensitive:true and the profile is labelled nsfw.
	groupUnlabelled bool
}

var piefedPeer = peerFixtures{
	dir:            "piefed-1.8.8",
	host:           "piefed.test",
	groupID:        piefedGroupID,
	groupName:      "tidetest",
	outbox:         piefedOutbox,
	aliceID:        piefedAliceID,
	mediaPaths:     []string{"piefed.test/static/", "fixtures.test/"},
	linkPost:       piefedLinkPost,
	linkTitle:      "A link post from PieFed",
	linkAnnounceID: "https://piefed.test/activities/announce/Ab3dE6gH9jK2mN5",
	outboxPosts: map[string]string{
		"https://piefed.test/post/44": "First outbox post",
		"https://piefed.test/post/45": "Second outbox post",
	},
	outboxReplies: map[string]string{
		"https://piefed.test/post/44/replies": "collection_post_replies_empty.json",
		"https://piefed.test/post/45/replies": "collection_post_replies_empty.json",
	},
}

var pylovaPeer = peerFixtures{
	dir:            "pylova-0.3.0",
	host:           "pylova.test",
	groupID:        pylovaGroupID,
	groupName:      "gardening",
	outbox:         pylovaOutbox,
	aliceID:        pylovaAliceID,
	mediaPaths:     []string{"pylova.test/static/", "fixtures.test/"},
	linkPost:       pylovaLinkPost,
	linkTitle:      "Slug",
	linkAnnounceID: "https://pylova.test/activities/announce/Pa3dE6gH9jK2mN5",
	outboxPosts: map[string]string{
		"https://pylova.test/c/gardening/p/44/first-outbox-post":  "First outbox post",
		"https://pylova.test/c/gardening/p/45/second-outbox-post": "Second outbox post",
	},
	// Outbox items carry replies as a URL (pylova app/activitypub/util.py:154).
	outboxReplies: map[string]string{
		"https://pylova.test/post/44/replies": "collection_post_replies.json",
		"https://pylova.test/post/45/replies": "collection_post_replies_empty.json",
	},
	outboxComments: []string{"https://pylova.test/comment/10"},
}

// mbinPeer's announced post is the magazine's Announce{Create{Page}} of
// alice's entry /m/tech/t/42 (AnnounceTest__testAnnounceCreateEntry), titled
// "test". Mbin's outbox and backfill rows are not this chunk's.
var mbinPeer = peerFixtures{
	dir:             "mbin-1.11.0",
	host:            "mbin.test",
	groupID:         mbinGroupID,
	groupName:       "tech",
	outbox:          "https://mbin.test/m/tech/outbox",
	aliceID:         mbinAliceID,
	announceFixture: "in_announce_create_entry.json",
	linkPost:        mbinEntry,
	linkTitle:       "test",
	linkAnnounceID:  "https://mbin.test/f/object/6a1f0c2e-4b7d-4e19-9a3c-000000000032",
}

// outboxFixtureName is the outbox document the follow-accept walk serves.
func (p peerFixtures) outboxFixtureName() string {
	if p.outboxFixture != "" {
		return p.outboxFixture
	}
	return "outbox.json"
}

// assertGroupLabels checks the community profile's contentWarnings against
// the peer Group's sensitive flag.
func (p peerFixtures) assertGroupLabels(t *testing.T, profile map[string]any) {
	t.Helper()
	if p.groupUnlabelled {
		assert.NotContains(t, profile, "contentWarnings", "sensitive:false labels nothing")
		return
	}
	assert.Equal(t, []any{"nsfw"}, profile["contentWarnings"], "sensitive:true labels the community nsfw")
}

// fixture loads testdata/<dir>/<file>.
func (p peerFixtures) fixture(t *testing.T, file string) map[string]any {
	t.Helper()
	return loadFixture(t, filepath.Join(p.dir, file))
}

// fixtureBytes reads testdata/<dir>/<file> verbatim.
func (p peerFixtures) fixtureBytes(t *testing.T, file string) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "ap", "testdata", p.dir, file))
	require.NoError(t, err)
	return body
}

type peerConformanceRow struct {
	name string
	run  func(t *testing.T)
}

var peerConformanceRows = []peerConformanceRow{
	{"piefed/communities/group_actor", piefedGroupActor},
	{"piefed/communities/accept_inner_to_null", piefedAcceptInnerToNull},
	{"piefed/communities/follow_reject", piefedFollowReject},
	{"piefed/communities/profile_update", piefedProfileUpdate},
	{"piefed/communities/outbox_backfill", piefedOutboxBackfill},
	{"piefed/communities/accept_during_follow_post", piefedAcceptDuringFollowPost},
	{"piefed/communities/resubscribe_after_lost_undo", piefedResubscribeAfterLostUndo},
	{"piefed/communities/mixed_case_iri", piefedMixedCaseIRI},
	{"piefed/communities/accept_during_follow_post_instance", piefedAcceptDuringFollowPostInstance},
	{"piefed/communities/outbox_backfill_null_author", piefedOutboxBackfillNullAuthor},
	{"piefed/users/person", piefedPerson},
	{"piefed/users/account_delete_still_served", piefedAccountDeleteStillServed},
	{"piefed/users/indexable_false", piefedIndexableFalse},
	{"piefed/users/nobridge_summary", func(t *testing.T) {
		peerOptedOutAuthor(t, piefedPeer, "actor_person_nobridge_summary.json")
	}},
	{"piefed/users/nobot_source", func(t *testing.T) {
		peerOptedOutAuthor(t, piefedPeer, "actor_person_nobot_source.json")
	}},
	{"piefed/protocol/signature_in", piefedSignatureIn},
	{"piefed/posts/link", piefedPostsLink},
	{"piefed/posts/image_alt", piefedPostsImageAlt},
	{"piefed/posts/edit", piefedPostsEdit},
	{"piefed/posts/author_delete_no_summary", piefedPostsAuthorDeleteNoSummary},
	{"piefed/posts/restore/author_undo_delete", piefedPostsRestoreAuthor},
	{"piefed/posts/restore/mod_undo_delete_with_reason", piefedPostsRestoreModerator},
	{"piefed/posts/platform_label", piefedPostsPlatformLabel},
	{"piefed/posts/question_event", piefedPostsQuestionEvent},
	{"piefed/posts/hashtag_flair_parse", piefedPostsHashtagFlairParse},
	{"piefed/comments/note_friendly_parent", piefedCommentsNoteFriendlyParent},
	{"piefed/comments/edit", piefedCommentsEdit},
	{"piefed/posts/gallery_ext", piefedPostsGalleryExt},
	{"piefed/posts/gallery_all_rejected", piefedPostsGalleryAllRejected},
	{"piefed/comments/deleted_placeholder", piefedCommentsDeletedPlaceholder},
	{"piefed/mod/remove_with_reason", piefedModRemoveWithReason},
	{"piefed/mod/remove_reasonless", piefedModRemoveReasonless},
	{"piefed/mod/native_post_removal", piefedModNativePostRemoval},
	{"piefed/mod/unlock_unban", piefedModUnlockUnban},
	{"piefed/mod/comment_lock_subtree", piefedModCommentLockSubtree},
	{"piefed/mod/web_restore_without_summary", piefedModWebRestoreWithoutSummary},
	{"piefed/mod/flag_skip", func(t *testing.T) {
		piefedModUnsupportedAnnounce(t, "in_announce_flag_page.json", "Flag")
	}},
	{"piefed/mod/ban_both_expiry", piefedModBanBothExpiry},
	{"piefed/mod/ban_date_only_expiry", piefedModBanDateOnlyExpiry},
	{"piefed/mod/unban_stale_replay", piefedModUnbanStaleReplay},
	{"piefed/mod/unban_delayed_over_reban", piefedModUnbanDelayedOverReban},
	{"piefed/mod/unban_date_only_expiry", piefedModUnbanDateOnlyExpiry},
	{"piefed/mod/site_ban_via_deletes", piefedModSiteBanViaDeletes},
	{"piefed/mod/move_skip", func(t *testing.T) {
		piefedModUnsupportedAnnounce(t, "in_announce_move_page.json", "Move")
	}},
	{"piefed/mod/featured_skip", func(t *testing.T) {
		piefedModUnsupportedAnnounce(t, "in_announce_add_page_featured.json", "Add")
	}},
	{"piefed/outbound/piefed_application_doc", peerOutboundApplicationDoc},
	{"piefed/votes/announcer_is_signer", piefedVotesAnnouncerIsSigner},
	{"pylova/communities/group_actor", pylovaGroupActor},
	{"pylova/communities/follow_accept", pylovaFollowAccept},
	{"pylova/communities/profile_update", pylovaProfileUpdate},
	{"pylova/communities/outbox_backfill", pylovaOutboxBackfill},
	{"pylova/communities/delete_group", pylovaDeleteGroup},
	{"pylova/communities/duplicate_follow", pylovaDuplicateFollow},
	{"pylova/users/nobridge_summary", func(t *testing.T) {
		peerOptedOutAuthor(t, pylovaPeer, "actor_person_nobridge_summary.json")
	}},
	{"pylova/users/nobot_source", func(t *testing.T) {
		peerOptedOutAuthor(t, pylovaPeer, "actor_person_nobot_source.json")
	}},
	{"pylova/users/account_delete_still_served", pylovaAccountDeleteStillServed},
	{"pylova/users/indexable_false", pylovaIndexableFalse},
	// PyLova's instance discovery is PieFed's: GET the origin with Accept
	// application/activity+json and, for an Application, store inbox (with
	// a /inbox fallback) and outbox read without a guard (pylova
	// app/activitypub/util.py:1783-1805, outbox :1805).
	{"pylova/outbound/pylova_application_doc", peerOutboundApplicationDoc},
	{"pylova/posts/friendly_id_no_domain", pylovaPostsFriendlyIDNoDomain},
	// PyLova's image attachment is {type: Image, url: source_url, name:
	// alt_text} (pylova app/shared/tasks/pages.py:182-183).
	{"pylova/posts/image_alt", func(t *testing.T) {
		peerPostsImageAlt(t, pylovaPeer, pylovaImgPost, "Kale leaves edged with frost at dawn")
	}},
	{"pylova/posts/edit", pylovaPostsEdit},
	// PyLova's author delete: delete_post passes no reason (pylova
	// app/shared/post.py:745-768) and the Delete carries summary only for a
	// reason (app/shared/tasks/deletes.py:157-158). The post goes, its
	// acceptance goes, no removal is recorded.
	{"pylova/posts/author_delete_no_summary", func(t *testing.T) {
		peerPostsAuthorDeleteNoSummary(t, pylovaPeer)
	}},
	{"pylova/posts/restore", pylovaPostsRestore},
	{"pylova/posts/platform_label", pylovaPostsPlatformLabel},
	{"pylova/posts/question_event", pylovaPostsQuestionEvent},
	// PyLova's comment edit: edit_reply -> send_reply(edit=True) sends
	// Announce{Update{Note}} with the same id and an updated stamp (pylova
	// app/shared/tasks/notes.py:68-72, :182-187). The body comes from the
	// markdown source "Mine *too*, every spring." (notes.py:153-181).
	{"pylova/comments/edit", func(t *testing.T) {
		peerCommentsEdit(t, pylovaPeer, pylovaComment, "Mine too.", "Mine too, every spring.")
	}},
	{"pylova/comments/replies_cap", pylovaCommentsRepliesCap},
	{"pylova/mod/native_post_removal", pylovaModNativePostRemoval},
	{"pylova/mod/restore_without_summary", pylovaModRestoreWithoutSummary},
	{"pylova/mod/restore_without_summary_discovered", pylovaModRestoreWithoutSummaryDiscovered},
	{"pylova/mod/author_restore_keeps_removal", pylovaModAuthorRestoreKeepsRemoval},
	{"pylova/mod/native_restore_without_summary", pylovaModNativeRestoreWithoutSummary},
	{"pylova/mod/unlock_unban", pylovaModUnlockUnban},
	// PyLova re-announces a report it received for a local community with
	// is_flag=True (pylova app/activitypub/routes.py:1247-1253, :1812-1847);
	// the inner Flag is app/shared/tasks/flags.py:54-76. Expected; no gap.
	{"pylova/mod/flag_skip", func(t *testing.T) {
		peerModUnsupportedAnnounce(t, pylovaPeer, "in_announce_flag_page.json", "Flag")
	}},
	{"pylova/mod/ban_2100", pylovaModBan2100},
	{"pylova/mod/deleted_served_200", pylovaModDeletedServed200},
	{"pylova/mod/add_remove_skip", pylovaModAddRemoveSkip},
	{"mbin/communities/group_actor", mbinGroupActor},
	{"mbin/communities/follow_accept", mbinFollowAccept},
	{"mbin/communities/empty_outbox", mbinEmptyOutbox},
	{"mbin/communities/bare_update_group", mbinBareUpdateGroup},
	{"mbin/communities/deletion", mbinCommunityDeletion},
	// Mbin's PersonFactory renders the bio into summary and sends no source
	// (mbin src/Factory/ActivityPub/PersonFactory.php:72-77): #nobridge in
	// the summary opts the author out.
	{"mbin/users/nobridge_summary", func(t *testing.T) {
		mbinOptedOutAuthor(t, "actor_person_nobridge_summary.json")
	}},
	{"mbin/users/nobot_source", mbinNobotSource},
	{"mbin/users/deleted_410", mbinDeleted410},
	// Mbin sends discoverable = apDiscoverable and indexable = apIndexable
	// (PersonFactory.php:48-49). Tidepool consults only #nobridge/#nobot, so
	// the author is bridged. P pin (Q2 decided this is intended); gap
	// mbin-indexable-discoverable-ignored.
	{"mbin/users/indexable_false", func(t *testing.T) { peerIndexableFalse(t, mbinPeer) }},
	{"mbin/posts/service_author", mbinPostsServiceAuthor},
	{"mbin/posts/third_party_announce", mbinPostsThirdPartyAnnounce},
	{"mbin/posts/microblog_note", mbinPostsMicroblogNote},
	// Mbin's entries reach us as the magazine's Announce{Create{Page}}; the
	// record's federatedFrom.platform is mbin.test's nodeinfo software name
	// "mbin" (Q5).
	{"mbin/posts/platform_label", func(t *testing.T) { peerPostsPlatformLabel(t, mbinPeer, "mbin") }},
	{"mbin/posts/bare_create_page", mbinPostsBareCreatePage},
	{"mbin/posts/bare_update", mbinPostsBareUpdate},
	{"mbin/comments/bare_create_note", mbinCommentsBareCreateNote},
	{"mbin/materialize/contentmap_lang", mbinMaterializeContentMapLang},
	{"mbin/materialize/comment_contentmap_lang", mbinMaterializeCommentContentMapLang},
	{"mbin/materialize/link_with_image", mbinMaterializeLinkWithImage},
	{"mbin/mod/bare_add_remove_flag_skip", mbinModBareAddRemoveFlagSkip},
	{"mbin/mod/instance_ban", mbinModInstanceBan},
	{"mbin/mod/bare_lock", mbinModBareLock},
	{"mbin/mod/bare_magazine_ban", mbinModBareMagazineBan},
	{"mbin/mod/cross_host_delete", mbinModCrossHostDelete},
	{"mbin/mod/same_host_delete", mbinModSameHostDelete},
	{"mbin/protocol/signature_in", mbinSignatureIn},
	// The bridge-actor halves of the outbound rows mbin/outbound/mbin_https_ids
	// and mbin/outbound/mbin_http_scheme_ids (internal/outbound/
	// conformance_test.go): the bridge's Follow is built and sent by this
	// package's admin subscribe path (follow.go:743-760).
	{"mbin/outbound/mbin_https_ids_bridge_follow", func(t *testing.T) {
		mbinBridgeFollowIDs(t, "https", "https://bridge.test")
	}},
	{"mbin/outbound/mbin_http_scheme_ids_bridge_follow", func(t *testing.T) {
		mbinBridgeFollowIDs(t, "http", "http://bridge.test")
	}},
	{"lemmy10/communities/group", lemmy10Group},
	{"lemmy10/communities/follow_accept", func(t *testing.T) { peerAcceptInnerToNull(t, lemmy10Peer) }},
	{"lemmy10/communities/profile_update", lemmy10ProfileUpdate},
	{"lemmy10/communities/reject_follow", lemmy10RejectFollow},
	{"lemmy10/communities/feed_ignored", lemmy10FeedIgnored},
	{"lemmy10/communities/rebackfill_stable", lemmy10RebackfillStable},
	{"lemmy10/communities/discoverable_false", lemmy10DiscoverableFalse},
	{"lemmy10/communities/unlisted_no_accept", lemmy10UnlistedNoAccept},
	{"lemmy10/users/person", lemmy10Person},
	{"lemmy10/users/delete_person", lemmy10DeletePerson},
	// Lemmy 1.0 sends the bio as summary and source.content, so each fixture
	// carries its tag in both; each row keeps it only in its named field.
	{"lemmy10/users/nobridge_summary", lemmy10UsersNobridgeSummary},
	{"lemmy10/users/nobot_source", lemmy10UsersNobotSource},
	{"lemmy10/posts/create_page", lemmy10PostsCreatePage},
	{"lemmy10/posts/edit", lemmy10PostsEdit},
	{"lemmy10/posts/restore_bare_id", lemmy10PostsRestore},
	{"lemmy10/posts/image_alt", lemmy10PostsImageAlt},
	{"lemmy10/posts/video_event", lemmy10PostsVideoEvent},
	// A post from a Lemmy 1.0 origin is labelled by its nodeinfo software
	// name "lemmy" (Q5).
	{"lemmy10/posts/platform_label", func(t *testing.T) { peerPostsPlatformLabel(t, lemmy10Peer, "lemmy") }},
	{"lemmy10/posts/mixed_platform", lemmy10PostsMixedPlatform},
	{"lemmy10/comments/note", lemmy10CommentsNote},
	{"lemmy10/comments/edit", lemmy10CommentsEdit},
	{"lemmy10/materialize/short_description", lemmy10MaterializeShortDescription},
	{"lemmy10/materialize/short_description_consent", lemmy10MaterializeShortDescriptionConsent},
	{"lemmy10/mod/native_post_removal", lemmy10ModNativePostRemoval},
	{"lemmy10/mod/unlock_unban", lemmy10ModUnlockUnban},
	{"lemmy10/mod/new_types_skip", lemmy10ModNewTypesSkip},
	{"lemmy10/mod/featured_skip", lemmy10ModFeaturedSkip},
	{"lemmy10/mod/block_endtime_only", lemmy10ModBlockEndTimeOnly},
	{"lemmy10/mod/with_replies", lemmy10ModWithReplies},
	{"lemmy10/mod/comment_lock_subtree", lemmy10ModCommentLockSubtree},
	// Lemmy 1.0 dereferences the instance actor of every new domain
	// (fetch_instance_actor_for_object, lemmy-1.0 crates/apub/objects/src/
	// objects/instance.rs:192-212) into Instance, whose inbox and outbox are
	// required fields (objects/src/protocol/instance.rs:26-28). This is the
	// Application-doc half of lemmy10/outbound/lemmy10_wire, owned here
	// because the bridge origin's apex is only served by the ingest router.
	{"lemmy10/outbound/lemmy10_application_doc", peerOutboundApplicationDoc},
	// Mixed-origin threads (conformance_mixed_test.go): the author on
	// another peer than the host community that announces it.
	{"mixed/comments/piefed_author_in_lemmy019", mixedCommentsPiefedAuthorInLemmy019},
	{"mixed/comments/lemmy019_author_in_piefed", mixedCommentsLemmy019AuthorInPiefed},
	{"mixed/comments_votes/pylova_author_in_piefed", mixedCommentsVotesPylovaAuthorInPiefed},
	{"mixed/comments/mbin_author_in_lemmy019", mixedCommentsMbinAuthorInLemmy019},
	{"mixed/comments/mbin_author_in_piefed", mixedCommentsMbinAuthorInPiefed},
	{"mixed/votes/mbin_favourite_in_lemmy019", mixedVotesMbinFavouriteInLemmy019},
	{"mixed/votes/mbin_boost_in_lemmy019", mixedVotesMbinBoostInLemmy019},
	{"mixed/comments/lemmy019_author_in_mbin", mixedCommentsLemmy019AuthorInMbin},
	{"mixed/votes/piefed_author_in_lemmy10", mixedVotesPiefedAuthorInLemmy10},
}

func TestPeerConformance(t *testing.T) {
	for _, row := range peerConformanceRows {
		t.Run(row.name, row.run)
	}
}

// piefedFixture loads testdata/piefed-1.8.8/<file>.
func piefedFixture(t *testing.T, file string) map[string]any {
	t.Helper()
	return piefedPeer.fixture(t, file)
}

// servePeerMedia answers every image URL the peer's fixtures name (the
// community icon under <host>/static/ and the post images on fixtures.test)
// with a PNG, so no row depends on how a failed blob fetch is handled.
func servePeerMedia(h *harness, p peerFixtures) {
	png := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(pngBytes)
	}
	for _, path := range p.mediaPaths {
		h.mux.HandleFunc("GET "+path, png)
	}
}

// subscribePeer subscribes to the peer's community with the peer's own Group
// document (actor_group.json) served at the Group IRI.
func subscribePeer(t *testing.T, h *harness, p peerFixtures, options ...subscribeOption) *remoteActor {
	t.Helper()
	servePeerMedia(h, p)
	options = append([]subscribeOption{withGroupDocument(p.fixture(t, "actor_group.json"))}, options...)
	return h.subscribeCommunityURL(p.groupID, p.groupName, options...)
}

// subscribePiefed subscribes to the tidetest community with PieFed's own Group
// document (actor_group.json) served at the Group IRI.
func subscribePiefed(t *testing.T, h *harness, options ...subscribeOption) *remoteActor {
	t.Helper()
	return subscribePeer(t, h, piefedPeer, options...)
}

// postRecord reads the live record mapped to apID.
func (h *harness) postRecord(t *testing.T, apID string) (*store.APObjectMapping, map[string]any) {
	t.Helper()
	mapping, err := h.objects.GetByAPID(context.Background(), apID)
	require.NoError(t, err, "%s must be mapped", apID)
	require.False(t, mapping.IsDeleted(), "%s must be live", apID)
	record, _, err := h.manager.GetRecord(context.Background(), mapping.DID, mapping.Collection, mapping.RKey)
	require.NoError(t, err)
	return mapping, record
}

// piefedGroupActor: PieFed's community actor document (routes.py:498-564),
// with sensitive:true and the PieFed-only keys lemmy:tagsForPosts and
// postUrlType, becomes the community's profile with the nsfw label.
// sensitive:true is routes.py:503; the description comes from the Group's
// markdown source (routes.py:533-535).
func piefedGroupActor(t *testing.T) {
	peerGroupActor(t, piefedPeer, "Tide Test", "A **test** community for the Tidepool bridge.")
}

// pylovaGroupActor: PyLova's community actor document (pylova
// app/activitypub/routes.py:486-519), with sensitive:true (:491) and the
// extra keys postingWarning, questionAnswer, defaultPostType, newModsWanted,
// privateMods, genAI, lemmy:tagsForPosts and postUrlType, becomes the
// community's profile with the nsfw label. The description comes from the
// Group's markdown source (:520-522).
func pylovaGroupActor(t *testing.T) {
	peerGroupActor(t, pylovaPeer, "Gardening", "Growing **food** and flowers.")
}

// peerGroupActor subscribes with the peer's actor_group.json and checks the
// community profile it writes.
func peerGroupActor(t *testing.T, p peerFixtures, displayName, description string) {
	h := newHarness(t)
	subscribePeer(t, h, p)

	profile := h.communityProfileOf(t, p.groupID)
	assert.Equal(t, materialize.CollectionCommunityProfile, profile["$type"])
	assert.Equal(t, displayName, profile["displayName"])
	p.assertGroupLabels(t, profile)
	assert.Equal(t, p.host, profile["origin"])
	assert.Contains(t, profile["description"], description,
		"the description comes from the Group's markdown source")
}

// piefedAcceptInnerToNull: PieFed's Accept embeds the Follow with "to": null
// and the follower as actor (routes.py:950-959), echoing the id of the Follow
// it received (routes.py:955). It moves the community to accepted and the
// follow-accept trigger walks the real outbox.
func piefedAcceptInnerToNull(t *testing.T) {
	peerAcceptInnerToNull(t, piefedPeer)
}

// pylovaFollowAccept: (a) PyLova's Accept, sent from the community with the
// inner Follow carrying "to": null, the follower as actor and the received
// Follow's id (pylova app/activitypub/routes.py:923-939), moves the community
// to accepted and starts the outbox walk. (b) PyLova's Reject of a Follow of
// a local_only community (routes.py:903-921, same inner Follow shape) moves
// it to `rejected` (chunk 30; it was a P pin, pylova-communities-reject-state-none,
// while a Reject read as none).
func pylovaFollowAccept(t *testing.T) {
	t.Run("accept", func(t *testing.T) { peerAcceptInnerToNull(t, pylovaPeer) })
	t.Run("reject", func(t *testing.T) { peerRejectFollow(t, pylovaPeer) })
}

// piefedFollowReject: PieFed refuses a Follow of a local_only community, or
// one from a community-banned user, with a Reject from the community whose
// inner Follow carries "to": null, the follower as actor and the received
// Follow's id (routes.py:920-940; byte-identical to PyLova's :903-921). The
// pending community moves to `rejected`.
func piefedFollowReject(t *testing.T) {
	peerRejectFollow(t, piefedPeer)
}

// peerRejectFollow delivers the peer's in_reject_follow.json (inner Follow
// to:null) for the outstanding Follow of a pending subscription and checks the
// community is rejected, the Warn names it with its prior state, and the
// activity is processed.
func peerRejectFollow(t *testing.T, p peerFixtures) {
	h := newHarness(t)
	ctx := context.Background()
	var followID string
	group := subscribePeer(t, h, p, leaveFollowPending(&followID))

	reject := p.fixture(t, "in_reject_follow.json")
	// Fixture preconditions, not Tidepool behaviour.
	inner := reject["object"].(map[string]any)
	require.Contains(t, inner, "to")
	require.Nil(t, inner["to"], "the inner Follow carries to:null")
	require.Equal(t, h.service.ID, inner["actor"])
	require.Equal(t, p.groupID, inner["object"], "the inner Follow names the subscribed community")
	inner["id"] = followID

	require.Equal(t, http.StatusAccepted, h.deliver(group, reject))
	h.drain()

	community, err := h.communities.GetByAPGroupID(ctx, p.groupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateRejected, community.FollowState,
		"a Reject of the outstanding Follow moves the community to rejected")
	assert.True(t, hasLogRecord(h.logs.String(), "WARN", "community follow rejected",
		map[string]string{"community": p.groupID, "prior_state": "pending"}),
		"the reject logs a Warn naming the community and its prior state; logs:\n%s", h.logs.String())
	h.requireProcessed(t, reject["id"].(string))
}

// peerAcceptInnerToNull delivers the peer's in_accept_follow.json against a
// pending subscription, with the outbox and its replies served, and checks
// the community is accepted and the triggered walk materialized the outbox.
func peerAcceptInnerToNull(t *testing.T, p peerFixtures) {
	h := newHarness(t)
	ctx := context.Background()
	var followID string
	group := subscribePeer(t, h, p, leaveFollowPending(&followID))
	backfill := newBackfill(t, h, 50)
	h.useBackfill(backfill)
	servePeerOutbox(t, h, p, p.outboxFixtureName())

	accept := p.fixture(t, "in_accept_follow.json")
	// Fixture preconditions, not Tidepool behaviour: these requires check the
	// peer fixture's Accept shape (outer to, inner Follow to/actor/object)
	// against the test's constants before delivery, so a mis-copied fixture
	// fails here. No production code reads Accept.to, and handleAccept's own
	// checks are covered by the follow_state and backfill assertions below.
	// This body runs for PieFed, PyLova and Lemmy 1.0; Mbin's Accept is
	// mbinFollowAccept.
	require.Equal(t, []any{h.service.ID}, accept["to"], "the Accept is addressed to the follower")
	inner := accept["object"].(map[string]any)
	require.Contains(t, inner, "to")
	require.Equal(t, p.acceptInnerTo, inner["to"], "the inner Follow's to (nil: to:null)")
	inner["id"] = followID
	require.Equal(t, h.service.ID, inner["actor"])
	require.Equal(t, p.groupID, inner["object"], "the inner Follow names the subscribed community")

	require.Equal(t, http.StatusAccepted, h.deliver(group, accept))
	h.drain()
	backfill.Wait()

	community, err := h.communities.GetByAPGroupID(ctx, p.groupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateAccepted, community.FollowState)
	assert.GreaterOrEqual(t, h.hitCountIRI(p.outbox), 1, "the accept must start a backfill that fetches the outbox")
	assert.NotNil(t, community.LastBackfillAt, "the triggered walk completes cleanly; backfill log:\n%s", h.logs.String())
	for id := range p.outboxPosts {
		mapping, _ := h.postRecord(t, id)
		assert.Equal(t, materialize.CollectionPostV2, mapping.Collection, "the walk materialized the outbox")
	}
	event, err := h.events.GetEvent(ctx, accept["id"].(string))
	require.NoError(t, err)
	assert.NotNil(t, event.ProcessedAt)
	assert.Nil(t, event.FailedAt, event.Error)
}

// servePeerOutbox serves the peer's outbox fixture at the outbox IRI, alice's
// actor_person.json, and every replies collection the outbox names.
func servePeerOutbox(t *testing.T, h *harness, p peerFixtures, outboxFixture string) {
	t.Helper()
	h.serveJSONIRI(p.outbox, p.fixtureBytes(t, outboxFixture))
	h.serveObject("/u/alice", p.fixture(t, "actor_person.json"))
	for iri, fixture := range p.outboxReplies {
		h.serveJSONIRI(iri, p.fixtureBytes(t, fixture))
	}
}

// piefedProfileUpdate: a moderator's community edit reaches us as
// Announce{Update{Group}} from the community (shared/tasks/groups.py:65-140)
// and the community profile takes the new name and description.
func piefedProfileUpdate(t *testing.T) {
	peerProfileUpdate(t, piefedPeer, "Tide Test", "Tide Test (renamed)", "The *renamed* test community.")
}

// pylovaProfileUpdate: PyLova's community edit is Announce{Update{Group}}
// from the community, the Update by the moderator (pylova
// app/shared/tasks/groups.py:52-138). It reaches applyProfileUpdate
// (internal/ingest/handler.go:544-548) and the community profile takes the
// new name (:72) and markdown description (:87-88).
func pylovaProfileUpdate(t *testing.T) {
	peerProfileUpdate(t, pylovaPeer, "Gardening", "Gardening (renamed)", "The *renamed* gardening community.")
}

// peerProfileUpdate delivers the peer's in_announce_update_group.json, with
// the edited Group served from then on, and checks the profile.
func peerProfileUpdate(t *testing.T, p peerFixtures, before, after, description string) {
	h := newHarness(t)
	group := subscribePeer(t, h, p)
	require.Equal(t, before, h.communityProfileOf(t, p.groupID)["displayName"])

	announce := p.fixture(t, "in_announce_update_group.json")
	// The origin serves the edited document from then on.
	edited := announce["object"].(map[string]any)["object"].(map[string]any)
	h.serveActorDoc(p.groupID, deepCopyJSON(t, edited), &group.key.PublicKey)

	require.Equal(t, http.StatusAccepted, h.deliver(group, announce))
	h.drain()

	profile := h.communityProfileOf(t, p.groupID)
	assert.Equal(t, after, profile["displayName"])
	assert.Contains(t, profile["description"], description)
	p.assertGroupLabels(t, profile)
	event, err := h.events.GetEvent(context.Background(), announce["id"].(string))
	require.NoError(t, err)
	assert.NotNil(t, event.ProcessedAt)
	assert.Nil(t, event.FailedAt, event.Error)
}

// piefedOutboxBackfill: PieFed's community outbox is one inline unpaged
// OrderedCollection of at most 50 Announce{Create{Page}} items
// (routes.py:1962-1992, util.py:99-128). Every item materializes.
//
// The half of this row where a Page's attributedTo is null and the author
// comes from Create.actor is not written: it fails today (backfill.go unwraps
// the envelope and posts.go skips "post has no attributedTo author"), an open
// product question.
func piefedOutboxBackfill(t *testing.T) {
	peerOutboxBackfill(t, piefedPeer)
}

// pylovaOutboxBackfill: PyLova's community outbox is one unpaged
// OrderedCollection of at most 50 non-deleted posts, no first/next (pylova
// app/activitypub/routes.py:1879-1907), each an Announce{Create{Page}}
// (util.py:98-127) whose Page carries replies as a URL (util.py:154). The
// replies collection is an OrderedCollection of Notes (routes.py:2073-2088,
// util.py:217-270), here one comment, well under Tidepool's 200 cap. Every
// post and the comment materialize.
func pylovaOutboxBackfill(t *testing.T) {
	peerOutboxBackfill(t, pylovaPeer)
}

// peerOutboxBackfill walks the peer's outbox.json and checks every post and
// every served comment materialized and last_backfill_at is stamped.
func peerOutboxBackfill(t *testing.T, p peerFixtures) {
	h := newHarness(t)
	ctx := context.Background()
	subscribePeer(t, h, p)
	servePeerOutbox(t, h, p, "outbox.json")

	community, err := h.communities.GetByAPGroupID(ctx, p.groupID)
	require.NoError(t, err)
	require.NoError(t, newBackfill(t, h, 50).Run(ctx, community, true), "backfill log:\n%s", h.logs.String())

	for id, title := range p.outboxPosts {
		mapping, record := h.postRecord(t, id)
		assert.Equal(t, materialize.CollectionPostV2, mapping.Collection)
		assert.Equal(t, title, record["title"])
	}
	for _, id := range p.outboxComments {
		mapping, _ := h.postRecord(t, id)
		assert.Equal(t, materialize.CollectionComment, mapping.Collection, "%s is backfilled from the replies collection", id)
	}
	community, err = h.communities.GetByAPGroupID(ctx, p.groupID)
	require.NoError(t, err)
	assert.NotNil(t, community.LastBackfillAt, "a clean walk stamps last_backfill_at")
}

// piefedOutboxBackfillNullAuthor pins a backfilled PieFed post whose Page
// attributedTo is null. PieFed fills Page.attributedTo from the author's
// nullable ap_public_url column (activitypub/util.py:136, models.py:1105) and
// Create.actor from public_url() (util.py:110), so the Create still names the
// author. Backfill unwraps past the Create envelope (backfill.go:451-454) and
// the materializer skips "post has no attributedTo author" (materialize/
// posts.go:45-47): the post is dropped and the skip is logged. Gap
// piefed-backfill-null-author-dropped; known gap, not fixed in this loop.
func piefedOutboxBackfillNullAuthor(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	subscribePiefed(t, h)
	h.serveJSONIRI(piefedOutbox, piefedFixtureBytes(t, "outbox_null_author.json"))
	h.serveObject("/u/alice", piefedFixture(t, "actor_person.json"))
	h.serveJSONIRI("https://piefed.test/post/46/replies", piefedFixtureBytes(t, "collection_post_replies_empty.json"))

	community, err := h.communities.GetByAPGroupID(ctx, piefedGroupID)
	require.NoError(t, err)
	options := h.backfillOptions(h.mat, 50)
	options.Logger = slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	backfill, err := NewBackfill(options)
	require.NoError(t, err)
	require.NoError(t, backfill.Run(ctx, community, true), "backfill log:\n%s", h.logs.String())

	_, err = h.objects.GetByAPID(ctx, "https://piefed.test/post/46")
	assert.True(t, errors.IsNotFound(err), "P pin: the null-author post is not materialized, got %v", err)
	assert.Contains(t, h.logs.String(),
		"skipped https://piefed.test/post/46: post has no attributedTo author", "the skip reason is logged")
}

// pylovaDeleteGroup pins PyLova's community deletion. delete_community
// (pylova app/shared/community.py:438-461) sends, through
// app/shared/tasks/deletes.py:89-95,118-123,144-156,176-195, an
// Announce{Delete{object: the community's own id}} from the community. The
// announcing community may delete its own id (internal/ingest/consent.go:
// 688-690), and the materializer refuses a content delete that targets a
// profile mapping with a Warn (internal/materialize/updates.go:100-103): the
// community stays followed, its profile and its bridged posts are unchanged.
// Gap pylova-community-delete-not-honoured; no fix chunk.
func pylovaDeleteGroup(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	group, _ := deliverPeerLinkPost(t, h, pylovaPeer, "actor_person.json")
	h.serveObject("/u/bob", person("https://pylova.test/u/bob", "bob", nil))
	before := h.communityProfileOf(t, pylovaGroupID)
	// The harness materializer logs nowhere; this one logs to h.logs so the
	// refusal's Warn is observable.
	options := h.materializerOptions
	options.Logger = slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	logged, err := materialize.New(options)
	require.NoError(t, err)
	h.handler.mat = logged

	del := h.deliverPeer(t, pylovaPeer, group, "in_announce_delete_group.json")

	h.requireProcessed(t, del["id"].(string))
	community, err := h.communities.GetByAPGroupID(ctx, pylovaGroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateAccepted, community.FollowState, "P pin: the community stays followed")
	assert.Equal(t, before, h.communityProfileOf(t, pylovaGroupID), "P pin: the profile is unchanged")
	_, record := h.postRecord(t, pylovaLinkPost)
	assert.Equal(t, "Slug", record["title"], "P pin: the community's posts stay")
	assert.True(t, hasLogRecord(h.logs.String(), "WARN", "content delete targets an actor profile; refused",
		map[string]string{"ap_id": pylovaGroupID}),
		"the refusal logs a Warn naming the community; logs:\n%s", h.logs.String())
}

// hasLogRecord reports whether the slog text output holds one record at level
// with message msg that carries every one of the given fields.
func hasLogRecord(logs, level, msg string, fields map[string]string) bool {
	for _, line := range strings.Split(logs, "\n") {
		if !strings.Contains(line, " level="+level+" ") || !strings.Contains(line, " msg="+strconv.Quote(msg)) {
			continue
		}
		matched := true
		for key, value := range fields {
			if !strings.Contains(line+" ", " "+key+"="+value+" ") {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

// deliverPiefedLinkPost subscribes, serves alice from authorFixture and
// delivers PieFed's announced link post.
func deliverPiefedLinkPost(t *testing.T, h *harness, authorFixture string) (group, alice *remoteActor) {
	t.Helper()
	return deliverPeerLinkPost(t, h, piefedPeer, authorFixture)
}

// deliverPeerLinkPost subscribes, serves alice from the peer's authorFixture
// and delivers the peer's announced link post.
func deliverPeerLinkPost(t *testing.T, h *harness, p peerFixtures, authorFixture string) (group, alice *remoteActor) {
	t.Helper()
	return deliverPeerLinkPostAs(t, h, p, p.fixture(t, authorFixture))
}

// deliverPeerLinkPostAs is deliverPeerLinkPost with alice served from
// authorDoc, for a row that edits its copy of the author fixture.
func deliverPeerLinkPostAs(t *testing.T, h *harness, p peerFixtures, authorDoc map[string]any) (group, alice *remoteActor) {
	t.Helper()
	group = subscribePeer(t, h, p)
	alice = h.newRemoteActor(p.aliceID, authorDoc)
	require.Equal(t, http.StatusAccepted, h.deliver(group, p.fixture(t, p.announcedPostFixture())))
	h.drain()
	return group, alice
}

// announcedPostFixture is the fixture that announces linkPost.
func (p peerFixtures) announcedPostFixture() string {
	if p.announceFixture != "" {
		return p.announceFixture
	}
	return "in_announce_create_page_link.json"
}

// piefedPerson: a PieFed Person (routes.py:391-413) authoring a post is
// bridged, and the post names its origin account by PieFed's username.
//
// The author is the mixed-case user "Alice": registration accepts
// [a-zA-Z0-9_] (app/auth/forms.py:59), the actor id and every attributedTo
// are public_url() = /u/<user_name> with the case kept (app/models.py:1459-1460,
// routes.py:392, shared/tasks/pages.py:190), and preferredUsername echoes the
// requested path segment (routes.py:393). The origin account name keeps
// "Alice". The bridged handle the real minter gives this actor is the
// materialize row piefed/users/person_mixed_case.
func piefedPerson(t *testing.T) {
	const mixedCaseAliceID = "https://piefed.test/u/Alice"
	h := newHarness(t)
	group := subscribePiefed(t, h)
	h.newRemoteActor(mixedCaseAliceID, piefedFixture(t, "actor_person_mixed_case.json"))
	activity := piefedFixture(t, "in_announce_create_page_link.json")
	create := activity["object"].(map[string]any)
	create["actor"] = mixedCaseAliceID
	create["object"].(map[string]any)["attributedTo"] = mixedCaseAliceID
	require.Equal(t, http.StatusAccepted, h.deliver(group, activity))
	h.drain()

	_, record := h.postRecord(t, piefedLinkPost)
	assert.Equal(t, "A link post from PieFed", record["title"])
	assert.Equal(t, map[string]any{
		"apId":        mixedCaseAliceID,
		"instance":    "piefed.test",
		"handle":      "Alice",
		"displayName": "Alice",
	}, record["originalAuthor"], "handle is the origin username with its case, not the bridged handle's local part")
	actor, err := h.actors.GetByAPActorID(context.Background(), mixedCaseAliceID)
	require.NoError(t, err)
	assert.Equal(t, store.ActorTypePerson, actor.ActorType)
	assert.Equal(t, store.ConsentStateOK, actor.ConsentState)
}

// piefedAccountDeleteStillServed: PieFed's account self-delete is a bare
// Delete{actor==object, removeData:true} sent to each instance's shared inbox
// (user/routes.py:1221-1234). The actor URL keeps answering 200 (the profile
// route does not filter deleted users, routes.py:361-380), so the signature
// verifies, and the author's bridged content is scrubbed.
func piefedAccountDeleteStillServed(t *testing.T) {
	peerAccountDeleteStillServed(t, piefedPeer)
}

// pylovaAccountDeleteStillServed: PyLova's account self-delete is a bare
// Delete{actor==object, removeData:true} signed with the user's key and sent
// to every known instance inbox (pylova app/user/routes.py:1072-1096,
// 1110-1133). The profile route keeps answering 200 (routes.py:351-363
// filters on name and ap_id, not deleted), so the signature verifies, and the
// author's bridged content is scrubbed.
func pylovaAccountDeleteStillServed(t *testing.T) {
	peerAccountDeleteStillServed(t, pylovaPeer)
}

// peerAccountDeleteStillServed delivers the peer's in_delete_person.json from
// alice, whose actor document stays served, after one bridged post.
func peerAccountDeleteStillServed(t *testing.T, p peerFixtures) {
	h := newHarness(t)
	ctx := context.Background()
	_, alice := deliverPeerLinkPost(t, h, p, "actor_person.json")
	mapping, _ := h.postRecord(t, p.linkPost)

	del := p.fixture(t, "in_delete_person.json")
	require.Equal(t, http.StatusAccepted, h.deliver(alice, del))
	h.drain()

	actor, err := h.actors.GetByAPActorID(ctx, p.aliceID)
	require.NoError(t, err)
	assert.Equal(t, store.ConsentStateDeleted, actor.ConsentState)
	after, err := h.objects.GetByAPID(ctx, p.linkPost)
	require.NoError(t, err)
	assert.True(t, after.IsDeleted(), "the deleted account's post mapping is tombstoned")
	_, _, err = h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
	assert.True(t, errors.IsNotFound(err), "the deleted account's post record is gone, got %v", err)
	event, err := h.events.GetEvent(ctx, del["id"].(string))
	require.NoError(t, err)
	assert.NotNil(t, event.ProcessedAt)
	assert.Nil(t, event.FailedAt, event.Error)
}

// piefedIndexableFalse pins that an author with indexable:false and
// discoverable:false (routes.py:398-399, PieFed search preferences) is
// bridged. Q2 decided that only #nobridge/#nobot opt out, so this is intended;
// gap piefed-indexable-discoverable-not-consulted.
func piefedIndexableFalse(t *testing.T) {
	peerIndexableFalse(t, piefedPeer)
}

// pylovaIndexableFalse pins that an author with discoverable:false and
// indexable:false (pylova app/activitypub/routes.py:381-382, user.searchable
// and user.indexable) is bridged: Tidepool consults only #nobridge/#nobot.
// Q2 decided this is intended; gap pylova-indexable-discoverable-ignored.
func pylovaIndexableFalse(t *testing.T) {
	peerIndexableFalse(t, pylovaPeer)
}

// peerIndexableFalse delivers the link post by the peer's
// actor_person_unindexable.json author and checks it is bridged.
func peerIndexableFalse(t *testing.T, p peerFixtures) {
	h := newHarness(t)
	deliverPeerLinkPost(t, h, p, "actor_person_unindexable.json")

	_, record := h.postRecord(t, p.linkPost)
	assert.Equal(t, p.linkTitle, record["title"])
	actor, err := h.actors.GetByAPActorID(context.Background(), p.aliceID)
	require.NoError(t, err)
	assert.Equal(t, store.ConsentStateOK, actor.ConsentState)
}

// peerOptedOutAuthor: an author whose profile carries #nobridge or #nobot (in
// summary only, or in source.content only) is never bridged, and neither is
// the post. PieFed: routes.py:441-442. PyLova: summary and source are
// routes.py:429-430 (pylova app/activitypub/routes.py).
func peerOptedOutAuthor(t *testing.T, p peerFixtures, authorFixture string) {
	peerOptedOutAuthorHarness(t, p, authorFixture)
}

// peerOptedOutAuthorHarness is peerOptedOutAuthor returning its harness, so a
// peer's row can add checks of its own.
func peerOptedOutAuthorHarness(t *testing.T, p peerFixtures, authorFixture string) *harness {
	return peerOptedOutAuthorAs(t, p, p.fixture(t, authorFixture))
}

// peerOptedOutAuthorAs is peerOptedOutAuthorHarness with alice served from
// authorDoc, for a row that edits its copy of the author fixture.
func peerOptedOutAuthorAs(t *testing.T, p peerFixtures, authorDoc map[string]any) *harness {
	h := newHarness(t)
	ctx := context.Background()
	deliverPeerLinkPostAs(t, h, p, authorDoc)

	_, err := h.objects.GetByAPID(ctx, p.linkPost)
	assert.True(t, errors.IsNotFound(err), "the opted-out author's post must not be mapped, got %v", err)
	_, err = h.actors.GetByAPActorID(ctx, p.aliceID)
	assert.True(t, errors.IsNotFound(err), "the opted-out author must not be minted, got %v", err)
	assert.Equal(t, 0, h.firehoseOpCount(materialize.CollectionPostV2))
	assert.Contains(t, h.logs.String(), "skipped "+p.aliceID+": actor opted out (#nobridge/#nobot)")
	event, err := h.events.GetEvent(ctx, p.linkAnnounceID)
	require.NoError(t, err)
	assert.NotNil(t, event.ProcessedAt, "the skip is processed, not retried")
	assert.Nil(t, event.FailedAt, event.Error)
	return h
}

// mbinOptedOutAuthor is peerOptedOutAuthor for Mbin plus the skip record's
// level and attributes.
func mbinOptedOutAuthor(t *testing.T, authorFixture string) {
	h := peerOptedOutAuthorHarness(t, mbinPeer, authorFixture)
	h.mbinAssertSkipLogged(t, mbinPeer.linkAnnounceID, mbinAliceID, "actor opted out (#nobridge/#nobot)")
}

// mbinAssertSkipLogged asserts the queue's skip record for activityID
// (internal/ingest/queue.go:233-234): one record at level INFO with msg
// "inbox event skipped", activity_id, and reason the whole SkipError text
// "materialize: skipped <skippedID>: <reason>"
// (internal/materialize/materializer.go:114-116).
func (h *harness) mbinAssertSkipLogged(t *testing.T, activityID, skippedID, reason string) {
	t.Helper()
	assert.True(t, hasLogRecord(h.logs.String(), "INFO", "inbox event skipped", map[string]string{
		"activity_id": activityID,
		"reason":      strconv.Quote("materialize: skipped " + skippedID + ": " + reason),
	}), "one INFO \"inbox event skipped\" record for %s with reason %q", activityID, reason)
}

// piefedSignatureIn: a delivery signed exactly the way PieFed signs
// (signature.py:443-483): rsa-sha256 over "(request-target) host date digest
// content-type" in that order, Digest SHA-256=base64(sha256(body)),
// Content-Type application/activity+json, keyId <actor>#main-key, Signature
// fields keyId, headers, signature, algorithm (signature.py:353-359). The
// body is the fixture's exact bytes.
func piefedSignatureIn(t *testing.T) {
	h := newHarness(t)
	group := subscribePiefed(t, h)
	h.newRemoteActor(piefedAliceID, piefedFixture(t, "actor_person.json"))
	body := piefedFixtureBytes(t, "in_announce_create_page_image.json")

	req := httptest.NewRequest(http.MethodPost, "https://"+bridgeHost+"/inbox", bytes.NewReader(body))
	signPiefedRequest(t, req, body, group.id+"#main-key", group.key)
	rec := httptest.NewRecorder()
	h.router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
	h.drain()

	_, record := h.postRecord(t, piefedImgPost)
	assert.Equal(t, "An image post from PieFed", record["title"])
}

// signPiefedRequest is PieFed's HttpSignature.signed_request for a POST
// (signature.py:443-483), written out independently of ap.Signer.
func signPiefedRequest(t *testing.T, req *http.Request, body []byte, keyID string, key *rsa.PrivateKey) {
	t.Helper()
	sum := sha256.Sum256(body)
	headers := []struct{ name, value string }{
		{"(request-target)", "post " + req.URL.Path},
		{"Host", req.URL.Hostname()},
		// http_date: email.utils.formatdate(usegmt=True) (signature.py:57-60).
		{"Date", time.Now().UTC().Format(http.TimeFormat)},
		{"Digest", "SHA-256=" + base64.StdEncoding.EncodeToString(sum[:])},
		{"Content-Type", "application/activity+json"},
	}
	lines := make([]string, 0, len(headers))
	names := make([]string, 0, len(headers))
	for _, header := range headers {
		lines = append(lines, strings.ToLower(header.name)+": "+header.value)
		names = append(names, strings.ToLower(header.name))
		if header.name != "(request-target)" {
			req.Header.Set(header.name, header.value)
		}
	}
	req.Host = req.URL.Hostname()
	signed := sha256.Sum256([]byte(strings.Join(lines, "\n")))
	signature, err := rsa.SignPKCS1v15(nil, key, crypto.SHA256, signed[:])
	require.NoError(t, err)
	req.Header.Set("Signature", `keyId="`+keyID+`",headers="`+strings.Join(names, " ")+
		`",signature="`+base64.StdEncoding.EncodeToString(signature)+`",algorithm="rsa-sha256"`)
	req.Header.Set("User-Agent", "PieFed/1.8.8; +https://piefed.test")
}

// piefedFixtureBytes reads testdata/piefed-1.8.8/<file> verbatim.
func piefedFixtureBytes(t *testing.T, file string) []byte {
	t.Helper()
	return piefedPeer.fixtureBytes(t, file)
}

// deepCopyJSON copies a decoded JSON object, so a served document and a
// delivered one do not share maps.
func deepCopyJSON(t *testing.T, doc map[string]any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(doc)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}

// More PieFed 1.8.8 ids, for the post and comment rows.
const (
	piefedQuestionPost = "https://piefed.test/post/46"
	piefedEventPost    = "https://piefed.test/post/47"
	piefedTaggedPost   = "https://piefed.test/post/48"
	// A post id in PieFed's friendly form (models.py:2488-2496), which PieFed
	// mints for every post in a community whose postUrlType is "friendly".
	piefedFriendlyPost = "https://piefed.test/c/tidetest@piefed.test/p/49/a-friendly-post-from-piefed"
	piefedComment      = "https://piefed.test/comment/7"
)

// asJSON re-encodes a decoded record value so a nested literal can be
// compared with JSONEq whatever numeric types the record decoder chose.
func asJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	return string(raw)
}

// requireProcessed asserts the event for activityID was processed once and
// not failed: a skip or a success, never a retry or poison.
func (h *harness) requireProcessed(t *testing.T, activityID string) {
	t.Helper()
	event, err := h.events.GetEvent(context.Background(), activityID)
	require.NoError(t, err)
	assert.NotNil(t, event.ProcessedAt, "%s must be processed", activityID)
	assert.Nil(t, event.FailedAt, event.Error)
	assert.Equal(t, 1, event.Attempts, "%s must not be retried", activityID)
}

// deliverPiefed delivers a PieFed fixture signed by actor and drains.
func (h *harness) deliverPiefed(t *testing.T, actor *remoteActor, fixture string) map[string]any {
	t.Helper()
	return h.deliverPeer(t, piefedPeer, actor, fixture)
}

// deliverPeer delivers the peer's fixture signed by actor and drains.
func (h *harness) deliverPeer(t *testing.T, p peerFixtures, actor *remoteActor, fixture string) map[string]any {
	t.Helper()
	activity := p.fixture(t, fixture)
	require.Equal(t, http.StatusAccepted, h.deliver(actor, activity))
	h.drain()
	return activity
}

// piefedModerationTarget is where the community-side records about a mapped
// post live: the community repo, at the subject digest rkey.
func (h *harness) piefedModerationTarget(t *testing.T, mapping *store.APObjectMapping) (communityDID, digest string) {
	t.Helper()
	return h.peerModerationTarget(t, piefedPeer, mapping)
}

// peerModerationTarget is piefedModerationTarget for the peer's community.
func (h *harness) peerModerationTarget(t *testing.T, p peerFixtures, mapping *store.APObjectMapping) (communityDID, digest string) {
	t.Helper()
	community, err := h.communities.GetByAPGroupID(context.Background(), p.groupID)
	require.NoError(t, err)
	postURI := "at://" + mapping.DID + "/" + mapping.Collection + "/" + mapping.RKey
	return community.DID, testDigestRKey(postURI)
}

// piefedPostsLink: a PieFed link post (pages.py:176-179, :187-225) carries
// the markdown body in source, a Link attachment and the thumbnail in image.
// The record's body comes from the markdown source (bold becomes a facet), the
// embed is external with the thumbnail, and language.identifier "en" is the
// record's only lang.
//
// The fixture is the smarty-pants variant: PieFed renders content from the
// markdown with markdown2's smarty-pants extra (app/utils.py:1007-1018), so
// "--" and "'" in source become &#8211; and &#8217; in content. The body
// keeps the source's ASCII punctuation, which only the source path yields.
func piefedPostsLink(t *testing.T) {
	h := newHarness(t)
	group := subscribePiefed(t, h)
	h.newRemoteActor(piefedAliceID, piefedFixture(t, "actor_person.json"))
	h.deliverPiefed(t, group, "in_announce_create_page_link_smartypants.json")

	_, record := h.postRecord(t, piefedLinkPost)
	assert.Equal(t, "Read this article -- it's short.", record["content"],
		"body from source.content \"Read **this** article -- it's short.\", not the smart-punctuated HTML content")
	assert.JSONEq(t, `[{"index":{"byteStart":5,"byteEnd":9},"features":[{"$type":"social.coves.richtext.facet#bold"}]}]`,
		asJSON(t, record["facets"]))
	assert.Equal(t, []any{"en"}, record["langs"])
	embed, ok := record["embed"].(map[string]any)
	require.True(t, ok, "a link post has an embed, got %#v", record["embed"])
	assert.Equal(t, "social.coves.embed.external", embed["$type"])
	external, ok := embed["external"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "https://fixtures.test/article", external["uri"], "the Link attachment's href")
	assert.NotNil(t, external["thumb"], "the Page image (pages.py:218-225) is the external thumb")
	h.requireProcessed(t, "https://piefed.test/activities/announce/Ab3dE6gH9jK2mN5")
}

// piefedPostsImageAlt: a PieFed image post's attachment is
// {type: Image, url, name} with name = the alt text (pages.py:180-181). The
// record is an images embed whose alt is that name.
func piefedPostsImageAlt(t *testing.T) {
	peerPostsImageAlt(t, piefedPeer, piefedImgPost, "Rock pools at low tide under an orange sky")
}

// peerPostsImageAlt delivers the peer's in_announce_create_page_image.json
// and checks the record is an images embed whose alt is the attachment name.
func peerPostsImageAlt(t *testing.T, p peerFixtures, imgPost, alt string) {
	peerPostsImageAltFrom(t, p, "in_announce_create_page_image.json", imgPost, alt)
}

// peerPostsImageAltFrom is peerPostsImageAlt for the announced image post in
// fixture.
func peerPostsImageAltFrom(t *testing.T, p peerFixtures, fixture, imgPost, alt string) {
	h := newHarness(t)
	group := subscribePeer(t, h, p)
	h.newRemoteActor(p.aliceID, p.fixture(t, "actor_person.json"))
	h.deliverPeer(t, p, group, fixture)

	_, record := h.postRecord(t, imgPost)
	embed, ok := record["embed"].(map[string]any)
	require.True(t, ok, "an image post has an embed, got %#v", record["embed"])
	assert.Equal(t, "social.coves.embed.images", embed["$type"])
	images, ok := embed["images"].([]any)
	require.True(t, ok)
	require.Len(t, images, 1)
	image := images[0].(map[string]any)
	assert.Equal(t, alt, image["alt"])
	assert.NotNil(t, image["image"], "the image blob")
}

// piefedPostsEdit: a PieFed post edit is Announce{Update{Page}} with the
// same id and an `updated` stamp (pages.py:215-216, :251-254). Title and body
// change on the same record.
func piefedPostsEdit(t *testing.T) {
	peerPostsEdit(t, piefedPeer, "A link post from PieFed (edited)", "Read this article, then the follow-up.",
		"https://piefed.test/activities/announce/Ua1nN4oU7nC0eE3")
}

// peerPostsEdit delivers the peer's link post, then its
// in_announce_update_page_link.json, and checks the same record took the new
// title and body.
func peerPostsEdit(t *testing.T, p peerFixtures, title, content, announceID string) {
	peerPostsEditFrom(t, p, "in_announce_update_page_link.json", title, content, announceID)
}

// peerPostsEditFrom is peerPostsEdit with the edit announced in fixture.
func peerPostsEditFrom(t *testing.T, p peerFixtures, fixture, title, content, announceID string) {
	h := newHarness(t)
	group, _ := deliverPeerLinkPost(t, h, p, "actor_person.json")
	before, _ := h.postRecord(t, p.linkPost)

	h.deliverPeer(t, p, group, fixture)

	after, record := h.postRecord(t, p.linkPost)
	assert.Equal(t, before.DID, after.DID)
	assert.Equal(t, before.Collection, after.Collection)
	assert.Equal(t, before.RKey, after.RKey, "the edit lands on the same record")
	assert.Equal(t, title, record["title"])
	assert.Equal(t, content, record["content"])
	h.requireProcessed(t, announceID)
}

// piefedPostsAuthorDeleteNoSummary: an author deleting their own post is
// Announce{Delete} from the community with the author as inner actor and no
// summary (deletes.py:146-160: summary only when a reason is given;
// shared/post.py:968 passes none). The post is deleted, its acceptance goes,
// and no community removal is recorded (consent.go:279-289).
func piefedPostsAuthorDeleteNoSummary(t *testing.T) {
	peerPostsAuthorDeleteNoSummary(t, piefedPeer)
}

// peerPostsAuthorDeleteNoSummary delivers the peer's link post, then the
// author's in_announce_delete_page_no_summary.json.
func peerPostsAuthorDeleteNoSummary(t *testing.T, p peerFixtures) {
	h := newHarness(t)
	ctx := context.Background()
	group, _ := deliverPeerLinkPost(t, h, p, "actor_person.json")
	mapping, _ := h.postRecord(t, p.linkPost)
	communityDID, digest := h.peerModerationTarget(t, p, mapping)
	_, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.NoError(t, err, "precondition: the community accepted the post")

	del := h.deliverPeer(t, p, group, "in_announce_delete_page_no_summary.json")
	require.NotContains(t, del["object"].(map[string]any), "summary")

	after, err := h.objects.GetByAPID(ctx, p.linkPost)
	require.NoError(t, err)
	assert.True(t, after.IsDeleted(), "the self-deleted post's mapping is tombstoned")
	_, _, err = h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
	assert.True(t, errors.IsNotFound(err), "the post record is gone, got %v", err)
	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	assert.True(t, errors.IsNotFound(err), "the acceptance is gone, got %v", err)
	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	assert.True(t, errors.IsNotFound(err), "an author's own delete records no removal, got %v", err)
	h.requireProcessed(t, del["id"].(string))
}

// servePeerLinkPage serves the peer's link post at its id, the Page its
// announced Create carried.
func servePeerLinkPage(t *testing.T, h *harness, p peerFixtures) {
	t.Helper()
	page := p.fixture(t, p.announcedPostFixture())["object"].(map[string]any)["object"].(map[string]any)
	h.serveObjectIRI(p.linkPost, page)
}

// peerActorID is the actor IRI of the peer's local user name (PieFed and
// PyLova: /u/<name>).
func (p peerFixtures) peerActorID(name string) string {
	return "https://" + p.host + "/u/" + name
}

// peerModeratorsID is the moderators collection the peer's actor_group.json
// names in both `moderators` and `attributedTo`.
func (p peerFixtures) peerModeratorsID() string {
	return p.groupID + "/moderators"
}

// servePeerModerators (re)serves the peer community's moderators collection
// listing exactly moderators, in the shape PieFed and PyLova serve it
// (collection_moderators.json: an OrderedCollection of actor IRIs).
func servePeerModerators(t *testing.T, h *harness, p peerFixtures, moderators ...string) {
	t.Helper()
	items := make([]any, 0, len(moderators))
	for _, moderator := range moderators {
		items = append(items, moderator)
	}
	h.serveObjectIRI(p.peerModeratorsID(), map[string]any{
		"@context":     []any{"https://www.w3.org/ns/activitystreams", "https://w3id.org/security/v1"},
		"type":         "OrderedCollection",
		"id":           p.peerModeratorsID(),
		"totalItems":   len(moderators),
		"orderedItems": items,
	})
}

// recordPeerPiefedFamily records the peer's host as nodeinfo software
// "piefed", which both PieFed and PyLova report.
func recordPeerPiefedFamily(t *testing.T, h *harness, p peerFixtures) {
	t.Helper()
	require.NoError(t, store.NewInstances(h.db).RecordSoftware(context.Background(),
		p.host, "piefed", "piefed", "", time.Now()))
}

// piefedPostsRestoreAuthor: an author restoring their own deleted post sends
// Announce{Undo{Delete}} with no summary (deletes.py:162-173,
// shared/post.py:985-1002). The post is back with its acceptance.
func piefedPostsRestoreAuthor(t *testing.T) {
	peerPostsRestoreAuthor(t, piefedPeer)
}

// peerPostsRestoreAuthor: the author deletes the peer's link post, then
// restores it with in_announce_undo_delete_page_no_summary.json.
func peerPostsRestoreAuthor(t *testing.T, p peerFixtures) {
	peerPostsRestoreAuthorFrom(t, p, "in_announce_delete_page_no_summary.json", "in_announce_undo_delete_page_no_summary.json")
}

// peerPostsRestoreAuthorFrom is peerPostsRestoreAuthor with the author's
// delete in deleteFixture and its restore in undoFixture.
func peerPostsRestoreAuthorFrom(t *testing.T, p peerFixtures, deleteFixture, undoFixture string) {
	h := newHarness(t)
	ctx := context.Background()
	group, _ := deliverPeerLinkPost(t, h, p, "actor_person.json")
	mapping, _ := h.postRecord(t, p.linkPost)
	communityDID, digest := h.peerModerationTarget(t, p, mapping)
	h.deliverPeer(t, p, group, deleteFixture)
	deleted, err := h.objects.GetByAPID(ctx, p.linkPost)
	require.NoError(t, err)
	require.True(t, deleted.IsDeleted(), "precondition: the post was deleted")
	servePeerLinkPage(t, h, p)

	undo := h.deliverPeer(t, p, group, undoFixture)

	restored, record := h.postRecord(t, p.linkPost)
	assert.Equal(t, mapping.RKey, restored.RKey)
	assert.Equal(t, p.linkTitle, record["title"])
	acceptance, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.NoError(t, err, "the restored post is accepted again")
	_, currentCID, err := h.manager.GetRecord(ctx, restored.DID, restored.Collection, restored.RKey)
	require.NoError(t, err)
	assert.Equal(t, currentCID, strongRefCID(acceptance["subject"].(map[string]any)["cid"]))
	h.requireProcessed(t, undo["id"].(string))
}

// piefedPostsRestoreModerator: a moderator removal with a reason, then the
// moderator's restore through PieFed's API mod_restore_post, which sends the
// restore reason ("Restored by mod" when none is typed, api/alpha/utils/
// post.py:1866-1867) as the inner Delete's summary (deletes.py:159-173). The
// removal is lifted and the acceptance comes back. PieFed's web restore sends
// an empty reason (post/routes.py:1220), so its inner Delete has no summary;
// that case is the piefed/mod/web_restore_without_summary row.
func piefedPostsRestoreModerator(t *testing.T) {
	peerPostsRestoreModerator(t, piefedPeer)
}

// peerPostsRestoreModerator: a moderator removes the peer's link post with a
// reason, then restores it with in_announce_undo_delete_page_with_summary.json.
func peerPostsRestoreModerator(t *testing.T, p peerFixtures) {
	h := newHarness(t)
	ctx := context.Background()
	servePeerModerators(t, h, p, p.peerActorID("bob"))
	group, _ := deliverPeerLinkPost(t, h, p, "actor_person.json")
	recordPeerPiefedFamily(t, h, p)
	mapping, _ := h.postRecord(t, p.linkPost)
	communityDID, digest := h.peerModerationTarget(t, p, mapping)

	h.deliverPeer(t, p, group, "in_announce_delete_page_with_summary.json")
	removal, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	require.NoError(t, err, "precondition: the moderator's removal landed")
	assert.Equal(t, "Off topic for this community", removal["reason"])
	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.True(t, errors.IsNotFound(err), "precondition: the removal withdrew the acceptance, got %v", err)
	servePeerLinkPage(t, h, p)

	undo := h.deliverPeer(t, p, group, "in_announce_undo_delete_page_with_summary.json")
	require.Equal(t, "Restored by mod", undo["object"].(map[string]any)["object"].(map[string]any)["summary"])

	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	assert.True(t, errors.IsNotFound(err), "the restore lifts the removal, got %v", err)
	acceptance, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.NoError(t, err, "the restore re-accepts the post")
	restored, _ := h.postRecord(t, p.linkPost)
	_, currentCID, err := h.manager.GetRecord(ctx, restored.DID, restored.Collection, restored.RKey)
	require.NoError(t, err)
	subject := acceptance["subject"].(map[string]any)
	assert.Equal(t, "at://"+restored.DID+"/"+restored.Collection+"/"+restored.RKey, subject["uri"])
	assert.Equal(t, currentCID, strongRefCID(subject["cid"]))
	h.requireProcessed(t, undo["id"].(string))
}

// piefedModWebRestoreWithoutSummary: PieFed's web moderator restore.
// post_restore calls mod_restore_post with an empty reason (post/routes.py:1220)
// and the serializer sets the inner Delete's summary only for a non-empty
// reason (shared/tasks/deletes.py:159-160), so the restore is
// Announce{Undo{Delete}} with no summary. The undone Delete is not the post
// author's, so it is read the way the Delete side reads a summary-less
// moderator Delete: the removal (here one with a reason) is lifted and the
// acceptance re-pinned to the record the restore's re-fetch wrote.
func piefedModWebRestoreWithoutSummary(t *testing.T) {
	peerModRestoreWithoutSummary(t, piefedPeer, false, "in_announce_delete_page_with_summary.json",
		"Off topic for this community", "A link post from PieFed (edited)", "Read this article, then the follow-up.")
}

// peerModRestoreWithoutSummary: the peer's moderator removes its link post
// with removeFixture (wantReason the removal's reason, "" for none), then
// restores it from the web UI with
// in_announce_undo_delete_page_no_summary_moderator.json while the origin
// serves the edited Page of in_announce_update_page_link.json (editedTitle,
// editedContent). The removal leaves the post's record, mapping and markers
// alone; the restore lifts the removal and re-accepts the edited record. With
// discovered set, the host's instances row comes only from discovering the
// peer's served nodeinfo; otherwise it is seeded with software name "piefed".
func peerModRestoreWithoutSummary(t *testing.T, p peerFixtures, discovered bool, removeFixture, wantReason, editedTitle, editedContent string) {
	h := newHarness(t)
	ctx := context.Background()
	if discovered {
		h.servePeerNodeInfo(t, p)
	}
	servePeerModerators(t, h, p, p.peerActorID("bob"))
	group, _ := deliverPeerLinkPost(t, h, p, "actor_person.json")
	if !discovered {
		// Both PieFed and PyLova report nodeinfo software.name "piefed".
		require.NoError(t, store.NewInstances(h.db).RecordSoftware(ctx, p.host, "piefed", "piefed", "", time.Now()))
	}
	mapping, _ := h.postRecord(t, p.linkPost)
	communityDID, digest := h.peerModerationTarget(t, p, mapping)
	_, removedCID, err := h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
	require.NoError(t, err)

	del := h.deliverPeer(t, p, group, removeFixture)
	removal, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	require.NoError(t, err, "precondition: the moderator's removal landed")
	if wantReason == "" {
		assert.NotContains(t, removal, "reason", "no reason was given")
	} else {
		assert.Equal(t, wantReason, removal["reason"])
	}
	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.True(t, errors.IsNotFound(err), "precondition: the removal withdrew the acceptance, got %v", err)
	removed, record := h.postRecord(t, p.linkPost)
	assert.Equal(t, mapping.RKey, removed.RKey, "a removal leaves the post's record and mapping live")
	assert.Equal(t, p.linkTitle, record["title"])
	for _, scope := range []string{"", p.groupID} {
		tombstoned, err := h.tombstones.ExistsFor(ctx, p.linkPost, scope)
		require.NoError(t, err)
		assert.False(t, tombstoned, "a removal lays no tombstone marker (scope %q)", scope)
	}
	h.requireProcessed(t, del["id"].(string))
	edited := p.fixture(t, "in_announce_update_page_link.json")["object"].(map[string]any)["object"].(map[string]any)
	h.serveObjectIRI(p.linkPost, edited)

	undo := h.deliverPeer(t, p, group, "in_announce_undo_delete_page_no_summary_moderator.json")
	require.NotContains(t, undo["object"].(map[string]any)["object"].(map[string]any), "summary")

	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	assert.True(t, errors.IsNotFound(err), "the summary-less moderator restore lifts the removal, got %v", err)
	restored, record := h.postRecord(t, p.linkPost)
	assert.Equal(t, mapping.RKey, restored.RKey)
	assert.Equal(t, editedTitle, record["title"], "the restore writes the re-fetched Page")
	assert.Equal(t, editedContent, record["content"])
	_, currentCID, err := h.manager.GetRecord(ctx, restored.DID, restored.Collection, restored.RKey)
	require.NoError(t, err)
	assert.NotEqual(t, removedCID, currentCID, "the edited record is a new version")
	acceptance, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.NoError(t, err, "the summary-less moderator restore re-accepts the post")
	subject := acceptance["subject"].(map[string]any)
	assert.Equal(t, "at://"+restored.DID+"/"+restored.Collection+"/"+restored.RKey, subject["uri"])
	assert.Equal(t, currentCID, strongRefCID(subject["cid"]), "the acceptance pins the edited record")
	h.requireProcessed(t, undo["id"].(string))
}

// piefedPostsPlatformLabel: a post bridged from PieFed carries
// federatedFrom.platform "piefed", the origin's nodeinfo software name (Q5).
func piefedPostsPlatformLabel(t *testing.T) {
	peerPostsPlatformLabel(t, piefedPeer, "piefed")
}

// peerPostsPlatformLabel serves the peer's nodeinfo, delivers its link post
// and checks its federatedFrom: platform is wantPlatform, the label of the
// post's origin host (Q5).
func peerPostsPlatformLabel(t *testing.T, p peerFixtures, wantPlatform string) {
	h := newHarness(t)
	h.servePeerNodeInfo(t, p)
	deliverPeerLinkPost(t, h, p, "actor_person.json")

	_, record := h.postRecord(t, p.linkPost)
	assert.Equal(t, map[string]any{
		"platform": wantPlatform,
		"apId":     p.linkPost,
		"instance": p.host,
	}, record["federatedFrom"])
}

// piefedPostsQuestionEvent pins what happens to PieFed polls and events: they
// are Announce{Create{Question}} and Announce{Create{Event}} (pages.py:163-166,
// :226-249) and are dropped as the named skip "unsupported content type X",
// processed with no retry. A comment on the poll is dropped too: the ancestor
// walk fetches the Question once, refuses it as an unsupported ancestor type
// and stops, well inside maxAncestorDepth (materialize/comments.go:16, :189).
// Gap piefed-question-event-posts-and-their-threads-dropped.
func piefedPostsQuestionEvent(t *testing.T) {
	peerPostsQuestionEvent(t, piefedPeer, piefedQuestionPost, piefedEventPost, "https://piefed.test/comment/8")
}

// peerPostsQuestionEvent delivers the peer's announced poll and event, then a
// comment on the poll with the poll served at its id as post_to_page renders
// it (type Question, no name), and pins that all three are dropped as named
// skips.
func peerPostsQuestionEvent(t *testing.T, p peerFixtures, questionPost, eventPost, replyComment string) {
	h := newHarness(t)
	ctx := context.Background()
	group := subscribePeer(t, h, p)
	h.newRemoteActor(p.aliceID, p.fixture(t, "actor_person.json"))

	for fixture, kind := range map[string]string{
		"in_announce_create_question.json": "Question",
		"in_announce_create_event.json":    "Event",
	} {
		activity := h.deliverPeer(t, p, group, fixture)
		id := activity["id"].(string)
		assert.Contains(t, skipReasonFor(t, h, id, ""), "unsupported content type "+kind, fixture)
		h.requireProcessed(t, id)
	}
	for _, id := range []string{questionPost, eventPost} {
		_, err := h.objects.GetByAPID(ctx, id)
		assert.True(t, errors.IsNotFound(err), "%s must not be mapped, got %v", id, err)
	}

	question := p.fixture(t, "in_announce_create_question.json")["object"].(map[string]any)["object"].(map[string]any)
	delete(question, "name")
	h.serveObjectIRI(questionPost, question)

	reply := h.deliverPeer(t, p, group, "in_announce_create_note_reply_question.json")
	replyID := reply["id"].(string)
	assert.Contains(t, skipReasonFor(t, h, replyID, ""),
		"ancestor "+questionPost+" has unsupported type Question")
	h.requireProcessed(t, replyID)
	assert.Equal(t, 1, h.hitCountIRI(questionPost), "the walk fetches the Question once and stops")
	_, err := h.objects.GetByAPID(ctx, replyComment)
	assert.True(t, errors.IsNotFound(err), "the comment on the poll must not be mapped, got %v", err)
}

// piefedPostsHashtagFlairParse pins that a Page carrying PieFed's flair
// (lemmy:CommunityTag with display_name, models.py:2592-2600), a Hashtag
// (models.py:2601-2604) and a Mention (pages.py:173) materializes and the tags
// themselves are dropped without error: the record keeps the body text, has
// no field for them and no facet from them. Gap piefed-hashtags-flair-mentions-dropped; no fix
// chunk is named.
func piefedPostsHashtagFlairParse(t *testing.T) {
	h := newHarness(t)
	group := subscribePiefed(t, h)
	h.newRemoteActor(piefedAliceID, piefedFixture(t, "actor_person.json"))

	// bob is served, so a fetch of the mentioned user would be counted.
	h.serveObject("/u/bob", person("https://piefed.test/u/bob", "bob", nil))

	activity := h.deliverPiefed(t, group, "in_announce_create_page_tags.json")

	_, record := h.postRecord(t, piefedTaggedPost)
	assert.Equal(t, "Tagged post from PieFed", record["title"])
	assert.Equal(t, "Spring #tides are here, @bob@piefed.test.", record["content"])
	// Neither the Hashtag nor the Mention becomes a facet, and the flair has
	// no field: the tag array leaves no trace on the record.
	for _, key := range []string{"facets", "tags", "flair", "mentions"} {
		assert.NotContains(t, record, key)
	}
	assert.Equal(t, 0, h.hitCount("/u/bob"), "the mentioned user is not fetched")
	h.requireProcessed(t, activity["id"].(string))
}

// piefedCommentsNoteFriendlyParent: a PieFed comment's inReplyTo is the
// parent's public_url (notes.py:175), which for a post in a friendly-URL
// community is /c/<community>@<domain>/p/<id>/<slug> (models.py:2488-2496),
// served by post_nice (routes.py:2156-2158). The unmapped parent is fetched
// at that IRI and the comment lands under it.
func piefedCommentsNoteFriendlyParent(t *testing.T) {
	h := newHarness(t)
	group := subscribePiefed(t, h)
	h.newRemoteActor(piefedAliceID, piefedFixture(t, "actor_person.json"))
	h.serveJSONIRI(piefedFriendlyPost, piefedFixtureBytes(t, "page_friendly_id.json"))
	h.serveJSONIRI("https://piefed.test/post/49/replies", piefedFixtureBytes(t, "collection_post_replies_empty.json"))

	activity := h.deliverPiefed(t, group, "in_announce_create_note_friendly_parent.json")

	post, postRecord := h.postRecord(t, piefedFriendlyPost)
	assert.Equal(t, "A friendly post from PieFed", postRecord["title"])
	assert.Equal(t, 1, h.hitCountIRI(piefedFriendlyPost))
	comment, record := h.postRecord(t, "https://piefed.test/comment/9")
	assert.Equal(t, materialize.CollectionComment, comment.Collection)
	assert.Equal(t, "Nice slug.", record["content"])
	postURI := "at://" + post.DID + "/" + post.Collection + "/" + post.RKey
	reply := record["reply"].(map[string]any)
	assert.Equal(t, postURI, reply["parent"].(map[string]any)["uri"])
	assert.Equal(t, postURI, reply["root"].(map[string]any)["uri"])
	h.requireProcessed(t, activity["id"].(string))
}

// piefedCommentsEdit: a PieFed comment edit is Announce{Update{Note}} with
// the same id and an `updated` stamp (notes.py:182-188). The text changes on
// the same record.
func piefedCommentsEdit(t *testing.T) {
	peerCommentsEdit(t, piefedPeer, piefedComment, "Agreed, good find.", "Agreed, great find.")
}

// peerCommentsEdit delivers the peer's link post and comment, then the
// comment's in_announce_update_note.json, and checks the same record took
// the new text.
func peerCommentsEdit(t *testing.T, p peerFixtures, comment, before, after string) {
	h := newHarness(t)
	group, _ := deliverPeerLinkPost(t, h, p, "actor_person.json")
	h.deliverPeer(t, p, group, "in_announce_create_note.json")
	beforeMapping, record := h.postRecord(t, comment)
	require.Equal(t, before, record["content"])

	activity := h.deliverPeer(t, p, group, "in_announce_update_note.json")

	afterMapping, record := h.postRecord(t, comment)
	assert.Equal(t, beforeMapping.RKey, afterMapping.RKey, "the edit lands on the same record")
	assert.Equal(t, after, record["content"])
	h.requireProcessed(t, activity["id"].(string))
}

// piefedModRemoveWithReason: a moderator removal is Announce{Delete} with the
// moderator as inner actor and the reason as summary (shared/post.py:1235-1262,
// deletes.py:146-160). The post's removal is recorded with that reason, its
// acceptance is withdrawn, and the author's record stays.
func piefedModRemoveWithReason(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	servePeerModerators(t, h, piefedPeer, piefedPeer.peerActorID("bob"))
	group, _ := deliverPiefedLinkPost(t, h, "actor_person.json")
	recordPeerPiefedFamily(t, h, piefedPeer)
	mapping, _ := h.postRecord(t, piefedLinkPost)
	communityDID, digest := h.piefedModerationTarget(t, mapping)

	del := h.deliverPiefed(t, group, "in_announce_delete_page_with_summary.json")

	removal, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	require.NoError(t, err, "the moderator's removal is recorded")
	assert.Equal(t, "moderator-discretion", removal["code"])
	assert.Equal(t, "Off topic for this community", removal["reason"])
	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	assert.True(t, errors.IsNotFound(err), "the acceptance is withdrawn, got %v", err)
	h.postRecord(t, piefedLinkPost)
	h.requireProcessed(t, del["id"].(string))
}

// piefedModRemoveReasonless: PieFed's web removal form leaves the reason
// optional (post/forms.py:78-81), a moderator who types none reaches
// mod_remove_post with an empty reason (post/routes.py:1190-1191), and the Delete then
// carries no summary (deletes.py:159-160). Bob is listed in the community's
// moderators collection and is not the author, so it is a removal with no
// reason, never a delete of the author's record.
func piefedModRemoveReasonless(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	servePeerModerators(t, h, piefedPeer, piefedPeer.peerActorID("bob"))
	group, _ := deliverPiefedLinkPost(t, h, "actor_person.json")
	recordPeerPiefedFamily(t, h, piefedPeer)
	mapping, _ := h.postRecord(t, piefedLinkPost)
	communityDID, digest := h.piefedModerationTarget(t, mapping)

	del := h.deliverPiefed(t, group, "in_announce_delete_page_no_summary_moderator.json")
	require.NotContains(t, del["object"].(map[string]any), "summary")

	removal, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	require.NoError(t, err, "a summary-less Delete from a non-author moderator is a removal")
	assert.Equal(t, "moderator-discretion", removal["code"])
	assert.NotContains(t, removal, "reason", "no reason was given")
	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	assert.True(t, errors.IsNotFound(err), "the acceptance is withdrawn, got %v", err)
	_, record := h.postRecord(t, piefedLinkPost)
	assert.Equal(t, "A link post from PieFed", record["title"], "the author's record stays")
	h.requireProcessed(t, del["id"].(string))
}

// peerNativePost subscribes to the peer's community and admits a native Coves
// post by mtAuthorDID into it through the real consumer, engine and enqueuer.
// It returns the community and the digest rkey of the post's acceptance.
func peerNativePost(t *testing.T, h *harness, p peerFixtures) (group *remoteActor, communityDID, digest string) {
	t.Helper()
	ctx := context.Background()
	group = subscribePeer(t, h, p)
	community, err := h.communities.GetByAPGroupID(ctx, p.groupID)
	require.NoError(t, err)
	// These rows are about moderating an admitted post, not posting policy:
	// PieFed's actor_group.json restricts posting to moderators and the
	// harness serves no moderators collection, so open the community first.
	require.NoError(t, h.communities.SetPostingPolicy(ctx, p.groupID, false, nil))
	native := newNativeSide(t, h)
	require.NoError(t, native.dispatcher.HandleEvent(ctx,
		mtPostEventBy(t, mtAuthorDID, mtPostRKey, community.DID, "create", mtPostRev, mtPostCID, mtTimeUS)))
	digest = testDigestRKey(mtPostATURI)
	_, _, err = h.manager.GetRecord(ctx, community.DID, materialize.CollectionAcceptance, digest)
	require.NoError(t, err, "precondition: the native post is accepted into %s", p.groupName)
	mapping, err := h.objects.GetByAPID(ctx, mtPostAPID)
	require.NoError(t, err)
	require.Equal(t, store.OriginBridge, mapping.Origin)
	require.Equal(t, community.DID, mapping.CommunityDID)
	return group, community.DID, digest
}

// piefedNativeActorID is the persona IRI PieFed knows the native author by:
// a remote user's public_url (models.py:1459-1460) is its actor id.
const piefedNativeActorID = mtUserOrigin + "/ap/actor/" + mtAuthorDID

// piefedModNativePostRemoval: a PieFed moderator removing a post that a Coves
// user published into the PieFed community sends the same Announce{Delete
// with summary}, its object the post's public_url, which for a remote post is
// our id. It takes the native-removal path (consent.go:236-297 with a
// bridge-origin postv2 mapping): the acceptance is withdrawn, the removal
// recorded in the community repo, and our mapping stays live.
func piefedModNativePostRemoval(t *testing.T) {
	peerModNativePostRemoval(t, piefedPeer)
}

// peerModNativePostRemoval: the peer's moderator removes a native post with
// in_announce_delete_page_with_summary.json (reason "Off topic for this
// community"), its object replaced with our id.
func peerModNativePostRemoval(t *testing.T, p peerFixtures) {
	h := newHarness(t)
	servePeerModerators(t, h, p, p.peerActorID("bob"))
	group, communityDID, digest := peerNativePost(t, h, p)
	recordPeerPiefedFamily(t, h, p)
	peerRemoveNativePost(t, h, p, group, communityDID, digest, "in_announce_delete_page_with_summary.json",
		"Off topic for this community")
}

// peerModNativePostRemovalFrom is peerModNativePostRemoval with the peer's
// removal fixture named (its reason must be "Off topic for this community").
func peerModNativePostRemovalFrom(t *testing.T, p peerFixtures, fixture string) {
	h := newHarness(t)
	group, communityDID, digest := peerNativePost(t, h, p)
	peerRemoveNativePost(t, h, p, group, communityDID, digest, fixture, "Off topic for this community")
}

// peerRemoveNativePost delivers the peer's removal fixture with its object
// replaced by the native post's id (our id, the post's public_url on the
// peer) and checks the native-removal outcome: the removal recorded with
// wantReason ("" for none), the acceptance withdrawn, our mapping live.
func peerRemoveNativePost(t *testing.T, h *harness, p peerFixtures, group *remoteActor, communityDID, digest, fixture, wantReason string) {
	t.Helper()
	ctx := context.Background()
	del := p.fixture(t, fixture)
	del["object"].(map[string]any)["object"] = mtPostAPID
	require.Equal(t, http.StatusAccepted, h.deliver(group, del))
	h.drain()

	removal, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	require.NoError(t, err, "the native post's removal is recorded")
	assert.Equal(t, "moderator-discretion", removal["code"])
	if wantReason == "" {
		assert.NotContains(t, removal, "reason", "no reason was given")
	} else {
		assert.Equal(t, wantReason, removal["reason"])
	}
	assert.Equal(t, mtPostATURI, removal["subject"].(map[string]any)["uri"])
	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	assert.True(t, errors.IsNotFound(err), "the acceptance is withdrawn, got %v", err)
	mapping, err := h.objects.GetByAPID(ctx, mtPostAPID)
	require.NoError(t, err)
	assert.False(t, mapping.IsDeleted(), "a removal leaves the native post's mapping live")
	h.requireProcessed(t, del["id"].(string))
}

// piefedModUnlockUnban: PieFed's unlock is Announce{Undo{Lock}} carrying the
// Lock inline (shared/tasks/locks.py:85-142), and it clears the lock its
// Announce{Lock} set. PieFed's unban is Announce{Undo{Block}} carrying the
// Block inline (shared/tasks/blocks.py:94-183, is_undo).
//
// The ban here is permanent, which PieFed spells as an expiry of 2100-01-01
// (blocks.py:96-97). The unban is the web route's: expiry = utcnow() and reason
// "Un-banned" (community/routes.py:1735-1736); the API route also sends the
// unban moment (api/alpha/utils/community.py:367, :382-383).
//
// The inner Block's endTime/expires is the UNBAN MOMENT, not the expiry of the
// ban being lifted. Before chunk 29, CommunityBans.Lift
// (store/community_bans.go) refused to lift a standing ban that outlives the
// undone expiry, reading every PieFed unban as a replayed stale Undo (gap
// piefed-unban-read-as-stale-undo). Chunk 29 adds Lift's clause 4: an undone
// moment in the past and not before the row's banned_at is an unban of this
// ban, so it lifts. The ban is backdated to 2026-11-01 so the fixture's unban
// moment (2026-11-03T09:30:12.345678+00:00) falls after it.
func piefedModUnlockUnban(t *testing.T) {
	peerModUnlockUnban(t, piefedPeer, "in_announce_block_person_both_expiry.json",
		"in_announce_undo_block_person_both_expiry.json")
}

// peerUnbanBannedAt is the literal moment a peer-ban row is backdated to, so a
// fixture's literal unban moment (2026-11-03) falls after the ban landed.
var peerUnbanBannedAt = time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)

// peerModUnlockUnban: the peer's lock and unlock of its link post, then its
// permanent ban (blockFixture, expiry forced to 2100-01-01, banned_at
// backdated to 2026-11-01) and unban (undoFixture) of the native author, which
// lifts the ban.
func peerModUnlockUnban(t *testing.T, p peerFixtures, blockFixture, undoFixture string) {
	h := newHarness(t)
	group, communityDID, _ := peerNativePost(t, h, p)

	// Unlock, on the peer's post.
	h.newRemoteActor(p.aliceID, p.fixture(t, "actor_person.json"))
	h.deliverPeer(t, p, group, "in_announce_create_page_link.json")
	post, _ := h.postRecord(t, p.linkPost)
	lock := h.deliverPeer(t, p, group, "in_announce_lock_page.json")
	h.requireProcessed(t, lock["id"].(string))
	lockedBy, locked, found := lockStateFor(t, h.db, post.ATURI)
	require.True(t, found && locked, "precondition: the announced Lock locked post 42")
	require.Equal(t, communityDID, lockedBy)

	unlock := h.deliverPeer(t, p, group, "in_announce_undo_lock_page.json")
	_, locked, found = lockStateFor(t, h.db, post.ATURI)
	assert.True(t, found)
	assert.False(t, locked, "Announce{Undo{Lock}} clears the lock")
	h.requireProcessed(t, unlock["id"].(string))

	// Unban, of the native author: only a ban of one of our personas is
	// recorded (moderation.go:139-188).
	peerBanNativeAuthorPermanently(t, h, p, group, communityDID, blockFixture, nil)
	backdatePeerBan(t, h, communityDID, peerUnbanBannedAt)

	staleBefore := BlockUndoStaleRefused.Value()
	undo, undoneBlockID := peerUnbanNativeAuthor(t, h, p, group, undoFixture, nil)
	assertPeerUnbanLifted(t, h, communityDID, undo, undoneBlockID, staleBefore)
}

// peerBanNativeAuthorPermanently delivers the peer's blockFixture naming the
// native author with the peer's permanent expiry (2100-01-01) under endTime and
// expires, after mutate (when non-nil) edits the Announce and its inner Block.
// It requires the community_bans row and the ban record, and returns the
// delivered Announce.
func peerBanNativeAuthorPermanently(t *testing.T, h *harness, p peerFixtures, group *remoteActor,
	communityDID, blockFixture string, mutate func(announce, block map[string]any)) map[string]any {
	t.Helper()
	announce := p.fixture(t, blockFixture)
	inner := announce["object"].(map[string]any)
	inner["object"] = piefedNativeActorID
	inner["endTime"] = "2100-01-01T00:00:00+00:00"
	inner["expires"] = "2100-01-01T00:00:00+00:00"
	if mutate != nil {
		mutate(announce, inner)
	}
	require.Equal(t, http.StatusAccepted, h.deliver(group, announce))
	h.drain()
	ban, banned := banFor(t, h.db, communityDID, mtAuthorDID)
	require.True(t, banned, "precondition: the announced Block wrote the ban row")
	require.True(t, ban.expires.Valid)
	require.True(t, ban.expires.Time.Equal(time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)),
		"precondition: the ban is the peer's permanent one, stored %s", ban.expires.Time)
	_, _, recorded := banRecord(t, h, communityDID, mtAuthorDID)
	require.True(t, recorded, "precondition: the Block wrote the native persona's ban record")
	h.requireProcessed(t, announce["id"].(string))
	return announce
}

// backdatePeerBan sets the native author's community_bans.banned_at, which the
// database stamps with now() at insert, to the literal at.
func backdatePeerBan(t *testing.T, h *harness, communityDID string, at time.Time) {
	t.Helper()
	result, err := h.db.ExecContext(context.Background(), `
		UPDATE community_bans SET banned_at = $3
		 WHERE community_did = $1 AND subject_did = $2`,
		communityDID, mtAuthorDID, at)
	require.NoError(t, err)
	affected, err := result.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, affected, "backdate the ban row")
}

// peerUnbanNativeAuthor delivers the peer's undoFixture naming the native
// author, after mutate (when non-nil) edits the Announce and its undone Block.
// It returns the delivered Announce and the undone Block's id.
func peerUnbanNativeAuthor(t *testing.T, h *harness, p peerFixtures, group *remoteActor,
	undoFixture string, mutate func(announce, undoneBlock map[string]any)) (map[string]any, string) {
	t.Helper()
	announce := p.fixture(t, undoFixture)
	undoneBlock := announce["object"].(map[string]any)["object"].(map[string]any)
	undoneBlock["object"] = piefedNativeActorID
	if mutate != nil {
		mutate(announce, undoneBlock)
	}
	require.Equal(t, http.StatusAccepted, h.deliver(group, announce))
	h.drain()
	return announce, undoneBlock["id"].(string)
}

// assertPeerUnbanLifted: the unban lifted the native author's ban. The
// community_bans row and the ban record are gone, BlockUndoStaleRefused did
// not move from staleBefore, and the Undo was processed, not skipped as a
// refused stale Undo.
func assertPeerUnbanLifted(t *testing.T, h *harness, communityDID string, undo map[string]any,
	undoneBlockID string, staleBefore int64) {
	t.Helper()
	_, banned := banFor(t, h.db, communityDID, mtAuthorDID)
	assert.False(t, banned, "the peer's unban lifts the ban: the community_bans row is gone")
	_, _, recorded := banRecord(t, h, communityDID, mtAuthorDID)
	assert.False(t, recorded, "and the native persona's ban record is deleted")
	assert.Equal(t, int64(0), BlockUndoStaleRefused.Value()-staleBefore,
		"the unban is not counted as a refused stale Undo{Block}")
	assert.NotContains(t, skipReasonFor(t, h, undoneBlockID, ""), "the exclusion is KEPT")
	h.requireProcessed(t, undo["id"].(string))
}

// assertPeerUnbanRefused: the unban was refused as an Undo of an earlier ban.
// The permanent community_bans row and the ban record stand,
// BlockUndoStaleRefused moved by one from staleBefore, and the Undo was
// skipped with "the exclusion is KEPT".
func assertPeerUnbanRefused(t *testing.T, h *harness, communityDID string, undo map[string]any,
	undoneBlockID string, staleBefore int64) {
	t.Helper()
	ban, banned := banFor(t, h.db, communityDID, mtAuthorDID)
	require.True(t, banned, "the ban row stays: the Undo reverses an earlier ban")
	require.True(t, ban.expires.Valid)
	assert.True(t, ban.expires.Time.Equal(time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)),
		"the standing permanent ban is unchanged, stored %s", ban.expires.Time)
	_, _, recorded := banRecord(t, h, communityDID, mtAuthorDID)
	assert.True(t, recorded, "and the native persona's ban record still stands")
	assert.Equal(t, int64(1), BlockUndoStaleRefused.Value()-staleBefore,
		"the Undo is counted as a refused stale Undo{Block}")
	assert.Contains(t, skipReasonFor(t, h, undoneBlockID, ""), "the exclusion is KEPT")
	h.requireProcessed(t, undo["id"].(string))
}

// piefedModUnbanStaleReplay: clause 4 still refuses a replayed unban over a
// re-ban. PieFed bans the native author (backdated to 2026-11-01) and unbans
// them at 2026-11-03T09:30:12Z, which lifts the ban. The moderators ban them
// again under a new Block, recorded now. The first unban is then replayed
// under a new Announce and Undo id (a dead-letter redrive or a delayed
// redelivery the inbox dedup cannot recognize): its unban moment is before
// the re-ban was recorded, so it is an unban of the EARLIER ban and the re-ban
// stands (store/community_bans.go Lift, residual (a)).
func piefedModUnbanStaleReplay(t *testing.T) {
	h := newHarness(t)
	group, communityDID, _ := peerNativePost(t, h, piefedPeer)
	const blockFixture = "in_announce_block_person_both_expiry.json"
	const undoFixture = "in_announce_undo_block_person_both_expiry.json"

	peerBanNativeAuthorPermanently(t, h, piefedPeer, group, communityDID, blockFixture, nil)
	backdatePeerBan(t, h, communityDID, peerUnbanBannedAt)
	staleBefore := BlockUndoStaleRefused.Value()
	undo, undoneBlockID := peerUnbanNativeAuthor(t, h, piefedPeer, group, undoFixture, nil)
	assertPeerUnbanLifted(t, h, communityDID, undo, undoneBlockID, staleBefore)

	// The re-ban, under a new Announce and Block id; banned_at is now.
	peerBanNativeAuthorPermanently(t, h, piefedPeer, group, communityDID, blockFixture,
		func(announce, block map[string]any) {
			announce["id"] = "https://piefed.test/activities/announce/Rb5aN8cD1eF4gH7"
			block["id"] = "https://piefed.test/activities/block/Rb6zA9bC2dE5fG8"
		})

	// The replay of the first unban, under a new Announce and Undo id.
	staleBefore = BlockUndoStaleRefused.Value()
	replay, replayedBlockID := peerUnbanNativeAuthor(t, h, piefedPeer, group, undoFixture,
		func(announce, _ map[string]any) {
			announce["id"] = "https://piefed.test/activities/announce/Rp7aN0nC3eU6bK9"
			announce["object"].(map[string]any)["id"] = "https://piefed.test/activities/undo/Rp8nD1oB4lO7cK0"
		})
	assertPeerUnbanRefused(t, h, communityDID, replay, replayedBlockID, staleBefore)
}

// piefedModUnbanDelayedOverReban: an unban whose delivery is delayed past a
// re-ban does not lift the re-ban. PieFed bans the native author (backdated to
// 2026-11-01) and unbans them at 2026-11-03T09:30:12Z, but that delivery fails
// and is retried later. Meanwhile the moderators ban them again under a new
// Block, which upserts the still-standing row and records the ban now. The
// delayed unban then arrives: its unban moment is before the re-ban was
// recorded, so it is an unban of the EARLIER ban, and the re-ban stands
// (store/community_bans.go Ban: banned_at is when the ban now in force was
// recorded). Unlike piefedModUnbanStaleReplay, no Lift deletes the row first.
func piefedModUnbanDelayedOverReban(t *testing.T) {
	h := newHarness(t)
	group, communityDID, _ := peerNativePost(t, h, piefedPeer)
	const blockFixture = "in_announce_block_person_both_expiry.json"
	const undoFixture = "in_announce_undo_block_person_both_expiry.json"

	peerBanNativeAuthorPermanently(t, h, piefedPeer, group, communityDID, blockFixture, nil)
	backdatePeerBan(t, h, communityDID, peerUnbanBannedAt)

	// The re-ban, under a new Announce and Block id, over the standing row.
	peerBanNativeAuthorPermanently(t, h, piefedPeer, group, communityDID, blockFixture,
		func(announce, block map[string]any) {
			announce["id"] = "https://piefed.test/activities/announce/Rd3aN6cD9eF2gH5"
			block["id"] = "https://piefed.test/activities/block/Rd4zA7bC0dE3fG6"
		})

	// The delayed unban, generated at 2026-11-03 and delivered only now.
	staleBefore := BlockUndoStaleRefused.Value()
	undo, undoneBlockID := peerUnbanNativeAuthor(t, h, piefedPeer, group, undoFixture, nil)
	assertPeerUnbanRefused(t, h, communityDID, undo, undoneBlockID, staleBefore)
	// The Warn names the standing ban the refusal was judged on, so an operator
	// can see the unban moment falls before the re-ban was recorded.
	logs := h.logs.String()
	assert.True(t, hasLogRecord(logs, "WARN", "announced Undo{Block} reverses a ban that is no longer the one in force",
		map[string]string{
			"subject_did":         mtAuthorDID,
			"undone_expiry":       "2026-11-03T09:30:12.345678Z",
			"standing_expires_at": "2100-01-01T00:00:00Z",
		}), "the refusal is logged with the standing ban's expiry")
	assert.Contains(t, logs, " standing_banned_at=", "and when the standing ban was recorded")
	assert.Contains(t, logs, " now=", "and the clock it was judged at")
	assert.Contains(t, skipReasonFor(t, h, undoneBlockID, ""), "which is not the ban standing there")
}

// piefedModBanBothExpiry: PieFed's community ban is Announce{Block} with the
// expiry under both endTime and expires, removeData and the reason as summary
// (shared/tasks/blocks.py:114-131, :173-183). Naming one of our personas, it
// writes a community_bans row with that expiry read (ap.Object.BanExpiry),
// the reason, and removeData false.
func piefedModBanBothExpiry(t *testing.T) {
	h := newHarness(t)
	peerModBanNativeAuthor(t, h, piefedPeer, "in_announce_block_person_both_expiry.json",
		time.Date(2036, 12, 1, 0, 0, 0, 0, time.UTC), "Repeated spam")
}

// peerModBanNativeAuthor admits a native post into the peer's community, then
// delivers the peer's blockFixture naming the native author, and asserts the
// community_bans row: the peer's community, the literal expiry and reason,
// removeData false. It returns the community's group actor and DID.
func peerModBanNativeAuthor(t *testing.T, h *harness, p peerFixtures, blockFixture string, expiry time.Time, reason string) (group *remoteActor, communityDID string) {
	t.Helper()
	group, communityDID, _ = peerNativePost(t, h, p)
	block := p.fixture(t, blockFixture)
	block["object"].(map[string]any)["object"] = piefedNativeActorID

	require.Equal(t, http.StatusAccepted, h.deliver(group, block))
	h.drain()

	ban, found := banFor(t, h.db, communityDID, mtAuthorDID)
	require.True(t, found, "the ban is recorded")
	assert.Equal(t, p.groupID, ban.communityAPID)
	require.True(t, ban.expires.Valid, "with its expiry")
	assert.True(t, ban.expires.Time.Equal(expiry),
		"expiry %s, stored %s", expiry.Format(time.RFC3339), ban.expires.Time)
	assert.Equal(t, reason, ban.reason)
	assert.False(t, ban.removeData)
	h.requireProcessed(t, block["id"].(string))
	return group, communityDID
}

// piefedModBanDateOnlyExpiry: PieFed's web ban form reads ban_until as a date
// (app/community/forms.py:201) and passes it as the expiry
// (community/routes.py:1674-1675), so ap_datetime sends "2036-12-01+00:00"
// under endTime and expires (utils.py:1892-1893, shared/tasks/blocks.py:125-126).
// Chunk 29 adds the date-plus-offset layout to apTimeLayouts, so the ban is
// recorded with the expiry 2036-12-01T00:00:00Z and the event is processed,
// not poisoned as an unreadable expiry (gap
// piefed-web-ban-date-only-expiry-unparsed, fixed).
func piefedModBanDateOnlyExpiry(t *testing.T) {
	h := newHarness(t)
	unreadableBefore := BlockExpiryUnreadable.Value()
	peerModBanNativeAuthor(t, h, piefedPeer, "in_announce_block_person_date_only_expiry.json",
		time.Date(2036, 12, 1, 0, 0, 0, 0, time.UTC), "Repeated spam")
	assert.Equal(t, int64(0), BlockExpiryUnreadable.Value()-unreadableBefore,
		"the date-only expiry is read, not counted as unreadable")
}

// piefedModUnbanDateOnlyExpiry: a PieFed unban whose inner Block names the
// unban moment as a date ("2026-11-03+00:00", the same ap_datetime spelling
// the web ban form produces) is judged by Lift's clause 4 like any other
// unban moment, so the date must be read. The ban is the peer's permanent one
// (2100-01-01). Recorded 2026-11-01, before the unban moment, it is lifted;
// recorded 2026-11-04, after it, the Undo is of an earlier ban and refused.
// (An unread date reads as no expiry and lifts both, so the second case is
// the one that shows the date was read.)
func piefedModUnbanDateOnlyExpiry(t *testing.T) {
	cases := []struct {
		name     string
		bannedAt time.Time
		lifted   bool
	}{
		{"recorded before the unban moment", time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), true},
		{"recorded after the unban moment", time.Date(2026, 11, 4, 0, 0, 0, 0, time.UTC), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			group, communityDID, _ := peerNativePost(t, h, piefedPeer)
			peerBanNativeAuthorPermanently(t, h, piefedPeer, group, communityDID,
				"in_announce_block_person_both_expiry.json", nil)
			backdatePeerBan(t, h, communityDID, tc.bannedAt)

			staleBefore := BlockUndoStaleRefused.Value()
			undo, undoneBlockID := peerUnbanNativeAuthor(t, h, piefedPeer, group,
				"in_announce_undo_block_person_both_expiry.json",
				func(_, undoneBlock map[string]any) {
					undoneBlock["endTime"] = "2026-11-03+00:00"
					undoneBlock["expires"] = "2026-11-03+00:00"
				})
			if tc.lifted {
				assertPeerUnbanLifted(t, h, communityDID, undo, undoneBlockID, staleBefore)
			} else {
				assertPeerUnbanRefused(t, h, communityDID, undo, undoneBlockID, staleBefore)
			}
		})
	}
}

// piefedModSiteBanViaDeletes pins what reaches Tidepool when a PieFed admin
// bans a local user from the site and purges their content: per-item
// Deletes and no Block. The purge (shared/user.py:160-170 ->
// user/utils.py:29-44) runs delete_post and delete_reply as the BANNED USER,
// with no reason, so each item arrives as Announce{Delete} from the
// community with the author as actor and no summary (deletes.py:146-160,
// :178-200). The site Block itself goes only to instances whose software is
// piefed, pylova, lemmy or mbin (blocks.py:157-163), and Tidepool's nodeinfo
// says "tidepool", so it never arrives. Each item is deleted as the author's
// own delete: record gone, no removal, and no ban row anywhere. Gap
// piefed-site-ban-never-delivered; no fix chunk is named.
func piefedModSiteBanViaDeletes(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	group, _ := deliverPiefedLinkPost(t, h, "actor_person.json")
	h.deliverPiefed(t, group, "in_announce_create_note.json")
	post, _ := h.postRecord(t, piefedLinkPost)
	comment, _ := h.postRecord(t, piefedComment)
	communityDID, digest := h.piefedModerationTarget(t, post)

	for _, fixture := range []string{
		"in_announce_delete_page_no_summary.json",
		"in_announce_delete_note_no_summary.json",
	} {
		del := h.deliverPiefed(t, group, fixture)
		require.NotContains(t, del["object"].(map[string]any), "summary", fixture)
		h.requireProcessed(t, del["id"].(string))
	}

	for _, mapping := range []*store.APObjectMapping{post, comment} {
		after, err := h.objects.GetByAPID(ctx, mapping.APID)
		require.NoError(t, err)
		assert.True(t, after.IsDeleted(), "%s is tombstoned", mapping.APID)
		_, _, err = h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
		assert.True(t, errors.IsNotFound(err), "%s's record is gone, got %v", mapping.APID, err)
	}
	_, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	assert.True(t, errors.IsNotFound(err), "an author-attributed delete records no removal, got %v", err)
	assert.Equal(t, 0, rowCount(t, h.db, "community_bans"), "no ban is recorded")
}

// piefedModUnsupportedAnnounce pins the announced moderation verbs Tidepool
// drops as the named skip "unsupported announced activity type X"
// (handler.go:446-452), processed with no retry, leaving post 42, its
// acceptance and its lock state as they were:
//   - Flag: PieFed re-announces a report it received for a local community
//     to the instances hosting a moderator or the reported author
//     (activitypub/routes.py:1320-1326, :1895-1929); the inner Flag is
//     shared/tasks/flags.py:60-71. Expected; no gap.
//   - Move: a post moved to another community (shared/tasks/pages.py:391-435).
//     Gap piefed-move-post-ignored; no fix chunk is named.
//   - Add with target the featured collection: a pin
//     (shared/tasks/adds.py:56-98, target routes.py:509). Gap
//     piefed-featured-pins-not-ingested; no fix chunk is named.
func piefedModUnsupportedAnnounce(t *testing.T, fixture, kind string) {
	peerModUnsupportedAnnounce(t, piefedPeer, fixture, kind)
}

// peerModUnsupportedAnnounce is piefedModUnsupportedAnnounce on the peer's
// link post with the peer's fixture.
func peerModUnsupportedAnnounce(t *testing.T, p peerFixtures, fixture, kind string) {
	peerModUnsupportedAnnounceWith(t, p, fixture, kind, nil)
}

// peerModUnsupportedAnnounceWith is peerModUnsupportedAnnounce with the
// fixture passed through edit (when non-nil) before it is delivered.
func peerModUnsupportedAnnounceWith(t *testing.T, p peerFixtures, fixture, kind string, edit func(activity map[string]any)) {
	h := newHarness(t)
	ctx := context.Background()
	group, _ := deliverPeerLinkPost(t, h, p, "actor_person.json")
	before, _ := h.postRecord(t, p.linkPost)
	communityDID, digest := h.peerModerationTarget(t, p, before)
	_, acceptedCID, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.NoError(t, err)
	_, postCID, err := h.manager.GetRecord(ctx, before.DID, before.Collection, before.RKey)
	require.NoError(t, err)

	activity := p.fixture(t, fixture)
	if edit != nil {
		edit(activity)
	}
	require.Equal(t, http.StatusAccepted, h.deliver(group, activity))
	h.drain()
	id := activity["id"].(string)

	assert.Contains(t, skipReasonFor(t, h, id, ""), "skipped "+id+": unsupported announced activity type "+kind)
	h.mbinAssertSkipLogged(t, id, id, "unsupported announced activity type "+kind)
	h.requireProcessed(t, id)
	after, _ := h.postRecord(t, p.linkPost)
	assert.Equal(t, before.RKey, after.RKey)
	_, cid, err := h.manager.GetRecord(ctx, after.DID, after.Collection, after.RKey)
	require.NoError(t, err)
	assert.Equal(t, postCID, cid, "the post is unchanged")
	_, cid, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.NoError(t, err, "the acceptance stands")
	assert.Equal(t, acceptedCID, cid)
	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	assert.True(t, errors.IsNotFound(err), "nothing is removed, got %v", err)
	_, _, found := lockStateFor(t, h.db, after.ATURI)
	assert.False(t, found, "no moderation state is written")
}

// peerOutboundApplicationDoc (O3, E). When PieFed first meets an instance it
// GETs the instance origin with Accept application/activity+json and, for a
// document of type Application, stores instance_json['inbox'] (with a
// /inbox fallback) and instance_json['outbox'] read WITHOUT a guard
// (new_instance_profile_task, app/activitypub/util.py:1882-1904): an
// Application document without outbox raises KeyError and the instance row is
// never filled. Tidepool answers at two origins, the bridge origin (served by
// the ingest inbox router, inbox.go handleInstanceActor) and the Coves user
// origin (personas instance.go handleInstanceActor); both documents must be an
// Application with inbox and outbox. This row lives in the ingest runner
// because the bridge origin's apex is only served here. PyLova 0.3.0 reads
// the document the same way (pylova app/activitypub/util.py:1803-1805).
func peerOutboundApplicationDoc(t *testing.T) {
	h := newHarness(t)
	users, err := personas.New(personas.Options{
		DB: h.db, Custodian: h.custodian, UserOrigin: "https://users.test", ServiceActor: h.service,
	})
	require.NoError(t, err)

	for _, origin := range []struct {
		name, url, inbox, outbox string
		handler                  http.Handler
	}{
		{"bridge origin", "https://bridge.test/", "https://bridge.test/inbox", "https://bridge.test/outbox", h.router},
		{"user origin", "https://users.test/", "https://users.test/ap/inbox", "https://users.test/ap/outbox", users},
	} {
		req := httptest.NewRequest(http.MethodGet, origin.url, nil)
		req.Header.Set("Accept", "application/activity+json")
		rec := httptest.NewRecorder()
		origin.handler.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, origin.name)

		var doc map[string]any
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc), origin.name)
		assert.Equal(t, "Application", doc["type"], origin.name)
		assert.Equal(t, origin.inbox, doc["inbox"], "%s: inbox", origin.name)
		assert.Equal(t, origin.outbox, doc["outbox"], "%s: outbox, read unguarded by PieFed and PyLova", origin.name)
	}
}

// More PyLova 0.3.0 ids, for the post and comment rows (pylova
// app/models.py:2369-2380 friendly post ids, :2980-2985 comment ids).
const (
	pylovaImgPost      = "https://pylova.test/c/gardening/p/43/frost-on-the-kale"
	pylovaQuestionPost = "https://pylova.test/c/gardening/p/46/which-bean-grows-best"
	pylovaEventPost    = "https://pylova.test/c/gardening/p/47/seed-swap"
	pylovaComment      = "https://pylova.test/comment/7"
)

// pylovaPostsFriendlyIDNoDomain: PyLova mints a post id as
// <SERVER_URL>/c/<community.name>/p/<id>/<slug> with no @domain (pylova
// app/models.py:2369-2380), and the post materializes under that literal
// friendly id in gardening.
//
// As sent, the Page and Create carry both audience = the community
// (app/shared/tasks/pages.py:192) and to = [the community, Public], so either
// routing branch alone would place the post. Two layers route it: the ingest
// guard communityIRIFrom (internal/ingest/handler.go:592, :794-812) refuses
// an object naming another community than its announcer, and the
// materializer's communityRef (internal/materialize/posts.go:249-268) picks
// the community the post binds to. The variant subtests isolate each branch:
//
//   - audience_absent: no audience anywhere, so only the /c/ fallback over
//     to routes it (the PRD §1.4 path); communityRef must find gardening.
//   - audience_over_to: audience = gardening, to names /c/other first, so
//     only the audience branch places it in gardening, in both layers.
//   - to_names_other_community: no audience, to names /c/other, so only the
//     ingest /c/ fallback produces the guard's named skip.
func pylovaPostsFriendlyIDNoDomain(t *testing.T) {
	const otherCommunity = "https://pylova.test/c/other"
	announceID := "https://pylova.test/activities/announce/Pa3dE6gH9jK2mN5"
	// deliver subscribes, serves alice and delivers the link post after
	// rewriting the Create and Page with edit.
	deliver := func(t *testing.T, edit func(activity map[string]any)) *harness {
		t.Helper()
		h := newHarness(t)
		group := subscribePeer(t, h, pylovaPeer)
		h.newRemoteActor(pylovaAliceID, pylovaPeer.fixture(t, "actor_person.json"))
		activity := pylovaPeer.fixture(t, "in_announce_create_page_link.json")
		create := activity["object"].(map[string]any)
		for _, layer := range []map[string]any{create, create["object"].(map[string]any)} {
			edit(layer)
		}
		require.Equal(t, http.StatusAccepted, h.deliver(group, activity))
		h.drain()
		return h
	}
	requireInGardening := func(t *testing.T, h *harness) {
		t.Helper()
		mapping, record := h.postRecord(t, pylovaLinkPost)
		assert.Equal(t, materialize.CollectionPostV2, mapping.Collection)
		assert.Equal(t, "Slug", record["title"])
		community, err := h.communities.GetByAPGroupID(context.Background(), pylovaGroupID)
		require.NoError(t, err)
		assert.Equal(t, community.DID, mapping.CommunityDID, "the post belongs to gardening")
		h.requireProcessed(t, announceID)
	}

	t.Run("as_sent", func(t *testing.T) {
		requireInGardening(t, deliver(t, func(map[string]any) {}))
	})
	t.Run("audience_absent", func(t *testing.T) {
		h := deliver(t, func(layer map[string]any) {
			require.Contains(t, layer, "audience")
			delete(layer, "audience")
		})
		requireInGardening(t, h)
	})
	t.Run("audience_over_to", func(t *testing.T) {
		h := deliver(t, func(layer map[string]any) {
			require.Equal(t, pylovaGroupID, layer["audience"])
			layer["to"] = []any{otherCommunity, pylovaGroupID, ap.PublicAudience}
		})
		requireInGardening(t, h)
	})
	t.Run("to_names_other_community", func(t *testing.T) {
		h := deliver(t, func(layer map[string]any) {
			delete(layer, "audience")
			layer["to"] = []any{otherCommunity, ap.PublicAudience}
		})
		h.requireProcessed(t, announceID)
		_, err := h.objects.GetByAPID(context.Background(), pylovaLinkPost)
		assert.True(t, errors.IsNotFound(err), "the post is not materialized, got %v", err)
		assert.Contains(t, h.logs.String(), "skipped "+pylovaLinkPost+": announced object names community "+
			otherCommunity+" but was announced by "+pylovaGroupID, "the ingest guard names the mismatch")
	})
}

// pylovaPostsEdit: PyLova's post edit is edit_post -> send_post(edit=True),
// Announce{Update{Page}} with the same id and an updated stamp (pylova
// app/shared/tasks/pages.py:76-80, :213-214, :247-250, :268-282). The ap_id
// keeps the original slug (app/models.py:2373). Title and body (from the
// markdown source "Beer traps **really** work.") change on the same record.
func pylovaPostsEdit(t *testing.T) {
	peerPostsEdit(t, pylovaPeer, "Slug (edited)", "Beer traps really work.",
		"https://pylova.test/activities/announce/Pu1nN4oU7nC0eE3")
}

// pylovaPostsRestore: (a) the author deletes post 42 and restores it:
// restore_post passes no reason (pylova app/shared/post.py:785-802), so the
// Announce{Undo{Delete}} carries no summary (app/shared/tasks/deletes.py:74-80,
// :144-172); the post is back with its acceptance. (b) a moderator removal
// with a reason (app/shared/post.py:1027-1053), then the moderator's restore
// through PyLova's API, which defaults the reason to "Restored by mod"
// (app/api/alpha/utils/post.py:1655-1657) and passes it on (app/shared/
// post.py:1070-1095) as the inner Delete's summary (deletes.py:157-158); the
// removal is lifted and the acceptance comes back. PyLova's web restore passes
// an empty reason (app/post/routes.py:1200), so its inner Delete has no
// summary; that moderator case is the pylova/mod/restore_without_summary row.
func pylovaPostsRestore(t *testing.T) {
	t.Run("author_undo_delete", func(t *testing.T) { peerPostsRestoreAuthor(t, pylovaPeer) })
	t.Run("mod_undo_delete_with_reason", func(t *testing.T) { peerPostsRestoreModerator(t, pylovaPeer) })
}

// pylovaPostsPlatformLabel: a post bridged from PyLova carries
// federatedFrom.platform "pylova" (Q5). PyLova's nodeinfo names "piefed"; its
// 2.1 software.repository (.../PyLova) marks it as PyLova.
func pylovaPostsPlatformLabel(t *testing.T) {
	peerPostsPlatformLabel(t, pylovaPeer, "pylova")
}

// pylovaPostsQuestionEvent pins what happens to PyLova polls and events: they
// are Announce{Create{Question}} and Announce{Create{Event}} (pylova
// app/shared/tasks/pages.py:165-168, :224-246) and are dropped as the named
// skip "unsupported content type X", processed with no retry. A comment on
// the poll is dropped too: the ancestor walk fetches the poll once, served as
// post_to_page renders it (type Question, name deleted, pylova
// app/activitypub/util.py:183-185), refuses it as an unsupported ancestor
// type and stops (internal/materialize/comments.go:16, :189). Q4 decided these
// are not bridged today. Gap pylova-question-event-posts-dropped.
func pylovaPostsQuestionEvent(t *testing.T) {
	peerPostsQuestionEvent(t, pylovaPeer, pylovaQuestionPost, pylovaEventPost, "https://pylova.test/comment/8")
}

// pylovaModNativePostRemoval: PyLova's moderator removal is mod_remove_post
// passing the reason (pylova app/shared/post.py:1027-1053) to delete_object,
// which sends Delete{object: post.public_url(), summary: reason} announced by
// the local community (app/shared/tasks/deletes.py:144-158, :176-195). For a
// post a Coves user published into the PyLova community, public_url() is
// profile_id() = ap_id, our id (app/models.py:2407-2414). It takes the
// native-removal path: removal recorded, acceptance withdrawn, mapping live.
func pylovaModNativePostRemoval(t *testing.T) {
	peerModNativePostRemoval(t, pylovaPeer)
}

// pylovaModRestoreWithoutSummary: PyLova's web moderator remove and restore
// both send no summary. post_delete hands a non-author's delete to
// mod_remove_post with the optional form reason (pylova
// app/post/routes.py:1162-1173, app/post/forms.py:78-81), and post_restore
// calls mod_restore_post with an empty reason for a post its author did not
// delete (app/post/routes.py:1192-1200); delete_object sets the summary only
// for a non-empty reason (app/shared/tasks/deletes.py:157-158). Bob's
// reasonless removal of alice's post is recorded, and his restore lifts it and
// re-accepts the edited record the re-fetch wrote.
func pylovaModRestoreWithoutSummary(t *testing.T) {
	peerModRestoreWithoutSummary(t, pylovaPeer, false, "in_announce_delete_page_no_summary_moderator.json",
		"", "Slug (edited)", "Beer traps really work.")
}

// pylovaModRestoreWithoutSummaryDiscovered is pylovaModRestoreWithoutSummary
// with pylova.test's instances row written only by discovering PyLova's own
// nodeinfo documents: the stored software name stays "piefed" (the 2.1
// document's software.name), so the PieFed-family summary-less restore still
// lifts the removal.
func pylovaModRestoreWithoutSummaryDiscovered(t *testing.T) {
	peerModRestoreWithoutSummary(t, pylovaPeer, true, "in_announce_delete_page_no_summary_moderator.json",
		"", "Slug (edited)", "Beer traps really work.")
}

// pylovaModAuthorRestoreKeepsRemoval: an author's restore cannot lift a
// moderator's removal. Bob removes alice's post with a reason, alice deletes
// her post herself and restores it (pylova app/shared/post.py:745-768,
// :785-802: no reason, so neither inner Delete has a summary). Her post comes
// back, bob's removal stays with its reason and the acceptance stays withdrawn.
func pylovaModAuthorRestoreKeepsRemoval(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	p := pylovaPeer
	servePeerModerators(t, h, p, p.peerActorID("bob"))
	group, _ := deliverPeerLinkPost(t, h, p, "actor_person.json")
	// PyLova reports nodeinfo software.name "piefed", so this is the
	// PieFed-family path where a summary-less restore can lift a removal.
	require.NoError(t, store.NewInstances(h.db).RecordSoftware(ctx, p.host, "piefed", "piefed", "", time.Now()))
	mapping, _ := h.postRecord(t, p.linkPost)
	communityDID, digest := h.peerModerationTarget(t, p, mapping)
	h.deliverPeer(t, p, group, "in_announce_delete_page_with_summary.json")
	_, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	require.NoError(t, err, "precondition: the moderator's removal landed")
	h.deliverPeer(t, p, group, "in_announce_delete_page_no_summary.json")
	deleted, err := h.objects.GetByAPID(ctx, p.linkPost)
	require.NoError(t, err)
	require.True(t, deleted.IsDeleted(), "precondition: the author's delete deleted the post")
	servePeerLinkPage(t, h, p)

	undo := h.deliverPeer(t, p, group, "in_announce_undo_delete_page_no_summary.json")
	undone := undo["object"].(map[string]any)["object"].(map[string]any)
	require.NotContains(t, undone, "summary")

	assert.True(t, hasLogRecord(h.logs.String(), "INFO",
		"summary-less announced undo of a delete is the author's; any moderator removal stays standing",
		map[string]string{"ap_id": p.linkPost, "actor": undone["actor"].(string)}),
		"the declined lift is logged; logs:\n%s", h.logs.String())
	restored, record := h.postRecord(t, p.linkPost)
	assert.Equal(t, mapping.RKey, restored.RKey, "the author's restore brings the post back")
	assert.Equal(t, "Slug", record["title"])
	removal, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	require.NoError(t, err, "the author's restore does not lift the moderator's removal")
	assert.Equal(t, "Off topic for this community", removal["reason"])
	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	assert.True(t, errors.IsNotFound(err), "the acceptance stays withdrawn, got %v", err)
	h.requireProcessed(t, undo["id"].(string))
}

// pylovaModNativeRestoreWithoutSummary: PyLova's web moderator remove and
// restore of a post a Coves user published into the PyLova community, both
// without a summary (as pylovaModRestoreWithoutSummary), their object the
// post's public_url, our id (pylova app/models.py:2407-2414). The removal
// takes the native path; the restore deletes it and re-accepts the version
// we federated.
func pylovaModNativeRestoreWithoutSummary(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	p := pylovaPeer
	servePeerModerators(t, h, p, p.peerActorID("bob"))
	group, communityDID, digest := peerNativePost(t, h, p)
	recordPeerPiefedFamily(t, h, p)
	peerRemoveNativePost(t, h, p, group, communityDID, digest, "in_announce_delete_page_no_summary_moderator.json", "")

	undo := p.fixture(t, "in_announce_undo_delete_page_no_summary_moderator.json")
	undone := undo["object"].(map[string]any)["object"].(map[string]any)
	require.NotContains(t, undone, "summary")
	undone["object"] = mtPostAPID
	require.Equal(t, http.StatusAccepted, h.deliver(group, undo))
	h.drain()

	_, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	assert.True(t, errors.IsNotFound(err), "the restore deletes the native post's removal, got %v", err)
	acceptance, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.NoError(t, err, "the restore re-accepts the native post")
	subject := acceptance["subject"].(map[string]any)
	assert.Equal(t, mtPostATURI, subject["uri"])
	assert.Equal(t, mtPostCID, subject["cid"])
	h.requireProcessed(t, undo["id"].(string))
}

// pylovaModUnlockUnban: PyLova's unlock is Announce{Undo{Lock}} with the Lock
// inline (pylova app/shared/tasks/locks.py:85-142); it clears the lock.
//
// A permanent PyLova ban carries expiry 2100-01-01 (pylova
// app/shared/tasks/blocks.py:96-98), and the web unban sends Undo{Block} whose
// inner Block's endTime/expires is utcnow() (app/community/routes.py:1684-1685,
// blocks.py:114-131; the fixture fixes it at 2026-11-03T09:30:12.345678+00:00).
// The ban subject is user.public_url() (blocks.py:120), for a remote user its
// actor id (app/models.py:1419-1420, app/activitypub/util.py:1071), so our
// persona IRI. Before chunk 29 Tidepool read that unban moment as the reversed
// ban's expiry and CommunityBans.Lift kept the standing ban that outlives it
// (gap pylova-unban-read-as-stale-undo). Chunk 29's Lift clause 4 reads an
// undone moment in the past and not before the row's banned_at (backdated
// here to 2026-11-01) as an unban of this ban, so the ban is lifted.
func pylovaModUnlockUnban(t *testing.T) {
	peerModUnlockUnban(t, pylovaPeer, "in_announce_block_person_2100.json",
		"in_announce_undo_block_person.json")
}

// pylovaModBan2100 is a P pin; no fix is planned. Gap
// pylova-permanent-ban-as-2100-expiry. PyLova's web ban passes expiry None when
// ban_until is left empty (pylova app/community/routes.py:1623-1624,
// app/community/forms.py:204), ban_person turns None into
// datetime(2100, 1, 1) (app/shared/tasks/blocks.py:96-98) and the Block sends
// it as endTime and expires = "2100-01-01T00:00:00+00:00" with removeData
// False (blocks.py:68-74, :114-131).
//
// (a) Naming one of our personas: a community_bans row with the literal expiry
// 2100-01-01T00:00:00Z, not a NULL (permanent) one, and it is in force
// (store/community_bans.go:204-222).
//
// (b) Naming a minted bridged PyLova author with content: a ban record in the
// community repo names the author's DID with the same 2100 expiry
// (ban_record.go handleBridgedSubjectBlock), and removeData false removes
// nothing (upstream_ban.go). No community_bans row for the author, nothing
// purged: the author's post, its acceptance and its mapping stay.
func pylovaModBan2100(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	group, communityDID := peerModBanNativeAuthor(t, h, pylovaPeer, "in_announce_block_person_2100.json",
		time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC), "Spam")
	standing, err := store.NewCommunityBans(h.db).Standing(ctx, communityDID, mtAuthorDID)
	require.NoError(t, err)
	assert.True(t, standing, "P pin (pylova-permanent-ban-as-2100-expiry): the 2100 ban is in force")

	// (b) the bridged author alice, with post 42.
	h.newRemoteActor(pylovaAliceID, pylovaPeer.fixture(t, "actor_person.json"))
	h.deliverPeer(t, pylovaPeer, group, "in_announce_create_page_link.json")
	post, _ := h.postRecord(t, pylovaLinkPost)
	_, digest := h.peerModerationTarget(t, pylovaPeer, post)
	_, acceptedCID, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.NoError(t, err, "precondition: post 42 is accepted")

	// A second ban from the same fixture: fresh gibberish(15) ids
	// (pylova app/shared/tasks/blocks.py:114, app/utils.py:223-224), as each
	// ban mints its own, so the inbox does not read it as a re-delivery.
	block := pylovaPeer.fixture(t, "in_announce_block_person_2100.json")
	inner := block["object"].(map[string]any)
	inner["id"] = "https://pylova.test/activities/block/Bk3lA6cK9aL2iC5"
	inner["object"] = pylovaAliceID
	block["id"] = "https://pylova.test/activities/announce/Bk4nN7oU0aL3iC6"
	require.False(t, inner["removeData"].(bool))
	require.Equal(t, http.StatusAccepted, h.deliver(group, block))
	h.drain()

	h.requireProcessed(t, block["id"].(string))
	alice, err := h.actors.GetByAPActorID(ctx, pylovaAliceID)
	require.NoError(t, err)
	banned, _, ok := banRecord(t, h, communityDID, alice.DID)
	require.True(t, ok, "the bridged author's ban is published as a ban record")
	expiry := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	assertBanRecordFields(t, banned, alice.DID, inner["summary"].(string), &expiry)
	assert.Equal(t, 1, rowCount(t, h.db, "community_bans"), "only the native persona's ban is recorded")
	after, record := h.postRecord(t, pylovaLinkPost)
	assert.False(t, after.IsDeleted(), "the bridged author's post is not purged")
	assert.Equal(t, "Slug", record["title"])
	_, cid, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.NoError(t, err, "the acceptance stands")
	assert.Equal(t, acceptedCID, cid)
	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	assert.True(t, errors.IsNotFound(err), "nothing is removed, got %v", err)
}

// pylovaModDeletedServed200 is a P pin; no fix is planned. Gap
// pylova-deleted-objects-served-200. PyLova's delete_post sets deleted = True
// and leaves the post published (pylova app/shared/post.py:745-768), and
// post_ap answers 403 only for local_only, private or unpublished posts
// (app/activitypub/routes.py:2035-2060, :2068-2070), so the friendly id keeps
// serving a 200 Page with no deleted marker (app/activitypub/util.py:130-214).
// The sweep reads any fetched object as live (sweep.go:122-125): the outcome
// is OutcomeStillLive and the record is kept.
func pylovaModDeletedServed200(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	deliverPeerLinkPost(t, h, pylovaPeer, "actor_person.json")
	mapping, _ := h.postRecord(t, pylovaLinkPost)
	h.serveJSONIRI(pylovaLinkPost, pylovaPeer.fixtureBytes(t, "page_soft_deleted.json"))

	out := h.sweep(pylovaLinkPost)

	assert.Equal(t, OutcomeStillLive, out.Result[0].Outcome,
		"P pin (pylova-deleted-objects-served-200): a soft-deleted PyLova post reads as live")
	assert.Zero(t, out.Deleted)
	h.assertUntouched(pylovaLinkPost)
	_, record := h.postRecord(t, pylovaLinkPost)
	assert.Equal(t, "Slug", record["title"], "the record is kept")
	_, _, err := h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
	require.NoError(t, err)
}

// pylovaModAddRemoveSkip is a P pin; no fix is planned. Gap
// pylova-featured-and-mod-list-ignored. PyLova pins and unpins a post with
// Add/Remove whose target is the community's featured collection (pylova
// app/shared/tasks/adds.py:26-33, removes.py:26-33, both :56-95) and adds and
// removes a moderator with target the moderators collection (adds.py:41-48,
// removes.py:41-48, target :74). Tidepool drops all four as the named skip
// "unsupported announced activity type Add/Remove" (handler.go:446-452):
// post 42, its acceptance and its lock state are untouched.
func pylovaModAddRemoveSkip(t *testing.T) {
	for _, c := range []struct{ fixture, kind string }{
		{"in_announce_add_page_featured.json", "Add"},
		{"in_announce_remove_page_featured.json", "Remove"},
		{"in_announce_add_person_moderators.json", "Add"},
		{"in_announce_remove_person_moderators.json", "Remove"},
	} {
		t.Run(c.fixture, func(t *testing.T) {
			peerModUnsupportedAnnounce(t, pylovaPeer, c.fixture, c.kind)
		})
	}
}

// mbinGroupActor: Mbin's magazine actor document (mbin
// src/Factory/ActivityPub/GroupFactory.php:24-111), with the Mbin-only keys
// postingRestrictedToMods (:76), featured (:54-58), discoverable/indexable
// (:77-78) and attributedTo naming the moderators collection (:71-75),
// becomes the community's profile. name is the magazine title (:44) and the
// description comes from the markdown source (:65-69). sensitive:false (:70)
// gives no content warning.
//
// The served Group's name is set row-locally to "Tech News": the fixture's
// title equals its preferredUsername ("tech"), so a displayName built from
// the slug would pass against it.
//
// The community's preferredUsername pins what EnsureCommunity stores from the
// bare {ID} ref subscribe passes today (internal/ingest/follow.go:443):
// preferredUsernameFor (internal/materialize/actors.go:569-576) reads the ref,
// which carries no preferredUsername, and takes the local part of the minted
// handle. This is accepted cross-peer behaviour, not an Mbin gap: an ID-only
// reference stores the handle label, and entryMatchesCommunity reads the
// stored value only for an id with no path segment
// (internal/ingest/reconcile.go:350-352); Mbin ids are always /m/<name>. The
// served Group's preferredUsername is set row-locally to "Tech", a valid Mbin
// magazine name (mbin src/Utils/RegPatterns.php:9): fakeMinter lowercases it
// into the handle, so the handle's local part "tech" differs from the Group's
// raw value and a subscribe that handed EnsureCommunity the fetched Group
// would store "Tech" and fail. The production value under the real minter is
// pinned by the materialize row mbin/communities/subscribe_preferred_username.
func mbinGroupActor(t *testing.T) {
	h := newHarness(t)
	doc := mbinPeer.fixture(t, "actor_group.json")
	for _, key := range []string{"postingRestrictedToMods", "featured", "discoverable", "indexable"} {
		require.Contains(t, doc, key, "the fixture carries Mbin's extra key %s", key)
	}
	require.Equal(t, "tech", doc["preferredUsername"])
	doc["name"] = "Tech News"
	doc["preferredUsername"] = "Tech"
	subscribePeer(t, h, mbinPeer, withGroupDocument(doc))

	profile := h.communityProfileOf(t, mbinGroupID)
	assert.Equal(t, materialize.CollectionCommunityProfile, profile["$type"])
	assert.Equal(t, "Tech News", profile["displayName"], "displayName is the Group's name, not its preferredUsername")
	assert.Equal(t, "mbin.test", profile["origin"])
	assert.Contains(t, profile["description"], "Technology news and discussion.")
	assert.NotContains(t, profile, "contentWarnings", "sensitive:false labels nothing")
	community, err := h.communities.GetByAPGroupID(context.Background(), mbinGroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateAccepted, community.FollowState)
	bridged, err := h.actors.GetByAPActorID(context.Background(), mbinGroupID)
	require.NoError(t, err)
	handleLocalPart, _, _ := strings.Cut(bridged.Handle, ".")
	require.Equal(t, "tech", handleLocalPart, "fakeMinter lowercases the Group's preferredUsername")
	assert.Equal(t, handleLocalPart, community.PreferredUsername,
		"P pin: subscribe's bare {ID} ref stores the minted handle's local part")
	assert.NotEqual(t, "Tech", community.PreferredUsername,
		"P pin: not the fetched Group's raw preferredUsername")
}

// mbinFollowAccept: Mbin's magazine advertises its shared inbox /f/inbox
// (GroupFactory.php:79-85, config/mbin_routes/activity_pub.yaml:45-48), a
// different path on the magazine's own host. The bridge's Follow goes there
// (subscribe reads SharedInboxOrInbox, internal/ingest/follow.go:465), and
// the outbound resolver's same-authority check (internal/outbound/
// inbox_resolver.go:85-96) accepts it. Mbin's Accept (ActivityJsonBuilder.php:
// 357-389, snapshot FollowTest__testAcceptFollowMagazine) embeds the Follow
// with a non-null to = [the magazine] (:336-355). Signed by the magazine, it
// moves the pending community to accepted: handleAccept (internal/ingest/
// handler.go:688-722) never compares the inner Follow's id, and
// followCommunity (:746-764) checks only that the inner Follow's actor is the
// bridge and its object the signing magazine. The row sets the inner id to
// the bridge's real Follow id so the Accept is the one Mbin would send.
//
// The magazine's own inbox /m/tech/inbox is also captured in this row, so a
// Follow sent there is delivered and fails the inboxURLs assertion rather
// than the subscribe setup.
func mbinFollowAccept(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.captureInboxAt("mbin.test/m/tech/inbox")
	var followID string
	group := subscribePeer(t, h, mbinPeer, leaveFollowPending(&followID))

	h.mu.Lock()
	inboxURLs := append([]string(nil), h.inboxURLs...)
	h.mu.Unlock()
	assert.Equal(t, []string{mbinSharedInbox}, inboxURLs, "the Follow is POSTed to Mbin's /f/inbox")
	resolved, err := outbound.NewInboxResolver(h.client, time.Minute).ResolveInbox(ctx, mbinGroupID)
	require.NoError(t, err, "the same-authority check accepts /f/inbox")
	assert.Equal(t, mbinSharedInbox, resolved)

	accept := mbinPeer.fixture(t, "in_accept_follow_magazine.json")
	inner := accept["object"].(map[string]any)
	require.Equal(t, []any{mbinGroupID}, inner["to"], "Mbin's inner Follow keeps to = [the magazine]")
	require.Equal(t, h.service.ID, inner["actor"])
	inner["id"] = followID

	require.Equal(t, http.StatusAccepted, h.deliver(group, accept))
	h.drain()

	community, err := h.communities.GetByAPGroupID(ctx, mbinGroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateAccepted, community.FollowState)
	h.requireProcessed(t, "https://mbin.test/f/object/6a1f0c2e-4b7d-4e19-9a3c-000000000001")
}

// mbinEmptyOutbox: Mbin answers every magazine outbox with `{}` (mbin
// src/Controller/ActivityPub/Magazine/MagazineOutboxController.php:15-18)
// and a magazine with nothing pinned serves an empty featured collection
// (CollectionFactory.php:128-150). The Accept's follow-accept backfill must
// treat that as an empty history and complete cleanly: last_backfill_at is
// stamped, the community stays accepted, and no backfill error names the
// `{}` outbox as a non-collection.
func mbinEmptyOutbox(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	var followID string
	group := subscribePeer(t, h, mbinPeer, leaveFollowPending(&followID))
	logs := &syncBuffer{}
	options := h.backfillOptions(h.mat, 50)
	options.Logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	backfill, err := NewBackfill(options)
	require.NoError(t, err)
	h.useBackfill(backfill)
	h.serveJSONIRI(mbinPeer.outbox, mbinPeer.fixtureBytes(t, "outbox_empty.json"))
	h.serveJSONIRI(mbinFeatured, mbinPeer.fixtureBytes(t, "collection_pinned_empty.json"))

	accept := mbinPeer.fixture(t, "in_accept_follow_magazine.json")
	accept["object"].(map[string]any)["id"] = followID
	require.Equal(t, http.StatusAccepted, h.deliver(group, accept))
	h.drain()
	backfill.Wait()

	community, err := h.communities.GetByAPGroupID(ctx, mbinGroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateAccepted, community.FollowState)
	assert.GreaterOrEqual(t, h.hitCountIRI(mbinPeer.outbox), 1, "the accept must start a backfill that fetches the outbox")
	assert.NotNil(t, community.LastBackfillAt, "the walk over an empty history completes cleanly; backfill log:\n%s", logs.String())
	assert.NotContains(t, logs.String(), "want a collection type", "the `{}` outbox is not a backfill error")
}

// mbinBareUpdateGroup: a magazine edit reaches us as a BARE Update{Group}
// signed by the editing user, here the owner (ActivityJsonBuilder.php:427-459,
// snapshot UpdateTest__testUpdateMagazine). handleBareCreateUpdate sends a
// Group to applyProfileUpdate (internal/ingest/handler.go:523-529); not
// self-signed, so the Group is re-fetched from its origin
// (internal/ingest/consent.go:90-95), which serves the edited document.
// The snapshot's embedded Group equals the served one, so the row rewrites
// the embedded copy's name and description: only the origin re-fetch yields
// "Technology" and "All things tech.".
func mbinBareUpdateGroup(t *testing.T) {
	h := newHarness(t)
	group := subscribePeer(t, h, mbinPeer)
	require.Equal(t, "tech", h.communityProfileOf(t, mbinGroupID)["displayName"])
	owner := h.newRemoteActor(mbinOwnerID, mbinPeer.fixture(t, "actor_person_owner.json"))
	h.serveActorDoc(mbinGroupID, mbinPeer.fixture(t, "actor_group_updated.json"), &group.key.PublicKey)

	update := mbinPeer.fixture(t, "in_update_magazine.json")
	require.Equal(t, mbinOwnerID, update["actor"], "Mbin signs the Update as the editing user")
	embedded := update["object"].(map[string]any)
	require.Equal(t, "Technology", embedded["name"], "the snapshot embeds the edited Group")
	embedded["name"] = "Technology (embedded copy)"
	embedded["summary"] = "<p>Embedded copy only.</p>\n"
	embedded["source"] = map[string]any{"content": "Embedded copy only.", "mediaType": "text/markdown"}
	// serveActorDoc serves the Group by path on any host (ingest_test.go
	// serveActorDoc), so its hits are counted under the path.
	groupPath := urlPath(t, mbinGroupID)
	hitsBefore := h.hitCount(groupPath)
	require.Equal(t, http.StatusAccepted, h.deliver(owner, update))
	h.drain()

	profile := h.communityProfileOf(t, mbinGroupID)
	assert.Equal(t, "Technology", profile["displayName"], "the origin's title lands, not the embedded copy's")
	assert.Contains(t, profile["description"], "All things tech.")
	assert.NotContains(t, profile["description"], "Embedded copy only.")
	assert.Equal(t, 1, h.hitCount(groupPath)-hitsBefore, "the Group is re-fetched from its origin once")
	h.requireProcessed(t, "https://mbin.test/f/object/6a1f0c2e-4b7d-4e19-9a3c-000000000002")
}

// mbinCommunityDeletion pins a soft-deleted magazine. Magazine::softDelete
// only marks it (mbin src/Entity/Magazine.php:387-391), MagazineController
// keeps serving the Group with 200 (src/Controller/ActivityPub/Magazine/
// MagazineController.php:18-29), and no Delete{Group} is ever built
// (ActivityJsonBuilder.php:231-269). A profile refresh
// (Materializer.RefreshCommunity, internal/materialize/actors.go:504)
// re-fetches the Group once and reads it as live: the community stays
// followed, its profile and posts unchanged.
// P pin (no fix); gap mbin-magazine-deletion-undetectable.
func mbinCommunityDeletion(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	group, _ := deliverPeerLinkPost(t, h, mbinPeer, "actor_person.json")
	h.serveActorDoc(mbinGroupID, mbinPeer.fixture(t, "actor_group_deleted.json"), &group.key.PublicKey)
	groupPath := urlPath(t, mbinGroupID)
	hitsBefore := h.hitCount(groupPath)

	_, err := h.mat.RefreshCommunity(ctx, &ap.Object{ID: mbinGroupID})
	require.NoError(t, err)
	require.Equal(t, 1, h.hitCount(groupPath)-hitsBefore, "the refresh fetches the deleted magazine's Group once")

	community, err := h.communities.GetByAPGroupID(ctx, mbinGroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateAccepted, community.FollowState, "P pin: the deleted magazine stays followed")
	profile := h.communityProfileOf(t, mbinGroupID)
	assert.Equal(t, "tech", profile["displayName"], "P pin: the profile reads as a live magazine")
	_, record := h.postRecord(t, mbinEntry)
	assert.Equal(t, "test", record["title"], "P pin: the magazine's posts stay")
}

// mbinNobotSource: (a) E: #nobot only in an object-form source
// {content, mediaType} opts the author out. (b) P pin: #nobot only in a
// string-form source is not read. Mbin never sends source on a Person
// (PersonFactory.php:24-96); string source is the shape Mbin uses on link
// entries (EntryPageFactory.php:88-89), so both fixtures are synthetic
// field-isolation variants. Tidepool decodes only an object-form source
// (internal/ap/vocab.go:277) and the opt-out scan reads the parsed source,
// summary and tags (internal/materialize/actors.go:639-643), so the string-form
// author is bridged. NEW GAP mbin-users-nobot-string-source-ignored.
func mbinNobotSource(t *testing.T) {
	t.Run("object_source", func(t *testing.T) {
		mbinOptedOutAuthor(t, "actor_person_nobot_source_object.json")
	})
	t.Run("string_source", func(t *testing.T) {
		h := newHarness(t)
		deliverPeerLinkPost(t, h, mbinPeer, "actor_person_nobot_source_string.json")

		_, record := h.postRecord(t, mbinEntry)
		assert.Equal(t, "test", record["title"],
			"P pin (mbin-users-nobot-string-source-ignored): the string-form #nobot author's post is bridged")
		actor, err := h.actors.GetByAPActorID(context.Background(), mbinAliceID)
		require.NoError(t, err)
		assert.Equal(t, store.ConsentStateOK, actor.ConsentState)
	})
}

// mbinDeleted410: Mbin's account deletion is a bare self-Delete{Person}
// with removeData:true (src/Service/ActivityPub/Wrapper/DeleteWrapper.php:
// 75-96, snapshot DeleteTest__testDeleteUser), and the deleted user's actor
// URL answers 410 with a Tombstone body (src/Controller/ActivityPub/User/
// UserController.php:33-39, TombstoneFactory.php:17-28). The inbox accepts
// the self-Delete on the origin's 410 (internal/ingest/inbox.go:353-457) and
// the author's bridged repo is scrubbed.
func mbinDeleted410(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	group := subscribePeer(t, h, mbinPeer)

	key, err := ap.GenerateRSAKey()
	require.NoError(t, err)
	publicPEM, err := ap.EncodePublicKeyPEM(&key.PublicKey)
	require.NoError(t, err)
	erinDoc := mbinPeer.fixture(t, "actor_person.json")
	erinDoc["id"] = mbinErinID
	erinDoc["name"] = "erin"
	erinDoc["preferredUsername"] = "erin"
	erinDoc["inbox"] = mbinErinID + "/inbox"
	erinDoc["outbox"] = mbinErinID + "/outbox"
	erinDoc["url"] = mbinErinID
	erinDoc["following"] = mbinErinID + "/following"
	erinDoc["followers"] = mbinErinID + "/followers"
	erinDoc["publicKey"] = map[string]any{
		"id": mbinErinID + "#main-key", "owner": mbinErinID, "publicKeyPem": string(publicPEM),
	}
	alive, err := json.Marshal(erinDoc)
	require.NoError(t, err)
	tombstone := mbinPeer.fixtureBytes(t, "actor_tombstone_deleted_user.json")
	var gone atomic.Bool
	h.mux.HandleFunc("GET mbin.test/u/erin", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
		if gone.Load() {
			w.WriteHeader(http.StatusGone)
			_, _ = w.Write(tombstone)
			return
		}
		_, _ = w.Write(alive)
	})
	erin := &remoteActor{id: mbinErinID, key: key}

	announce := mbinPeer.fixture(t, "in_announce_create_entry.json")
	create := announce["object"].(map[string]any)
	create["actor"] = mbinErinID
	create["object"].(map[string]any)["attributedTo"] = mbinErinID
	require.Equal(t, http.StatusAccepted, h.deliver(group, announce))
	h.drain()
	mapping, _ := h.postRecord(t, mbinEntry)

	gone.Store(true)
	del := mbinPeer.fixture(t, "in_delete_user.json")
	require.Equal(t, mbinErinID, del["object"], "Mbin's account delete names the user as object")
	require.Equal(t, http.StatusAccepted, h.deliver(erin, del))
	h.drain()

	actor, err := h.actors.GetByAPActorID(ctx, mbinErinID)
	require.NoError(t, err)
	assert.Equal(t, store.ConsentStateDeleted, actor.ConsentState)
	after, err := h.objects.GetByAPID(ctx, mbinEntry)
	require.NoError(t, err)
	assert.True(t, after.IsDeleted(), "the deleted account's post mapping is tombstoned")
	_, _, err = h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
	assert.True(t, errors.IsNotFound(err), "the deleted account's post record is gone, got %v", err)
	h.requireProcessed(t, "https://mbin.test/f/object/6a1f0c2e-4b7d-4e19-9a3c-000000000003")
}

// mbinPostsServiceAuthor: an Mbin bot is a user of type Service
// (src/Controller/Api/OAuth2/CreateClientApi.php:107-136,
// src/Service/UserManager.php:173, PersonFactory.php:33). Mbin's own Create is
// bare and dropped (G5), so the entry arrives as the magazine's
// Announce{Create{Page}} (AnnounceTest__testAnnounceCreateEntry shape) with
// the Service as attributedTo. It is bridged with no bot label.
func mbinPostsServiceAuthor(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	group := subscribePeer(t, h, mbinPeer)
	h.newRemoteActor(mbinNewsbotID, mbinPeer.fixture(t, "actor_service.json"))
	h.deliverPeer(t, mbinPeer, group, "in_announce_create_entry_service.json")

	_, record := h.postRecord(t, mbinServicePost)
	assert.Equal(t, "Daily headlines", record["title"])
	assert.Equal(t, map[string]any{
		"apId":        mbinNewsbotID,
		"instance":    "mbin.test",
		"handle":      "newsbot",
		"displayName": "newsbot",
	}, record["originalAuthor"])
	// The bot label recorded: none. Neither the post nor the author's profile
	// carries labels, and the Service is stored as a person.
	assert.NotContains(t, record, "labels", "no bot label on the post")
	actor, err := h.actors.GetByAPActorID(ctx, mbinNewsbotID)
	require.NoError(t, err)
	assert.Equal(t, store.ActorTypePerson, actor.ActorType)
	assert.Equal(t, store.ConsentStateOK, actor.ConsentState)
	profile, _, err := h.manager.GetRecord(ctx, actor.DID, materialize.CollectionActorProfile, "self")
	require.NoError(t, err)
	assert.Equal(t, "newsbot", profile["displayName"])
	assert.NotContains(t, profile, "labels", "no bot label on the author's profile")
	h.requireProcessed(t, "https://mbin.test/f/object/6a1f0c2e-4b7d-4e19-9a3c-000000000007")
}

// mbinPostsThirdPartyAnnounce (I10, E + R; gap
// mbin-native-entries-only-as-ancestors, G15): a comment by a user on a THIRD
// host (a Lemmy user, carol) on alice's entry in the local magazine is
// re-announced by the magazine as received (mbin
// src/Repository/ActivityRepository.php:193-204,
// src/MessageHandler/ActivityPub/Outbox/GenericAnnounceHandler.php:88,
// ActivityJsonBuilder.php:177-229; snapshot
// AnnounceTest__testAnnounceCreateEntryComment with the author moved). Its
// inReplyTo is Mbin's native entry /m/tech/t/42 (EntryCommentNoteFactory.php:
// 131-134), which starts unmapped: the ancestor walk fetches it from its
// origin once and the comment lands under it. The Note is on a third
// authority from the magazine, so Tidepool re-fetches it from lemmy3.test
// (Handler.resolveDelivered in internal/ingest/handler.go), which serves it.
// R: mbin.test's nodeinfo names "mbin". A native entry that reaches Tidepool
// only through the ancestor walk (its own Announce predates the follow and
// Mbin's outbox is empty) is marked community_announced by the magazine's
// relay, as well as the comment.
func mbinPostsThirdPartyAnnounce(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.serveMbinNodeInfo(t)
	group := subscribePeer(t, h, mbinPeer)
	h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))
	h.newRemoteActor(mbinCarolID, person(mbinCarolID, "carol", nil))
	h.serveJSONIRI(mbinEntry, mbinPeer.fixtureBytes(t, "page_entry.json"))
	_, err := h.objects.GetByAPID(ctx, mbinEntry)
	require.True(t, errors.IsNotFound(err), "precondition: the native entry starts unmapped, got %v", err)

	activity := h.relayMbinThirdHostComment(t, group)

	entry, entryRecord := h.postRecord(t, mbinEntry)
	assert.Equal(t, "test", entryRecord["title"])
	assert.Equal(t, 1, h.hitCountIRI(mbinEntry), "the ancestor walk fetches the entry once")
	comment, record := h.postRecord(t, mbinThirdHostComment)
	assert.Equal(t, materialize.CollectionComment, comment.Collection)
	assert.Equal(t, "origin copy", record["content"], "the comment body is the origin's, not the embedded copy's")
	assert.Equal(t, 1, h.hitCountIRI(mbinThirdHostComment), "the third-host Note is re-fetched from lemmy3.test once")
	entryURI := "at://" + entry.DID + "/" + entry.Collection + "/" + entry.RKey
	reply := record["reply"].(map[string]any)
	assert.Equal(t, entryURI, reply["parent"].(map[string]any)["uri"])
	assert.Equal(t, entryURI, reply["root"].(map[string]any)["uri"])
	carol, err := h.actors.GetByAPActorID(ctx, mbinCarolID)
	require.NoError(t, err)
	assert.Equal(t, comment.DID, carol.DID, "the comment lives in the third-host author's repo")
	h.requireProcessed(t, activity["id"].(string))
	assert.Equal(t, "community_announced", h.arrival(mbinThirdHostComment))
	assert.Equal(t, "community_announced", h.arrival(mbinEntry), "R: the magazine's relay marks its own native entry")
}

// serveMbinNodeInfo serves mbin.test's nodeinfo: the well-known listing
// (Mbin's 2.1 link: route config/mbin_routes/activity_pub.yaml:11-14, links
// src/Controller/ActivityPub/NodeInfoController.php:45-58) and the
// nodeinfo_2_1.json document, whose software.name is "mbin".
func (h *harness) serveMbinNodeInfo(t *testing.T) {
	t.Helper()
	h.serveJSONIRI("https://mbin.test/.well-known/nodeinfo", []byte(
		`{"links":[{"rel":"http://nodeinfo.diaspora.software/ns/schema/2.1","href":"https://mbin.test/nodeinfo/2.1.json"}]}`))
	h.serveJSONIRI("https://mbin.test/nodeinfo/2.1.json", mbinPeer.fixtureBytes(t, "nodeinfo_2_1.json"))
}

// servePeerNodeInfo serves p.host's nodeinfo the way the peer does. PyLova
// serves its own well-known listing (2.0 and 2.1 links) and both documents;
// Mbin is serveMbinNodeInfo; Lemmy 1.0 and 0.19 serve their nodeinfo_2_1.json
// behind a 2.1 link; PieFed, which has no captured document, serves a minimal 2.1
// document naming "piefed". Serve it before subscribePeer: a discovery miss
// is cached for a day.
func (h *harness) servePeerNodeInfo(t *testing.T, p peerFixtures) {
	t.Helper()
	switch p.host {
	case pylovaPeer.host:
		h.serveJSONIRI("https://pylova.test/.well-known/nodeinfo", p.fixtureBytes(t, "nodeinfo_wellknown.json"))
		h.serveJSONIRI("https://pylova.test/nodeinfo/2.0", p.fixtureBytes(t, "nodeinfo_2_0.json"))
		h.serveJSONIRI("https://pylova.test/nodeinfo/2.1", p.fixtureBytes(t, "nodeinfo_2_1.json"))
		return
	case mbinPeer.host:
		h.serveMbinNodeInfo(t)
		return
	}
	var document []byte
	switch p.host {
	case piefedPeer.host:
		document = []byte(`{"version":"2.1","software":{"name":"piefed","version":"1.8.8"},"protocols":["activitypub"]}`)
	case lemmy10Peer.host, lemmy019Peer.host:
		document = p.fixtureBytes(t, "nodeinfo_2_1.json")
	default:
		t.Fatalf("no nodeinfo for peer %s", p.host)
	}
	h.serveJSONIRI("https://"+p.host+"/.well-known/nodeinfo", []byte(
		`{"links":[{"rel":"http://nodeinfo.diaspora.software/ns/schema/2.1","href":"https://`+p.host+`/nodeinfo/2.1"}]}`))
	h.serveJSONIRI("https://"+p.host+"/nodeinfo/2.1", document)
}

// relayMbinThirdHostComment delivers the magazine's relay of carol's comment
// (in_announce_create_entry_comment_third_host.json) and drains. The embedded
// Note is on another authority than the announcing magazine, so Tidepool
// re-fetches it from its own origin; carol's instance serves it with a
// different body than the embedded copy, so only the re-fetch yields
// "origin copy".
func (h *harness) relayMbinThirdHostComment(t *testing.T, group *remoteActor) map[string]any {
	t.Helper()
	activity := mbinPeer.fixture(t, "in_announce_create_entry_comment_third_host.json")
	served := deepCopyJSON(t, activity["object"].(map[string]any)["object"].(map[string]any))
	require.Equal(t, "test", served["source"].(map[string]any)["content"])
	served["content"] = "<p>origin copy</p>\n"
	served["source"] = map[string]any{"content": "origin copy", "mediaType": "text/markdown"}
	served["contentMap"] = map[string]any{"en": "<p>origin copy</p>\n"}
	h.serveObjectIRI(mbinThirdHostComment, served)
	require.Equal(t, http.StatusAccepted, h.deliver(group, activity))
	h.drain()
	return activity
}

// mbinPostsMicroblogNote pins Mbin's microblog post: a magazine
// Announce{Create{Note}} with inReplyTo null (PostNoteFactory.php, snapshot
// AnnounceTest__testAnnounceCreatePost). Tidepool reads every announced Note
// as a comment and drops one with no parent as the named skip
// "comment has no inReplyTo" (Handler.materializeContent in
// internal/ingest/handler.go routes a Note to the comment path; internal/materialize/comments.go:50-52),
// processed with no retry. P pin (Q4); gap mbin-microblog-note-dropped.
func mbinPostsMicroblogNote(t *testing.T) {
	h := newHarness(t)
	group := subscribePeer(t, h, mbinPeer)
	h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))

	activity := h.deliverPeer(t, mbinPeer, group, "in_announce_create_post.json")
	require.Nil(t, activity["object"].(map[string]any)["object"].(map[string]any)["inReplyTo"])

	assert.Contains(t, skipReasonFor(t, h, mbinMicroblog, ""), "skipped "+mbinMicroblog+": comment has no inReplyTo")
	h.mbinAssertSkipLogged(t, mbinActivity+"05", mbinMicroblog, "comment has no inReplyTo")
	h.requireProcessed(t, mbinActivity+"05")
	_, err := h.objects.GetByAPID(context.Background(), mbinMicroblog)
	assert.True(t, errors.IsNotFound(err), "P pin (mbin-microblog-note-dropped): the microblog post is not mapped, got %v", err)
	assert.Equal(t, 0, h.firehoseOpCount(materialize.CollectionPostV2))
	assert.Equal(t, 0, h.firehoseOpCount(materialize.CollectionComment))
}

// mbinDeliverBare delivers activity signed by actor through deliver (the
// bridge /inbox or the persona inbox), drains, and checks the G5 drop:
// a processed skip with dropBareContent's reason and ContentBareDropped +1.
func (h *harness) mbinDeliverBare(t *testing.T, deliver func(*remoteActor, map[string]any) int,
	actor *remoteActor, activity map[string]any) {
	t.Helper()
	id := activity["id"].(string)
	droppedBefore := ContentBareDropped.Value()
	require.Equal(t, http.StatusAccepted, deliver(actor, activity))
	h.drain()
	assert.Equal(t, int64(1), ContentBareDropped.Value()-droppedBefore, "ContentBareDropped +1 for %s", id)
	assert.Contains(t, skipReasonFor(t, h, id, ""), "skipped "+id+": "+mbinBareContentReason)
	h.mbinAssertSkipLogged(t, id, id, mbinBareContentReason)
	h.requireProcessed(t, id)
}

// mbinPostsBareCreatePage pins Mbin's own entry Create: it is BARE, signed
// by the author and sent to every follower inbox (mbin
// src/MessageHandler/ActivityPub/Outbox/CreateHandler.php:59-76,
// ActivityJsonBuilder.php:84-107; snapshot CreateTest__testCreateEntry), not
// the magazine's Announce. Tidepool materializes content only from the
// community's Announce: handleBareCreateUpdate drops it with dropBareContent
// (internal/ingest/handler.go:519-525). No record, ContentBareDropped +1.
// Gap mbin-bare-create-page-dropped (G5, Q1 deferred).
func mbinPostsBareCreatePage(t *testing.T) {
	h := newHarness(t)
	subscribePeer(t, h, mbinPeer)
	alice := h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))

	h.mbinDeliverBare(t, h.deliver, alice, mbinPeer.fixture(t, "in_create_entry.json"))

	_, err := h.objects.GetByAPID(context.Background(), mbinEntry)
	assert.True(t, errors.IsNotFound(err), "P pin (mbin-bare-create-page-dropped): no record, got %v", err)
	assert.Equal(t, 0, h.firehoseOpCount(materialize.CollectionPostV2))
}

// mbinPostsBareUpdate pins Mbin's entry edit: a BARE Update{Page} by the
// author (ActivityJsonBuilder.php:403-425; snapshot UpdateTest__testUpdateEntry,
// title "test (edited)"). Dropped by dropBareContent
// (internal/ingest/handler.go:519-525), ContentBareDropped +1 per delivery:
// (a) an unmapped entry gets no record; (b) an entry already bridged from
// the magazine's Announce keeps its title. Gap mbin-bare-update-dropped (G5,
// Q1 deferred).
func mbinPostsBareUpdate(t *testing.T) {
	t.Run("unmapped", func(t *testing.T) {
		h := newHarness(t)
		subscribePeer(t, h, mbinPeer)
		alice := h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))

		h.mbinDeliverBare(t, h.deliver, alice, mbinPeer.fixture(t, "in_update_entry.json"))

		_, err := h.objects.GetByAPID(context.Background(), mbinEntry)
		assert.True(t, errors.IsNotFound(err), "P pin (mbin-bare-update-dropped): no record, got %v", err)
		assert.Equal(t, 0, h.firehoseOpCount(materialize.CollectionPostV2))
	})
	t.Run("bridged", func(t *testing.T) {
		h := newHarness(t)
		_, alice := deliverPeerLinkPost(t, h, mbinPeer, "actor_person.json")
		before, _ := h.postRecord(t, mbinEntry)
		_, cidBefore, err := h.manager.GetRecord(context.Background(), before.DID, before.Collection, before.RKey)
		require.NoError(t, err)

		update := mbinPeer.fixture(t, "in_update_entry.json")
		require.Equal(t, "test (edited)", update["object"].(map[string]any)["name"])
		h.mbinDeliverBare(t, h.deliver, alice, update)

		after, record := h.postRecord(t, mbinEntry)
		assert.Equal(t, "test", record["title"], "P pin (mbin-bare-update-dropped): the edit is not applied")
		_, cidAfter, err := h.manager.GetRecord(context.Background(), after.DID, after.Collection, after.RKey)
		require.NoError(t, err)
		assert.Equal(t, cidBefore, cidAfter, "the record is unchanged")
	})
}

// mbinCommentsBareCreateNote pins an Mbin user's reply to a native Coves post
// in the magazine: Mbin sends its comment Create BARE (CreateHandler.php:59-76,
// ActivityJsonBuilder.php:84-107; snapshot CreateTest__testCreateEntryComment)
// with audience /m/tech (EntryCommentNoteFactory.php:47-133) to the follower
// inboxes and to the replied-to author, here the Coves persona's inbox. The
// fixture's inReplyTo is rewritten to the native post's id and its to names
// the native post's persona in place of alice, as Mbin addresses the
// replied-to author. A persona advertises the user origin's /ap/inbox as its
// inbox and shared inbox (internal/personas/serving.go:26, :319-336), and
// that origin mounts ingest's InboxHandler (cmd/tidepool/main.go:749), the
// same handleInbox as the bridge /inbox; the persona_inbox half posts there
// through deliverToUserInbox. Each delivery, to the bridge /inbox and to the
// persona inbox, is dropped by dropBareContent
// (internal/ingest/handler.go:519-525): no comment, ContentBareDropped +1, the
// native post's acceptance stands. Gap mbin-bare-create-comment-dropped (G5,
// Q1 deferred).
func mbinCommentsBareCreateNote(t *testing.T) {
	for _, tc := range []struct {
		name         string
		personaInbox bool
	}{
		{"inbox", false},
		{"persona_inbox", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			_, communityDID, digest := peerNativePost(t, h, mbinPeer)
			_, acceptedCID, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
			require.NoError(t, err)
			alice := h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))

			create := mbinPeer.fixture(t, "in_create_entry_comment.json")
			note := create["object"].(map[string]any)
			require.Equal(t, mbinGroupID, note["audience"])
			note["inReplyTo"] = mtPostAPID
			require.Equal(t, []any{ap.PublicAudience, mbinAliceID}, create["to"])
			for _, addressed := range []map[string]any{create, note} {
				addressed["to"] = []any{ap.PublicAudience, piefedNativeActorID}
			}
			deliver := h.deliver
			if tc.personaInbox {
				deliver = h.deliverToUserInbox
			}
			h.mbinDeliverBare(t, deliver, alice, create)

			_, err = h.objects.GetByAPID(ctx, mbinComment)
			assert.True(t, errors.IsNotFound(err), "P pin (mbin-bare-create-comment-dropped): no comment, got %v", err)
			assert.Equal(t, 0, h.firehoseOpCount(materialize.CollectionComment))
			_, cid, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
			require.NoError(t, err, "the native post's acceptance stands")
			assert.Equal(t, acceptedCID, cid)
		})
	}
}

// mbinDirectBlockReason is directBlockIgnoredReason (internal/ingest/
// moderation.go:108-111), the skip for a direct Block that is not a home site
// ban with removeData.
const mbinDirectBlockReason = "a directly delivered Block other than a home site ban with removeData authorizes nothing here"

// mbinBareModeration delivers fixture, signed by signer, to the bridge /inbox
// after alice's entry /m/tech/t/42 was bridged from the magazine's Announce,
// and checks it is a processed skip with "unsupported activity type <kind>"
// (internal/ingest/handler.go:324-325) that leaves the entry, its acceptance
// and its lock state as they were and moves neither VoteBareDropped nor
// ContentBareDropped.
func mbinBareModeration(t *testing.T, signerID string, signerDoc func(t *testing.T) map[string]any, fixture, kind string) {
	peerBareModeration(t, mbinPeer, signerID, signerDoc, fixture, kind)
}

// peerBareModeration is mbinBareModeration for the peer p: fixture is
// delivered bare after the peer's link post p.linkPost was bridged.
func peerBareModeration(t *testing.T, p peerFixtures, signerID string, signerDoc func(t *testing.T) map[string]any, fixture, kind string) {
	h := newHarness(t)
	ctx := context.Background()
	deliverPeerLinkPost(t, h, p, "actor_person.json")
	signer := h.newRemoteActor(signerID, signerDoc(t))
	before, _ := h.postRecord(t, p.linkPost)
	communityDID, digest := h.peerModerationTarget(t, p, before)
	_, acceptedCID, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.NoError(t, err)
	_, postCID, err := h.manager.GetRecord(ctx, before.DID, before.Collection, before.RKey)
	require.NoError(t, err)

	activity := p.fixture(t, fixture)
	require.Equal(t, kind, activity["type"], "%s is delivered bare", fixture)
	id := activity["id"].(string)
	votesBefore, contentBefore := VoteBareDropped.Value(), ContentBareDropped.Value()
	require.Equal(t, http.StatusAccepted, h.deliver(signer, activity))
	h.drain()

	assert.Contains(t, skipReasonFor(t, h, id, ""), "skipped "+id+": unsupported activity type "+kind)
	h.mbinAssertSkipLogged(t, id, id, "unsupported activity type "+kind)
	h.requireProcessed(t, id)
	assert.Equal(t, int64(0), VoteBareDropped.Value()-votesBefore, "VoteBareDropped does not move")
	assert.Equal(t, int64(0), ContentBareDropped.Value()-contentBefore, "ContentBareDropped does not move")
	// The community-side checks come first and none is fatal, so a regression
	// that also deletes the entry still reports each of them.
	_, cid, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	if assert.NoError(t, err, "the acceptance stands") {
		assert.Equal(t, acceptedCID, cid, "the acceptance stands unchanged")
	}
	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	assert.True(t, errors.IsNotFound(err), "nothing is removed, got %v", err)
	_, _, found := lockStateFor(t, h.db, before.ATURI)
	assert.False(t, found, "no moderation state is written")
	after, _ := h.postRecord(t, p.linkPost)
	_, cid, err = h.manager.GetRecord(ctx, after.DID, after.Collection, after.RKey)
	require.NoError(t, err)
	assert.Equal(t, postCID, cid, "the entry is unchanged")
}

func mbinOwnerDoc(t *testing.T) map[string]any { return mbinPeer.fixture(t, "actor_person_owner.json") }
func mbinBobDoc(*testing.T) map[string]any     { return person(mbinBobID, "bob", nil) }

// mbinModBareAddRemoveFlagSkip (E). Mbin sends a report BARE: FlagHandler
// builds the Flag and delivers it to the magazine's and the reported author's
// inboxes with no Announce (mbin src/MessageHandler/ActivityPub/Outbox/
// FlagHandler.php:66-68, ActivityJsonBuilder.php:294-334; snapshot
// FlagTest__testFlagEntry). The DoD names Announce{Flag}; Mbin never wraps
// its own Flag, so the bare shape is what is pinned and no Group wrapper is
// invented. Pins/unpins (target the featured collection /m/tech/pinned) and
// moderator adds/removes (target /m/tech/moderators) are also bare, signed by
// the moderator (Outbox/AddHandler.php:62-64, RemoveHandler.php,
// ActivityJsonBuilder.php:271-292; snapshots AddHandlerTest__testAddPinnedPost,
// testRemovePinnedPost, testAddModerator, testRemoveModerator). Tidepool drops
// each as "unsupported activity type <type>" (internal/ingest/handler.go:
// 324-325): processed, no retry, the entry untouched.
func mbinModBareAddRemoveFlagSkip(t *testing.T) {
	for _, c := range []struct {
		fixture, kind, signer string
		doc                   func(*testing.T) map[string]any
	}{
		{"in_flag_entry.json", "Flag", mbinBobID, mbinBobDoc},
		{"in_add_pinned_entry.json", "Add", mbinOwnerID, mbinOwnerDoc},
		{"in_remove_pinned_entry.json", "Remove", mbinOwnerID, mbinOwnerDoc},
		{"in_add_moderator.json", "Add", mbinOwnerID, mbinOwnerDoc},
		{"in_remove_moderator.json", "Remove", mbinOwnerID, mbinOwnerDoc},
	} {
		t.Run(c.fixture, func(t *testing.T) {
			mbinBareModeration(t, c.signer, c.doc, c.fixture, c.kind)
		})
	}
}

// mbinModInstanceBan is a P pin; no fix is planned. Gap
// mbin-instance-ban-ignored. Mbin's instance (site) ban is a Block by the
// admin with target the instance URL https://mbin.test and no removeData
// (mbin ActivityJsonBuilder.php:461-493, User branch :472-475;
// InstanceFactory.php:51-54), sent to every inbox the banned user interacted
// with (Outbox/BlockHandler.php:99-110). With no removeData it is not a home
// site ban (internal/ingest/upstream_ban.go:142-146), so the direct Block is
// ignored with directBlockIgnoredReason (handler.go:295-311,
// moderation.go:101-111), BlockDirectIgnored +1:
// (a) the ban of bob, whom the bridge has never seen;
// (b) the ban of alice, a bridged Mbin author: her bridged entry stays live.
func mbinModInstanceBan(t *testing.T) {
	deliverBan := func(t *testing.T, h *harness, subject string) map[string]any {
		t.Helper()
		owner := h.newRemoteActor(mbinOwnerID, mbinOwnerDoc(t))
		block := mbinPeer.fixture(t, "in_block_user_instance.json")
		require.NotContains(t, block, "removeData", "Mbin's instance ban carries no removeData")
		require.Equal(t, "https://mbin.test", block["target"])
		block["object"] = subject
		ignoredBefore := BlockDirectIgnored.Value()
		require.Equal(t, http.StatusAccepted, h.deliver(owner, block))
		h.drain()
		id := block["id"].(string)
		assert.Equal(t, int64(1), BlockDirectIgnored.Value()-ignoredBefore, "BlockDirectIgnored +1")
		assert.Contains(t, skipReasonFor(t, h, id, ""), "skipped "+id+": "+mbinDirectBlockReason)
		h.mbinAssertSkipLogged(t, id, id, mbinDirectBlockReason)
		h.requireProcessed(t, id)
		return block
	}
	t.Run("unknown_user", func(t *testing.T) {
		h := newHarness(t)
		subscribePeer(t, h, mbinPeer)
		deliverBan(t, h, mbinBobID)
		assert.Equal(t, 0, rowCount(t, h.db, "community_bans"), "no ban is recorded")
	})
	t.Run("bridged_author", func(t *testing.T) {
		h := newHarness(t)
		ctx := context.Background()
		deliverPeerLinkPost(t, h, mbinPeer, "actor_person.json")
		before, _ := h.postRecord(t, mbinEntry)
		communityDID, digest := h.peerModerationTarget(t, mbinPeer, before)

		deliverBan(t, h, mbinAliceID)

		after, record := h.postRecord(t, mbinEntry)
		assert.Equal(t, before.RKey, after.RKey)
		assert.Equal(t, "test", record["title"], "P pin (mbin-instance-ban-ignored): the banned author's entry stays live")
		_, _, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
		assert.NoError(t, err, "the acceptance stands")
		_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
		assert.True(t, errors.IsNotFound(err), "nothing is removed, got %v", err)
		assert.Equal(t, 0, rowCount(t, h.db, "community_bans"), "no ban is recorded")
	})
}

// mbinModBareLock is a P pin. Gap mbin-lock-bare-ignored (G5, Q1 deferred).
// Mbin's moderator lock is a BARE Lock signed by the moderator, sent to the
// magazine audience (mbin Outbox/LockHandler.php:80-89,
// ActivityJsonBuilder.php:495-518; snapshot LockTest__testLockEntryByModerator),
// and the unlock is a bare Undo{Lock} with the Lock inline (LockHandler.php:
// 82-87, ActivityJsonBuilder.php:145-175; hand-derived fixture).
//   - bare Lock: no bare branch takes it, "unsupported activity type Lock"
//     (internal/ingest/handler.go:324-325); no lock, neither VoteBareDropped
//     nor ContentBareDropped moves.
//   - bare Undo{Lock}: handleUndo reaches handleLock with no announcer and
//     skips the inner Lock "bare lock is not a community decision; only an
//     announced lock is" (moderation.go:567-573).
//   - Mbin also reports a lock as commentsEnabled:false on the entry it serves
//     (EntryPageFactory.php:78). Fetched by the ancestor walk under a relayed
//     comment, the locked entry is materialized with no lock state: Tidepool
//     never reads commentsEnabled (internal/ap/vocab.go:177 parses it, nothing
//     consumes it).
func mbinModBareLock(t *testing.T) {
	t.Run("lock", func(t *testing.T) {
		mbinBareModeration(t, mbinOwnerID, mbinOwnerDoc, "in_lock_entry_by_moderator.json", "Lock")
	})
	t.Run("undo_lock", func(t *testing.T) {
		h := newHarness(t)
		deliverPeerLinkPost(t, h, mbinPeer, "actor_person.json")
		owner := h.newRemoteActor(mbinOwnerID, mbinOwnerDoc(t))
		undo := mbinPeer.fixture(t, "in_undo_lock_entry_by_moderator.json")
		lockID := undo["object"].(map[string]any)["id"].(string)
		require.Equal(t, mbinActivity+"20", lockID, "the inner Lock is in_lock_entry_by_moderator.json's")
		votesBefore, contentBefore := VoteBareDropped.Value(), ContentBareDropped.Value()
		require.Equal(t, http.StatusAccepted, h.deliver(owner, undo))
		h.drain()

		assert.Contains(t, skipReasonFor(t, h, lockID, ""),
			"skipped "+lockID+": bare lock is not a community decision; only an announced lock is")
		h.mbinAssertSkipLogged(t, undo["id"].(string), lockID,
			"bare lock is not a community decision; only an announced lock is")
		h.requireProcessed(t, undo["id"].(string))
		assert.Equal(t, int64(0), VoteBareDropped.Value()-votesBefore, "VoteBareDropped does not move")
		assert.Equal(t, int64(0), ContentBareDropped.Value()-contentBefore, "ContentBareDropped does not move")
		post, _ := h.postRecord(t, mbinEntry)
		_, _, found := lockStateFor(t, h.db, post.ATURI)
		assert.False(t, found, "no moderation state is written")
	})
	t.Run("comments_enabled_false", func(t *testing.T) {
		h := newHarness(t)
		group := subscribePeer(t, h, mbinPeer)
		h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))
		h.newRemoteActor(mbinCarolID, person(mbinCarolID, "carol", nil))
		locked := mbinPeer.fixture(t, "page_entry_locked.json")
		require.Equal(t, false, locked["commentsEnabled"])
		h.serveJSONIRI(mbinEntry, mbinPeer.fixtureBytes(t, "page_entry_locked.json"))
		activity := mbinPeer.fixture(t, "in_announce_create_entry_comment_third_host.json")
		h.serveObjectIRI(mbinThirdHostComment, deepCopyJSON(t, activity["object"].(map[string]any)["object"].(map[string]any)))

		require.Equal(t, http.StatusAccepted, h.deliver(group, activity))
		h.drain()

		entry, _ := h.postRecord(t, mbinEntry)
		assert.Equal(t, 1, h.hitCountIRI(mbinEntry), "the ancestor walk fetched the locked entry")
		_, _, found := lockStateFor(t, h.db, entry.ATURI)
		assert.False(t, found, "P pin (mbin-lock-bare-ignored): commentsEnabled:false sets no lock")
		h.postRecord(t, mbinThirdHostComment)
		h.requireProcessed(t, activity["id"].(string))
	})
}

// mbinModBareMagazineBan is a P pin. Gap mbin-magazine-ban-bare-ignored (G5,
// Q1 deferred). Mbin's magazine ban is a BARE Block by the moderator, object
// the banned user, target the magazine (mbin ActivityJsonBuilder.php:461-493,
// MagazineBan branch :466-471; snapshot BlockTest__testBlockUser), and the
// unban a bare Undo{Block} with the Block inline (BlockHandler.php:88-91;
// snapshot UndoTest__testUndoBlockUser), both sent to the magazine audience
// (BlockHandler.php:95). Here the banned user is the Coves persona of a
// native post's author. The bare Block is ignored with
// directBlockIgnoredReason (internal/ingest/handler.go:295-311,
// moderation.go:101-111) and the bare Undo{Block} too (consent.go:356-366),
// BlockDirectIgnored +1 each. The bare Block writes no community_bans row;
// for the bare Undo{Block} a standing ban of the same persona is seeded first
// (store CommunityBans.Ban) and it survives the Undo.
func mbinModBareMagazineBan(t *testing.T) {
	for _, c := range []struct {
		name, fixture string
		block         func(activity map[string]any) map[string]any
		seedBan       bool
	}{
		{"block", "in_block_user_magazine_ban.json", func(a map[string]any) map[string]any { return a }, false},
		{"undo_block", "in_undo_block_user_magazine_ban.json", func(a map[string]any) map[string]any {
			return a["object"].(map[string]any)
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			_, communityDID, _ := peerNativePost(t, h, mbinPeer)
			if c.seedBan {
				_, _, err := store.NewCommunityBans(h.db).Ban(context.Background(), store.CommunityBan{
					CommunityDID: communityDID, SubjectDID: mtAuthorDID,
					CommunityAPID: mbinGroupID, Reason: "seeded standing ban",
				})
				require.NoError(t, err)
				_, banned := banFor(t, h.db, communityDID, mtAuthorDID)
				require.True(t, banned, "precondition: the persona is banned")
			}
			owner := h.newRemoteActor(mbinOwnerID, mbinOwnerDoc(t))
			activity := mbinPeer.fixture(t, c.fixture)
			block := c.block(activity)
			require.Equal(t, "Block", block["type"])
			require.Equal(t, mbinGroupID, block["target"])
			block["object"] = piefedNativeActorID
			blockID := block["id"].(string)

			ignoredBefore := BlockDirectIgnored.Value()
			require.Equal(t, http.StatusAccepted, h.deliver(owner, activity))
			h.drain()

			assert.Equal(t, int64(1), BlockDirectIgnored.Value()-ignoredBefore, "BlockDirectIgnored +1")
			assert.Contains(t, skipReasonFor(t, h, blockID, ""), "skipped "+blockID+": "+mbinDirectBlockReason)
			h.mbinAssertSkipLogged(t, activity["id"].(string), blockID, mbinDirectBlockReason)
			h.requireProcessed(t, activity["id"].(string))
			ban, banned := banFor(t, h.db, communityDID, mtAuthorDID)
			if c.seedBan {
				assert.True(t, banned, "P pin (mbin-magazine-ban-bare-ignored): the seeded ban survives the bare Undo{Block}")
				assert.Equal(t, "seeded standing ban", ban.reason)
				assert.Equal(t, 1, rowCount(t, h.db, "community_bans"))
			} else {
				assert.False(t, banned, "P pin (mbin-magazine-ban-bare-ignored): no ban row")
				assert.Equal(t, 0, rowCount(t, h.db, "community_bans"))
			}
		})
	}
}

// mbinModCrossHostDelete is a P pin. Gap mbin-mod-removal-cross-host-ignored
// (G5, Q1 deferred). An Mbin moderator removing a post a Coves user
// published into the magazine sends a BARE Delete{Tombstone} signed by the
// moderator (mbin DeleteWrapper.php:98-106: summary " " for a non-author,
// bare for a local moderator; snapshot DeleteTest__testDeleteEntryByModerator),
// its object rewritten to the native post's id. Echo suppression
// (internal/ingest/handler.go:267-283) does not claim it: the activity and its
// signer are Mbin's, only the object is ours. authorizeDelete then refuses it
// as cross-authority (consent.go:680-686: a bare Delete may only come from the
// target's own authority), so the skip pinned is
// "delete of <native post> signed by cross-authority actor <owner>"; the
// acceptance is unchanged and no removal is recorded.
func mbinModCrossHostDelete(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	_, communityDID, digest := peerNativePost(t, h, mbinPeer)
	_, acceptedCID, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	require.NoError(t, err)
	owner := h.newRemoteActor(mbinOwnerID, mbinOwnerDoc(t))
	del := mbinPeer.fixture(t, "in_delete_entry_by_moderator.json")
	del["object"].(map[string]any)["id"] = mtPostAPID
	id := del["id"].(string)

	require.Equal(t, http.StatusAccepted, h.deliver(owner, del))
	h.drain()

	assert.Contains(t, skipReasonFor(t, h, id, ""), "skipped "+id+": delete of "+
		"https://coves.social/ap/object/did:plc:mtnativeauthor0001/social.coves.community.postv2/3lzmtpost00001"+
		" signed by cross-authority actor https://mbin.test/u/owner")
	h.mbinAssertSkipLogged(t, id, id, "delete of "+
		"https://coves.social/ap/object/did:plc:mtnativeauthor0001/social.coves.community.postv2/3lzmtpost00001"+
		" signed by cross-authority actor https://mbin.test/u/owner")
	h.requireProcessed(t, id)
	// No check here is fatal, so a regression that removes the acceptance
	// still reports the mapping and the removal.
	mapping, err := h.objects.GetByAPID(ctx, mtPostAPID)
	if assert.NoError(t, err) {
		assert.False(t, mapping.IsDeleted(), "the native post's mapping stays live")
	}
	_, cid, err := h.manager.GetRecord(ctx, communityDID, materialize.CollectionAcceptance, digest)
	if assert.NoError(t, err, "P pin (mbin-mod-removal-cross-host-ignored): the acceptance stands") {
		assert.Equal(t, acceptedCID, cid)
	}
	_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
	assert.True(t, errors.IsNotFound(err), "no removal is recorded, got %v", err)
}

// mbinModSameHostDelete is a P pin. Gap
// mbin-mod-delete-same-host-treated-as-self-delete (G5, Q1 deferred). An Mbin
// moderator (owner) removing alice's entry sends a BARE Delete{Tombstone}
// signed by the moderator (mbin DeleteWrapper.php:98-106, bare for a local
// moderator, the Announce wrap only for a remote one :108-111). The bare
// Delete passes authorizeDelete's same-authority check (target and signer
// both on mbin.test, internal/ingest/consent.go:680-687) and, with no
// announcer, never reaches the announced-removal branch (consent.go:140-145):
// the entry is deleted as if alice deleted it herself. Two deliveries:
// (a) the snapshot as Mbin sends it, with summary " " (DeleteWrapper.php:
// 103-105); (b) the synthetic no-summary variant the DoD names.
func mbinModSameHostDelete(t *testing.T) {
	for _, fixture := range []string{
		"in_delete_entry_by_moderator.json",
		"in_delete_entry_by_moderator_no_summary.json",
	} {
		t.Run(fixture, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			deliverPeerLinkPost(t, h, mbinPeer, "actor_person.json")
			post, _ := h.postRecord(t, mbinEntry)
			communityDID, digest := h.peerModerationTarget(t, mbinPeer, post)
			owner := h.newRemoteActor(mbinOwnerID, mbinOwnerDoc(t))

			del := mbinPeer.fixture(t, fixture)
			require.Equal(t, mbinEntry, del["object"].(map[string]any)["id"])
			require.Equal(t, http.StatusAccepted, h.deliver(owner, del))
			h.drain()
			h.requireProcessed(t, del["id"].(string))

			after, err := h.objects.GetByAPID(ctx, mbinEntry)
			require.NoError(t, err)
			assert.True(t, after.IsDeleted(), "P pin (mbin-mod-delete-same-host-treated-as-self-delete): the entry is tombstoned")
			_, _, err = h.manager.GetRecord(ctx, post.DID, post.Collection, post.RKey)
			assert.True(t, errors.IsNotFound(err), "alice's record is gone, got %v", err)
			_, _, err = h.manager.GetRecord(ctx, communityDID, materialize.CollectionRemoval, digest)
			assert.True(t, errors.IsNotFound(err), "no community removal is recorded, got %v", err)
		})
	}
}

// mbinSignatureIn (E): Mbin signs a POST over exactly
// (request-target) date host digest, in that order, lower-cased, with the
// Signature fields keyId, headers, algorithm, signature and keyId
// <actor>#main-key (mbin src/Service/ActivityPub/ApHttpClient.php:634-676,
// headersToSign :724-742, digest :744-747, signing string :749-757). It sends
// Content-Type application/activity+json unsigned (:672). The magazine's
// Announce{Create{Page}} so signed verifies and its entry is bridged.
func mbinSignatureIn(t *testing.T) {
	h := newHarness(t)
	group := subscribePeer(t, h, mbinPeer)
	h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))
	body := mbinPeer.fixtureBytes(t, "in_announce_create_entry.json")

	req := httptest.NewRequest(http.MethodPost, "https://"+bridgeHost+"/inbox", bytes.NewReader(body))
	signMbinRequest(t, req, body, group.id+"#main-key", group.key)
	rec := httptest.NewRecorder()
	h.router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
	h.drain()

	_, record := h.postRecord(t, mbinEntry)
	assert.Equal(t, "test", record["title"])
	h.requireProcessed(t, mbinPeer.linkAnnounceID)
}

// signMbinRequest is Mbin's ApHttpClient::getHeaders for a POST
// (ApHttpClient.php:634-676), written out independently of ap.Signer.
func signMbinRequest(t *testing.T, req *http.Request, body []byte, keyID string, key *rsa.PrivateKey) {
	t.Helper()
	sum := sha256.Sum256(body)
	headers := []struct{ name, value string }{
		{"(request-target)", "post " + req.URL.Path},
		// $date->format('D, d M Y H:i:s \G\M\T') in UTC (:726, :733).
		{"Date", time.Now().UTC().Format(http.TimeFormat)},
		{"Host", req.URL.Hostname()},
		{"Digest", "SHA-256=" + base64.StdEncoding.EncodeToString(sum[:])},
	}
	lines := make([]string, 0, len(headers))
	names := make([]string, 0, len(headers))
	for _, header := range headers {
		lines = append(lines, strings.ToLower(header.name)+": "+header.value)
		names = append(names, strings.ToLower(header.name))
		if header.name != "(request-target)" {
			req.Header.Set(header.name, header.value)
		}
	}
	require.Equal(t, "(request-target) date host digest", strings.Join(names, " "))
	req.Host = req.URL.Hostname()
	signed := sha256.Sum256([]byte(strings.Join(lines, "\n")))
	signature, err := rsa.SignPKCS1v15(nil, key, crypto.SHA256, signed[:])
	require.NoError(t, err)
	req.Header.Set("Signature", `keyId="`+keyID+`",headers="`+strings.Join(names, " ")+
		`",algorithm="rsa-sha256",signature="`+base64.StdEncoding.EncodeToString(signature)+`"`)
	req.Header.Set("User-Agent", "mbin/1.11.0 (+https://mbin.test/agent)")
	req.Header.Set("Accept", "application/activity+json")
	req.Header.Set("Content-Type", "application/activity+json")
}

// mbinBridgeFollowIDs subscribes to the Mbin magazine with the bridge's
// service actor built under scheme (BRIDGE_SCHEME) and checks, off the Follow
// POSTed to Mbin's /f/inbox, the three values Mbin's SignatureValidator checks:
// the Signature keyId and the payload id must be https (validateUrl,
// mbin src/Service/ActivityPub/SignatureValidator.php:54, :60, :135-146), and
// the keyId's host must equal the actor's (:69-87) and the id's (:90-93).
// Each must sit under origin, a literal in the row.
//
//   - "https" (mbin_https_ids, E): keyId, id and actor are one https origin,
//     https://bridge.test.
//   - "http" (mbin_http_scheme_ids, P, no fix chunk): the dev/e2e config sets
//     BRIDGE_SCHEME=http (docker-compose.e2e.yml:154), and the Follow carries
//     http://bridge.test keyId, id and actor, which validateUrl rejects with
//     "Necessary supplied URL does not use HTTPS." after Mbin's 200
//     (SharedInboxController.php:37-47), so the magazine is never followed.
//     Gap mbin-https-only-blocks-http-dev (the reconstructed 84th gap).
func mbinBridgeFollowIDs(t *testing.T, scheme, origin string) {
	h := newHarness(t, withBridgeScheme(t, scheme))
	var followID string
	subscribePeer(t, h, mbinPeer, leaveFollowPending(&followID))

	h.mu.Lock()
	inboxURLs := append([]string(nil), h.inboxURLs...)
	follow := h.inboxLog[len(h.inboxLog)-1]
	header := h.inboxHeaders[len(h.inboxHeaders)-1]
	h.mu.Unlock()
	require.Equal(t, []string{mbinSharedInbox}, inboxURLs, "the Follow is POSTed to Mbin's /f/inbox")

	var activity map[string]any
	require.NoError(t, json.Unmarshal(follow, &activity))
	keyID := ""
	if match := regexp.MustCompile(`keyId="([^"]*)"`).FindStringSubmatch(header.Get("Signature")); match != nil {
		keyID = match[1]
	}
	assert.Equal(t, "Follow", activity["type"])
	assert.Equal(t, followID, activity["id"])
	assert.Equal(t, origin+"/actor#main-key", keyID, "the Follow's Signature keyId")
	assert.Equal(t, origin+"/actor", activity["actor"], "the Follow's actor")
	assert.Regexp(t, "^"+regexp.QuoteMeta(origin)+"/activities/follow/[0-9a-f]{32}$", activity["id"], "the Follow's id")
}

// pngOfSize is a valid width x height PNG. Rows that serve several images
// tell them apart by their dimensions and byte lengths.
func pngOfSize(t *testing.T, width, height int) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, width, height))
	for x := 0; x < width; x++ {
		for y := 0; y < height; y++ {
			img.Set(x, y, color.NRGBA{R: uint8(40 * x), G: uint8(40 * y), B: 200, A: 255})
		}
	}
	var buffer bytes.Buffer
	require.NoError(t, png.Encode(&buffer, img))
	return buffer.Bytes()
}

// servePNG answers GET pattern with body as image/png.
func (h *harness) servePNG(pattern string, body []byte) {
	h.serveMedia(pattern, "image/png", body)
}

// serveMedia answers GET pattern with body as contentType.
func (h *harness) serveMedia(pattern, contentType string, body []byte) {
	h.mux.HandleFunc("GET "+pattern, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentType)
		_, _ = w.Write(body)
	})
}

// gallerySVG and galleryHEIC are the bytes PieFed serves for an .svg and an
// .heic gallery upload: SVG stays SVG (sanitized, never re-encoded by Pillow,
// piefed app/shared/post.py:758-761), and HEIC stays HEIC while
// MEDIA_IMAGE_FORMAT is unset, its default (config.py:134, env.sample:72).
// galleryHEIC is an ISO-BMFF ftyp box with the heic brand.
var (
	gallerySVG  = []byte(`<svg xmlns="http://www.w3.org/2000/svg" width="2" height="5"><rect width="2" height="5" fill="#2a6"/></svg>`)
	galleryHEIC = []byte("\x00\x00\x00\x18ftypheic\x00\x00\x00\x00mif1heic")
)

// blobSize is the size a record's blob value declares.
func blobSize(t *testing.T, blob any) int64 {
	t.Helper()
	var decoded struct {
		Size int64 `json:"size"`
	}
	require.NoError(t, json.Unmarshal([]byte(asJSON(t, blob)), &decoded))
	return decoded.Size
}

// piefedPostsGalleryExt: a PieFed gallery post sends one
// {type: Document, url, name, width, height} per file, with no mediaType,
// then a Link whose href is the post's own id (piefed
// app/activitypub/util.py:177-182). Gallery uploads may be .heic or .svg
// (app/shared/post.py:723-726), and PieFed serves them as uploaded: SVG is
// sanitized and never re-encoded (post.py:758-761), HEIC stays HEIC while
// MEDIA_IMAGE_FORMAT is unset, its default (config.py:134, env.sample:72).
// The embed image slot accepts neither, so those files are omitted. The
// Documents Tidepool can fetch are the post's images, each with its name as
// alt and the aspect ratio of the bytes served at its url; the self-Link is
// no external link. The gallery shape with the self-Link is what the outbox
// serves (util.py:99-128), so the row reads it through the backfill walk
// (outbox_gallery.json).
func piefedPostsGalleryExt(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	subscribePiefed(t, h)
	h.serveJSONIRI(piefedOutbox, piefedFixtureBytes(t, "outbox_gallery.json"))
	h.serveObject("/u/alice", piefedFixture(t, "actor_person.json"))
	h.serveJSONIRI("https://piefed.test/post/50/replies", piefedFixtureBytes(t, "collection_post_replies_empty.json"))
	// Each Document url answers its real content type, more specific than
	// the 1x1 piefed.test/static/ handler; only the extensionless file is
	// an accepted format (a PNG of the fixture's width/height).
	h.serveMedia("piefed.test/static/media/posts/Ga/l1/Ga1lEry0neAbCdE.heic", "image/heic", galleryHEIC)
	h.serveMedia("piefed.test/static/media/posts/Ga/l2/Ga2lEryTw0FgHjK.svg", "image/svg+xml", gallerySVG)
	h.servePNG("piefed.test/static/media/posts/Ga/l3/Ga3lEryThr3eLmN", pngOfSize(t, 6, 1))

	community, err := h.communities.GetByAPGroupID(ctx, piefedGroupID)
	require.NoError(t, err)
	require.NoError(t, newBackfill(t, h, 50).Run(ctx, community, true), "backfill log:\n%s", h.logs.String())

	_, record := h.postRecord(t, "https://piefed.test/post/50")
	assert.Equal(t, "A gallery post from PieFed", record["title"])
	embed, ok := record["embed"].(map[string]any)
	require.True(t, ok, "a gallery post has an embed, got %#v", record["embed"])
	assert.Equal(t, "social.coves.embed.images", embed["$type"],
		"the Documents are images; neither a Document url nor the self-Link is an external link")
	images, _ := embed["images"].([]any)
	require.Len(t, images, 1, "the HEIC and SVG files are omitted; only the PNG is an image")
	got := images[0].(map[string]any)
	assert.Equal(t, "Gulls over the harbour wall", got["alt"], "the image alt is its Document name")
	assert.JSONEq(t, `{"width":6,"height":1}`, asJSON(t, got["aspectRatio"]), "the image is the PNG Document's bytes")
	assert.NotNil(t, got["image"], "image blob")
}

// piefedPostsGalleryAllRejected: a PieFed gallery whose every file is a
// format the embed image slot refuses (HEIC and SVG, served as PieFed keeps
// them; see piefedPostsGalleryExt) has no image to show. The post keeps a
// link to its first file as an external embed, titled with that file's
// name, rather than losing its media; the self-Link is still no link.
func piefedPostsGalleryAllRejected(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	subscribePiefed(t, h)
	h.serveJSONIRI(piefedOutbox, piefedFixtureBytes(t, "outbox_gallery.json"))
	h.serveObject("/u/alice", piefedFixture(t, "actor_person.json"))
	h.serveJSONIRI("https://piefed.test/post/50/replies", piefedFixtureBytes(t, "collection_post_replies_empty.json"))
	h.serveMedia("piefed.test/static/media/posts/Ga/l1/Ga1lEry0neAbCdE.heic", "image/heic", galleryHEIC)
	h.serveMedia("piefed.test/static/media/posts/Ga/l2/Ga2lEryTw0FgHjK.svg", "image/svg+xml", gallerySVG)
	h.serveMedia("piefed.test/static/media/posts/Ga/l3/Ga3lEryThr3eLmN", "image/svg+xml", gallerySVG)

	community, err := h.communities.GetByAPGroupID(ctx, piefedGroupID)
	require.NoError(t, err)
	require.NoError(t, newBackfill(t, h, 50).Run(ctx, community, true), "backfill log:\n%s", h.logs.String())

	_, record := h.postRecord(t, "https://piefed.test/post/50")
	embed, ok := record["embed"].(map[string]any)
	require.True(t, ok, "a gallery with no usable image still has an embed, got %#v", record["embed"])
	assert.Equal(t, "social.coves.embed.external", embed["$type"])
	external, _ := embed["external"].(map[string]any)
	assert.Equal(t, "https://piefed.test/static/media/posts/Ga/l1/Ga1lEry0neAbCdE.heic", external["uri"],
		"the link is the first gallery file")
	assert.NotEqual(t, "https://piefed.test/post/50", external["uri"], "the self-Link is never the external link")
	assert.Equal(t, "Tide pool at first light", external["title"], "the link title is the first file's name")
}

// piefedCommentsDeletedPlaceholder: PieFed keeps answering 200 for a deleted
// comment (routes.py:2100-2113) with its body replaced by a placeholder:
// "<p>Deleted by author</p>" / "Deleted by author" when the author deleted it,
// "<p>Deleted by moderator</p>" / "Deleted by moderator" otherwise
// (app/activitypub/util.py:271-278). A reply under such a parent reaches the
// ancestor walk, which fetches the parent. The placeholder is not authored
// content: the parent is not materialized and the reply's subtree is dropped,
// as under an upstream tombstone (internal/materialize/comments.go:195-197),
// with the delivery processed.
func piefedCommentsDeletedPlaceholder(t *testing.T) {
	const (
		parent = "https://piefed.test/comment/11"
		reply  = "https://piefed.test/comment/12"
	)
	for _, tc := range []struct {
		name, fixture, placeholder string
	}{
		{"author", "note_deleted_by_author.json", "Deleted by author"},
		{"moderator", "note_deleted_by_moderator.json", "Deleted by moderator"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			group, _ := deliverPiefedLinkPost(t, h, "actor_person.json")
			served := piefedFixture(t, tc.fixture)
			require.Equal(t, tc.placeholder, served["source"].(map[string]any)["content"])
			require.Equal(t, "<p>"+tc.placeholder+"</p>", served["content"])
			h.serveJSONIRI(parent, piefedFixtureBytes(t, tc.fixture))

			// alice's reply to the deleted comment: in_announce_create_note.json
			// (notes.py:153-215) with inReplyTo = the parent's public_url().
			activity := piefedFixture(t, "in_announce_create_note.json")
			activity["id"] = "https://piefed.test/activities/announce/Dp1aC3eH5oL7dR9"
			create := activity["object"].(map[string]any)
			create["id"] = "https://piefed.test/activities/create/Dp2bD4fJ6pM8eS0"
			note := create["object"].(map[string]any)
			note["id"] = reply
			note["url"] = reply
			note["inReplyTo"] = parent
			note["content"] = "<p>What did it say?</p>\n"
			note["source"] = map[string]any{"content": "What did it say?", "mediaType": "text/markdown"}
			note["contentMap"] = map[string]any{"en": "<p>What did it say?</p>\n"}
			require.Equal(t, http.StatusAccepted, h.deliver(group, activity))
			h.drain()

			assert.GreaterOrEqual(t, h.hitCountIRI(parent), 1, "the ancestor walk fetches the parent")
			h.requireProcessed(t, activity["id"].(string))
			_, err := h.objects.GetByAPID(ctx, parent)
			assert.True(t, errors.IsNotFound(err), "the placeholder parent is not materialized, got %v", err)
			_, err = h.objects.GetByAPID(ctx, reply)
			assert.True(t, errors.IsNotFound(err), "the reply under a deleted parent is dropped, got %v", err)
			assert.Equal(t, 0, h.firehoseOpCount(materialize.CollectionComment),
				"no comment record: neither %q nor the reply", tc.placeholder)
		})
	}
}

// mbinMaterializeContentMapLang: Mbin sends an entry's language only as the
// contentMap key, contentMap = {entry.lang: content} (mbin
// src/Factory/ActivityPub/EntryPageFactory.php:84-86); EntryPageFactory sends
// no `language` key. The record's langs come from that key. When a Page also
// carries language.identifier (Lemmy's form), the identifier wins.
func mbinMaterializeContentMapLang(t *testing.T) {
	for _, tc := range []struct {
		name     string
		language map[string]any
		want     []any
	}{
		{"contentmap_only", nil, []any{"de"}},
		{"language_wins", map[string]any{"identifier": "en", "name": "English"}, []any{"en"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			group := subscribePeer(t, h, mbinPeer)
			h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))
			activity := mbinPeer.fixture(t, "in_announce_create_entry.json")
			page := activity["object"].(map[string]any)["object"].(map[string]any)
			require.NotContains(t, page, "language", "Mbin sends no language key")
			page["content"] = "<p>Hallo</p>"
			page["contentMap"] = map[string]any{"de": "<p>Hallo</p>"}
			if tc.language != nil {
				page["language"] = tc.language
			}
			require.Equal(t, http.StatusAccepted, h.deliver(group, activity))
			h.drain()

			_, record := h.postRecord(t, mbinEntry)
			assert.Equal(t, tc.want, record["langs"])
			h.requireProcessed(t, activity["id"].(string))
		})
	}
}

// mbinMaterializeCommentContentMapLang: Mbin sends a comment's language only
// as the contentMap key, contentMap = {comment.lang: content} (mbin
// src/Factory/ActivityPub/EntryCommentNoteFactory.php:80-82); the Note has no
// `language` key. Alice's entry /m/tech/t/42 is bridged first, then her
// comment on it arrives as the magazine re-announces it
// (in_announce_create_entry.json's envelope around in_create_entry_comment.json,
// ActivityJsonBuilder.php:177-229). The comment record's langs come from the
// contentMap key. When the Note also carries language.identifier (Lemmy's
// form), the identifier wins.
func mbinMaterializeCommentContentMapLang(t *testing.T) {
	for _, tc := range []struct {
		name     string
		language map[string]any
		want     []any
	}{
		{"contentmap_only", nil, []any{"de"}},
		{"language_wins", map[string]any{"identifier": "en", "name": "English"}, []any{"en"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			group := subscribePeer(t, h, mbinPeer)
			h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))
			entry := h.deliverPeer(t, mbinPeer, group, "in_announce_create_entry.json")
			h.requireProcessed(t, entry["id"].(string))
			h.postRecord(t, mbinEntry)

			create := mbinPeer.fixture(t, "in_create_entry_comment.json")
			delete(create, "@context")
			note := create["object"].(map[string]any)
			require.Equal(t, mbinEntry, note["inReplyTo"])
			require.NotContains(t, note, "language", "Mbin sends no language key")
			note["content"] = "<p>Hallo</p>"
			note["source"] = map[string]any{"content": "Hallo", "mediaType": "text/markdown"}
			note["contentMap"] = map[string]any{"de": "<p>Hallo</p>"}
			if tc.language != nil {
				note["language"] = tc.language
			}
			activity := deepCopyJSON(t, entry)
			activity["id"] = mbinActivity + "34"
			activity["object"] = create
			require.Equal(t, http.StatusAccepted, h.deliver(group, activity))
			h.drain()

			comment, record := h.postRecord(t, mbinComment)
			require.Equal(t, materialize.CollectionComment, comment.Collection)
			assert.Equal(t, "Hallo", record["content"])
			assert.Equal(t, tc.want, record["langs"])
			h.requireProcessed(t, activity["id"].(string))
		})
	}
}

// mbinMaterializeLinkWithImage: an Mbin link entry with an image carries a
// Link attachment (the url), an Image attachment and `image`
// (EntryPageFactory.php:88-100, src/Service/ActivityPub/Wrapper/
// ImageWrapper.php:16-35; in_create_entry_link.json). Mbin's own Create is
// bare and dropped (G5), so the row delivers it as the magazine re-announces
// it (in_announce_create_entry.json's envelope, ActivityJsonBuilder.php:
// 177-229). The record keeps the link: an external embed with uri = the Link
// href and the image as its thumb, and no images embed.
func mbinMaterializeLinkWithImage(t *testing.T) {
	const imageURL = "https://mbin.test/media/a8/1c/a81cc2fea35eeb232cd28fcb109b3eb5a4e52c71bce95af6650d71876c1bcbb7.png"
	h := newHarness(t)
	group := subscribePeer(t, h, mbinPeer)
	h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))
	// The fixture's ImageWrapper width/height are 96x96.
	served := pngOfSize(t, 96, 96)
	require.NotEqual(t, len(pngBytes), len(served), "the image is told apart from the 1x1 PNG by size")
	h.servePNG("mbin.test/media/", served)

	create := mbinPeer.fixture(t, "in_create_entry_link.json")
	delete(create, "@context")
	page := create["object"].(map[string]any)
	require.Equal(t, imageURL, page["image"].(map[string]any)["url"])
	activity := mbinPeer.fixture(t, "in_announce_create_entry.json")
	activity["id"] = mbinActivity + "33"
	activity["object"] = create
	require.Equal(t, http.StatusAccepted, h.deliver(group, activity))
	h.drain()

	_, record := h.postRecord(t, "https://mbin.test/m/tech/t/45")
	embed, ok := record["embed"].(map[string]any)
	require.True(t, ok, "a link entry has an embed, got %#v", record["embed"])
	assert.Equal(t, "social.coves.embed.external", embed["$type"], "the link is kept, not replaced by an images embed")
	assert.NotContains(t, embed, "images")
	external, ok := embed["external"].(map[string]any)
	require.True(t, ok, "external embed body, got %#v", embed)
	assert.Equal(t, "https://example.invalid/article", external["uri"], "the Link attachment's href (EntryPageFactory.php:90-93)")
	require.NotNil(t, external["thumb"], "the entry image is the thumb")
	assert.Equal(t, int64(len(served)), blobSize(t, external["thumb"]), "the thumb is the image served at the Mbin media URL")
	h.requireProcessed(t, activity["id"].(string))
}

// piefedVotesAnnouncerIsSigner (guard). The vote aggregator trusts the
// communityIRI it is handed as the community that vouched for an announced
// vote (a PieFed-family vote whose Like id answers 404 is community_vouched
// on it), so that IRI must be the Announce's verified signer, never the
// body's claim. The followed community's signed Announce{Like} reaches
// ApplyVote with the community's IRI; the same Announce signed by mallory, a
// Person on the same host, whose body still names the community as actor,
// applies no vote. Signed by a second followed Group on the same host, it
// reaches ApplyVote with THAT Group's IRI, not the body's actor.
func piefedVotesAnnouncerIsSigner(t *testing.T) {
	const (
		malloryID    = "https://piefed.test/u/mallory"
		otherGroupID = "https://piefed.test/c/other"
	)
	for _, tc := range []struct {
		name          string
		signedBy      string
		wantApplied   []string
		wantAppliedIn []string
	}{
		{name: "signed by the community", signedBy: piefedGroupID,
			wantApplied: []string{"Like " + piefedLinkPost}, wantAppliedIn: []string{piefedGroupID}},
		{name: "signed by a same-host person", signedBy: malloryID},
		{name: "signed by another followed same-host group", signedBy: otherGroupID,
			wantApplied: []string{"Like " + piefedLinkPost}, wantAppliedIn: []string{otherGroupID}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			signer := subscribePiefed(t, h)
			switch tc.signedBy {
			case malloryID:
				signer = h.newRemoteActor(malloryID, person(malloryID, "mallory", nil))
			case otherGroupID:
				signer = h.subscribeCommunityURL(otherGroupID, "other")
			}
			announce := piefedFixture(t, "in_announce_like_page_emoji.json")
			require.Equal(t, piefedGroupID, announce["actor"], "the body names the community")

			// A same-host signer clears the inbox: the handler decides.
			require.Equal(t, http.StatusAccepted, h.deliver(signer, announce))
			h.drain()

			h.votes.mu.Lock()
			defer h.votes.mu.Unlock()
			assert.Equal(t, tc.wantApplied, h.votes.applied)
			assert.Equal(t, tc.wantAppliedIn, h.votes.appliedIn, "ApplyVote's communityIRI is the verified signer")
		})
	}
}
