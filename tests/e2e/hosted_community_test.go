//go:build e2e

package e2e

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"tidepool/internal/store"
)

// A native user and a Coves-hosted public community sharing one name both
// resolve through WebFinger from Lemmy, to the Person and the Group
// respectively, and Lemmy lists the community's owner persona and the
// moderation service Person as its moderators (docs/PROTOCOL.md "Hosted
// community Groups"). Once a Coves user subscribes, the Group's followers
// totalItems is Coves's non-zero subscriber count. The native account signs in to Coves and creates the
// community through social.coves.community.create, so the AppView in the
// stack is the only source of the community and its roster. This scenario
// covers the reconcile Tidepool runs at start: once the consumer has minted
// the Group from the community's profile record, the Group's rows are
// deleted, so after the restart (the consumer's cursor is past that record)
// only the start reconcile can mint it again.
//
// Serial: it restarts the bridge, which every parallel scenario depends on.
func TestHostedCommunity_UserAndCommunitySharingANameResolveFromLemmy(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	name := "tech" + h.suffix
	db := openTidepoolDB(t)

	hosted := h.createHostedCommunity(t, name, name,
		"a Coves-hosted community sharing its name with a native user "+h.suffix)
	h.awaitHostedGroupServed(t, hosted)

	// ── Tidepool reconciles the hosted communities at start ───────────────
	// hosted_community_roles and the other per-Group tables cascade.
	if _, err := db.ExecContext(t.Context(), `DELETE FROM hosted_communities WHERE did = $1`, hosted.DID); err != nil {
		t.Fatalf("delete the live-minted Group %s: %v", hosted.DID, err)
	}
	h.restartTidepool(t)
	h.awaitHostedGroupServed(t, hosted)

	origin := laneBridgeScheme() + "://" + apUserHost()
	wantGroupActorID := origin + "/ap/actor/" + hosted.DID
	wantPersonActorID := origin + "/ap/actor/" + hosted.Owner.did
	wantModerationActorID := origin + "/ap/actor/did:tidepool:moderation"

	reader := h.registerUser(t, h.uniqueName(t, "hcread"))

	// Lemmy's typed lookups tell !name from @name: GET /api/v3/community
	// WebFingers the shared name as a community and GET /api/v3/user as a
	// person. resolve_object strips the sigil and takes whichever link
	// dereferences first, so it cannot tell the two apart.
	community := reader.resolveCommunityByName(t, name+"@"+apUserHost())
	if community.ActorID != wantGroupActorID {
		t.Errorf("Lemmy found community %s@%s with actor_id %q, want %q", name, apUserHost(), community.ActorID, wantGroupActorID)
	}

	person := reader.resolvePersonByName(t, name+"@"+apUserHost())
	if person.ActorID != wantPersonActorID {
		t.Errorf("Lemmy found person %s@%s with actor_id %q, want %q", name, apUserHost(), person.ActorID, wantPersonActorID)
	}

	reader.awaitCommunityModerators(t, community.ID, []string{wantPersonActorID, wantModerationActorID})

	// ── A Coves user subscribes; the Group's followers count follows ──────
	// The Group's followers totalItems is Coves's subscriber count, re-read
	// every HOSTED_COMMUNITY_SUBSCRIBER_REFRESH_INTERVAL (30s in this stack).
	subscriber, subscriberPassword := newNativeSpaceAccount(t, h, "sub"+h.suffix)
	subscriberToken := covesSignInAs(t, hosted.SignIn, subscriber.handle, subscriberPassword)
	status, body, err := h.covesXRPC(http.MethodPost, "social.coves.community.subscribe", nil, map[string]any{
		"community": hosted.DID,
	}, subscriberToken)
	if err != nil {
		t.Fatalf("community.subscribe %s: %v", hosted.DID, err)
	}
	if status != http.StatusOK {
		t.Fatalf("community.subscribe %s = HTTP %d (%s), want 200", hosted.DID, status, truncate(body, 300))
	}
	h.awaitGroupFollowersMatchCoves(t, hosted.DID, wantGroupActorID)
}

// A peer user finds a Coves-hosted public community as !name@<AP user host>
// and follows it, and the Group accepts the Follow, so the peer shows the
// subscription accepted (docs/PROTOCOL.md "Follows of
// hosted Groups"). The Lemmy 0.19 lane reads Lemmy's
// subscribed state; PieFed marks a follow joined as soon as it sends it, so
// its lane reads PieFed's processed Accept instead (followHostedCommunity).
// No native user shares the community's name.
func TestHostedCommunity_PeerFollowIsAccepted(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	name := "follow" + h.suffix

	hosted := h.createHostedCommunity(t, "fown"+h.suffix, name,
		"a Coves-hosted community a peer user follows "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	wantGroupActorID := laneBridgeScheme() + "://" + apUserHost() + "/ap/actor/" + hosted.DID
	identifier := name + "@" + apUserHost()

	switch peerName := lanePeerName(); peerName {
	case "lemmy019":
		follower := h.registerUser(t, h.uniqueName(t, "hcfollow"))
		community := follower.resolveCommunityByName(t, identifier)
		if community.ActorID != wantGroupActorID {
			t.Fatalf("Lemmy found community %s with actor_id %q, want %q", identifier, community.ActorID, wantGroupActorID)
		}
		follower.followHostedGroup(t, community.ID, wantGroupActorID)
	case piefedLane.name:
		follower := h.piefed(t).RegisterPiefedUser(t, h.uniqueName(t, "hcfollow"))
		community := follower.resolveCommunityByName(t, identifier)
		if community.ActorID != wantGroupActorID {
			t.Fatalf("PieFed found community %s with actor_id %q, want %q", identifier, community.ActorID, wantGroupActorID)
		}
		follower.followHostedCommunity(t, community)
	default:
		t.Fatalf("TestHostedCommunity_PeerFollowIsAccepted has no follow driver for peer %s", peerName)
	}
}

// A native post that Coves accepted into a Coves-hosted community before any
// peer user followed it reaches the peer from the Group's outbox; after the
// follow, a second native post, its edit and its delete each reach the peer
// (docs/PROTOCOL.md "Native posts in hosted
// Groups"). Every native write goes through Coves
// (social.coves.community.post.create, .update, .delete), so Coves writes and
// repins the acceptance record in the community repo the way it does for any
// author. Lemmy 0.19 reads the outbox when it first fetches the community;
// PieFed reads it on its own fetch. Both happen after the first post is
// announced.
func TestHostedCommunity_PeerBackfillsAndReceivesNativePostLifecycle(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	name := "life" + h.suffix

	hosted := h.createHostedCommunity(t, "lown"+h.suffix, name,
		"a Coves-hosted community whose native posts a peer receives "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	origin := laneBridgeScheme() + "://" + apUserHost()
	wantGroupActorID := origin + "/ap/actor/" + hosted.DID

	// ── The first post: accepted and announced before anyone follows ──────
	firstTitle := "backfilled native post " + h.suffix
	firstBody := "posted before the peer followed " + h.suffix
	firstURI := h.covesCreatePost(t, hosted, firstTitle, firstBody)
	h.awaitGroupOutboxLists(t, wantGroupActorID, nativePageID(t, origin, firstURI))

	// ── A peer user finds and follows the community ───────────────────────
	reader, flagReader, communityID := h.followHostedCommunityFromPeer(t, name, wantGroupActorID, "hclife")

	// ── The peer backfills the first post from the outbox ─────────────────
	reader.AwaitPostID(t, communityID, firstTitle)
	h.awaitLemmyValue(t, "backfilled post "+firstURI+" body", firstBody, peerPostBody(reader, communityID, firstTitle))

	// ── The second post: created, edited, deleted after the follow ────────
	secondTitle := "followed native post " + h.suffix
	secondBody := "posted after the peer followed " + h.suffix
	secondURI := h.covesCreatePost(t, hosted, secondTitle, secondBody)
	secondID := reader.AwaitPostID(t, communityID, secondTitle)
	h.awaitLemmyValue(t, "post "+secondURI+" body", secondBody, peerPostBody(reader, communityID, secondTitle))

	editedTitle := "edited native post " + h.suffix
	editedBody := "edited after the peer followed " + h.suffix
	h.covesPostXRPC(t, hosted.OwnerToken, "social.coves.community.post.update", map[string]any{
		"uri":     secondURI,
		"title":   editedTitle,
		"content": editedBody,
	})
	h.awaitLemmyValue(t, "edited post "+secondURI+" body", editedBody, peerPostBody(reader, communityID, editedTitle))
	if post, found, err := reader.PostByTitle(communityID, editedTitle); err != nil || !found {
		t.Fatalf("edited post %q on the peer: found=%v err=%v", editedTitle, found, err)
	} else if post.ID != secondID {
		t.Errorf("the edit of %s arrived as peer post %d, want the edited post %d", secondURI, post.ID, secondID)
	}

	h.covesPostXRPC(t, hosted.OwnerToken, "social.coves.community.post.delete", map[string]any{
		"uri": secondURI,
	})
	flagReader.AwaitContentFlag(t, "post", secondID, "deleted", true, "after the native author deleted "+secondURI+" on Coves")
}

// A peer user follows a Coves-hosted community and receives two native
// posts written by a native user who is not on the community's roster, so a
// moderator's Delete of them is a removal and not the author's own delete on
// every peer (PieFed 1.8.8 logs a Delete by the post's author as a
// self-delete, app/activitypub/util.py:1983-2008). The community's owner, a
// moderator on its roster, removes the first
// through social.coves.community.removePost and restores it through
// restorePost; the Coves instance admin, who is not on the roster, removes
// the second through social.coves.moderation.removeContent. Each writes or
// deletes a social.coves.community.removal record in the community repo, and
// the Group announces it. The peer shows the first post removed by the
// owner's persona (the removal record's moderator), then restored by the
// service Person @moderation, and the second removed by @moderation
// (docs/PROTOCOL.md "Community removals in hosted Groups"). The acting actor is
// read from the peer's own modlog as its admin.
func TestHostedCommunity_PeerShowsWhoRemovedAndRestoredNativePosts(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	name := "rmv" + h.suffix

	hosted := h.createHostedCommunity(t, "rown"+h.suffix, name,
		"a Coves-hosted community whose moderators remove native posts "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	origin := laneBridgeScheme() + "://" + apUserHost()
	wantGroupActorID := origin + "/ap/actor/" + hosted.DID
	moderatorActorID := origin + "/ap/actor/" + hosted.Owner.did
	serviceActorID := origin + "/ap/actor/did:tidepool:moderation"

	// ── A peer user follows; two native posts reach the peer ──────────────
	reader, _, communityID := h.followHostedCommunityFromPeer(t, name, wantGroupActorID, "hcrmv")

	author, authorPassword := newNativeAccount(t, h, "hcrma")
	authorToken := covesSignInAs(t, hosted.SignIn, author.handle, authorPassword)

	firstTitle := "moderator removed native post " + h.suffix
	firstURI, _ := h.covesCreatePostAs(t, hosted, authorToken, firstTitle, "removed and restored by the community moderator "+h.suffix)
	firstID := reader.AwaitPostID(t, communityID, firstTitle)

	secondTitle := "admin removed native post " + h.suffix
	secondURI, _ := h.covesCreatePostAs(t, hosted, authorToken, secondTitle, "removed by the instance admin "+h.suffix)
	secondID := reader.AwaitPostID(t, communityID, secondTitle)

	// The lane's admin reads the flags and the modlog: Lemmy 0.19 hides a
	// removed post from a plain user and names the acting moderator only to
	// an admin or moderator; PieFed shows a plain user only public modlog
	// entries.
	admin := h.lemmy(t)

	// ── The community moderator removes the first post ────────────────────
	removeBody := h.covesPostXRPC(t, hosted.OwnerToken, "social.coves.community.removePost", map[string]any{
		"subject":         firstURI,
		"code":            "spam",
		"reason":          "removed by the community moderator " + h.suffix,
		"expectedVersion": h.covesCommunityVersion(t, hosted, firstURI),
		"idempotencyKey":  "b13-remove-" + h.suffix,
	})
	var removed struct {
		Version        *int `json:"version"`
		AlreadyApplied bool `json:"alreadyApplied"`
	}
	if err := json.Unmarshal(removeBody, &removed); err != nil || removed.Version == nil || removed.AlreadyApplied {
		t.Fatalf("removePost of %s answered %s, want a new removal with its version (%v)", firstURI, truncate(removeBody, 300), err)
	}
	admin.AwaitContentFlag(t, "post", firstID, "removed", true, "after the community moderator removed "+firstURI)
	awaitPeerPostRemovalBy(t, admin, firstID, true, moderatorActorID, "the community moderator's removal of "+firstURI)

	// ── The community moderator restores it ───────────────────────────────
	h.covesPostXRPC(t, hosted.OwnerToken, "social.coves.community.restorePost", map[string]any{
		"subject":         firstURI,
		"expectedVersion": *removed.Version,
		"idempotencyKey":  "b13-restore-" + h.suffix,
	})
	admin.AwaitContentFlag(t, "post", firstID, "removed", false, "after the community moderator restored "+firstURI)
	awaitPeerPostRemovalBy(t, admin, firstID, false, serviceActorID, "the restore of "+firstURI)

	// ── The instance admin, not on the roster, removes the second post ────
	adminToken := covesSignInAs(t, hosted.SignIn, covesAdminHandle, covesAdminPassword)
	indexed := h.awaitCovesSubjectState(t, secondURI, adminToken, "the native post indexed", func(s covesSubjectState) bool {
		return s.RecordState == "present" && s.CurrentSubject != nil
	})
	adminRemoved := h.covesModerationMutation(t, "social.coves.moderation.removeContent", adminToken, map[string]any{
		"subject":         indexed.CurrentSubject,
		"expectedVersion": indexed.Version,
		"idempotencyKey":  "b13-admin-remove-" + h.suffix,
		"reason":          covesReasonModeratorDiscretion,
	})
	if adminRemoved.LocalRemoval == nil || adminRemoved.LocalRemoval.ActionID == "" {
		t.Fatalf("removeContent of %s left no localRemoval action: %+v", secondURI, adminRemoved)
	}
	admin.AwaitContentFlag(t, "post", secondID, "removed", true, "after the instance admin removed "+secondURI)
	awaitPeerPostRemovalBy(t, admin, secondID, true, serviceActorID, "the instance admin's removal of "+secondURI)
}

// awaitPeerPostRemovalBy polls the peer's modlog for the post until its
// newest entry is a removal (removed true) or a restore (removed false), and
// fails unless the peer logged it under wantActorID.
func awaitPeerPostRemovalBy(t *testing.T, reader lemmyPeer, postID int, removed bool, wantActorID, what string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		log, err := reader.PostRemovalLog(postID)
		switch {
		case err != nil:
			last = "error: " + err.Error()
		case len(log) == 0:
			last = "no modlog entry"
		case log[0].Removed != removed:
			last = fmt.Sprintf("newest entry %+v", log[0])
		default:
			if log[0].ModeratorActorID != wantActorID {
				t.Fatalf("peer post %d: %s is logged under moderator %q (entry %+v), want %q",
					postID, what, log[0].ModeratorActorID, log[0], wantActorID)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("peer post %d: the modlog never showed %s (removed=%v) within %s (last: %s)",
				postID, what, removed, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// A peer user comments on a native post in a Coves-hosted community, so
// Tidepool mints their bridged DID. The community's owner, a moderator on its
// roster, bans that DID through social.coves.community.banAccount and then
// lifts the ban through unbanAccount; each writes or deletes a
// social.coves.moderation.ban record in the community repo, and the Group
// announces a Block, then an Undo of it. The peer shows the user banned from
// the community and then not banned, and its modlog logs the ban under the
// owner's persona (the ban record's moderator) and the unban under the
// service Person @moderation (docs/PROTOCOL.md "Community
// removals in hosted Groups"). The ban state and the acting actor are read as the lane's admin.
func TestHostedCommunity_PeerShowsWhoBannedAndUnbannedARemoteUser(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	name := "ban" + h.suffix
	db := openTidepoolDB(t)

	hosted := h.createHostedCommunity(t, "bown"+h.suffix, name,
		"a Coves-hosted community whose moderator bans and unbans a remote user "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	origin := laneBridgeScheme() + "://" + apUserHost()
	wantGroupActorID := origin + "/ap/actor/" + hosted.DID
	moderatorActorID := origin + "/ap/actor/" + hosted.Owner.did
	serviceActorID := origin + "/ap/actor/did:tidepool:moderation"

	// ── A peer user follows; the owner's native post reaches the peer ─────
	reader, _, communityID := h.followHostedCommunityFromPeer(t, name, wantGroupActorID, "hcban")
	postTitle := "native post a banned remote user commented on " + h.suffix
	postURI, _ := h.covesCreatePostWithCID(t, hosted, postTitle, "a native post in a community that bans a remote user "+h.suffix)
	postID := reader.AwaitPostID(t, communityID, postTitle)

	// ── A second peer user is bridged by a comment on it ──────────────────
	bannedName := h.uniqueName(t, "hcbnu")
	banned := reader.RegisterUser(t, bannedName)
	bannedPerson := reader.Person(t, bannedName)
	commentContent := "a comment that bridges a soon-banned remote user " + h.suffix
	comment := banned.CreateComment(t, postID, 0, commentContent)
	h.awaitCovesCommentByContent(t, postURI, commentContent)
	bannedDID := awaitBridgedActorDID(t, db, bannedPerson.ActorID)
	t.Logf("peer user %s (person %d) is bridged as %s", bannedPerson.ActorID, bannedPerson.ID, bannedDID)

	// The lane's admin reads the ban state and the modlog: Lemmy 0.19 names
	// the acting moderator only to an admin or moderator; PieFed shows a
	// plain user only public modlog entries.
	admin := h.lemmy(t)
	if isBanned, err := admin.CommentCreatorBannedFromCommunity(comment.ID); err != nil || isBanned {
		t.Fatalf("peer comment %d: creator banned from community %d before any ban = %v (err %v), want false",
			comment.ID, communityID, isBanned, err)
	}

	// ── The community moderator bans the bridged DID through Coves ────────
	banBody := h.covesPostXRPC(t, hosted.OwnerToken, "social.coves.community.banAccount", map[string]any{
		"community":       hosted.DID,
		"subject":         bannedDID,
		"reason":          "banned remote commenter " + h.suffix,
		"expectedVersion": h.covesCommunityVersion(t, hosted, bannedDID),
		"idempotencyKey":  "b9-ban-" + h.suffix,
	})
	var ban struct {
		URI            string `json:"uri"`
		Version        *int   `json:"version"`
		AlreadyApplied bool   `json:"alreadyApplied"`
	}
	if err := json.Unmarshal(banBody, &ban); err != nil || ban.URI == "" || ban.Version == nil || ban.AlreadyApplied {
		t.Fatalf("community.banAccount of %s answered %s, want a new ban with its uri and version (%v)", bannedDID, truncate(banBody, 300), err)
	}
	awaitPeerCommunityBanBy(t, admin, communityID, bannedPerson.ID, comment.ID, true, moderatorActorID,
		"the community moderator's ban of "+bannedDID)

	// ── The community moderator lifts the ban ─────────────────────────────
	unbanBody := h.covesPostXRPC(t, hosted.OwnerToken, "social.coves.community.unbanAccount", map[string]any{
		"community":       hosted.DID,
		"subject":         bannedDID,
		"expectedVersion": *ban.Version,
		"idempotencyKey":  "b9-unban-" + h.suffix,
	})
	var unban struct {
		AlreadyApplied bool `json:"alreadyApplied"`
	}
	if err := json.Unmarshal(unbanBody, &unban); err != nil || unban.AlreadyApplied {
		t.Fatalf("community.unbanAccount of %s answered %s, want the ban lifted (%v)", bannedDID, truncate(unbanBody, 300), err)
	}
	awaitPeerCommunityBanBy(t, admin, communityID, bannedPerson.ID, comment.ID, false, serviceActorID,
		"the unban of "+bannedDID)
}

// awaitPeerCommunityBanBy polls the peer until the comment's creator is
// banned from the community (banned true) or not (banned false) and the
// newest modlog entry for the person in the community is that ban or unban,
// and fails unless the peer logged it under wantActorID.
func awaitPeerCommunityBanBy(t *testing.T, reader lemmyPeer, communityID, personID, commentID int, banned bool, wantActorID, what string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		isBanned, stateErr := reader.CommentCreatorBannedFromCommunity(commentID)
		log, logErr := reader.CommunityBanLog(communityID, personID)
		switch {
		case stateErr != nil:
			last = "ban state error: " + stateErr.Error()
		case isBanned != banned:
			last = fmt.Sprintf("creator banned from community = %v", isBanned)
		case logErr != nil:
			last = "modlog error: " + logErr.Error()
		case len(log) == 0:
			last = "no modlog entry"
		case log[0].Banned != banned:
			last = fmt.Sprintf("newest entry %+v", log[0])
		default:
			if log[0].ModeratorActorID != wantActorID {
				t.Fatalf("peer person %d in community %d: %s is logged under moderator %q (entry %+v), want %q",
					personID, communityID, what, log[0].ModeratorActorID, log[0], wantActorID)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("peer person %d in community %d: never showed %s (banned=%v) within %s (last: %s)",
				personID, communityID, what, banned, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// A peer user follows a Coves-hosted community and receives a native post
// announced by its Group; a second native user then comments on that post,
// writes a second comment, edits and deletes the second comment, and upvotes
// the post, each written straight to the commenter's PDS. The Group announces
// each of them, so the peer shows the first comment, the edit, the second
// comment deleted, and the post's score up by the native upvote
// (docs/PROTOCOL.md "Native comments and votes in hosted Groups").
func TestHostedCommunity_PeerReceivesNativeCommentsAndVotes(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	name := "talk" + h.suffix

	hosted := h.createHostedCommunity(t, "town"+h.suffix, name,
		"a Coves-hosted community whose native comments and votes a peer receives "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	origin := laneBridgeScheme() + "://" + apUserHost()
	wantGroupActorID := origin + "/ap/actor/" + hosted.DID

	// ── A peer user finds and follows the community ───────────────────────
	reader, flagReader, communityID := h.followHostedCommunityFromPeer(t, name, wantGroupActorID, "hctalk")

	// ── The owner's native post, announced to the follower ────────────────
	postTitle := "commented native post " + h.suffix
	postBody := "a native post native users comment on " + h.suffix
	postURI, postCID := h.covesCreatePostWithCID(t, hosted, postTitle, postBody)
	if postCID == "" {
		t.Fatalf("post.create %s answered no cid", postURI)
	}
	postID := reader.AwaitPostID(t, communityID, postTitle)
	h.awaitLemmyValue(t, "post "+postURI+" body", postBody, peerPostBody(reader, communityID, postTitle))
	// Both peers count the author's own upvote on a post they receive
	// (lemmy 0.19.20 crates/apub/src/activities/create_or_update/post.rs:124;
	// piefed v1.8.8 app/models.py:1899).
	if score, err := reader.PostScore(postID); err != nil || score != 1 {
		t.Fatalf("peer post %d score before the native upvote = %d (err %v), want 1", postID, score, err)
	}

	// ── A native user comments twice on it, from their own PDS ────────────
	commenter, _ := newNativeAccount(t, h, "hcct")
	postRef := map[string]any{"uri": postURI, "cid": postCID}
	firstContent := "first native comment " + h.suffix
	firstURI, _, err := commenter.createRecord(colComment, syntax.NewTIDNow(0).String(), map[string]any{
		"$type":     colComment,
		"reply":     map[string]any{"root": postRef, "parent": postRef},
		"content":   firstContent,
		"createdAt": time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("createRecord first comment: %v", err)
	}
	t.Logf("wrote %s", firstURI)
	reader.AwaitCommentByContent(t, communityID, firstContent, firstURI)

	secondRKey := syntax.NewTIDNow(1).String()
	secondContent := "second native comment " + h.suffix
	second := map[string]any{
		"$type":     colComment,
		"reply":     map[string]any{"root": postRef, "parent": postRef},
		"content":   secondContent,
		"createdAt": time.Now().UTC().Format(time.RFC3339),
	}
	secondURI, _, err := commenter.createRecord(colComment, secondRKey, second)
	if err != nil {
		t.Fatalf("createRecord second comment: %v", err)
	}
	t.Logf("wrote %s", secondURI)
	secondID := reader.AwaitCommentByContent(t, communityID, secondContent, secondURI)

	// ── The second comment is edited, then deleted ────────────────────────
	editedContent := "edited second native comment " + h.suffix
	second["content"] = editedContent
	if _, _, err := commenter.putRecord(colComment, secondRKey, second); err != nil {
		t.Fatalf("putRecord second comment: %v", err)
	}
	h.awaitLemmyValue(t, "comment "+secondURI+" content", editedContent, func() (string, error) {
		return reader.CommentContent(secondID)
	})

	if err := commenter.deleteRecord(colComment, secondRKey); err != nil {
		t.Fatalf("deleteRecord second comment: %v", err)
	}
	flagReader.AwaitContentFlag(t, "comment", secondID, "deleted", true, "after the native commenter deleted "+secondURI+" on their PDS")

	// ── The native user upvotes the post ──────────────────────────────────
	writeNativeVoteOn(t, commenter, postURI, postCID, "up")
	h.awaitLemmyValue(t, "post "+postURI+" score", "2", func() (string, error) {
		score, err := reader.PostScore(postID)
		return strconv.Itoa(score), err
	})
}

// A peer user follows a Coves-hosted community, which establishes delivery
// of its native posts to the peer. A second peer user, who follows nothing
// and has no Tidepool repo, upvotes an announced native post on the peer; the
// peer delivers the Like straight to the hosted Group's inbox. Tidepool counts
// it in its vote aggregate for the post without bridging the voter, and the
// Coves AppView's upvote count for the post rises from its baseline by
// exactly that vote, which Coves reads by polling Tidepool's
// social.coves.bridge.getVoteAggregates for posts in communities it hosts
// (HOSTED_COMMUNITY_VOTE_BRIDGE_HOST) (docs/PROTOCOL.md
// "Direct deliveries to hosted Groups").
func TestHostedCommunity_RepolessPeerVoteCountedByCoves(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	name := "vote" + h.suffix

	hosted := h.createHostedCommunity(t, "vown"+h.suffix, name,
		"a Coves-hosted community whose post a repoless peer user upvotes "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	origin := laneBridgeScheme() + "://" + apUserHost()
	wantGroupActorID := origin + "/ap/actor/" + hosted.DID

	// ── A peer user finds and follows the community ───────────────────────
	reader, _, communityID := h.followHostedCommunityFromPeer(t, name, wantGroupActorID, "hcvote")

	// ── The owner's native post, announced to the follower ────────────────
	postTitle := "upvoted native post " + h.suffix
	postBody := "a native post a repoless peer user upvotes " + h.suffix
	postURI := h.covesCreatePost(t, hosted, postTitle, postBody)
	postID := reader.AwaitPostID(t, communityID, postTitle)
	h.awaitLemmyValue(t, "post "+postURI+" body", postBody, peerPostBody(reader, communityID, postTitle))

	baseline := h.awaitCovesPostUpvotesReadable(t, postURI)
	if got := h.getVoteAggregates(t, postURI)[postURI]; got.Upvotes != 0 || got.Downvotes != 0 {
		t.Fatalf("Tidepool aggregates for %s before the peer vote = %d/%d, want 0/0", postURI, got.Upvotes, got.Downvotes)
	}

	// ── A second peer user, who follows nothing, upvotes the post ─────────
	voterName := h.uniqueName(t, "hcvtr")
	voter := reader.RegisterUser(t, voterName)
	voterActorID := reader.Person(t, voterName).ActorID
	voter.VotePost(t, postID, 1)

	// ── Tidepool counts it; Coves polls it in ─────────────────────────────
	awaitAggregates(t, h, postURI, 1, 0)
	h.awaitCovesPostUpvotes(t, postURI, baseline+1)

	// The voter stays unbridged: no DID was minted for them.
	var actors int
	if err := openTidepoolDB(t).QueryRowContext(t.Context(),
		`SELECT count(*) FROM bridged_actors WHERE ap_actor_id = $1`, voterActorID).Scan(&actors); err != nil {
		t.Fatalf("query bridged_actors for %s: %v", voterActorID, err)
	}
	if actors != 0 {
		t.Errorf("bridged_actors rows for the voter %s = %d, want 0 (a vote never bridges its voter)", voterActorID, actors)
	}

	// Read both counts once more after they converged, so a late double
	// count still fails.
	if got := h.getVoteAggregates(t, postURI)[postURI]; got.Upvotes != 1 || got.Downvotes != 0 {
		t.Errorf("Tidepool aggregates for %s after the peer vote = %d/%d, want 1/0", postURI, got.Upvotes, got.Downvotes)
	}
	if got, err := h.covesPostUpvotes(postURI); err != nil || got != baseline+1 {
		t.Errorf("Coves upvotes of %s after the peer vote = %d (err %v), want %d (baseline %d + the peer vote)", postURI, got, err, baseline+1, baseline)
	}
}

// The lane's first and second instances (lemmy and lemmy2 on lemmy019,
// piefed and piefed2 on piefed) both follow a Coves-hosted community and
// receive a native post its Group announces. A user on the first instance who
// follows nothing and has no Tidepool repo upvotes the post; the first
// instance delivers the Like to the Group only, and the Group re-announces it
// to its followers, so the second instance's score for the post rises from
// its baseline by exactly that vote (docs/PROTOCOL.md
// "Re-announced remote votes").
func TestHostedCommunity_RemoteVoteReachesSecondInstance(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	name := "relay" + h.suffix

	hosted := h.createHostedCommunity(t, "rown"+h.suffix, name,
		"a Coves-hosted community whose post's remote vote reaches a second instance "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	origin := laneBridgeScheme() + "://" + apUserHost()
	wantGroupActorID := origin + "/ap/actor/" + hosted.DID

	// ── A user on each instance finds and follows the community ───────────
	firstReader, _, firstCommunityID := h.followHostedCommunityFromPeer(t, name, wantGroupActorID, "hcrv1")
	secondReader, secondCommunityID := h.followHostedCommunityFromSecondInstance(t, name, wantGroupActorID, "hcrv2")

	// ── The owner's native post, announced to both instances ──────────────
	postTitle := "remotely upvoted native post " + h.suffix
	postBody := "a native post a remote vote reaches a second instance for " + h.suffix
	postURI := h.covesCreatePost(t, hosted, postTitle, postBody)
	firstPostID := firstReader.AwaitPostID(t, firstCommunityID, postTitle)
	h.awaitLemmyValue(t, "first instance post "+postURI+" body", postBody, peerPostBody(firstReader, firstCommunityID, postTitle))
	secondPostID := secondReader.AwaitPostID(t, secondCommunityID, postTitle)
	h.awaitLemmyValue(t, "second instance post "+postURI+" body", postBody, peerPostBody(secondReader, secondCommunityID, postTitle))

	// The second instance's score before the remote vote; the native
	// author's own upvote already counts in it.
	baseline, err := secondReader.PostScore(secondPostID)
	if err != nil {
		t.Fatalf("second instance post %d score before the remote vote: %v", secondPostID, err)
	}

	// ── A first-instance user with no Tidepool repo upvotes the post ──────
	voter := firstReader.RegisterUser(t, h.uniqueName(t, "hcrvv"))
	voter.VotePost(t, firstPostID, 1)

	// ── The Group re-announces the vote to the second instance ────────────
	h.awaitLemmyValue(t, "second instance post "+postURI+" score", strconv.Itoa(baseline+1), func() (string, error) {
		score, err := secondReader.PostScore(secondPostID)
		return strconv.Itoa(score), err
	})
}

// covesPostUpvotes reads a post's stats.upvotes from the Coves AppView's
// social.coves.community.post.get, which sums native votes and the bridged
// counts Coves polled (coves internal/db/postgres/post_repo.go: upvote_count
// + bridged_upvote_count).
func (h *harness) covesPostUpvotes(postURI string) (int, error) {
	status, body, err := h.covesXRPC(http.MethodGet, "social.coves.community.post.get", url.Values{"uris": {postURI}}, nil, "")
	if err != nil {
		return 0, err
	}
	if status != http.StatusOK {
		return 0, fmt.Errorf("HTTP %d: %s", status, truncate(body, 200))
	}
	var out struct {
		Posts []struct {
			URI   string `json:"uri"`
			Stats *struct {
				Upvotes *int `json:"upvotes"`
			} `json:"stats"`
		} `json:"posts"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return 0, fmt.Errorf("decode %s: %w", truncate(body, 200), err)
	}
	for _, post := range out.Posts {
		if post.URI == postURI && post.Stats != nil && post.Stats.Upvotes != nil {
			return *post.Stats.Upvotes, nil
		}
	}
	return 0, fmt.Errorf("no postView with stats.upvotes for %s in %s", postURI, truncate(body, 300))
}

// awaitCovesPostUpvotesReadable polls until the Coves AppView serves the
// post's view and returns its upvote count then.
func (h *harness) awaitCovesPostUpvotesReadable(t *testing.T, postURI string) int {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		got, err := h.covesPostUpvotes(postURI)
		if err == nil {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("Coves AppView never served post %s within %s: %v", postURI, eventTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

// awaitCovesPostUpvotes polls the Coves AppView until the post's upvote count
// is want.
func (h *harness) awaitCovesPostUpvotes(t *testing.T, postURI string, want int) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		got, err := h.covesPostUpvotes(postURI)
		if err == nil && got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Coves upvotes of %s never became %d within %s (last %d, last error: %v)", postURI, want, eventTimeout, got, err)
		}
		time.Sleep(time.Second)
	}
}

// The lane's first and second instances both follow a Coves-hosted
// community with a native post. A first-instance user comments on the post;
// the instance delivers the Create{Note} straight to the hosted Group's
// inbox, Tidepool writes the comment into the commenter's Tidepool repo, so
// the Coves AppView lists it under the post, and the Group announces it to
// the second instance. A native Coves user then replies to the remote
// comment, and the second instance threads the reply under the remote
// comment it holds (docs/PROTOCOL.md "Remote comments in hosted Groups").
func TestHostedCommunity_RemoteCommentReachesSecondInstance(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	name := "rcmt" + h.suffix

	hosted := h.createHostedCommunity(t, "rcwn"+h.suffix, name,
		"a Coves-hosted community whose post's remote comment reaches a second instance "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	origin := laneBridgeScheme() + "://" + apUserHost()
	wantGroupActorID := origin + "/ap/actor/" + hosted.DID

	// ── A user on each instance finds and follows the community ───────────
	firstReader, _, firstCommunityID := h.followHostedCommunityFromPeer(t, name, wantGroupActorID, "hcrc1")
	secondReader, secondCommunityID := h.followHostedCommunityFromSecondInstance(t, name, wantGroupActorID, "hcrc2")

	// ── The owner's native post, announced to both instances ──────────────
	postTitle := "remotely commented native post " + h.suffix
	postBody := "a native post whose remote comment reaches a second instance " + h.suffix
	postURI, postCID := h.covesCreatePostWithCID(t, hosted, postTitle, postBody)
	if postCID == "" {
		t.Fatalf("post.create %s answered no cid", postURI)
	}
	firstPostID := firstReader.AwaitPostID(t, firstCommunityID, postTitle)
	h.awaitLemmyValue(t, "first instance post "+postURI+" body", postBody, peerPostBody(firstReader, firstCommunityID, postTitle))
	secondReader.AwaitPostID(t, secondCommunityID, postTitle)
	h.awaitLemmyValue(t, "second instance post "+postURI+" body", postBody, peerPostBody(secondReader, secondCommunityID, postTitle))

	// ── A first-instance user comments on the post ────────────────────────
	commenter := firstReader.RegisterUser(t, h.uniqueName(t, "hcrcc"))
	remoteContent := "remote comment on a hosted post " + h.suffix
	remote := commenter.CreateComment(t, firstPostID, 0, remoteContent)
	t.Logf("first instance comment %d is %s", remote.ID, remote.APID)

	// (1) The Coves AppView lists it under the post.
	remoteView := h.awaitCovesCommentByContent(t, postURI, remoteContent)
	if remoteView.CID == "" {
		t.Fatalf("Coves getComments lists %s with no cid", remoteView.URI)
	}
	t.Logf("Coves lists the remote comment as %s", remoteView.URI)

	// (2) The Group announces it to the second instance.
	secondRemoteID := secondReader.AwaitCommentByContent(t, secondCommunityID, remoteContent, remoteView.URI)

	// ── (3) A native Coves user replies to the remote comment ─────────────
	replier, _ := newNativeAccount(t, h, "hcrcr")
	replyContent := "native reply to a remote comment " + h.suffix
	replyURI, _, err := replier.createRecord(colComment, syntax.NewTIDNow(0).String(), map[string]any{
		"$type": colComment,
		"reply": map[string]any{
			"root":   map[string]any{"uri": postURI, "cid": postCID},
			"parent": map[string]any{"uri": remoteView.URI, "cid": remoteView.CID},
		},
		"content":   replyContent,
		"createdAt": time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("createRecord native reply: %v", err)
	}
	t.Logf("wrote %s", replyURI)

	// The reply reaches the second instance threaded under the remote
	// comment it holds.
	secondReplyID := secondReader.AwaitCommentByContent(t, secondCommunityID, replyContent, replyURI)
	h.awaitLemmyValue(t, "second instance reply "+replyURI+" parent", strconv.Itoa(secondRemoteID), func() (string, error) {
		parent, err := secondReader.CommentParentID(secondReplyID)
		return strconv.Itoa(parent), err
	})
}

// covesCreatePost creates a native post as the community's owner through
// social.coves.community.post.create and returns its at-uri.
func (h *harness) covesCreatePost(t *testing.T, hosted hostedCommunity, title, content string) string {
	t.Helper()
	uri, _ := h.covesCreatePostWithCID(t, hosted, title, content)
	return uri
}

// covesCreatePostWithCID is covesCreatePost returning the post's CID too
// (empty when Coves answered none), for a strongRef to it.
func (h *harness) covesCreatePostWithCID(t *testing.T, hosted hostedCommunity, title, content string) (uri, cid string) {
	t.Helper()
	return h.covesCreatePostAs(t, hosted, hosted.OwnerToken, title, content)
}

// covesCreatePostAs is covesCreatePostWithCID as the Coves user whose session
// token is token.
func (h *harness) covesCreatePostAs(t *testing.T, hosted hostedCommunity, token, title, content string) (uri, cid string) {
	t.Helper()
	body := h.covesPostXRPC(t, token, "social.coves.community.post.create", map[string]any{
		"community": hosted.DID,
		"title":     title,
		"content":   content,
	})
	var created struct {
		URI    string `json:"uri"`
		CID    string `json:"cid"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(body, &created); err != nil || created.URI == "" {
		t.Fatalf("post.create %q answered %s: no uri (%v)", title, truncate(body, 300), err)
	}
	t.Logf("post %q is %s (Coves status %q)", title, created.URI, created.Status)
	return created.URI, created.CID
}

// followHostedCommunityFromPeer registers a peer user named from userPrefix,
// has it resolve the hosted community name and follow it, and returns the
// user as reader, the peer's reader of deleted flags, and the community's id
// on the peer. flagReader reads the deleted flag: Lemmy 0.19 answers
// couldnt_find_post for a deleted post to anyone but its creator or an
// admin, so that lane reads it as the admin.
func (h *harness) followHostedCommunityFromPeer(t *testing.T, name, wantGroupActorID, userPrefix string) (reader, flagReader lemmyPeer, communityID int) {
	t.Helper()
	switch peerName := lanePeerName(); peerName {
	case "lemmy019":
		follower := h.registerUser(t, h.uniqueName(t, userPrefix))
		return follower, h.lemmy(t), followHostedCommunityAs(t, follower, name, wantGroupActorID)
	case piefedLane.name:
		follower := h.piefed(t).RegisterPiefedUser(t, h.uniqueName(t, userPrefix))
		return follower, follower, followHostedCommunityAs(t, follower, name, wantGroupActorID)
	default:
		t.Fatalf("%s has no follow driver for peer %s", t.Name(), peerName)
		return nil, nil, 0
	}
}

// followHostedCommunityFromSecondInstance is followHostedCommunityFromPeer
// on the lane's second instance (lemmy2 on lemmy019, piefed2 on piefed): it
// registers a user there named from userPrefix, has it resolve and follow
// the hosted community name, and returns the user and the community's id on
// that instance.
func (h *harness) followHostedCommunityFromSecondInstance(t *testing.T, name, wantGroupActorID, userPrefix string) (reader lemmyPeer, communityID int) {
	t.Helper()
	switch peerName := lanePeerName(); peerName {
	case "lemmy019":
		h.lemmy2Admin(t)
		follower := h.registerUserOn(t, lemmy2URL(), h.uniqueName(t, userPrefix))
		return follower, followHostedCommunityAs(t, follower, name, wantGroupActorID)
	case piefedLane.name:
		follower := h.piefed2Admin(t).RegisterPiefedUser(t, h.uniqueName(t, userPrefix))
		return follower, followHostedCommunityAs(t, follower, name, wantGroupActorID)
	default:
		t.Fatalf("%s has no second instance for peer %s", t.Name(), peerName)
		return nil, 0
	}
}

// followHostedCommunityAs has follower resolve the hosted community name on
// its instance, checks the instance stored the Group's actor id, follows it
// (on PieFed, until the Group's Accept is processed) and returns the
// community's id on that instance.
func followHostedCommunityAs(t *testing.T, follower lemmyPeer, name, wantGroupActorID string) int {
	t.Helper()
	identifier := name + "@" + apUserHost()
	switch follower := follower.(type) {
	case *lemmyClient:
		community := follower.resolveCommunityByName(t, identifier)
		if community.ActorID != wantGroupActorID {
			t.Fatalf("Lemmy at %s found community %s with actor_id %q, want %q", follower.URL(), identifier, community.ActorID, wantGroupActorID)
		}
		follower.followHostedGroup(t, community.ID, wantGroupActorID)
		return community.ID
	case *piefedClient:
		community := follower.resolveCommunityByName(t, identifier)
		if community.ActorID != wantGroupActorID {
			t.Fatalf("%s found community %s with actor_id %q, want %q", follower.config.name, identifier, community.ActorID, wantGroupActorID)
		}
		follower.followHostedCommunity(t, community)
		return community.ID
	default:
		t.Fatalf("no follow driver for peer %s", follower.Name())
		return 0
	}
}

// covesPostXRPC calls a Coves procedure as token and fails unless it answers
// 200; it returns the response body.
func (h *harness) covesPostXRPC(t *testing.T, token, nsid string, input map[string]any) []byte {
	t.Helper()
	status, body, err := h.covesXRPC(http.MethodPost, nsid, nil, input, token)
	if err != nil {
		t.Fatalf("%s: %v", nsid, err)
	}
	if status != http.StatusOK {
		t.Fatalf("%s = HTTP %d (%s), want 200", nsid, status, truncate(body, 300))
	}
	return body
}

// nativePageID is the ActivityPub id Tidepool serves a native post under:
// <origin>/ap/object/<author DID>/<collection>/<rkey>.
func nativePageID(t *testing.T, origin, postURI string) string {
	t.Helper()
	uri, err := syntax.ParseATURI(postURI)
	if err != nil {
		t.Fatalf("parse post uri %q: %v", postURI, err)
	}
	return origin + "/ap/object/" + uri.Authority().String() + "/" + uri.Collection().String() + "/" + uri.RecordKey().String()
}

// peerPostBody reads the stored body of the post titled title in the
// community, as an awaitLemmyValue reader.
func peerPostBody(reader lemmyPeer, communityID int, title string) func() (string, error) {
	return func() (string, error) {
		post, found, err := reader.PostByTitle(communityID, title)
		if err == nil && !found {
			err = fmt.Errorf("post %q is not listed", title)
		}
		return post.Body, err
	}
}

// awaitGroupOutboxLists polls the Group's outbox on Tidepool until one of its
// Announce{Create{Page}} items carries the Page pageID.
func (h *harness) awaitGroupOutboxLists(t *testing.T, groupActorID, pageID string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		status, body := h.fetchTidepoolObject(t, groupActorID+"/outbox")
		var outbox struct {
			OrderedItems []struct {
				Type   string `json:"type"`
				Object struct {
					Type   string `json:"type"`
					Object struct {
						Type string `json:"type"`
						ID   string `json:"id"`
					} `json:"object"`
				} `json:"object"`
			} `json:"orderedItems"`
		}
		decodeErr := json.Unmarshal(body, &outbox)
		if status == http.StatusOK && decodeErr == nil {
			for _, item := range outbox.OrderedItems {
				if item.Type == "Announce" && item.Object.Type == "Create" &&
					item.Object.Object.Type == "Page" && item.Object.Object.ID == pageID {
					return
				}
			}
		}
		last = fmt.Sprintf("HTTP %d (%v): %s", status, decodeErr, truncate(body, 300))
		if time.Now().After(deadline) {
			t.Fatalf("the Group %s outbox never listed Announce{Create{Page %s}} within %s (last: %s)",
				groupActorID, pageID, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// hostedCommunity is a public community a native owner created on Coves.
type hostedCommunity struct {
	DID   string
	Owner *pdsClient
	// OwnerToken is the owner's Coves session token from the sign-in that
	// created the community.
	OwnerToken string
	// SignIn reaches the stack's Coves AppView and PDS for further native
	// sign-ins.
	SignIn covesSignIn
}

// createHostedCommunity creates the native account ownerLabel.coves-users.test,
// signs it in to Coves and creates the public community name through
// social.coves.community.create, then waits until the AppView serves it.
// Tidepool mints the Group from the community's profile record as the
// firehose delivers it; a scenario covering the start reconcile restarts
// Tidepool instead. Either way the caller then waits for the Group
// (awaitHostedGroupServed).
func (h *harness) createHostedCommunity(t *testing.T, ownerLabel, name, description string) hostedCommunity {
	t.Helper()
	owner, password := newNativeSpaceAccount(t, h, ownerLabel)
	pdsAddress, err := url.Parse(pdsURL())
	if err != nil {
		t.Fatalf("parse pdsURL %q: %v", pdsURL(), err)
	}
	signIn := covesSignIn{
		AppViewURL:    covesAppViewURL(),
		DialOverrides: map[string]string{"localhost:3001": "127.0.0.1:" + pdsAddress.Port()},
	}
	ownerToken := covesSignInAs(t, signIn, owner.handle, password)

	status, body, err := h.covesXRPC(http.MethodPost, "social.coves.community.create", nil, map[string]any{
		"name":        name,
		"description": description,
		"visibility":  "public",
	}, ownerToken)
	if err != nil {
		t.Fatalf("community.create %s: %v", name, err)
	}
	if status != http.StatusOK {
		t.Fatalf("community.create %s = HTTP %d (%s), want 200", name, status, truncate(body, 300))
	}
	var created struct {
		DID string `json:"did"`
	}
	if err := json.Unmarshal(body, &created); err != nil || created.DID == "" {
		t.Fatalf("community.create %s answered %s: no did (%v)", name, truncate(body, 300), err)
	}
	t.Logf("community %s is %s, owned by %s", name, created.DID, owner.did)
	h.awaitAppViewCommunityIndexed(t, created.DID)
	return hostedCommunity{DID: created.DID, Owner: owner, OwnerToken: ownerToken, SignIn: signIn}
}

// awaitHostedGroupServed polls until Tidepool serves the hosted community's
// Group with its owner's persona in the moderators collection. The Group is
// minted when the consumer applies the community's profile record, or by the
// start reconcile, which runs in the background: /healthz answering after a
// restart does not mean it has minted the Group yet.
func (h *harness) awaitHostedGroupServed(t *testing.T, hosted hostedCommunity) {
	t.Helper()
	origin := laneBridgeScheme() + "://" + apUserHost()
	groupActorID := origin + "/ap/actor/" + hosted.DID
	ownerActorID := origin + "/ap/actor/" + hosted.Owner.did
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		status, body := h.fetchTidepoolObject(t, groupActorID+"/moderators")
		var moderators struct {
			OrderedItems []string `json:"orderedItems"`
		}
		decodeErr := json.Unmarshal(body, &moderators)
		if status == http.StatusOK && decodeErr == nil && slices.Contains(moderators.OrderedItems, ownerActorID) {
			return
		}
		last = fmt.Sprintf("HTTP %d (%v): %s", status, decodeErr, truncate(body, 300))
		if time.Now().After(deadline) {
			t.Fatalf("Tidepool did not serve the Group %s with moderator %s within %s (last: %s)",
				groupActorID, ownerActorID, eventTimeout, last)
		}
		select {
		case <-time.After(500 * time.Millisecond):
		case <-t.Context().Done():
			t.Fatalf("test context ended while waiting for the Group %s", groupActorID)
		}
	}
}

// awaitGroupFollowersMatchCoves polls until Coves counts at least one
// subscriber of the community and the Group's served followers collection
// carries that count as its integer totalItems.
func (h *harness) awaitGroupFollowersMatchCoves(t *testing.T, communityDID, groupActorID string) {
	t.Helper()
	deadline := time.Now().Add(appViewIndexTimeout)
	var last string
	for {
		covesCount, covesErr := h.covesSubscriberCount(communityDID)
		status, body := h.fetchTidepoolObject(t, groupActorID+"/followers")
		var followers struct {
			TotalItems json.Number `json:"totalItems"`
		}
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.UseNumber()
		decodeErr := decoder.Decode(&followers)
		switch {
		case covesErr != nil:
			last = "Coves community.get: " + covesErr.Error()
		case status != http.StatusOK || decodeErr != nil:
			last = fmt.Sprintf("followers HTTP %d (%v): %s", status, decodeErr, truncate(body, 200))
		case covesCount > 0 && followers.TotalItems.String() == strconv.FormatInt(covesCount, 10):
			return
		default:
			last = fmt.Sprintf("Coves subscriberCount %d, followers totalItems %q", covesCount, followers.TotalItems.String())
		}
		if time.Now().After(deadline) {
			t.Fatalf("the Group %s followers totalItems never matched a non-zero Coves subscriberCount within %s (last: %s)",
				groupActorID, appViewIndexTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// covesSubscriberCount reads a community's subscriberCount from the Coves
// AppView's community.get, where it sits at the top level of the view.
func (h *harness) covesSubscriberCount(communityDID string) (int64, error) {
	status, body, err := h.covesXRPC(http.MethodGet, "social.coves.community.get", url.Values{"community": {communityDID}}, nil, "")
	if err != nil {
		return 0, err
	}
	if status != http.StatusOK {
		return 0, fmt.Errorf("HTTP %d: %s", status, truncate(body, 200))
	}
	var view struct {
		SubscriberCount *int64 `json:"subscriberCount"`
	}
	if err := json.Unmarshal(body, &view); err != nil {
		return 0, fmt.Errorf("decode %s: %w", truncate(body, 200), err)
	}
	if view.SubscriberCount == nil {
		return 0, fmt.Errorf("no top-level subscriberCount in %s", truncate(body, 200))
	}
	return *view.SubscriberCount, nil
}

// A peer user follows a Coves-hosted community, and its owner then edits the
// community's description on Coves. The Group announces the service
// moderation Person's Update of the Group, so the peer shows the new
// description (docs/PROTOCOL.md "Group updates and deletion"). The peer's
// community is read by id, which reads the peer's stored copy and never
// refetches the Group, and the Announce's delivery must end delivered: Lemmy
// 0.19 answers an Update it refuses with an error, PieFed applies it from its
// queue. The community's deletion is not driven here: Coves serves no
// community delete (coves internal/api/routes/community.go:98, commented
// out), and the integration tests cover Delete{Group}.
func TestHostedCommunity_PeerReceivesProfileEdit(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	name := "prof" + h.suffix

	hosted := h.createHostedCommunity(t, "pown"+h.suffix, name,
		"a Coves-hosted community whose description a peer follows "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	wantGroupActorID := laneBridgeScheme() + "://" + apUserHost() + "/ap/actor/" + hosted.DID
	reader, _, communityID := h.followHostedCommunityFromPeer(t, name, wantGroupActorID, "hcprof")

	// ── The owner edits the description on Coves ──────────────────────────
	edited := "an edited description the peer receives " + h.suffix
	h.covesPostXRPC(t, hosted.OwnerToken, "social.coves.community.update", map[string]any{
		"communityDid": hosted.DID,
		"description":  edited,
	})

	db := openTidepoolDB(t)
	h.awaitGroupUpdateDelivered(t, db, hosted.DID)
	h.awaitLemmyValue(t, "community "+hosted.DID+" description", edited, func() (string, error) {
		return peerCommunityDescription(reader, communityID)
	})
}

// awaitGroupUpdateDelivered polls the deliveries of the Group's
// Announce{Update} until one is terminal and fails unless every terminal one
// was delivered.
func (h *harness) awaitGroupUpdateDelivered(t *testing.T, db *sql.DB, communityDID string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	last := "no delivery row"
	for {
		var state string
		var statusCode sql.NullInt64
		err := db.QueryRowContext(t.Context(), `
			SELECT d.state, d.last_status_code
			FROM outbound_deliveries d
			JOIN outbound_activities a ON a.activity_id = d.activity_id
			WHERE a.actor_did = $1 AND a.kind = 'Announce'
			  AND a.payload->'object'->>'type' = 'Update'
			ORDER BY d.seq DESC LIMIT 1`, communityDID).Scan(&state, &statusCode)
		switch {
		case err == nil:
			last = fmt.Sprintf("state=%q last_status_code=%v", state, statusCode)
			switch store.DeliveryState(state) {
			case store.DeliveryStateDelivered:
				return
			case store.DeliveryStatePoisoned, store.DeliveryStateCancelled:
				t.Fatalf("the Group %s Announce{Update} delivery ended %s", communityDID, last)
			}
		case !errors.Is(err, sql.ErrNoRows):
			last = "error: " + err.Error()
		}
		if time.Now().After(deadline) {
			t.Fatalf("the Group %s Announce{Update} was never delivered within %s (last: %s)", communityDID, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// peerCommunityDescription reads the description the peer stores for its
// community communityID, by id (Lemmy GET /api/v3/community?id=, PieFed GET
// /api/alpha/community?id=), which reads the stored copy without refetching
// the remote actor.
func peerCommunityDescription(reader lemmyPeer, communityID int) (string, error) {
	var out struct {
		CommunityView struct {
			Community struct {
				Description string `json:"description"`
			} `json:"community"`
		} `json:"community_view"`
	}
	var err error
	switch client := reader.(type) {
	case *lemmyClient:
		err = client.do(http.MethodGet, fmt.Sprintf("/api/v3/community?id=%d", communityID), nil, &out)
	case *piefedClient:
		err = client.do(http.MethodGet, fmt.Sprintf("/community?id=%d", communityID), nil, &out)
	default:
		return "", fmt.Errorf("no community read for peer %T", reader)
	}
	return out.CommunityView.Community.Description, err
}

// The lane's first and second instances both follow a Coves-hosted public
// community. A first-instance user's post, delivered straight to the hosted
// Group, is listed by the Coves AppView in the community and reaches the
// second instance through the Group's announce. A second first-instance
// user, bridged by a comment on the community's native post, is then banned
// by the community's owner through Coves; their post is refused by Coves as
// author-banned, never reaches the second instance, and Tidepool queues no
// activity about it (docs/PROTOCOL.md "Remote posts in hosted Groups").
func TestHostedCommunity_RemotePostReachesSecondInstanceAndCovesRejectsABannedAuthor(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	name := "rpst" + h.suffix
	db := openTidepoolDB(t)

	hosted := h.createHostedCommunity(t, "rpwn"+h.suffix, name,
		"a Coves-hosted community whose remote posts reach a second instance "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	origin := laneBridgeScheme() + "://" + apUserHost()
	wantGroupActorID := origin + "/ap/actor/" + hosted.DID

	// ── A user on each instance finds and follows the community ───────────
	firstReader, _, firstCommunityID := h.followHostedCommunityFromPeer(t, name, wantGroupActorID, "hcrp1")
	secondReader, secondCommunityID := h.followHostedCommunityFromSecondInstance(t, name, wantGroupActorID, "hcrp2")

	// ── (1) A first-instance user posts in the community ──────────────────
	poster := firstReader.RegisterUser(t, h.uniqueName(t, "hcrpp"))
	acceptedTitle := "remote post in a hosted community " + h.suffix
	acceptedBody := "a remote post that reaches a second instance " + h.suffix
	accepted := poster.CreatePost(t, firstCommunityID, acceptedTitle, acceptedBody)
	t.Logf("first instance post %d is %s", accepted.ID, accepted.APID)

	acceptedURI := h.awaitCovesCommunityFeedPost(t, hosted.DID, acceptedTitle)
	t.Logf("Coves lists the remote post as %s", acceptedURI)
	secondReader.AwaitPostID(t, secondCommunityID, acceptedTitle)
	h.awaitLemmyValue(t, "second instance post "+acceptedURI+" body", acceptedBody, peerPostBody(secondReader, secondCommunityID, acceptedTitle))

	// ── (2) A second first-instance user is bridged by a comment ──────────
	nativeTitle := "native post a banned remote user comments on " + h.suffix
	nativeURI, _ := h.covesCreatePostWithCID(t, hosted, nativeTitle, "a native post in a community that bans a remote user "+h.suffix)
	nativePostID := firstReader.AwaitPostID(t, firstCommunityID, nativeTitle)

	bannedName := h.uniqueName(t, "hcrpb")
	banned := firstReader.RegisterUser(t, bannedName)
	bannedActorID := firstReader.Person(t, bannedName).ActorID
	commentContent := "a comment that bridges a soon-banned remote user " + h.suffix
	banned.CreateComment(t, nativePostID, 0, commentContent)
	h.awaitCovesCommentByContent(t, nativeURI, commentContent)
	bannedDID := awaitBridgedActorDID(t, db, bannedActorID)
	t.Logf("first instance user %s is bridged as %s", bannedActorID, bannedDID)

	// ── (3) The community's owner bans that DID through Coves ─────────────
	// banAccount applies the ban to the AppView's index before it answers,
	// so no wait follows it. awaitCovesViewerBanned is not usable here: it
	// reads viewer.banned as the banned account, and a bridged account has
	// no Coves session.
	version := h.covesCommunityVersion(t, hosted, bannedDID)
	banBody := h.covesPostXRPC(t, hosted.OwnerToken, "social.coves.community.banAccount", map[string]any{
		"community":       hosted.DID,
		"subject":         bannedDID,
		"reason":          "banned remote author " + h.suffix,
		"expectedVersion": version,
		"idempotencyKey":  "hcrp-ban-" + h.suffix,
	})
	var ban struct {
		URI            string `json:"uri"`
		AlreadyApplied bool   `json:"alreadyApplied"`
	}
	if err := json.Unmarshal(banBody, &ban); err != nil || ban.URI == "" {
		t.Fatalf("community.banAccount answered %s: no uri (%v)", truncate(banBody, 300), err)
	}
	if ban.AlreadyApplied {
		t.Fatalf("community.banAccount of %s answered alreadyApplied=true, want a new ban", bannedDID)
	}

	// ── (4) The banned user posts in the community ────────────────────────
	rejectedTitle := "remote post by a banned author " + h.suffix
	rejected := banned.CreatePost(t, firstCommunityID, rejectedTitle, "a remote post Coves refuses "+h.suffix)
	t.Logf("first instance post %d by the banned user is %s", rejected.ID, rejected.APID)

	rejectedURI := awaitAPObjectATURI(t, db, rejected.APID)
	if want := "at://" + bannedDID + "/" + colPostV2 + "/"; !strings.HasPrefix(rejectedURI, want) || rejectedURI == want {
		t.Fatalf("the banned user's post %s maps to %s, want a postv2 in their repo (%s<rkey>)", rejected.APID, rejectedURI, want)
	}
	// social.coves.community.post.getStatus knownValues "rejected"; the
	// decision code is Coves's posts.DecisionAuthorBanned (coves
	// internal/core/posts/admissions.go).
	h.awaitCovesPostStatus(t, hosted.DID, rejectedURI, "rejected", "author-banned")

	// ── (5) It never reaches the second instance ──────────────────────────
	// A control post by the unbanned poster, made after Coves decided on the
	// banned one, goes the way an announce of the banned post would: Tidepool
	// queues the Group's re-announce when it consumes Coves's acceptance, and
	// delivers in order per Group and inbox. The read of the second instance
	// after the control post arrived is a smoke check; the outbound queries
	// below are the guarantee, since an announce of the banned post would
	// have been queued before the control post was made.
	controlTitle := "remote post after a banned author's " + h.suffix
	control := poster.CreatePost(t, firstCommunityID, controlTitle, "a control post that reaches a second instance "+h.suffix)
	t.Logf("first instance control post %d is %s", control.ID, control.APID)
	h.awaitCovesCommunityFeedPost(t, hosted.DID, controlTitle)
	secondReader.AwaitPostID(t, secondCommunityID, controlTitle)
	_, found, err := secondReader.PostByTitle(secondCommunityID, rejectedTitle)
	if err != nil {
		t.Fatalf("read second instance community %d: %v", secondCommunityID, err)
	}
	if found {
		t.Fatalf("the banned author's post %q (%s) reached the second instance", rejectedTitle, rejectedURI)
	}

	// Tidepool queued no activity about it, so none reached the first
	// instance's inbox either.
	var activities int
	if err := db.QueryRowContext(t.Context(),
		`SELECT count(*) FROM outbound_activities WHERE object_at_uri = $1`, rejectedURI).Scan(&activities); err != nil {
		t.Fatalf("query outbound_activities for %s: %v", rejectedURI, err)
	}
	if activities != 0 {
		t.Errorf("outbound_activities rows with object_at_uri %s = %d, want 0", rejectedURI, activities)
	}
	var deliveries int
	if err := db.QueryRowContext(t.Context(), `
		SELECT count(*)
		FROM outbound_deliveries d
		JOIN outbound_activities a ON a.activity_id = d.activity_id
		WHERE a.object_at_uri = $1 OR strpos(a.payload::text, $2) > 0`,
		rejectedURI, rejected.APID).Scan(&deliveries); err != nil {
		t.Fatalf("query outbound_deliveries about %s: %v", rejected.APID, err)
	}
	if deliveries != 0 {
		t.Errorf("outbound_deliveries rows about the banned author's post %s (%s) = %d, want 0", rejected.APID, rejectedURI, deliveries)
	}
}

// awaitCovesCommunityFeedPost polls the Coves AppView's
// social.coves.feed.getFeed (scope community) for the community until a post
// whose record title is title is listed, and returns its at-uri.
func (h *harness) awaitCovesCommunityFeedPost(t *testing.T, communityDID, title string) string {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	query := url.Values{"scope": {"community"}, "community": {communityDID}, "limit": {"50"}}
	var last string
	for {
		status, body, err := h.covesXRPC(http.MethodGet, "social.coves.feed.getFeed", query, nil, "")
		switch {
		case err != nil:
			last = "error: " + err.Error()
		case status != http.StatusOK:
			last = fmt.Sprintf("HTTP %d: %s", status, truncate(body, 300))
		default:
			var out struct {
				Feed []struct {
					Post struct {
						URI    string `json:"uri"`
						Record struct {
							Title string `json:"title"`
						} `json:"record"`
					} `json:"post"`
				} `json:"feed"`
			}
			if err := json.Unmarshal(body, &out); err != nil {
				last = fmt.Sprintf("decode: %v (%s)", err, truncate(body, 300))
				break
			}
			for _, item := range out.Feed {
				if item.Post.Record.Title == title && item.Post.URI != "" {
					return item.Post.URI
				}
			}
			last = "post not listed: " + truncate(body, 300)
		}
		if time.Now().After(deadline) {
			t.Fatalf("Coves getFeed of community %s never listed the post %q within %s (last: %s)", communityDID, title, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// covesCommunityVersion reads the subject's community version from
// social.coves.moderation.getCommunityState as the community's owner: for an
// account DID the expectedVersion a community.banAccount of it takes, for a
// post at-uri the one a community.removePost or restorePost takes.
func (h *harness) covesCommunityVersion(t *testing.T, hosted hostedCommunity, subject string) int {
	t.Helper()
	query := url.Values{"subject": {subject}, "community": {hosted.DID}}
	status, body, err := h.covesXRPC(http.MethodGet, "social.coves.moderation.getCommunityState", query, nil, hosted.OwnerToken)
	if err != nil {
		t.Fatalf("getCommunityState of %s in %s: %v", subject, hosted.DID, err)
	}
	if status != http.StatusOK {
		t.Fatalf("getCommunityState of %s in %s = HTTP %d (%s), want 200", subject, hosted.DID, status, truncate(body, 300))
	}
	var out struct {
		Version *int `json:"version"`
	}
	if err := json.Unmarshal(body, &out); err != nil || out.Version == nil {
		t.Fatalf("getCommunityState of %s answered %s: no version (%v)", subject, truncate(body, 300), err)
	}
	return *out.Version
}

// awaitCovesPostStatus polls social.coves.community.post.getStatus until the
// community's decision about postURI is wantStatus with decisionCode
// wantCode. It fails at once on "accepted", a decision that never turns into
// a refusal on its own.
func (h *harness) awaitCovesPostStatus(t *testing.T, communityDID, postURI, wantStatus, wantCode string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	query := url.Values{"post": {postURI}, "community": {communityDID}}
	var last string
	for {
		status, body, err := h.covesXRPC(http.MethodGet, "social.coves.community.post.getStatus", query, nil, "")
		switch {
		case err != nil:
			last = "error: " + err.Error()
		case status != http.StatusOK:
			last = fmt.Sprintf("HTTP %d: %s", status, truncate(body, 300))
		default:
			var out struct {
				Status       string `json:"status"`
				DecisionCode string `json:"decisionCode"`
			}
			if err := json.Unmarshal(body, &out); err != nil {
				last = fmt.Sprintf("decode: %v (%s)", err, truncate(body, 300))
				break
			}
			if out.Status == wantStatus && out.DecisionCode == wantCode {
				return
			}
			if out.Status == "accepted" {
				t.Fatalf("Coves getStatus of %s in %s = accepted (%s), want status %q decisionCode %q",
					postURI, communityDID, truncate(body, 300), wantStatus, wantCode)
			}
			last = fmt.Sprintf("status=%q decisionCode=%q", out.Status, out.DecisionCode)
		}
		if time.Now().After(deadline) {
			t.Fatalf("Coves getStatus of %s in %s never answered status %q decisionCode %q within %s (last: %s)",
				postURI, communityDID, wantStatus, wantCode, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// awaitBridgedActorDID polls Tidepool's bridged_actors until the actor's row
// carries a DID and returns it.
func awaitBridgedActorDID(t *testing.T, db *sql.DB, actorID string) string {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	last := "no bridged_actors row"
	for {
		var did sql.NullString
		err := db.QueryRowContext(t.Context(), `SELECT did FROM bridged_actors WHERE ap_actor_id = $1`, actorID).Scan(&did)
		switch {
		case err == nil && did.String != "":
			return did.String
		case err == nil:
			last = "row without a DID"
		case !errors.Is(err, sql.ErrNoRows):
			last = "error: " + err.Error()
		}
		if time.Now().After(deadline) {
			t.Fatalf("bridged_actors never held a DID for %s within %s (last: %s)", actorID, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// awaitAPObjectATURI polls Tidepool's ap_objects until the ActivityPub object
// apID is mapped and returns its at-uri.
func awaitAPObjectATURI(t *testing.T, db *sql.DB, apID string) string {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	last := "no ap_objects row"
	for {
		var atURI string
		err := db.QueryRowContext(t.Context(), `SELECT at_uri FROM ap_objects WHERE ap_id = $1`, apID).Scan(&atURI)
		switch {
		case err == nil && atURI != "":
			return atURI
		case err == nil:
			last = "row without an at_uri"
		case !errors.Is(err, sql.ErrNoRows):
			last = "error: " + err.Error()
		}
		if time.Now().After(deadline) {
			t.Fatalf("ap_objects never mapped %s within %s (last: %s)", apID, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// A fresh peer user, who has no Tidepool repo, follows a Coves-hosted
// community. Tidepool mints the follower and writes a
// social.coves.community.subscription record in its new repo, which Coves
// counts: the AppView's subscriberCount rises from its baseline by one, and
// the Group's followers totalItems (refreshed from Coves) equals it. Once the
// test makes the peer refetch the Group, the peer's own stored count for the
// community equals it too (docs/PROTOCOL.md "Follows of hosted Groups"). The named refetch trigger, at each peer's pinned tag:
//   - Lemmy 0.19.20: GET /api/v3/resolve_object?q=<Group actor id> as the
//     follower. An authenticated resolve dereferences the URL
//     (crates/apub/src/api/resolve_object.rs:30-33,
//     crates/apub/src/fetcher/search.rs:28), which refetches the Group once
//     its last_refreshed_at is older than activitypub_federation 0.5.11's
//     actor refresh interval (Cargo.toml:106; the crate's source is not
//     vendored in the repo, so the interval is not cited here) and runs
//     ApubCommunity::from_json (crates/apub/src/fetcher/user_or_community.rs:88-93).
//     from_json dereferences the followers collection
//     (crates/apub/src/objects/community.rs:193-194) and stores its
//     totalItems as the community's subscribers
//     (crates/apub/src/collections/community_follower.rs:52-61,
//     crates/db_schema/src/aggregates/community_aggregates.rs:24-35). The
//     resolve is repeated until the stored count matches.
//   - PieFed v1.8.8: the owner edits the community's description on Coves,
//     and the Group's Announce{Update{Group}} runs refresh_community_profile
//     with the Group document (app/activitypub/routes.py:1228-1232), which
//     fetches the followers Collection and stores its totalItems as
//     total_subscriptions_count (app/activitypub/util.py:897-903); GET
//     /api/alpha/community?id= reads it as counts.total_subscriptions_count
//     (app/api/alpha/utils/community.py:139, app/api/alpha/views.py:644-649).
func TestHostedCommunity_RepolessPeerFollowerCountedByCovesAndThePeer(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	name := "subs" + h.suffix

	hosted := h.createHostedCommunity(t, "sown"+h.suffix, name,
		"a Coves-hosted community a repoless peer user follows and is counted in "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	wantGroupActorID := laneBridgeScheme() + "://" + apUserHost() + "/ap/actor/" + hosted.DID
	baseline := h.awaitCovesSubscriberCountReadable(t, hosted.DID)
	want := strconv.FormatInt(baseline+1, 10)

	// ── A fresh peer user, with no Tidepool repo, follows ─────────────────
	reader, _, communityID := h.followHostedCommunityFromPeer(t, name, wantGroupActorID, "hcsub")

	// ── Coves counts the follower's subscription record ───────────────────
	h.awaitLemmyValue(t, "Coves subscriberCount of "+hosted.DID, want, func() (string, error) {
		count, err := h.covesSubscriberCount(hosted.DID)
		return strconv.FormatInt(count, 10), err
	})
	h.awaitLemmyValue(t, "Group "+wantGroupActorID+" followers totalItems", want, func() (string, error) {
		return h.groupFollowersTotalItems(t, wantGroupActorID)
	})

	// ── The peer refetches the Group and stores the count ─────────────────
	switch client := reader.(type) {
	case *lemmyClient:
		h.awaitLemmyValue(t, "community "+hosted.DID+" subscribers after resolve_object", want, func() (string, error) {
			if err := client.do(http.MethodGet, "/api/v3/resolve_object?q="+url.QueryEscape(wantGroupActorID), nil, nil); err != nil {
				return "", err
			}
			return peerStoredSubscriberCount(reader, communityID)
		})
	case *piefedClient:
		h.covesPostXRPC(t, hosted.OwnerToken, "social.coves.community.update", map[string]any{
			"communityDid": hosted.DID,
			"description":  "an edited description that makes PieFed refetch the Group " + h.suffix,
		})
		h.awaitGroupUpdateDelivered(t, openTidepoolDB(t), hosted.DID)
		h.awaitLemmyValue(t, "community "+hosted.DID+" total_subscriptions_count after Update{Group}", want, func() (string, error) {
			return peerStoredSubscriberCount(reader, communityID)
		})
	default:
		t.Fatalf("%s has no refetch trigger for peer %s", t.Name(), reader.Name())
	}

	// Coves still counts exactly one more subscriber once everything settled.
	if got, err := h.covesSubscriberCount(hosted.DID); err != nil || got != baseline+1 {
		t.Errorf("Coves subscriberCount of %s = %d (err %v), want %d (baseline %d + the peer follower)",
			hosted.DID, got, err, baseline+1, baseline)
	}
}

// awaitCovesSubscriberCountReadable polls the Coves AppView until it answers
// a subscriberCount for the community, and returns it.
func (h *harness) awaitCovesSubscriberCountReadable(t *testing.T, communityDID string) int64 {
	t.Helper()
	deadline := time.Now().Add(appViewIndexTimeout)
	for {
		count, err := h.covesSubscriberCount(communityDID)
		if err == nil {
			return count
		}
		if time.Now().After(deadline) {
			t.Fatalf("Coves never answered a subscriberCount for %s within %s (last error: %v)", communityDID, appViewIndexTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

// groupFollowersTotalItems reads the totalItems of the Group's served
// followers collection, as its JSON number text.
func (h *harness) groupFollowersTotalItems(t *testing.T, groupActorID string) (string, error) {
	status, body := h.fetchTidepoolObject(t, groupActorID+"/followers")
	if status != http.StatusOK {
		return "", fmt.Errorf("followers HTTP %d: %s", status, truncate(body, 200))
	}
	var followers struct {
		TotalItems json.Number `json:"totalItems"`
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if err := decoder.Decode(&followers); err != nil {
		return "", fmt.Errorf("decode followers %s: %w", truncate(body, 200), err)
	}
	return followers.TotalItems.String(), nil
}

// peerStoredSubscriberCount reads the subscriber count the peer stores for
// its community communityID, by id, which never refetches the Group: Lemmy
// 0.19's community view counts.subscribers (GET /api/v3/community?id=), Lemmy
// 1.0's community.subscribers (GET /api/v4/community?id=), PieFed's
// counts.total_subscriptions_count (GET /api/alpha/community?id=), Mbin's
// subscriptionsCount (GET /api/magazine/{id}).
func peerStoredSubscriberCount(reader peer, communityID int) (string, error) {
	var out struct {
		CommunityView struct {
			Counts struct {
				Subscribers             *int64 `json:"subscribers"`
				TotalSubscriptionsCount *int64 `json:"total_subscriptions_count"`
			} `json:"counts"`
			Community struct {
				Subscribers *int64 `json:"subscribers"`
			} `json:"community"`
		} `json:"community_view"`
		SubscriptionsCount *int64 `json:"subscriptionsCount"`
	}
	var count *int64
	switch client := reader.(type) {
	case *lemmyClient:
		if err := client.do(http.MethodGet, fmt.Sprintf("/api/v3/community?id=%d", communityID), nil, &out); err != nil {
			return "", err
		}
		count = out.CommunityView.Counts.Subscribers
	case *piefedClient:
		if err := client.do(http.MethodGet, fmt.Sprintf("/community?id=%d", communityID), nil, &out); err != nil {
			return "", err
		}
		count = out.CommunityView.Counts.TotalSubscriptionsCount
	case *lemmy10Client:
		if err := client.do(http.MethodGet, fmt.Sprintf("/api/v4/community?id=%d", communityID), nil, &out); err != nil {
			return "", err
		}
		count = out.CommunityView.Community.Subscribers
	case *mbinClient:
		if err := client.do(http.MethodGet, "/api/magazine/"+strconv.Itoa(communityID), nil, &out); err != nil {
			return "", err
		}
		count = out.SubscriptionsCount
	default:
		return "", fmt.Errorf("no community count read for peer %T", reader)
	}
	if count == nil {
		return "", fmt.Errorf("community %d view carries no subscriber count", communityID)
	}
	return strconv.FormatInt(*count, 10), nil
}

// A first-instance user posts in a Coves-hosted community followed from the
// lane's primary and second instances (lemmy2 on lemmy019, piefed2 on
// piefed); the post reaches the second instance through the Group's
// Announce. The user then deletes their account: their instance sends a
// Delete of the Person, and Tidepool has the Group announce a Delete of the
// post, so the second instance no longer shows it
// (docs/PROTOCOL.md "Remote author deletes outside the Group inbox"). Tidepool cannot sign as the
// deleted author, so the announced Delete is a moderation Delete by the
// service Person: on Lemmy the second instance logs the removal under that
// Person, which a Delete the first instance sent the second directly would
// not be; on PieFed, Tidepool's own delivery of the Announce{Delete} to
// piefed2 is read from its database.
func TestHostedCommunity_RemoteAccountDeletionRemovesPostFromSecondInstance(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	name := "rdel" + h.suffix
	db := openTidepoolDB(t)

	hosted := h.createHostedCommunity(t, "rdwn"+h.suffix, name,
		"a Coves-hosted community whose remote author deletes their account "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	origin := laneBridgeScheme() + "://" + apUserHost()
	wantGroupActorID := origin + "/ap/actor/" + hosted.DID
	serviceActorID := origin + "/ap/actor/did:tidepool:moderation"

	// ── A user on each instance follows the community ─────────────────────
	firstReader, _, firstCommunityID := h.followHostedCommunityFromPeer(t, name, wantGroupActorID, "hcrd1")
	secondReader, secondCommunityID := h.followHostedCommunityFromSecondInstance(t, name, wantGroupActorID, "hcrd2")

	// ── A fresh first-instance user posts; the post reaches the second ────
	poster := firstReader.RegisterUser(t, h.uniqueName(t, "hcrdp"))
	title := "remote post whose author deletes their account " + h.suffix
	body := "a remote post removed when its author's account is deleted " + h.suffix
	posted := poster.CreatePost(t, firstCommunityID, title, body)
	t.Logf("first instance post %d is %s", posted.ID, posted.APID)

	postURI := h.awaitCovesCommunityFeedPost(t, hosted.DID, title)
	t.Logf("Coves lists the remote post as %s", postURI)
	secondPostID := secondReader.AwaitPostID(t, secondCommunityID, title)
	h.awaitLemmyValue(t, "second instance post "+postURI+" body", body, peerPostBody(secondReader, secondCommunityID, title))

	// ── The author deletes their account ──────────────────────────────────
	poster.DeleteAccount(t)

	// ── The second instance no longer shows the post ──────────────────────
	awaitPeerPostGone(t, secondReader, secondCommunityID, title, "after its author deleted their account ("+posted.APID+")")

	switch peerName := lanePeerName(); peerName {
	case "lemmy019":
		// The removal is the Group's moderation Delete by the service Person.
		awaitPeerPostRemovalBy(t, h.lemmy2Admin(t), secondPostID, true, serviceActorID,
			"the removal of "+posted.APID+" after its author deleted their account")
	case piefedLane.name:
		awaitGroupAnnounceDeleteDelivered(t, db, hosted.DID, posted.APID, piefed2Peer.host)
	default:
		t.Fatalf("%s has no second-instance check for peer %s", t.Name(), peerName)
	}
}

// awaitPeerPostGone polls the community's newest posts on reader until the
// post titled title is no longer listed.
func awaitPeerPostGone(t *testing.T, reader lemmyPeer, communityID int, title, what string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		_, found, err := reader.PostByTitle(communityID, title)
		switch {
		case err != nil:
			last = "error: " + err.Error()
		case !found:
			return
		default:
			last = "still listed"
		}
		if time.Now().After(deadline) {
			t.Fatalf("peer community %d still shows post %q %s after %s (last: %s)",
				communityID, title, what, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// awaitGroupAnnounceDeleteDelivered polls Tidepool's outbound rows until the
// Group's Announce whose inner activity is a Delete of objectID has a
// delivery to an inbox on inboxHost that is delivered, and fails if that
// delivery ends poisoned or cancelled.
func awaitGroupAnnounceDeleteDelivered(t *testing.T, db *sql.DB, communityDID, objectID, inboxHost string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	last := "no delivery row"
	for {
		var state, inbox string
		err := db.QueryRowContext(t.Context(), `
			SELECT d.state, d.target_inbox
			FROM outbound_deliveries d
			JOIN outbound_activities a ON a.activity_id = d.activity_id
			WHERE a.actor_did = $1 AND a.kind = 'Announce'
			  AND a.payload->'object'->>'type' = 'Delete'
			  AND (a.payload->'object'->>'object' = $2 OR a.payload->'object'->'object'->>'id' = $2)
			  AND d.target_inbox LIKE '%://' || $3 || '/%'
			ORDER BY d.seq DESC LIMIT 1`, communityDID, objectID, inboxHost).Scan(&state, &inbox)
		switch {
		case err == nil:
			last = fmt.Sprintf("state=%q inbox=%s", state, inbox)
			switch store.DeliveryState(state) {
			case store.DeliveryStateDelivered:
				return
			case store.DeliveryStatePoisoned, store.DeliveryStateCancelled:
				t.Fatalf("the Group %s Announce{Delete %s} delivery to %s ended %s", communityDID, objectID, inboxHost, last)
			}
		case !errors.Is(err, sql.ErrNoRows):
			last = "error: " + err.Error()
		}
		if time.Now().After(deadline) {
			t.Fatalf("the Group %s Announce{Delete %s} was never delivered to %s within %s (last: %s)",
				communityDID, objectID, inboxHost, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}
