//go:build e2e

package e2e

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
)

// peer is one logged-in account on the fediverse peer a lane runs against,
// selected by TIDEPOOL_E2E_PEER. It carries only the calls the
// peer-parameterized scenarios make; a lane that needs more adds the method
// with the scenario that calls it. Lemmy-family operations (Lemmy admin and
// moderator endpoints, Lemmy's stored objects, the peer container) are on
// lemmyPeer; only the Lemmy 0.19-only scenarios (the second Lemmy, the vote
// hammer) keep the concrete *lemmyClient.
type peer interface {
	// Name is the peer's TIDEPOOL_E2E_PEER name and coverage-table column.
	Name() string
	// Host is the bare hostname of the peer's ActivityPub ids: the instance
	// label in bridged handles and the host in !community@host handles.
	Host(t *testing.T) string
	// NameLimit is the longest username or community name the peer accepts.
	NameLimit() int
	// BridgedHandle predicts the bridge handle of a person named username on
	// this peer; BridgedCommunityHandle does the same for a community.
	BridgedHandle(username string) string
	BridgedCommunityHandle(name string) string

	// RegisterUser creates a fresh account on the peer and returns it logged in.
	RegisterUser(t *testing.T, username string) peer
	CreateCommunity(t *testing.T, name, title string) lemmyCommunity
	EditCommunity(t *testing.T, communityID int, title, description string)
	CreatePost(t *testing.T, communityID int, title, body string) lemmyPost
	CreateLinkPost(t *testing.T, communityID int, title, body, url string) lemmyPost
	EditPost(t *testing.T, postID int, newBody string)
	DeletePost(t *testing.T, postID int)
	CreateComment(t *testing.T, postID, parentID int, content string) lemmyComment
	DeleteComment(t *testing.T, commentID int)
	VotePost(t *testing.T, postID, score int)
	VoteComment(t *testing.T, commentID, score int)
	UploadImage(t *testing.T, filename string, data []byte) string
	CreateImagePost(t *testing.T, communityID int, title, imageURL, altText string, nsfw bool) lemmyPost
	// ModRemovePost and ModRestorePost act as a moderator of the post's
	// community.
	ModRemovePost(t *testing.T, postID int, reason string)
	ModRestorePost(t *testing.T, postID int)
	SetBio(t *testing.T, bio string)
	DeleteAccount(t *testing.T)
	// ReadPost reads the community's newest posts once and returns the stored
	// markdown body of the post titled title. found is false with a nil err
	// only when the peer answered and the post is not there.
	ReadPost(communityID int, title string) (body string, found bool, err error)
}

// lemmyPeer is a peer of the Lemmy family (Lemmy 0.19, Lemmy 1.0): the peer
// calls plus the Lemmy admin, moderator and read operations the Lemmy-specific
// scenarios make, and control of the peer's compose container. PieFed
// (*piefedClient) implements it too, so the Lemmy-family scenarios that run on
// piefed reach it through h.lemmy.
type lemmyPeer interface {
	peer

	// URL is the origin the suite reaches the peer's HTTP API at from the host.
	URL() string
	// ComposeService is the compose service that runs the peer.
	ComposeService() string
	// StopContainer stops the peer's container and keeps it; StartContainer
	// starts it and waits until its API answers (a no-op on a running peer).
	StopContainer(t *testing.T)
	StartContainer(t *testing.T)

	// RegisterLemmyUser is RegisterUser returning the account as a lemmyPeer.
	RegisterLemmyUser(t *testing.T, username string) lemmyPeer
	CreateCommunityWith(t *testing.T, name, title string, options lemmyCommunityOptions) lemmyCommunity
	// Person looks a local user up by name.
	Person(t *testing.T, username string) lemmyPerson
	// SiteActorID is the local site's actor id, the target of a site ban.
	SiteActorID(t *testing.T) string
	// BanFromSite, PurgePost, HideCommunity and FeaturePostLocal are site
	// admin actions.
	BanFromSite(t *testing.T, personID int, reason string)
	PurgePost(t *testing.T, postID int, reason string)
	HideCommunity(communityID int, hidden bool) error
	FeaturePostLocal(postID int, featured bool) error
	// RemoveComment and BanFromCommunity are moderator actions; removed or
	// ban false undoes them.
	RemoveComment(t *testing.T, commentID int, removed bool, reason string)
	BanFromCommunity(t *testing.T, communityID, personID int, ban bool, reason string)

	// AwaitRemoteFollowers polls until the community has want followers from
	// other instances.
	AwaitRemoteFollowers(t *testing.T, communityID, want int, when string)
	// AwaitContentFlag polls the post or comment (kind "post" or "comment")
	// until its flag ("deleted" or "removed") is want; RequireContentFlag
	// reads it once.
	AwaitContentFlag(t *testing.T, kind string, id int, flag string, want bool, when string)
	RequireContentFlag(t *testing.T, kind string, id int, flag string, want bool, when string)
	// AwaitPostID and AwaitPostCreatorID poll the community's posts until the
	// post titled title is there and return its id or its creator's person id.
	AwaitPostID(t *testing.T, communityID int, title string) int
	AwaitPostCreatorID(t *testing.T, communityID int, title string) int
	// PostByTitle reads the community's newest posts once. found is false
	// with a nil err only when the peer answered and the post is not there.
	PostByTitle(communityID int, title string) (post lemmyPostFields, found bool, err error)
	// AwaitCommentID polls a post's comments until one whose content contains
	// body arrives and returns its id.
	AwaitCommentID(t *testing.T, postID int, body string) int
	// AwaitCommentContaining and AwaitCommentByContent poll the community's
	// comments until one containing marker (exactly content) arrives and
	// return its content (its id).
	AwaitCommentContaining(t *testing.T, communityID int, marker, commentURI string) string
	AwaitCommentByContent(t *testing.T, communityID int, content, commentURI string) int
	// CommentContent reads one comment's stored content.
	CommentContent(commentID int) (string, error)
	// CommentParentID reads the id of the comment a comment replies to, from
	// its stored path ("0.<ancestors>.<id>"); 0 for a top-level comment.
	CommentParentID(commentID int) (int, error)
	// CommentIDByContent reads the community's newest comments once and
	// returns the id of the one with exactly content. found is false with a
	// nil err only when the peer answered and the comment is not there.
	CommentIDByContent(communityID int, content string) (id int, found bool, err error)
	// PostScore reads a post's score as the peer stores it.
	PostScore(postID int) (int, error)
	// PostRemovalLog reads the peer's modlog entries for the removal and
	// restore of a post, newest first, as the client's account; the lane's
	// admin sees every entry and the acting moderator of each.
	PostRemovalLog(postID int) ([]peerPostRemoval, error)
	// CommunityBanLog reads the peer's modlog entries for the ban and unban
	// of the person from the community, newest first, as the client's
	// account; the lane's admin sees every entry and the acting moderator of
	// each.
	CommunityBanLog(communityID, personID int) ([]peerCommunityBan, error)
	// CommentCreatorBannedFromCommunity reads whether the comment's creator
	// is banned, now, from the comment's community, as the peer's comment
	// view serves it.
	CommentCreatorBannedFromCommunity(commentID int) (bool, error)

	// LockComment and WarnPost are Lemmy 1.0 moderator actions with no Lemmy
	// 0.19 route: LockComment locks a comment and its subtree (locked false
	// lifts it); WarnPost warns the post's creator.
	LockComment(t *testing.T, commentID int, locked bool, reason string)
	WarnPost(t *testing.T, postID int, reason string)
}

// peerPostRemoval is one modlog entry of a post removal (Removed true) or
// restore (Removed false) and the actor id of the moderator who acted.
type peerPostRemoval struct {
	Removed          bool
	ModeratorActorID string
	When             string
}

// lemmyModlogRemovedPosts is the removed_posts part of a Lemmy 0.19 GET
// /api/v3/modlog answer (lemmy crates/api_common/src/site.rs GetModlogResponse,
// crates/db_views_moderator/src/structs.rs ModRemovePostView), which PieFed's
// GET /api/alpha/modlog copies (piefed app/api/alpha/utils/misc.py:533-549).
// moderator is null when the peer hides moderator names from the reader.
type lemmyModlogRemovedPosts struct {
	RemovedPosts []struct {
		ModRemovePost struct {
			Removed bool   `json:"removed"`
			When    string `json:"when_"`
		} `json:"mod_remove_post"`
		Moderator *struct {
			ActorID string `json:"actor_id"`
		} `json:"moderator"`
	} `json:"removed_posts"`
}

// removals converts the entries, in the peer's order (newest first: lemmy
// crates/db_views_moderator/src/mod_remove_post_view.rs orders by when_ desc,
// piefed app/api/alpha/utils/misc.py:525 by created_at desc).
func (log lemmyModlogRemovedPosts) removals() []peerPostRemoval {
	removals := make([]peerPostRemoval, 0, len(log.RemovedPosts))
	for _, entry := range log.RemovedPosts {
		removal := peerPostRemoval{Removed: entry.ModRemovePost.Removed, When: entry.ModRemovePost.When}
		if entry.Moderator != nil {
			removal.ModeratorActorID = entry.Moderator.ActorID
		}
		removals = append(removals, removal)
	}
	return removals
}

// peerCommunityBan is one modlog entry of a community ban (Banned true) or
// unban (Banned false) and the actor id of the moderator who acted.
type peerCommunityBan struct {
	Banned           bool
	ModeratorActorID string
	When             string
}

// lemmyModlogBannedFromCommunity is the banned_from_community part of a Lemmy
// 0.19 GET /api/v3/modlog answer (lemmy crates/api_common/src/site.rs:146,
// crates/db_views_moderator/src/structs.rs:65-70 ModBanFromCommunityView),
// which PieFed's GET /api/alpha/modlog copies (piefed
// app/api/alpha/utils/misc.py:623-640). moderator is null when the peer hides
// moderator names from the reader.
type lemmyModlogBannedFromCommunity struct {
	BannedFromCommunity []struct {
		ModBanFromCommunity struct {
			Banned bool   `json:"banned"`
			When   string `json:"when_"`
		} `json:"mod_ban_from_community"`
		Moderator *struct {
			ActorID string `json:"actor_id"`
		} `json:"moderator"`
	} `json:"banned_from_community"`
}

// bans converts the entries, in the peer's order (newest first: lemmy
// crates/db_views_moderator/src/mod_ban_from_community_view.rs:67 orders by
// when_ desc, piefed app/api/alpha/utils/misc.py:525 by created_at desc).
func (log lemmyModlogBannedFromCommunity) bans() []peerCommunityBan {
	bans := make([]peerCommunityBan, 0, len(log.BannedFromCommunity))
	for _, entry := range log.BannedFromCommunity {
		ban := peerCommunityBan{Banned: entry.ModBanFromCommunity.Banned, When: entry.ModBanFromCommunity.When}
		if entry.Moderator != nil {
			ban.ModeratorActorID = entry.Moderator.ActorID
		}
		bans = append(bans, ban)
	}
	return bans
}

// lemmy returns the lane's peer as a lemmyPeer; a lane whose peer is not of
// the Lemmy family fails the scenario.
func (h *harness) lemmy(t *testing.T) lemmyPeer {
	t.Helper()
	lemmy, ok := h.peer.(lemmyPeer)
	if !ok {
		t.Fatalf("peer %s is not a Lemmy-family peer", h.peer.Name())
	}
	return lemmy
}

// selectedPeer returns the lane's peer admin, for the peer named by
// TIDEPOOL_E2E_PEER (default lemmy019). TestMain has already rejected unknown
// names.
func (h *harness) selectedPeer(t *testing.T) peer {
	t.Helper()
	switch name := lanePeerName(); name {
	case "lemmy019":
		return h.admin
	case "lemmy10":
		return &lemmy10Client{h: h, jwt: lemmy10AdminJWT}
	case mbinLane.name:
		return mbinAdmin
	default:
		if cfg, ok := piefedLaneConfig(name); ok {
			return &piefedClient{h: h, jwt: piefedAdminJWT, config: cfg,
				username: cfg.adminUsername, password: cfg.adminPassword}
		}
		t.Fatalf("TIDEPOOL_E2E_PEER %q has no peer implementation", name)
		return nil
	}
}

// commentParentFromPath reads the parent comment id out of a Lemmy-style
// comment path ("0.<ancestors>.<id>", as Lemmy and PieFed serve it): the
// second-to-last element, 0 for a top-level comment.
func commentParentFromPath(path string) (int, error) {
	parts := strings.Split(path, ".")
	if len(parts) < 2 {
		return 0, fmt.Errorf("comment path %q has no parent element", path)
	}
	parent, err := strconv.Atoi(parts[len(parts)-2])
	if err != nil {
		return 0, fmt.Errorf("comment path %q: %w", path, err)
	}
	return parent, nil
}
