//go:build e2e

package e2e

import (
	"testing"
)

// A peer user follows a Coves-hosted community and receives a native post
// from each of two native users. The Coves instance admin, not on the
// community's roster, removes the first user's post through
// social.coves.moderation.removeContent (a community removal record plus a
// record `!takedown` label) and bans the second user at instance level
// through social.coves.moderation.banAccount, which writes no community
// removal record: the second post's only takedown source is the account
// `!takedown` label. The peer shows both posts removed, each logged under the
// service Person @moderation (docs/PROTOCOL.md "Coves instance
// takedowns"). Flags and the modlog are read as the lane's admin.
//
// Serial: it bans an account at instance level, and the parallel rules keep
// account-wide actions serial.
func TestHostedCommunity_PeerShowsInstanceRemovalAndAccountBanAsRemovals(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	name := "tkd" + h.suffix
	db := openTidepoolDB(t)

	hosted := h.createHostedCommunity(t, "tkown"+h.suffix, name,
		"a Coves-hosted community whose authors the instance admin takes down "+h.suffix)

	// ── Tidepool mints the Group from the community's profile record ──────
	h.awaitHostedGroupServed(t, hosted)

	origin := laneBridgeScheme() + "://" + apUserHost()
	wantGroupActorID := origin + "/ap/actor/" + hosted.DID
	serviceActorID := origin + "/ap/actor/did:tidepool:moderation"

	// ── A peer user follows; a native post by each author reaches it ──────
	reader, _, communityID := h.followHostedCommunityFromPeer(t, name, wantGroupActorID, "hctkd")

	removedAuthor, removedAuthorPassword := newNativeAccount(t, h, "hctka")
	removedAuthorToken := covesSignInAs(t, hosted.SignIn, removedAuthor.handle, removedAuthorPassword)
	bannedAuthor, bannedAuthorPassword := newNativeAccount(t, h, "hctkb")
	bannedAuthorToken := covesSignInAs(t, hosted.SignIn, bannedAuthor.handle, bannedAuthorPassword)

	removedTitle := "instance removed native post " + h.suffix
	removedURI, _ := h.covesCreatePostAs(t, hosted, removedAuthorToken, removedTitle,
		"removed by the instance admin through removeContent "+h.suffix)
	removedID := reader.AwaitPostID(t, communityID, removedTitle)

	bannedTitle := "account banned native post " + h.suffix
	_, _ = h.covesCreatePostAs(t, hosted, bannedAuthorToken, bannedTitle,
		"its author is banned at instance level "+h.suffix)
	bannedID := reader.AwaitPostID(t, communityID, bannedTitle)

	admin := h.lemmy(t)
	adminToken := covesSignInAs(t, hosted.SignIn, covesAdminHandle, covesAdminPassword)

	// ── The instance admin removes the first user's post ──────────────────
	indexed := h.awaitCovesSubjectState(t, removedURI, adminToken, "the native post indexed", func(s covesSubjectState) bool {
		return s.RecordState == "present" && s.CurrentSubject != nil
	})
	adminRemoved := h.covesModerationMutation(t, "social.coves.moderation.removeContent", adminToken, map[string]any{
		"subject":         indexed.CurrentSubject,
		"expectedVersion": indexed.Version,
		"idempotencyKey":  "c16-admin-remove-" + h.suffix,
		"reason":          covesReasonModeratorDiscretion,
	})
	if adminRemoved.LocalRemoval == nil || adminRemoved.LocalRemoval.ActionID == "" {
		t.Fatalf("removeContent of %s left no localRemoval action: %+v", removedURI, adminRemoved)
	}

	// ── The instance admin bans the second user's account ─────────────────
	unbanned := h.awaitCovesSubjectState(t, "at://"+bannedAuthor.did, adminToken, "the second author with no account ban",
		func(s covesSubjectState) bool { return s.Version != "" && s.LocalRemoval == nil })
	banned := h.covesModerationMutation(t, "social.coves.moderation.banAccount", adminToken, map[string]any{
		"subject":         bannedAuthor.did,
		"expectedVersion": unbanned.Version,
		"idempotencyKey":  "c16-ban-" + h.suffix,
		"reason":          covesReasonModeratorDiscretion,
	})
	t.Cleanup(func() { h.liftStandingAccountBan(t, bannedAuthor.did, adminToken, "c16-cleanup-unban-"+h.suffix) })
	if banned.LocalRemoval == nil || banned.LocalRemoval.ActionID == "" {
		t.Fatalf("banAccount of %s left no localRemoval action: %+v", bannedAuthor.did, banned)
	}
	// Tidepool committed the account label: from here a missing removal on
	// the peer is Tidepool's, not Coves's.
	awaitCovesTakedownLabel(t.Context(), t, db, bannedAuthor.did, false)

	// ── The peer shows both posts removed by the service Person ───────────
	admin.AwaitContentFlag(t, "post", removedID, "removed", true, "after the instance admin removed "+removedURI)
	awaitPeerPostRemovalBy(t, admin, removedID, true, serviceActorID, "the instance admin's removal of "+removedURI)
	admin.AwaitContentFlag(t, "post", bannedID, "removed", true, "after the instance ban of "+bannedAuthor.did)
	awaitPeerPostRemovalBy(t, admin, bannedID, true, serviceActorID, "the instance ban of "+bannedAuthor.did)
}
