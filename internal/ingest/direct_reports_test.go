package ingest

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// B4 (chunk 17): a Lemmy Flag naming the Group, whose object is one IRI as
// a string or a one-element array, is admitted as a flag and its body
// passes; an object array of two IRIs is refused malformed_body (the parsed
// activity keeps only the first, so the body check refuses it).
func TestGateDirectAdmitsLemmyFlags(t *testing.T) {
	const otherSubjectID = "https://coves.test/ap/object/did:plc:gateauthorccccccccccccc3/social.coves.community.postv2/3kgatepost02"
	rows := []struct {
		name     string
		object   any
		wantBody directRefusal
	}{
		{"object a string", gateSubjectID, ""},
		{"object a one-element array", []any{gateSubjectID}, ""},
		{"object an array of two IRIs", []any{gateSubjectID, otherSubjectID}, refusalMalformedBody},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			flag := map[string]any{
				"@context": []any{"https://join-lemmy.org/context.json", "https://www.w3.org/ns/activitystreams"},
				"id":       "https://lemmy.test/activities/flag/5f1a0000-0000-4000-8000-000000000001",
				"type":     "Flag",
				"actor":    gateBobID,
				"to":       []any{gateGroupID},
				"object":   row.object,
				"summary":  "spam",
				"content":  "spam",
				"audience": gateGroupID,
			}
			assert.Equal(t, directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: directKindFlag},
				gateDirect(gateParse(t, flag), gateBobID, gateHostedGroups))
			body, err := json.Marshal(flag)
			require.NoError(t, err)
			assert.Equal(t, row.wantBody, directBodyRefusal(body, directKindFlag))
		})
	}
}

// B5 (acceptance, chunk 17): bob on lemmy.test, with no Tidepool repo, flags
// the Group's announced native post with differing content and summary.
// Bob is minted, and exactly one createReport reaches Coves with the post's
// strongRef, reasonType #reasonOther, the content text, and a service-auth
// token issued by bob's new DID for the Coves labeler.
func TestDirectFlagFromRepoLessReporterIsFiledAsTheReporter(t *testing.T) {
	w := newDirectReportWorld(t)
	h := w.h
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	require.Equal(t, 0, bridgedActorRows(t, h.db, groupFollowBobID), "setup: bob has no identity")

	status := h.deliverToUserInbox(bob, lemmyFlag(lemmyFlagID("lemmy.test", 1), groupFollowBobID,
		directPostObjectID, "spam summary", "This post is spam from a bot farm"))
	h.drain()

	require.Equal(t, http.StatusAccepted, status)
	bobDID := bridgedDIDOf(t, h.db, groupFollowBobID)
	assert.NotEmpty(t, bobDID, "bob is minted")
	requests := w.coves.received()
	require.Len(t, requests, 1, "one createReport reaches Coves")
	assert.Equal(t, createReportPath, requests[0].Path)
	assert.Equal(t, map[string]any{
		"reasonType": "com.atproto.moderation.defs#reasonOther",
		"reason":     "This post is spam from a bot farm",
		"subject": map[string]any{
			"$type": "com.atproto.repo.strongRef",
			"uri":   directPostATURI,
			"cid":   directPostCID,
		},
	}, requests[0].Body)
	iss, aud := tokenClaimsOf(t, requests[0].Authorization)
	assert.Equal(t, bobDID, iss, "the token is issued by bob's DID")
	assert.Equal(t, []string{reportLabelerAud}, aud)
	// The reporter's identity is confidential moderation data: the filing's
	// log line names the activity, never the reporter.
	var filedLines int
	for _, line := range strings.Split(h.logs.String(), "\n") {
		if strings.Contains(line, "remote flag") {
			filedLines++
			assert.NotContains(t, line, bobDID, "a flag log line names no reporter")
		}
	}
	assert.Equal(t, 1, filedLines, "the filing is logged once")
}

// B12 (chunk 17): a Flag of a post accepted in another hosted Group, of a
// post of this Group that is not announced, or to a Group that does not
// federate is refused under its reason: nothing minted, nothing filed.
func TestDirectFlagRefusedByTheGate(t *testing.T) {
	const (
		heldPostRKey     = "3mdirectheld1"
		heldPostATURI    = "at://" + directPostAuthorDID + "/social.coves.community.postv2/" + heldPostRKey
		heldPostObjectID = "https://coves.test/ap/object/" + directPostAuthorDID + "/social.coves.community.postv2/" + heldPostRKey
	)
	rows := []struct {
		name string
		// arrange prepares the world and returns the object bob flags.
		arrange func(t *testing.T, w *directReportWorld) string
		wantKey string
	}{
		{name: "post accepted in another hosted Group",
			arrange: func(t *testing.T, w *directReportWorld) string {
				require.Equal(t, directOtherGroupActorID, w.addGroup(t, directOtherGroupDID, "other"))
				w.seedAnnouncedPost(t, directOtherGroupDID, directOtherPostATURI, directOtherPostRKey, directPostCID)
				return directOtherPostObjectID
			},
			wantKey: "subject_not_in_group"},
		{name: "post of this Group that is not announced",
			arrange: func(t *testing.T, w *directReportWorld) string {
				w.seedPostState(t, groupFollowDID, heldPostATURI, heldPostRKey, directPostCID, "held")
				return heldPostObjectID
			},
			wantKey: "subject_not_in_group"},
		{name: "Group that does not federate (frozen)",
			arrange: func(t *testing.T, w *directReportWorld) string {
				frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
				require.NoError(t, w.hosted.SetFrozen(context.Background(), groupFollowDID, &frozenAt))
				return directPostObjectID
			},
			wantKey: "group_not_federating"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectReportWorld(t)
			h := w.h
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			object := row.arrange(t, w)
			before := directRefusals(t, row.wantKey)

			h.deliverToUserInbox(bob, lemmyFlag(lemmyFlagID("lemmy.test", 2), groupFollowBobID, object, "spam", "spam"))
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, row.wantKey)-before, "one %s refusal", row.wantKey)
			assert.Equal(t, 0, bridgedActorRows(t, h.db, groupFollowBobID), "bob is not minted")
			assert.Empty(t, w.coves.received(), "nothing is filed")
		})
	}
}
