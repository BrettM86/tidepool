package ingest

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
)

// The hosted Groups the gate tests name. isHostedGroup knows exactly these
// two actor ids.
const (
	gateGroupID      = "https://coves.test/ap/actor/did:plc:gategroupaaaaaaaaaaaaaaa1"
	gateOtherGroupID = "https://coves.test/ap/actor/did:plc:gategroupbbbbbbbbbbbbbbb2"
	gateSubjectID    = "https://coves.test/ap/object/did:plc:gateauthorccccccccccccc3/social.coves.community.postv2/3kgatepost01"
	gateBobID        = "https://lemmy.test/u/bob"
	gateCarolID      = "https://lemmy.test/u/carol"
	gateBobLikeID    = "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000000001"
)

func gateHostedGroups(actorID string) bool {
	return actorID == gateGroupID || actorID == gateOtherGroupID
}

// gateParse parses a wire activity the way the inbox does.
func gateParse(t *testing.T, activity map[string]any) *ap.Object {
	t.Helper()
	body, err := json.Marshal(activity)
	require.NoError(t, err)
	parsed, err := ap.ParseObject(body)
	require.NoError(t, err)
	return parsed
}

// gateVote is a vote of typ by actor on the native subject, with the
// addressing fields in address.
func gateVote(typ, actor string, address map[string]any) map[string]any {
	vote := map[string]any{
		"id":     gateBobLikeID,
		"type":   typ,
		"actor":  actor,
		"object": gateSubjectID,
	}
	for key, value := range address {
		vote[key] = value
	}
	return vote
}

// B1: the gate admits a vote naming exactly one hosted Group and refuses the
// rest with their counter keys.
func TestGateDirectRouting(t *testing.T) {
	cases := []struct {
		name     string
		activity map[string]any
		signer   string
		want     directVerdict
	}{
		{
			name:     "Like naming the Group in to",
			activity: gateVote("Like", gateBobID, map[string]any{"to": []any{gateGroupID}}),
			signer:   gateBobID,
			want:     directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: "vote"},
		},
		{
			name: "Like naming the Group in cc",
			activity: gateVote("Like", gateBobID, map[string]any{
				"to": []any{ap.PublicAudience}, "cc": []any{gateGroupID},
			}),
			signer: gateBobID,
			want:   directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: "vote"},
		},
		{
			name:     "Like naming the Group in audience",
			activity: gateVote("Like", gateBobID, map[string]any{"audience": gateGroupID}),
			signer:   gateBobID,
			want:     directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: "vote"},
		},
		{
			name: "Like naming the same Group in cc and audience",
			activity: gateVote("Like", gateBobID, map[string]any{
				"to": []any{ap.PublicAudience}, "cc": []any{gateBobID + "/followers", gateGroupID},
				"audience": gateGroupID,
			}),
			signer: gateBobID,
			want:   directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: "vote"},
		},
		{
			name:     "Dislike naming the Group",
			activity: gateVote("Dislike", gateBobID, map[string]any{"audience": gateGroupID}),
			signer:   gateBobID,
			want:     directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: "vote"},
		},
		{
			name: "Like naming two hosted Groups",
			activity: gateVote("Like", gateBobID, map[string]any{
				"to": []any{gateGroupID}, "audience": gateOtherGroupID,
			}),
			signer: gateBobID,
			want:   directVerdict{Outcome: directRefused, Refusal: "several_groups"},
		},
		{
			name: "Like naming no hosted Group",
			activity: gateVote("Like", gateBobID, map[string]any{
				"to": []any{ap.PublicAudience}, "audience": "https://lemmy.test/c/tech",
			}),
			signer: gateBobID,
			want:   directVerdict{},
		},
		{
			name:     "Like by bob signed by carol",
			activity: gateVote("Like", gateBobID, map[string]any{"audience": gateGroupID}),
			signer:   gateCarolID,
			want:     directVerdict{Outcome: directRefused, Refusal: "signer_mismatch"},
		},
		{
			name: "Question naming the Group",
			activity: map[string]any{
				"id": "https://lemmy.test/activities/question/1", "type": "Question",
				"actor": gateBobID, "name": "which?", "to": []any{gateGroupID},
			},
			signer: gateBobID,
			want:   directVerdict{Outcome: directRefused, Refusal: "unsupported_type"},
		},
		{
			name: "Event naming the Group",
			activity: map[string]any{
				"id": "https://lemmy.test/activities/event/1", "type": "Event",
				"actor": gateBobID, "name": "meetup", "audience": gateGroupID,
			},
			signer: gateBobID,
			want:   directVerdict{Outcome: directRefused, Refusal: "unsupported_type"},
		},
		{
			name: "Undo of a Like by the Like's actor",
			activity: map[string]any{
				"id": "https://lemmy.test/activities/undo/1", "type": "Undo", "actor": gateBobID,
				"object":   gateVote("Like", gateBobID, map[string]any{"audience": gateGroupID}),
				"audience": gateGroupID,
			},
			signer: gateBobID,
			want:   directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: "vote_undo"},
		},
		{
			name: "Undo of a Like by someone other than the Like's actor",
			activity: map[string]any{
				"id": "https://lemmy.test/activities/undo/2", "type": "Undo", "actor": gateCarolID,
				"object":   gateVote("Like", gateBobID, map[string]any{"audience": gateGroupID}),
				"audience": gateGroupID,
			},
			signer: gateCarolID,
			want:   directVerdict{Outcome: directRefused, Refusal: "undo_not_by_actor"},
		},
		{
			name: "Undo naming the Group whose object is a bare Like id",
			activity: map[string]any{
				"id": "https://lemmy.test/activities/undo/3", "type": "Undo", "actor": gateBobID,
				"object": gateBobLikeID, "to": []any{gateGroupID},
			},
			signer: gateBobID,
			want:   directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: "vote_undo"},
		},
		{
			name: "Like naming two hosted Groups signed by another actor",
			activity: gateVote("Like", gateBobID, map[string]any{
				"to": []any{gateGroupID}, "audience": gateOtherGroupID,
			}),
			signer: gateCarolID,
			want:   directVerdict{Outcome: directRefused, Refusal: "signer_mismatch"},
		},
		{
			name: "Like whose id is on another server",
			activity: func() map[string]any {
				vote := gateVote("Like", gateBobID, map[string]any{"audience": gateGroupID})
				vote["id"] = "https://lemmy.world/activities/like/0d1e0000-0000-4000-8000-000000000009"
				return vote
			}(),
			signer: gateBobID,
			want:   directVerdict{Outcome: directRefused, Refusal: "foreign_activity_id"},
		},
		{
			name: "Delete of the signer's own Person naming the Group",
			activity: map[string]any{
				"id": "https://lemmy.test/activities/delete/1", "type": "Delete", "actor": gateBobID,
				"object": gateBobID, "to": []any{ap.PublicAudience}, "cc": []any{gateGroupID},
			},
			signer: gateBobID,
			want:   directVerdict{},
		},
		{
			name: "Update of the signer's own Person naming the Group",
			activity: map[string]any{
				"id": "https://lemmy.test/activities/update/1", "type": "Update", "actor": gateBobID,
				"object":   map[string]any{"id": gateBobID, "type": "Person", "preferredUsername": "bob"},
				"audience": gateGroupID,
			},
			signer: gateBobID,
			want:   directVerdict{},
		},
		{
			name: "Delete of a post naming the Group",
			activity: map[string]any{
				"id": "https://lemmy.test/activities/delete/2", "type": "Delete", "actor": gateBobID,
				"object": gateSubjectID, "audience": gateGroupID,
			},
			signer: gateBobID,
			want:   directVerdict{Outcome: directRefused, Refusal: "unsupported_type"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := gateDirect(gateParse(t, tc.activity), tc.signer, gateHostedGroups)
			assert.Equal(t, tc.want, got)
		})
	}
}

// B2: the votes Lemmy 1.0 and Mbin send, addressed to a hosted Group the way
// each addresses its community, pass the gate and directBodyRefusal.
func TestGateDirectPeerFixtures(t *testing.T) {
	lemmy10Like := func(t *testing.T) map[string]any {
		announce := loadFixture(t, "lemmy-1.0.0-beta.3/in_announce_like_note.json")
		like, ok := announce["object"].(map[string]any)
		require.True(t, ok, "the Announce embeds the Like")
		like["audience"] = gateGroupID
		like["object"] = gateSubjectID
		return like
	}
	mbinAddress := func(activity map[string]any) {
		activity["cc"] = []any{"https://mbin.test/u/bob/followers", gateGroupID}
		activity["audience"] = gateGroupID
	}
	mbinLike := func(t *testing.T) map[string]any {
		like := loadFixture(t, "mbin-1.11.0/in_like_entry.json")
		mbinAddress(like)
		like["object"] = gateSubjectID
		return like
	}
	mbinUndoLike := func(t *testing.T) map[string]any {
		undo := loadFixture(t, "mbin-1.11.0/in_undo_like_entry.json")
		mbinAddress(undo)
		inner, ok := undo["object"].(map[string]any)
		require.True(t, ok, "the Undo embeds the Like")
		mbinAddress(inner)
		inner["object"] = gateSubjectID
		return undo
	}

	cases := []struct {
		name     string
		activity func(t *testing.T) map[string]any
		signer   string
		want     directVerdict
	}{
		{
			name:     "Lemmy 1.0 Like",
			activity: lemmy10Like,
			signer:   "https://lemmy10.test/u/bob",
			want:     directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: "vote"},
		},
		{
			name:     "Mbin Like",
			activity: mbinLike,
			signer:   "https://mbin.test/u/bob",
			want:     directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: "vote"},
		},
		{
			name:     "Mbin Undo of a Like",
			activity: mbinUndoLike,
			signer:   "https://mbin.test/u/bob",
			want:     directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: "vote_undo"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			activity := tc.activity(t)
			got := gateDirect(gateParse(t, activity), tc.signer, gateHostedGroups)
			assert.Equal(t, tc.want, got)
			body, err := json.Marshal(activity)
			require.NoError(t, err)
			assert.Equal(t, directRefusal(""), directBodyRefusal(body, tc.want.Kind), "the readdressed body passes")
		})
	}
}

// readdressComment rewrites a peer's Create{Note} fixture, keeping its
// addressing layout: every to, cc or audience value equal to the peer's
// community becomes group, on the activity and on its Note, and the Note
// replies to inReplyTo.
func readdressComment(t *testing.T, create map[string]any, community, group, inReplyTo string) map[string]any {
	t.Helper()
	readdressCreate(t, create, community, group)["inReplyTo"] = inReplyTo
	return create
}

// readdressCreate rewrites every to, cc or audience value of a peer's Create
// or Update (and of the object it embeds) equal to the peer's community to
// group, and returns the embedded object.
func readdressCreate(t *testing.T, create map[string]any, community, group string) map[string]any {
	t.Helper()
	swap := func(object map[string]any) {
		for _, key := range []string{"to", "cc", "audience"} {
			switch value := object[key].(type) {
			case string:
				if value == community {
					object[key] = group
				}
			case []any:
				for i, entry := range value {
					if entry == community {
						value[i] = group
					}
				}
			}
		}
	}
	swap(create)
	object, ok := create["object"].(map[string]any)
	require.True(t, ok, "the activity embeds its object")
	swap(object)
	return object
}

// lemmy10CreateNote is Lemmy 1.0's Create{Note} (by https://lemmy10.test/u/alice,
// Note https://lemmy10.test/comment/1, "hello") addressed to group and
// replying to inReplyTo.
func lemmy10CreateNote(t *testing.T, group, inReplyTo string) map[string]any {
	t.Helper()
	return readdressComment(t, loadFixture(t, "lemmy-1.0.0-beta.3/in_create_note.json"),
		"https://lemmy10.test/c/tech", group, inReplyTo)
}

// mbinCreateEntryComment is Mbin's Create{Note} (by https://mbin.test/u/alice,
// Note https://mbin.test/m/tech/t/42/-/comment/7, "test") addressed to group
// and replying to inReplyTo.
func mbinCreateEntryComment(t *testing.T, group, inReplyTo string) map[string]any {
	t.Helper()
	return readdressComment(t, loadFixture(t, "mbin-1.11.0/in_create_entry_comment.json"),
		"https://mbin.test/m/tech", group, inReplyTo)
}

// B1 (chunk 11): the Create{Note} Lemmy 1.0 and Mbin send, addressed to a
// hosted Group the way each addresses its community, is admitted as a
// comment for that Group, and its body passes directBodyRefusal.
func TestGateDirectPeerCommentFixtures(t *testing.T) {
	cases := []struct {
		name     string
		activity func(t *testing.T) map[string]any
		signer   string
	}{
		{
			name:     "Lemmy 1.0 Create{Note}",
			activity: func(t *testing.T) map[string]any { return lemmy10CreateNote(t, gateGroupID, gateSubjectID) },
			signer:   "https://lemmy10.test/u/alice",
		},
		{
			name:     "Mbin Create{Note}",
			activity: func(t *testing.T) map[string]any { return mbinCreateEntryComment(t, gateGroupID, gateSubjectID) },
			signer:   "https://mbin.test/u/alice",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			activity := tc.activity(t)
			got := gateDirect(gateParse(t, activity), tc.signer, gateHostedGroups)
			assert.Equal(t, directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: directKindComment}, got)
			body, err := json.Marshal(activity)
			require.NoError(t, err)
			assert.Equal(t, directRefusal(""), directBodyRefusal(body, directKindComment), "the readdressed body passes")
		})
	}
}

// The zero verdict is not an admission: it names no hosted Group.
func TestDirectVerdictZeroIsNotAdmitted(t *testing.T) {
	var zero directVerdict
	assert.False(t, zero.admitted(), "the zero verdict is not admitted")
	assert.False(t, zero.namesHostedGroup(), "the zero verdict names no hosted Group")
}

// gateIRIOfLength is prefix padded with "a" to n bytes.
func gateIRIOfLength(prefix string, n int) string {
	return prefix + strings.Repeat("a", n-len(prefix))
}

// R1: an IRI the gate reads longer than maxDirectIRIBytes (the actor and
// signer, the activity id, the object, an Undo's inner id and actor, an
// address) is refused as malformed_body: indexed columns such as
// vote_events.voter_ap_id cannot hold a few-KB key. One of exactly the cap
// passes.
func TestGateDirectRefusesOverlongIRIs(t *testing.T) {
	longActor := gateIRIOfLength("https://lemmy.test/u/", maxDirectIRIBytes+1)
	capActor := gateIRIOfLength("https://lemmy.test/u/", maxDirectIRIBytes)
	longLikeID := gateIRIOfLength("https://lemmy.test/activities/like/", maxDirectIRIBytes+1)
	malformed := directVerdict{Outcome: directRefused, Refusal: refusalMalformedBody}
	admitVote := directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: directKindVote}
	withField := func(vote map[string]any, key string, value any) map[string]any {
		vote[key] = value
		return vote
	}
	// createNoteWith is bob's Create{Note} replying to the native subject,
	// its Note's key set to value.
	createNoteWith := func(key, value string) map[string]any {
		return map[string]any{
			"id": "https://lemmy.test/activities/create/1", "type": "Create", "actor": gateBobID, "audience": gateGroupID,
			"object": withField(map[string]any{
				"id": "https://lemmy.test/comment/1", "type": "Note", "attributedTo": gateBobID,
				"inReplyTo": gateSubjectID, "content": "<p>hi</p>", "audience": gateGroupID,
			}, key, value),
		}
	}
	cases := []struct {
		name     string
		activity map[string]any
		signer   string
		want     directVerdict
	}{
		{"actor and signer at the cap", gateVote("Like", capActor, map[string]any{"audience": gateGroupID}), capActor, admitVote},
		{"actor and signer over the cap", gateVote("Like", longActor, map[string]any{"audience": gateGroupID}), longActor, malformed},
		{"activity id over the cap",
			withField(gateVote("Like", gateBobID, map[string]any{"audience": gateGroupID}), "id", longLikeID), gateBobID, malformed},
		{"object over the cap",
			withField(gateVote("Like", gateBobID, map[string]any{"audience": gateGroupID}), "object",
				gateIRIOfLength("https://coves.test/ap/object/", maxDirectIRIBytes+1)), gateBobID, malformed},
		{"address over the cap",
			gateVote("Like", gateBobID, map[string]any{"audience": gateGroupID,
				"cc": []any{gateIRIOfLength("https://lemmy.test/c/", maxDirectIRIBytes+1)}}), gateBobID, malformed},
		{"undo inner id over the cap", map[string]any{
			"id": "https://lemmy.test/activities/undo/1", "type": "Undo", "actor": gateBobID, "audience": gateGroupID,
			"object": longLikeID,
		}, gateBobID, malformed},
		{"undo embedded vote id over the cap", map[string]any{
			"id": "https://lemmy.test/activities/undo/1", "type": "Undo", "actor": gateBobID, "audience": gateGroupID,
			"object": withField(gateVote("Like", gateBobID, nil), "id", longLikeID),
		}, gateBobID, malformed},
		{"undo embedded vote object over the cap", map[string]any{
			"id": "https://lemmy.test/activities/undo/1", "type": "Undo", "actor": gateBobID, "audience": gateGroupID,
			"object": withField(gateVote("Like", gateBobID, nil), "object",
				gateIRIOfLength("https://coves.test/ap/object/", maxDirectIRIBytes+1)),
		}, gateBobID, malformed},
		{"create embedded Note id over the cap",
			createNoteWith("id", gateIRIOfLength("https://lemmy.test/comment/", maxDirectIRIBytes+1)), gateBobID, malformed},
		{"create embedded Note attributedTo over the cap",
			createNoteWith("attributedTo", gateIRIOfLength("https://lemmy.test/u/", maxDirectIRIBytes+1)), gateBobID, malformed},
		{"create embedded Note inReplyTo over the cap",
			createNoteWith("inReplyTo", gateIRIOfLength("https://coves.test/ap/object/", maxDirectIRIBytes+1)), gateBobID, malformed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, gateDirect(gateParse(t, tc.activity), tc.signer, gateHostedGroups))
		})
	}
}

// gatePublicNote is bob's Create (or Update) of his Note replying to the
// native subject, addressed to the Group and to the public collection on the
// activity and the Note; edit, when set, changes the activity before it is
// parsed.
func gatePublicNote(kind string, edit func(activity, note map[string]any)) map[string]any {
	note := map[string]any{
		"id": "https://lemmy.test/comment/1", "type": "Note", "attributedTo": gateBobID,
		"inReplyTo": gateSubjectID, "content": "<p>hi</p>", "audience": gateGroupID,
		"to": []any{gateGroupID, ap.PublicAudience}, "cc": []any{gateBobID + "/followers"},
	}
	activity := map[string]any{
		"id": "https://lemmy.test/activities/" + kind + "/1", "type": kind, "actor": gateBobID,
		"audience": gateGroupID, "to": []any{gateGroupID, ap.PublicAudience}, "cc": []any{gateBobID + "/followers"},
		"object": note,
	}
	if edit != nil {
		edit(activity, note)
	}
	return activity
}

// Round 1 (I9): a Create or Update of a Note that is not addressed to the
// public collection in to or cc, on the activity or on the Note, is refused
// not_public: the Group would publish a private reply to every follower.
// The short "as:Public" and "Public" spellings count as public; audience
// alone does not.
func TestGateDirectRefusesNonPublicNotes(t *testing.T) {
	notPublic := directVerdict{Outcome: directRefused, Refusal: "not_public"}
	admitted := func(kind directKind) directVerdict {
		return directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: kind}
	}
	followersOnly := []any{gateGroupID, gateBobID + "/followers"}
	cases := []struct {
		name     string
		activity map[string]any
		want     directVerdict
	}{
		{"public Create", gatePublicNote("Create", nil), admitted(directKindComment)},
		{"public Update", gatePublicNote("Update", nil), admitted(directKindCommentEdit)},
		{"as:Public in cc", gatePublicNote("Create", func(a, n map[string]any) {
			a["to"], a["cc"] = []any{gateGroupID}, []any{"as:Public"}
			n["to"], n["cc"] = []any{gateGroupID}, []any{"Public"}
		}), admitted(directKindComment)},
		{"Create addressed to followers only", gatePublicNote("Create", func(a, n map[string]any) {
			a["to"], a["cc"] = followersOnly, nil
			n["to"], n["cc"] = followersOnly, nil
		}), notPublic},
		{"public Create of a Note addressed to followers only", gatePublicNote("Create", func(_, n map[string]any) {
			n["to"], n["cc"] = followersOnly, nil
		}), notPublic},
		{"followers-only Create of a public Note", gatePublicNote("Create", func(a, _ map[string]any) {
			a["to"], a["cc"] = followersOnly, nil
		}), notPublic},
		{"Update addressed to a mentioned user only", gatePublicNote("Update", func(a, n map[string]any) {
			a["to"], a["cc"] = []any{gateGroupID, gateCarolID}, nil
			n["to"], n["cc"] = []any{gateGroupID, gateCarolID}, nil
		}), notPublic},
		{"public only through audience", gatePublicNote("Create", func(a, n map[string]any) {
			a["to"], a["cc"], a["audience"] = []any{gateGroupID}, nil, []any{gateGroupID, ap.PublicAudience}
			n["to"], n["cc"], n["audience"] = []any{gateGroupID}, nil, []any{gateGroupID, ap.PublicAudience}
		}), notPublic},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, gateDirect(gateParse(t, tc.activity), gateBobID, gateHostedGroups))
		})
	}
}

// Round 1: the Note's own addressing names Groups too. A Create to one
// hosted Group of a Note addressed to another is refused several_groups, so
// the first never re-announces a Note meant for the second.
func TestGateDirectReadsTheNotesOwnAddressing(t *testing.T) {
	activity := gatePublicNote("Create", func(_, n map[string]any) {
		n["audience"] = gateOtherGroupID
		n["to"] = []any{gateOtherGroupID, ap.PublicAudience}
	})
	assert.Equal(t, directVerdict{Outcome: directRefused, Refusal: "several_groups"},
		gateDirect(gateParse(t, activity), gateBobID, gateHostedGroups))
}

// Round 1: tag and attachment IRIs (a Mention's or Hashtag's href, an
// attachment's href or url) and the Note's url are re-announced verbatim, so
// they are under the IRI cap too.
func TestGateDirectRefusesOverlongNoteLinks(t *testing.T) {
	malformed := directVerdict{Outcome: directRefused, Refusal: "malformed_body"}
	long := gateIRIOfLength("https://lemmy.test/u/", maxDirectIRIBytes+1)
	cases := []struct {
		name string
		edit func(note map[string]any)
	}{
		{"Mention href", func(n map[string]any) {
			n["tag"] = []any{map[string]any{"type": "Mention", "href": long, "name": "@x"}}
		}},
		{"Hashtag href", func(n map[string]any) { n["tag"] = map[string]any{"type": "Hashtag", "href": long, "name": "#x"} }},
		{"attachment href", func(n map[string]any) { n["attachment"] = []any{map[string]any{"type": "Link", "href": long}} }},
		{"attachment url", func(n map[string]any) { n["attachment"] = []any{map[string]any{"type": "Image", "url": long}} }},
		{"Note url", func(n map[string]any) { n["url"] = long }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			activity := gatePublicNote("Create", func(_, n map[string]any) { tc.edit(n) })
			assert.Equal(t, malformed, gateDirect(gateParse(t, activity), gateBobID, gateHostedGroups))
		})
	}
	t.Run("links at the cap are admitted", func(t *testing.T) {
		atCap := gateIRIOfLength("https://lemmy.test/u/", maxDirectIRIBytes)
		activity := gatePublicNote("Create", func(_, n map[string]any) {
			n["tag"] = []any{map[string]any{"type": "Mention", "href": atCap, "name": "@x"}}
			n["attachment"] = []any{map[string]any{"type": "Image", "url": atCap}}
		})
		assert.Equal(t, directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: directKindComment},
			gateDirect(gateParse(t, activity), gateBobID, gateHostedGroups))
	})
}

// peerPageActivity is the Create or Update{Page} a peer's community Announce
// fixture embeds, readdressed from the peer's community to group.
func peerPageActivity(t *testing.T, fixture, community, group string) map[string]any {
	t.Helper()
	announce := loadFixture(t, fixture)
	activity, ok := announce["object"].(map[string]any)
	require.True(t, ok, "the Announce embeds the activity")
	readdressCreate(t, activity, community, group)
	return activity
}

// Chunk 12 B1: the Create{Page} Lemmy 0.19 and PieFed send, addressed to a
// hosted Group the way each addresses its community, is admitted as a post
// for that Group (and its body passes the post kind's body check); PieFed's
// Update{Page} is admitted as a post edit.
func TestGateDirectPeerPageFixtures(t *testing.T) {
	cases := []struct {
		name, fixture, community, signer string
		want                             directKind
	}{
		{"Lemmy 0.19 Create{Page}", "lemmy-0.19.20/in_announce_create_page.json",
			"https://lemmy019.test/c/tech", "https://lemmy019.test/u/alice", "post"},
		{"PieFed Create{Page}", "piefed-1.8.8/in_announce_create_page_image.json",
			"https://piefed.test/c/tidetest", "https://piefed.test/u/alice", "post"},
		{"PieFed Update{Page}", "piefed-1.8.8/in_announce_update_page_link.json",
			"https://piefed.test/c/tidetest", "https://piefed.test/u/alice", "post_edit"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			activity := peerPageActivity(t, tc.fixture, tc.community, gateGroupID)
			got := gateDirect(gateParse(t, activity), tc.signer, gateHostedGroups)
			assert.Equal(t, directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: tc.want}, got)
			body, err := json.Marshal(activity)
			require.NoError(t, err)
			assert.Equal(t, directRefusal(""), directBodyRefusal(body, tc.want), "the readdressed body passes")
		})
	}
}

// gatePublicPage is bob's public Create (or Update) of his Page in the
// Group: gatePublicNote's activity whose object is a Page with a title and
// no inReplyTo; edit, when set, changes it before it is parsed.
func gatePublicPage(kind string, edit func(activity, page map[string]any)) map[string]any {
	return gatePublicNote(kind, func(activity, page map[string]any) {
		page["id"] = "https://lemmy.test/post/1"
		page["type"] = "Page"
		page["name"] = "A post from bob"
		delete(page, "inReplyTo")
		if edit != nil {
			edit(activity, page)
		}
	})
}

// Chunk 12 B1: a Page is gated by the Note's rules: attributed to the actor
// alone, addressed to the public collection, and its url, image and
// attachment links under the IRI cap (links at the cap pass).
func TestGateDirectPageRules(t *testing.T) {
	long := gateIRIOfLength("https://fixtures.test/", maxDirectIRIBytes+1)
	atCap := gateIRIOfLength("https://fixtures.test/", maxDirectIRIBytes)
	followersOnly := []any{gateGroupID, gateBobID + "/followers"}
	admitted := func(kind directKind) directVerdict {
		return directVerdict{Outcome: directAdmitted, GroupActorID: gateGroupID, Kind: kind}
	}
	refused := func(reason directRefusal) directVerdict {
		return directVerdict{Outcome: directRefused, Refusal: reason}
	}
	cases := []struct {
		name     string
		activity map[string]any
		want     directVerdict
	}{
		{"public Create", gatePublicPage("Create", nil), admitted("post")},
		{"public Update", gatePublicPage("Update", nil), admitted("post_edit")},
		{"Page attributed to another actor", gatePublicPage("Create", func(_, p map[string]any) {
			p["attributedTo"] = gateCarolID
		}), refused("attributed_to_mismatch")},
		{"Update of a Page attributed to another actor", gatePublicPage("Update", func(_, p map[string]any) {
			p["attributedTo"] = gateCarolID
		}), refused("attributed_to_mismatch")},
		{"Page addressed to followers only", gatePublicPage("Create", func(a, p map[string]any) {
			a["to"], a["cc"] = followersOnly, nil
			p["to"], p["cc"] = followersOnly, nil
		}), refused("not_public")},
		{"Page url over the cap", gatePublicPage("Create", func(_, p map[string]any) {
			p["url"] = long
		}), refused("malformed_body")},
		{"Page link attachment href over the cap", gatePublicPage("Create", func(_, p map[string]any) {
			p["attachment"] = []any{map[string]any{"type": "Link", "href": long}}
		}), refused("malformed_body")},
		{"Page image attachment url over the cap", gatePublicPage("Create", func(_, p map[string]any) {
			p["attachment"] = []any{map[string]any{"type": "Image", "url": long}}
		}), refused("malformed_body")},
		{"Page image url over the cap", gatePublicPage("Create", func(_, p map[string]any) {
			p["image"] = map[string]any{"type": "Image", "url": long}
		}), refused("malformed_body")},
		{"Page links at the cap", gatePublicPage("Create", func(_, p map[string]any) {
			p["url"] = atCap
			p["attachment"] = []any{map[string]any{"type": "Link", "href": atCap}}
			p["image"] = map[string]any{"type": "Image", "url": atCap}
		}), admitted("post")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, gateDirect(gateParse(t, tc.activity), gateBobID, gateHostedGroups))
		})
	}
}

// gateAndBodyRefusal runs activity through the gate and, as the gate must
// admit it, through the body check on the same bytes.
func gateAndBodyRefusal(t *testing.T, activity map[string]any) directRefusal {
	t.Helper()
	body, err := json.Marshal(activity)
	require.NoError(t, err)
	parsed, err := ap.ParseObject(body)
	require.NoError(t, err)
	verdict := gateDirect(parsed, gateBobID, gateHostedGroups)
	require.True(t, verdict.admitted(), "the gate alone admits it: %+v", verdict)
	return directBodyRefusal(body, verdict.Kind)
}

// The parser clears an IRI over ap.MaxIRIBytes, so the gate cannot see it;
// the body check refuses the bytes the Group would re-announce.
func TestDirectBodyRefusesIRIsTheParserClears(t *testing.T) {
	long := gateIRIOfLength("https://elsewhere.test/", ap.MaxIRIBytes+1)
	cases := []struct {
		name     string
		activity map[string]any
	}{
		{"Like cc", gateVote("Like", gateBobID, map[string]any{"audience": gateGroupID, "cc": []any{long}})},
		{"Note tag href", gatePublicNote("Create", func(_, n map[string]any) {
			n["tag"] = []any{map[string]any{"type": "Mention", "href": long, "name": "@x"}}
		})},
		{"Page url", gatePublicPage("Create", func(_, p map[string]any) { p["url"] = long })},
		{"Page image url", gatePublicPage("Create", func(_, p map[string]any) {
			p["image"] = map[string]any{"type": "Image", "url": long}
		})},
		{"Page attachment href", gatePublicPage("Create", func(_, p map[string]any) {
			p["attachment"] = []any{map[string]any{"type": "Link", "href": long}}
		})},
		{"Page to", gatePublicPage("Create", func(_, p map[string]any) {
			p["to"] = []any{gateGroupID, ap.PublicAudience, long}
		})},
		{"Page audience naming another community", gatePublicPage("Create", func(_, p map[string]any) {
			p["audience"] = []any{gateGroupID, long}
		})},
		{"Undo of a Like by another actor", map[string]any{
			"id": "https://lemmy.test/activities/undo/1", "type": "Undo", "actor": gateBobID, "audience": gateGroupID,
			"object": gateVote("Like", long, nil),
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, refusalMalformedBody, gateAndBodyRefusal(t, tc.activity))
		})
	}
}

// Text longer than any IRI cap still passes the gate and the body check.
func TestDirectLongTextIsAdmitted(t *testing.T) {
	long := strings.Repeat("a", ap.MaxIRIBytes+1)
	cases := []struct {
		name string
		edit func(page map[string]any)
	}{
		{"content", func(p map[string]any) { p["content"] = long }},
		{"contentMap", func(p map[string]any) { p["contentMap"] = map[string]any{"en": long} }},
		{"source content", func(p map[string]any) {
			p["source"] = map[string]any{"content": long, "mediaType": "text/markdown"}
		}},
		{"summary", func(p map[string]any) { p["summary"] = long }},
		{"name", func(p map[string]any) { p["name"] = long }},
		{"attachment name", func(p map[string]any) {
			p["attachment"] = []any{map[string]any{"type": "Image", "url": "https://lemmy.test/i.png", "name": long}}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			activity := gatePublicPage("Create", func(_, p map[string]any) { tc.edit(p) })
			assert.Equal(t, directRefusal(""), gateAndBodyRefusal(t, activity))
		})
	}
}
