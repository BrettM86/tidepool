package accept

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/repo"
	"tidepool/internal/store"
)

// postingRestrictedToMods admission (PRD G10). PieFed refuses a post from a
// non-moderator when restricted_to_mods is set (app/utils.py:2111-2118), PyLova
// carries the same Group shape (routes.py:496-499), and Mbin refuses unless the
// actor is a magazine moderator (Entity/Magazine.php:517-532). Tidepool refuses
// the native post up front instead of sending a Create the peer drops.
const (
	// prModeratorDID is a second native persona, distinct from acAuthorDID (who
	// is never a moderator in these rows).
	prModeratorDID = "did:plc:mq3vt5wbx6ysk2ne4rdhf7ja"

	// prModeratorPersonaIRI is acUserOrigin + "/ap/actor/" + prModeratorDID,
	// written out: the moderators collection carries it as a literal IRI.
	prModeratorPersonaIRI = "https://coves.social/ap/actor/did:plc:mq3vt5wbx6ysk2ne4rdhf7ja"

	prRevCorrective = "3lzpostrev004"
)

type postingRestrictedWorld struct {
	conn       *sql.DB
	repos      *repo.Manager
	dispatcher *consume.Dispatcher
}

func (w postingRestrictedWorld) setPostingPolicy(t *testing.T, restricted bool, moderators []string) {
	t.Helper()
	require.NoError(t, store.NewCommunities(w.conn).SetPostingPolicy(context.Background(),
		acCommunityAPID, restricted, moderators), "seed the community's posting policy")
}

// postFrom is a new postv2 create authored by did.
func (w postingRestrictedWorld) postFrom(t *testing.T, did string) string {
	t.Helper()
	event := postEvent("create", acPostRKey, acRevCreate, acPostCID, acPostTimeUS, pv2Record())
	event.DID = did
	require.NoError(t, w.dispatcher.HandleEvent(context.Background(), event),
		"an admission decision is handled, not an event that retries")
	return "at://" + did + "/social.coves.community.postv2/" + acPostRKey
}

func (w postingRestrictedWorld) requireRefusedAsRestricted(t *testing.T, postURI string, wantCreates int) {
	t.Helper()
	adm := admissionRow(t, w.conn, acCommunityDID, postURI)
	assert.Equal(t, "posting-restricted", adm.DecisionCode,
		"a non-moderator's new post into a moderator-only community is refused as posting-restricted")
	assert.Equal(t, DecisionPostingRestricted, adm.DecisionCode)
	assert.Equal(t, StatusRejected, adm.Status, "the refusal is a rejection")
	assert.Equal(t, wantCreates, activityKindCount(t, w.conn, "Create"),
		"no Create is enqueued for the refused post")
	_, accepted := acceptanceSubjectCID(t, w.repos, acCommunityDID, postURI)
	assert.False(t, accepted, "no acceptance record is written for the refused post")
}

func (w postingRestrictedWorld) requireAccepted(t *testing.T, postURI string, wantCreates int) {
	t.Helper()
	adm := admissionRow(t, w.conn, acCommunityDID, postURI)
	assert.Equal(t, StatusAccepted, adm.Status, "the post is accepted")
	assert.Empty(t, adm.DecisionCode, "a clean accept carries no decision code")
	assert.Equal(t, wantCreates, activityKindCount(t, w.conn, "Create"), "the post's Create is enqueued")
	cid, accepted := acceptanceSubjectCID(t, w.repos, acCommunityDID, postURI)
	assert.True(t, accepted, "an acceptance record stands in the community repo")
	assert.Equal(t, acPostCID, cid)
}

func TestPostingRestrictedAdmission(t *testing.T) {
	rows := []struct {
		name string
		run  func(t *testing.T, w postingRestrictedWorld)
	}{
		{
			name: "outbound/piefed_posting_restricted",
			run: func(t *testing.T, w postingRestrictedWorld) {
				// A PieFed moderators collection lists actor IRIs (routes.py:2029-2038).
				w.setPostingPolicy(t, true, []string{"https://piefed.test/u/modname"})
				w.requireRefusedAsRestricted(t, w.postFrom(t, acAuthorDID), 0)
			},
		},
		{
			name: "outbound/pylova_posting_restricted",
			run: func(t *testing.T, w postingRestrictedWorld) {
				w.setPostingPolicy(t, true, []string{"https://pylova.test/u/modname"})
				w.requireRefusedAsRestricted(t, w.postFrom(t, acAuthorDID), 0)
			},
		},
		{
			name: "outbound/mbin_posting_restricted",
			run: func(t *testing.T, w postingRestrictedWorld) {
				require.Equal(t, acUserOrigin+"/ap/actor/"+prModeratorDID, prModeratorPersonaIRI,
					"precondition: the literal is the moderator persona's actor id")
				// An Mbin moderators collection holds actor profile ids
				// (CollectionFactory.php:96-118), here a native persona and an Mbin user.
				w.setPostingPolicy(t, true, []string{prModeratorPersonaIRI, "https://mbin.test/u/magmod"})

				w.requireAccepted(t, w.postFrom(t, prModeratorDID), 1)
				w.requireRefusedAsRestricted(t, w.postFrom(t, acAuthorDID), 1)
			},
		},
		{
			name: "unrestricted_community_accepts_new_post",
			run: func(t *testing.T, w postingRestrictedWorld) {
				w.requireAccepted(t, w.postFrom(t, acAuthorDID), 1)
			},
		},
		{
			name: "edit_of_accepted_post_after_restriction_is_admitted",
			run: func(t *testing.T, w postingRestrictedWorld) {
				ctx := context.Background()
				admittedCreate(t, w.dispatcher)
				w.setPostingPolicy(t, true, []string{})

				require.NoError(t, w.dispatcher.HandleEvent(ctx,
					postEvent("update", acPostRKey, acRevUpdate, acPostCID2, acPostTimeUS+1, pv2Record())))

				adm := admissionRow(t, w.conn, acCommunityDID, acPostURI)
				assert.Equal(t, StatusAccepted, adm.Status, "an edit of an accepted post is not re-judged by the restriction")
				assert.Empty(t, adm.DecisionCode)
				assert.Equal(t, 1, activityKindCount(t, w.conn, "Update"), "the edit's Update is enqueued")
				assert.Equal(t, 0, activityKindCount(t, w.conn, "Delete"), "the post is not withdrawn")
				_, removed := removalStandsAt(t, w.repos, acCommunityDID, acPostURI)
				assert.False(t, removed, "no removal record is written")
				cid, accepted := acceptanceSubjectCID(t, w.repos, acCommunityDID, acPostURI)
				assert.True(t, accepted, "the acceptance still stands")
				assert.Equal(t, acPostCID2, cid, "the acceptance pins the edited CID")
			},
		},
		{
			name: "corrective_edit_of_removed_post_after_restriction_is_refused",
			run: func(t *testing.T, w postingRestrictedWorld) {
				ctx := context.Background()
				admittedCreate(t, w.dispatcher)
				// A titleless edit fails admission: the post is removed and a
				// Delete is enqueued (TestEditThatFailsAdmissionRemovesAndEnqueuesDelete).
				require.NoError(t, w.dispatcher.HandleEvent(ctx,
					postEvent("update", acPostRKey, acRevUpdate, acPostCID2, acPostTimeUS+1,
						pv2Record(func(r map[string]any) { delete(r, "title") }))))
				require.Equal(t, StatusRemoved, admissionRow(t, w.conn, acCommunityDID, acPostURI).Status,
					"precondition: the failed edit removed the post")
				require.Equal(t, 1, activityKindCount(t, w.conn, "Delete"), "precondition: the Delete was enqueued")

				w.setPostingPolicy(t, true, []string{})

				// The corrective edit restores the title; its next publication would
				// be a Create, so it faces the restriction.
				require.NoError(t, w.dispatcher.HandleEvent(ctx,
					postEvent("update", acPostRKey, prRevCorrective, acPostCID, acPostTimeUS+2, pv2Record())))

				w.requireRefusedAsRestricted(t, acPostURI, 1)
			},
		},
		{
			name: "comment_into_restricted_community_is_enqueued",
			run: func(t *testing.T, w postingRestrictedWorld) {
				admittedCreate(t, w.dispatcher)
				w.setPostingPolicy(t, true, []string{})

				require.NoError(t, w.dispatcher.HandleEvent(context.Background(), commentEvent()))

				assert.Equal(t, 1, countWhere(t, w.conn, "outbound_activities", "activity_id",
					consume.ActivityID(acUserOrigin, atCommentURI, "create", 0)),
					"a non-moderator's comment into a restricted community is still federated")
			},
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			conn := acceptanceDB(t)
			seedBridgedCommunity(t, conn)
			repos := newRepos(t, conn)
			enqueuer := realEnqueuer(t, conn)
			row.run(t, postingRestrictedWorld{
				conn:       conn,
				repos:      repos,
				dispatcher: wireDispatcher(t, conn, engineWith(t, conn, repos, enqueuer), enqueuer),
			})
		})
	}
}
