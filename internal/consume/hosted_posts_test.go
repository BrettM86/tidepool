package consume

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Chunk 06: acceptance records in hosted community repos and native posts
// in hosted communities reach the fan-out (Options.HostedPosts). A bridged
// community's posts still go to the acceptance engine.

type hostedPostCall struct {
	Kind      string // "acceptance", "author_post", "comment" or "vote"
	RepoDID   string
	RKey      string
	Operation string
	CID       string
	Record    map[string]any
}

// recordingHostedPosts records every call; authorPostErr, commentErr and
// voteErr are what HandleAuthorPost, HandleComment and HandleVote return.
type recordingHostedPosts struct {
	mu            sync.Mutex
	calls         []hostedPostCall
	authorPostErr error
	commentErr    error
	voteErr       error
}

func (r *recordingHostedPosts) HandleAcceptance(_ context.Context, communityDID, rkey, operation string, record map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, hostedPostCall{Kind: "acceptance", RepoDID: communityDID, RKey: rkey, Operation: operation, Record: record})
	return nil
}

func (r *recordingHostedPosts) HandleAuthorPost(_ context.Context, authorDID, rkey, operation, cid string, record map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, hostedPostCall{Kind: "author_post", RepoDID: authorDID, RKey: rkey, Operation: operation, CID: cid, Record: record})
	return r.authorPostErr
}

func (r *recordingHostedPosts) HandleComment(_ context.Context, authorDID, rkey, operation, cid string, record map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, hostedPostCall{Kind: "comment", RepoDID: authorDID, RKey: rkey, Operation: operation, CID: cid, Record: record})
	return r.commentErr
}

func (r *recordingHostedPosts) HandleVote(_ context.Context, voterDID, rkey, operation, cid string, record map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, hostedPostCall{Kind: "vote", RepoDID: voterDID, RKey: rkey, Operation: operation, CID: cid, Record: record})
	return r.voteErr
}

// banRecordCall is one ban commit the dispatcher handed to CommunityBans.
type banRecordCall struct {
	RepoDID   string
	RKey      string
	Operation string
	CID       string
	Record    map[string]any
}

// recordingCommunityBans records every ban commit it is handed.
type recordingCommunityBans struct {
	mu    sync.Mutex
	calls []banRecordCall
}

func (r *recordingCommunityBans) HandleBanRecord(_ context.Context, repoDID, rkey, operation, cid string, record map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, banRecordCall{RepoDID: repoDID, RKey: rkey, Operation: operation, CID: cid, Record: record})
	return nil
}

func (r *recordingCommunityBans) Calls() []banRecordCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]banRecordCall(nil), r.calls...)
}

func (r *recordingHostedPosts) Calls() []hostedPostCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]hostedPostCall(nil), r.calls...)
}

// TestDispatch_HostedPostsWiring (B4).
func TestDispatch_HostedPostsWiring(t *testing.T) {
	const (
		groupDID       = "did:plc:hostedgroup0000000000001"
		acceptanceRKey = "bafyreihostedacceptancerkey00000000000000000000000"
		hostedPostRKey = "3mhostedpost1"
	)
	acceptanceFrame := communityRecordFrame(groupDID, "3lzacc0000001", "social.coves.community.acceptance", acceptanceRKey, "create",
		`{"$type":"social.coves.community.acceptance",`+
			`"subject":{"uri":"at://did:plc:7iza6de2dwap2sbkpav7c6c6/social.coves.community.postv2/3mhostedpost1",`+
			`"cid":"bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4"},`+
			`"createdAt":"2026-12-01T10:00:01.000Z"}`)

	t.Run("the acceptance collection is wanted", func(t *testing.T) {
		assert.Contains(t, WantedCollections(), "social.coves.community.acceptance")
	})

	t.Run("an acceptance commit reaches HandleAcceptance", func(t *testing.T) {
		database := dispatchTestDB(t)
		hosted := &recordingHostedPosts{}
		fixture := newDispatchFixture(t, database, func(o *Options) { o.HostedPosts = hosted })

		require.NoError(t, fixture.handle(t, acceptanceFrame))

		assert.Equal(t, []hostedPostCall{{
			Kind:      "acceptance",
			RepoDID:   "did:plc:hostedgroup0000000000001",
			RKey:      "bafyreihostedacceptancerkey00000000000000000000000",
			Operation: "create",
			Record: map[string]any{
				"$type": "social.coves.community.acceptance",
				"subject": map[string]any{
					"uri": "at://did:plc:7iza6de2dwap2sbkpav7c6c6/social.coves.community.postv2/3mhostedpost1",
					"cid": "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4",
				},
				"createdAt": "2026-12-01T10:00:01.000Z",
			},
		}}, hosted.Calls())
	})

	t.Run("a postv2 create in a non-bridged community reaches HandleAuthorPost", func(t *testing.T) {
		database := dispatchTestDB(t)
		seedBridgedCommunity(t, database) // a different community is bridged
		hosted := &recordingHostedPosts{}
		fixture := newDispatchFixture(t, database, func(o *Options) { o.HostedPosts = hosted })

		require.NoError(t, fixture.handle(t, postV2Frame(dispatchNativeDID, dispatchRev, hostedPostRKey, groupDID)))

		assert.Equal(t, []hostedPostCall{{
			Kind:      "author_post",
			RepoDID:   "did:plc:7iza6de2dwap2sbkpav7c6c6",
			RKey:      "3mhostedpost1",
			Operation: "create",
			CID:       "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4",
			Record: map[string]any{
				"$type":     "social.coves.community.postv2",
				"community": "did:plc:hostedgroup0000000000001",
				"title":     "hello",
				"createdAt": "2026-08-12T10:00:00.000Z",
			},
		}}, hosted.Calls())
		assert.Zero(t, fixture.engine.Calls(), "the acceptance engine does not see a non-bridged post")
	})

	for _, tc := range []struct {
		name           string
		authorPostErr  error
		wantEngineCall int
	}{
		{name: "a postv2 delete claimed by HandleAuthorPost stays there", wantEngineCall: 0},
		{name: "a postv2 delete HandleAuthorPost skips reaches the engine", authorPostErr: ErrSkipUnclaimed, wantEngineCall: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := dispatchTestDB(t)
			seedBridgedCommunity(t, database)
			hosted := &recordingHostedPosts{authorPostErr: tc.authorPostErr}
			fixture := newDispatchFixture(t, database, func(o *Options) { o.HostedPosts = hosted })

			require.NoError(t, fixture.handle(t, postV2DeleteFrame(dispatchNativeDID, dispatchRev, hostedPostRKey)))

			assert.Equal(t, []hostedPostCall{{
				Kind:      "author_post",
				RepoDID:   "did:plc:7iza6de2dwap2sbkpav7c6c6",
				RKey:      "3mhostedpost1",
				Operation: "delete",
			}}, hosted.Calls())
			assert.Equal(t, tc.wantEngineCall, fixture.engine.Calls())
			if tc.wantEngineCall == 1 {
				assert.Equal(t, "delete", fixture.engine.Commits()[0].Operation)
				assert.Equal(t, "3mhostedpost1", fixture.engine.Commits()[0].RKey)
			}
		})
	}

	// Guard: with the switch off there is no handler, and an acceptance
	// commit is skipped before the gate so a later build replays it.
	t.Run("no HostedPosts skips the acceptance commit without a gate row", func(t *testing.T) {
		database := dispatchTestDB(t)
		fixture := newDispatchFixture(t, database)

		require.NoError(t, fixture.handle(t, acceptanceFrame))
		assert.Zero(t, gateRowsFor(t, database, "did:plc:hostedgroup0000000000001"))
	})

	// A bridged community's post is offered to the fan-out first, which
	// refuses it when the post is already bound to a hosted Group (postv2's
	// community is immutable) and skips it otherwise; a skipped one goes to
	// the acceptance engine as before.
	for _, tc := range []struct {
		name           string
		authorPostErr  error
		wantEngineCall int
	}{
		{name: "a postv2 create in a bridged community the fan-out skips reaches the engine", authorPostErr: ErrSkipUnclaimed, wantEngineCall: 1},
		{name: "a postv2 create in a bridged community the fan-out refuses never reaches the engine", wantEngineCall: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := dispatchTestDB(t)
			seedBridgedCommunity(t, database)
			hosted := &recordingHostedPosts{authorPostErr: tc.authorPostErr}
			fixture := newDispatchFixture(t, database, func(o *Options) { o.HostedPosts = hosted })

			require.NoError(t, fixture.handle(t, postV2Frame(dispatchNativeDID, dispatchRev, hostedPostRKey, acceptCommunityDID)))

			assert.Equal(t, tc.wantEngineCall, fixture.engine.Calls())
			require.Len(t, hosted.Calls(), 1)
			assert.Equal(t, "author_post", hosted.Calls()[0].Kind)
			assert.Equal(t, "create", hosted.Calls()[0].Operation)
		})
	}

	// A post in a community that is neither bridged nor a hosted Group is
	// skipped unclaimed, so a later bridging replays it: no gate row.
	t.Run("a postv2 create the fan-out skips in a non-bridged community claims no gate row", func(t *testing.T) {
		database := dispatchTestDB(t)
		seedBridgedCommunity(t, database) // a different community is bridged
		hosted := &recordingHostedPosts{authorPostErr: ErrSkipUnclaimed}
		fixture := newDispatchFixture(t, database, func(o *Options) { o.HostedPosts = hosted })

		require.NoError(t, fixture.handle(t, postV2Frame(dispatchNativeDID, dispatchRev, hostedPostRKey, groupDID)))

		require.Len(t, hosted.Calls(), 1, "the fan-out was offered the post")
		assert.Zero(t, fixture.engine.Calls())
		assert.Zero(t, gateRowsFor(t, database, dispatchNativeDID), "a skipped post claims no gate row")
	})

	// Chunk 07 (B10): native comments and votes reach the fan-out first; a
	// skip falls through to today's bridged path. Ban records in community
	// repos reach CommunityBans with their commit CID.
	const (
		hostedCommentRKey = "3mhostedcmt01"
		hostedVoteRKey    = "3mhostedvot01"
		banRKey           = "tgbtpx2f3pgi4wge6uc4so34cejqq5fktllzryqjymgcr33h2cua"
	)
	banFrame := communityRecordFrame(groupDID, "3lzban0000001", "social.coves.moderation.ban", banRKey, "create",
		`{"$type":"social.coves.moderation.ban","subject":"did:plc:bannednative00000000001",`+
			`"moderator":"did:plc:moderatornative000000001","reason":"spam",`+
			`"createdAt":"2026-12-01T09:00:00.000Z","expiresAt":"2026-12-08T09:00:00.000Z"}`)

	t.Run("a comment commit reaches HandleComment before the bridged path", func(t *testing.T) {
		database := dispatchTestDB(t)
		seedBridgedCommunity(t, database)
		seedThreadRoot(t, database)
		hosted := &recordingHostedPosts{}
		fixture := newDispatchFixture(t, database, func(o *Options) { o.HostedPosts = hosted })

		require.NoError(t, fixture.handle(t, commentFrameFull(dispatchNativeDID, dispatchRev, hostedCommentRKey, "create",
			"a native reply", acceptRootATURI)))

		assert.Equal(t, []hostedPostCall{{
			Kind:      "comment",
			RepoDID:   "did:plc:7iza6de2dwap2sbkpav7c6c6",
			RKey:      "3mhostedcmt01",
			Operation: "create",
			CID:       "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4",
			Record: map[string]any{
				"$type": "social.coves.community.comment",
				"reply": map[string]any{
					"root": map[string]any{
						"uri": "at://did:plc:ewvi7nxzyoun6zhxrhs64oiz/social.coves.community.postv2/3lzroot2222aa",
						"cid": "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqrsqxi3jgxte",
					},
					"parent": map[string]any{
						"uri": "at://did:plc:ewvi7nxzyoun6zhxrhs64oiz/social.coves.community.postv2/3lzroot2222aa",
						"cid": "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqrsqxi3jgxte",
					},
				},
				"content":   "a native reply",
				"createdAt": "2026-08-13T10:00:00.000Z",
			},
		}}, hosted.Calls())
		assert.Zero(t, fixture.enqueuer.Len(), "a comment the fan-out claims never reaches the bridged path")
	})

	t.Run("a vote commit reaches HandleVote before the bridged path", func(t *testing.T) {
		database := dispatchTestDB(t)
		seedBridgedCommunity(t, database)
		seedThreadRoot(t, database)
		hosted := &recordingHostedPosts{}
		fixture := newDispatchFixture(t, database, func(o *Options) { o.HostedPosts = hosted })

		require.NoError(t, fixture.handle(t, voteFrame(dispatchNativeDID, dispatchRev, hostedVoteRKey, acceptRootATURI, "up")))

		assert.Equal(t, []hostedPostCall{{
			Kind:      "vote",
			RepoDID:   "did:plc:7iza6de2dwap2sbkpav7c6c6",
			RKey:      "3mhostedvot01",
			Operation: "create",
			CID:       "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4",
			Record: map[string]any{
				"$type": "social.coves.feed.vote",
				"subject": map[string]any{
					"uri": "at://did:plc:ewvi7nxzyoun6zhxrhs64oiz/social.coves.community.postv2/3lzroot2222aa",
					"cid": "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqrsqxi3jgxte",
				},
				"direction": "up",
				"createdAt": "2026-08-13T10:00:00.000Z",
			},
		}}, hosted.Calls())
		assert.Zero(t, fixture.enqueuer.Len(), "a vote the fan-out claims never reaches the bridged path")
	})

	for _, tc := range []struct {
		name       string
		frame      []byte
		wantKind   string
		wantIntent Intent
	}{
		{
			name:     "a comment the fan-out skips is delivered on the bridged path",
			frame:    commentFrameFull(dispatchNativeDID, dispatchRev, hostedCommentRKey, "create", "a bridged reply", acceptRootATURI),
			wantKind: "comment",
			wantIntent: CommentIntent{
				Op:            "create",
				ATURI:         "at://did:plc:7iza6de2dwap2sbkpav7c6c6/social.coves.community.comment/3mhostedcmt01",
				CommunityAPID: "https://lemmy.world/c/technology",
				CommunityDID:  "did:plc:44ybard66vv44zksje25o7dz",
				ParentAPID:    "https://coves.social/ap/object/3lzroot2222aa",
			},
		},
		{
			name:     "a vote the fan-out skips is delivered on the bridged path",
			frame:    voteFrame(dispatchNativeDID, dispatchRev, hostedVoteRKey, acceptRootATURI, "up"),
			wantKind: "vote",
			wantIntent: VoteIntent{
				Op:            "create",
				VoteATURI:     "at://did:plc:7iza6de2dwap2sbkpav7c6c6/social.coves.feed.vote/3mhostedvot01",
				SubjectAPID:   "https://coves.social/ap/object/3lzroot2222aa",
				Direction:     "up",
				CommunityAPID: "https://lemmy.world/c/technology",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := dispatchTestDB(t)
			seedBridgedCommunity(t, database)
			seedThreadRoot(t, database)
			hosted := &recordingHostedPosts{commentErr: ErrSkipUnclaimed, voteErr: ErrSkipUnclaimed}
			fixture := newDispatchFixture(t, database, func(o *Options) { o.HostedPosts = hosted })

			require.NoError(t, fixture.handle(t, tc.frame))

			calls := hosted.Calls()
			require.Len(t, calls, 1, "the fan-out is offered the commit first")
			assert.Equal(t, tc.wantKind, calls[0].Kind)
			enqueued := fixture.enqueuer.Calls()
			require.Len(t, enqueued, 1, "the skipped commit is delivered on today's bridged path")
			assert.Equal(t, "did:plc:7iza6de2dwap2sbkpav7c6c6", enqueued[0].ActorDID)
			switch want := tc.wantIntent.(type) {
			case CommentIntent:
				got, ok := enqueued[0].Intent.(CommentIntent)
				require.True(t, ok, "want CommentIntent, got %T", enqueued[0].Intent)
				assert.Equal(t, want.Op, got.Op)
				assert.Equal(t, want.ATURI, got.ATURI)
				assert.Equal(t, want.CommunityAPID, got.CommunityAPID)
				assert.Equal(t, want.CommunityDID, got.CommunityDID)
				assert.Equal(t, want.ParentAPID, got.ParentAPID)
			case VoteIntent:
				got, ok := enqueued[0].Intent.(VoteIntent)
				require.True(t, ok, "want VoteIntent, got %T", enqueued[0].Intent)
				assert.Equal(t, want.Op, got.Op)
				assert.Equal(t, want.VoteATURI, got.VoteATURI)
				assert.Equal(t, want.SubjectAPID, got.SubjectAPID)
				assert.Equal(t, want.Direction, got.Direction)
				assert.Equal(t, want.CommunityAPID, got.CommunityAPID)
			}
		})
	}

	t.Run("the moderation.ban collection is wanted", func(t *testing.T) {
		assert.Contains(t, WantedCollections(), "social.coves.moderation.ban")
	})

	t.Run("a ban commit in a community repo reaches HandleBanRecord with its CID", func(t *testing.T) {
		database := dispatchTestDB(t)
		bans := &recordingCommunityBans{}
		hosted := &recordingHostedPosts{}
		fixture := newDispatchFixture(t, database, func(o *Options) {
			o.HostedPosts = hosted
			o.CommunityBans = bans
		})

		require.NoError(t, fixture.handle(t, banFrame))

		assert.Equal(t, []banRecordCall{{
			RepoDID:   "did:plc:hostedgroup0000000000001",
			RKey:      "tgbtpx2f3pgi4wge6uc4so34cejqq5fktllzryqjymgcr33h2cua",
			Operation: "create",
			CID:       "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4",
			Record: map[string]any{
				"$type":     "social.coves.moderation.ban",
				"subject":   "did:plc:bannednative00000000001",
				"moderator": "did:plc:moderatornative000000001",
				"reason":    "spam",
				"createdAt": "2026-12-01T09:00:00.000Z",
				"expiresAt": "2026-12-08T09:00:00.000Z",
			},
		}}, bans.Calls())
		assert.Empty(t, hosted.Calls(), "a ban record is not a post, comment or vote")
	})

	// Switch off: no fan-out and no ban handler. A ban commit is skipped
	// before the gate (a later build with the switch on replays it), and a
	// comment on a post nothing bridged knows enqueues nothing.
	t.Run("with the switch off a ban commit and a hosted-thread comment write nothing", func(t *testing.T) {
		database := dispatchTestDB(t)
		fixture := newDispatchFixture(t, database)

		require.NoError(t, fixture.handle(t, banFrame))
		require.NoError(t, fixture.handle(t, commentFrameFull(dispatchNativeDID, dispatchRev, hostedCommentRKey, "create",
			"a reply in a hosted thread", acceptRootATURI)))

		assert.Zero(t, gateRowsFor(t, database, "did:plc:hostedgroup0000000000001"), "the ban commit claims no gate row")
		assert.Zero(t, fixture.enqueuer.Len(), "nothing is enqueued")
	})
}

// recordingCommunityRemovals records every removal commit it is handed, in
// the shape the ban recorder uses.
type recordingCommunityRemovals struct {
	recordingCommunityBans
}

func (r *recordingCommunityRemovals) HandleRemovalRecord(ctx context.Context, repoDID, rkey, operation, cid string, record map[string]any) error {
	return r.HandleBanRecord(ctx, repoDID, rkey, operation, cid, record)
}

// TestDispatch_CommunityRemovalsWiring (chunk 14 B4): social.coves.community.removal
// commits in a community repo reach Options.CommunityRemovals.
func TestDispatch_CommunityRemovalsWiring(t *testing.T) {
	const (
		groupDID    = "did:plc:hostedgroup0000000000001"
		removalRKey = "q7m2xk4hd5ylbn3wz6opfrc2tjuv4e5gi7sa3mkq6dyhbwnx2fla"
	)
	removalCreateFrame := communityRecordFrame(groupDID, "3lzrem0000001", "social.coves.community.removal", removalRKey, "create",
		`{"$type":"social.coves.community.removal",`+
			`"subject":{"uri":"at://did:plc:7iza6de2dwap2sbkpav7c6c6/social.coves.community.postv2/3mhostedpost1",`+
			`"cid":"bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4"},`+
			`"code":"spam","reason":"link farm","moderator":"did:plc:moderatornative000000001",`+
			`"createdAt":"2026-12-01T11:00:00.000Z"}`)
	removalDeleteFrame := communityRecordFrame(groupDID, "3lzrem0000002", "social.coves.community.removal", removalRKey, "delete", "")

	t.Run("the community.removal collection is wanted", func(t *testing.T) {
		assert.Contains(t, WantedCollections(), "social.coves.community.removal")
	})

	t.Run("a removal create and delete in a community repo reach HandleRemovalRecord", func(t *testing.T) {
		database := dispatchTestDB(t)
		removals := &recordingCommunityRemovals{}
		hosted := &recordingHostedPosts{}
		fixture := newDispatchFixture(t, database, func(o *Options) {
			o.HostedPosts = hosted
			o.CommunityRemovals = removals
		})

		require.NoError(t, fixture.handle(t, removalCreateFrame))
		require.NoError(t, fixture.handle(t, removalDeleteFrame))

		calls := removals.Calls()
		require.Len(t, calls, 2, "the create and the delete each reach HandleRemovalRecord")
		// A delete has no body: its record may be nil or empty.
		assert.Empty(t, calls[1].Record, "a removal delete carries no record")
		calls[1].Record = nil
		assert.Equal(t, []banRecordCall{
			{
				RepoDID:   "did:plc:hostedgroup0000000000001",
				RKey:      "q7m2xk4hd5ylbn3wz6opfrc2tjuv4e5gi7sa3mkq6dyhbwnx2fla",
				Operation: "create",
				CID:       "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4",
				Record: map[string]any{
					"$type": "social.coves.community.removal",
					"subject": map[string]any{
						"uri": "at://did:plc:7iza6de2dwap2sbkpav7c6c6/social.coves.community.postv2/3mhostedpost1",
						"cid": "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4",
					},
					"code":      "spam",
					"reason":    "link farm",
					"moderator": "did:plc:moderatornative000000001",
					"createdAt": "2026-12-01T11:00:00.000Z",
				},
			},
			{
				RepoDID:   "did:plc:hostedgroup0000000000001",
				RKey:      "q7m2xk4hd5ylbn3wz6opfrc2tjuv4e5gi7sa3mkq6dyhbwnx2fla",
				Operation: "delete",
			},
		}, calls)
		assert.Empty(t, hosted.Calls(), "a removal record is not a post, comment or vote")
	})

	// No removal handler (native community federation off): the commit is
	// skipped before the rev gate, so a later build with a handler replays it.
	t.Run("with no removal handler a removal commit is skipped", func(t *testing.T) {
		database := dispatchTestDB(t)
		hosted := &recordingHostedPosts{}
		fixture := newDispatchFixture(t, database, func(o *Options) { o.HostedPosts = hosted })

		require.NoError(t, fixture.handle(t, removalCreateFrame))
		require.NoError(t, fixture.handle(t, removalDeleteFrame))

		assert.Zero(t, gateRowsFor(t, database, "did:plc:hostedgroup0000000000001"), "the removal commits claim no gate row")
		assert.Empty(t, hosted.Calls(), "a removal record is not a post, comment or vote")
		assert.Zero(t, fixture.enqueuer.Len(), "nothing is enqueued")
	})
}
