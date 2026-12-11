package fanout

import (
	"context"
	"crypto/rsa"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/acceptrec"
	"tidepool/internal/ap"
	"tidepool/internal/groupcache"
	"tidepool/internal/identity"
	"tidepool/internal/outbound"
	"tidepool/internal/personas"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// The shared fan-out world: a federating hosted Group with followers on two
// hosts (two followers on a.test share one shared inbox), a native author
// Tidepool has never seen, the real personas service (sealed keys) and the
// real outbound enqueuer. Later batches extend this harness.
const (
	fanUserOrigin   = "https://coves.social"
	fanGroupDID     = "did:plc:fanoutgroup0000000000001"
	fanGroupActorID = "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001"
	fanGroupKeyID   = "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001#main-key"
	fanGroupName    = "fanouttech"

	fanAuthorDID     = "did:plc:fanoutauthor000000000001"
	fanAuthorHandle  = "author.coves.social"
	fanAuthorActorID = "https://coves.social/ap/actor/did:plc:fanoutauthor000000000001"

	fanPostRKey = "3mfanpost0001"
	fanPostURI  = "at://did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
	fanPageID   = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"

	fanSecondPostRKey = "3mfanpost0002"
	fanSecondPostURI  = "at://did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0002"
	fanSecondPageID   = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0002"

	fanCIDA = "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4"
	fanCIDB = "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqrsqxi3jgxte"

	fanAliceID = "https://a.test/u/alice"
	fanCarolID = "https://a.test/u/carol"
	fanBobID   = "https://b.test/u/bob"
	fanInboxA  = "https://a.test/inbox"
	fanInboxB  = "https://b.test/inbox"

	fanActivityIDPattern = `^https://coves\.social/ap/activity/[0-9a-f]+$`
)

// fanKEK seals the personas' AP RSA keys (32 bytes, AES-256).
var fanKEK = []byte("0123456789abcdef0123456789abcdef")

type fanoutWorld struct {
	db        *sql.DB
	personas  *personas.Service
	hosted    store.HostedCommunities
	followers store.GroupFollowers
	enqueuer  *outbound.Enqueuer
	// groupCache, when set, is shared by the personas service and the
	// fan-out service (newCachedFanoutWorld).
	groupCache *groupcache.Cache
}

// newFanoutWorld mints the Group with a real key, stores it as a public
// hosted community and seeds its three followers. The author persona is NOT
// seeded: the fan-out mints it lazily.
func newFanoutWorld(t *testing.T) *fanoutWorld {
	t.Helper()
	return buildFanoutWorld(t, nil)
}

// newCachedFanoutWorld is newFanoutWorld whose personas service serves the
// Group through a cache the fan-out service also invalidates.
func newCachedFanoutWorld(t *testing.T) *fanoutWorld {
	t.Helper()
	return buildFanoutWorld(t, groupcache.New(groupcache.Options{}))
}

func buildFanoutWorld(t *testing.T, cache *groupcache.Cache) *fanoutWorld {
	t.Helper()
	ctx := context.Background()
	db := testutil.DB(t)
	testutil.Truncate(t, db,
		"outbound_deliveries", "outbound_activities", "outbound_objects",
		"ap_actors", "ap_objects", "communities", "federation_prefs", "hosted_communities")
	testutil.TruncateIfExists(t, db, "group_followers", "group_announce_states",
		"coves_labels", "coves_label_cursor", "outbound_takedowns", "outbound_takedown_sources",
		"outbound_votes", "hosted_community_bans")

	custodian, err := identity.NewCustodian(fanKEK)
	require.NoError(t, err)
	svc, err := personas.New(personas.Options{
		DB:                        db,
		Custodian:                 custodian,
		UserOrigin:                fanUserOrigin,
		NativeCommunityFederation: true,
		GroupCache:                cache,
	})
	require.NoError(t, err)

	enqueuer, err := outbound.NewEnqueuer(outbound.EnqueuerOptions{
		DB:         db,
		Translator: outbound.NewTranslator(fanUserOrigin, ""),
		Inboxes:    refusingInboxes{},
		Actors:     store.NewAPActors(db),
		UserOrigin: fanUserOrigin,
	})
	require.NoError(t, err)

	w := &fanoutWorld{
		db:         db,
		personas:   svc,
		hosted:     store.NewHostedCommunities(db),
		followers:  store.NewGroupFollowers(db),
		enqueuer:   enqueuer,
		groupCache: cache,
	}

	group, err := svc.CreateGroupForCommunity(ctx, fanGroupDID, fanGroupName)
	require.NoError(t, err)
	require.Equal(t, fanGroupActorID, group.ActorID)
	require.NoError(t, w.hosted.Upsert(ctx, store.HostedCommunity{
		DID:        fanGroupDID,
		ActorID:    group.ActorID,
		Name:       fanGroupName,
		Handle:     "c-" + fanGroupName + ".coves.social",
		Visibility: "public",
	}))
	for _, f := range []struct{ id, inbox string }{
		{fanAliceID, fanInboxA}, {fanCarolID, fanInboxA}, {fanBobID, fanInboxB},
	} {
		require.NoError(t, w.followers.Upsert(ctx, store.GroupFollower{
			GroupDID:        fanGroupDID,
			FollowerActorID: f.id,
			FollowerInbox:   f.inbox,
			State:           store.GroupFollowerAccepted,
		}))
	}
	return w
}

// newService builds the fan-out service over the world: the real personas
// service mints the author lazily through a resolver that answers the
// author's handle. mutate adjusts the options (switch, fetcher).
func (w *fanoutWorld) newService(t *testing.T, mutate ...func(*Options)) *Service {
	t.Helper()
	opts := Options{
		DB:         w.db,
		UserOrigin: fanUserOrigin,
		Enqueuer:   w.enqueuer,
		Fetcher:    refusingFetcher{},
		Actors:     w.personas,
		Resolver: handleResolver{handles: map[string]string{
			fanAuthorDID:      fanAuthorHandle,
			fanCommenterDID:   fanCommenterHandle,
			fanVoterDID:       fanVoterHandle,
			fanBannedDID:      fanBannedHandle,
			fanLabeledDID:     fanLabeledHandle,
			fanReconBannedDID: fanReconBannedHandle,
			// The roster moderator also writes as a member (chunk 20).
			fanRosterModeratorDID: fanRosterModeratorHandle,
			// The nested reply's author (chunk 21 object redirect).
			fanReplierDID: fanReplierHandle,
		}},
		NativeCommunityFederation: true,
	}
	if w.groupCache != nil {
		opts.GroupCache = w.groupCache
	}
	for _, m := range mutate {
		m(&opts)
	}
	svc, err := New(opts)
	require.NoError(t, err)
	require.NotNil(t, svc)
	return svc
}

// postRecord is a native postv2 record in the hosted Group.
func postRecord(title string) map[string]any {
	return postRecordAt(title, "2026-12-01T10:00:00.000Z")
}

// postRecordAt is postRecord with its own createdAt.
func postRecordAt(title, createdAt string) map[string]any {
	return map[string]any{
		"$type":     "social.coves.community.postv2",
		"community": fanGroupDID,
		"title":     title,
		"content":   "the body of " + title,
		"createdAt": createdAt,
	}
}

// authorPost feeds one postv2 commit in the author's repo. A delete carries
// no CID and no record.
func authorPost(t *testing.T, svc *Service, operation, rkey, cid, title string) {
	t.Helper()
	var record map[string]any
	if operation != "delete" {
		record = postRecord(title)
	}
	require.NoError(t, svc.HandleAuthorPost(context.Background(), fanAuthorDID, rkey, operation, cid, record),
		"author post %s %s", operation, rkey)
}

// acceptance is the community.acceptance record pinning postURI at cid.
func acceptance(postURI, cid string) map[string]any {
	return map[string]any{
		"$type":     "social.coves.community.acceptance",
		"subject":   map[string]any{"uri": postURI, "cid": cid},
		"createdAt": "2026-12-01T10:00:01.000Z",
	}
}

// acceptCommit feeds one acceptance commit in the Group's repo and returns
// the handler's error. A delete carries no record.
func acceptCommit(svc *Service, operation, postURI, cid string) error {
	var record map[string]any
	if operation != "delete" {
		record = acceptance(postURI, cid)
	}
	return svc.HandleAcceptance(context.Background(), fanGroupDID, acceptrec.SubjectRKey(postURI), operation, record)
}

// accept feeds one acceptance commit that must succeed.
func accept(t *testing.T, svc *Service, operation, postURI, cid string) {
	t.Helper()
	require.NoError(t, acceptCommit(svc, operation, postURI, cid), "acceptance %s for %s", operation, postURI)
}

// announceRow is one outbound_activities row signed by the Group, with the
// target inboxes of its deliveries (sorted).
type announceRow struct {
	ActivityID     string
	ActorDID       string
	Kind           string
	InnerAuthorDID sql.NullString
	InnerKind      sql.NullString
	Payload        map[string]any
	Inboxes        []string
}

// groupAnnounces reads every activity the Group signs, oldest first. It
// selects the inner columns directly (migration 089).
func groupAnnounces(t *testing.T, db *sql.DB) []announceRow {
	t.Helper()
	ctx := context.Background()
	rows, err := db.QueryContext(ctx, `
		SELECT activity_id, actor_did, kind, inner_author_did, inner_kind, payload
		  FROM outbound_activities
		 WHERE actor_did = $1
		 ORDER BY created_at, activity_id`, fanGroupDID)
	require.NoError(t, err, "read the Group's activities with their inner author and kind")
	defer rows.Close()
	var out []announceRow
	for rows.Next() {
		var r announceRow
		var payload []byte
		require.NoError(t, rows.Scan(&r.ActivityID, &r.ActorDID, &r.Kind, &r.InnerAuthorDID, &r.InnerKind, &payload))
		require.NoError(t, json.Unmarshal(payload, &r.Payload))
		out = append(out, r)
	}
	require.NoError(t, rows.Err())
	for i := range out {
		out[i].Inboxes = deliveryInboxes(t, db, out[i].ActivityID)
	}
	return out
}

func deliveryInboxes(t *testing.T, db *sql.DB, activityID string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT target_inbox FROM outbound_deliveries WHERE activity_id = $1 ORDER BY target_inbox`, activityID)
	require.NoError(t, err)
	defer rows.Close()
	inboxes := []string{}
	for rows.Next() {
		var inbox string
		require.NoError(t, rows.Scan(&inbox))
		inboxes = append(inboxes, inbox)
	}
	require.NoError(t, rows.Err())
	return inboxes
}

// innerKinds lists each Group activity's inner kind, oldest first.
func innerKinds(rows []announceRow) []string {
	kinds := []string{}
	for _, r := range rows {
		kinds = append(kinds, r.InnerKind.String)
	}
	return kinds
}

// announceState reads the Group's announce state for postURI.
func announceState(t *testing.T, db *sql.DB, postURI string) *store.AnnounceState {
	t.Helper()
	state, err := store.NewAnnounceStates(db).Get(context.Background(), fanGroupDID, postURI)
	require.NoError(t, err)
	return state
}

// objectAt walks a JSON object along keys, failing when a step is not an
// object.
func objectAt(t *testing.T, doc map[string]any, keys ...string) map[string]any {
	t.Helper()
	current := doc
	for _, key := range keys {
		next, ok := current[key].(map[string]any)
		require.True(t, ok, "%s is not an object in %v", key, current)
		current = next
	}
	return current
}

func actorRows(t *testing.T, db *sql.DB, did string) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM ap_actors WHERE did = $1`, did).Scan(&n))
	return n
}

// ---------------------------------------------------------------------------
// Doubles
// ---------------------------------------------------------------------------

// handleResolver answers a fixed handle per DID without the network.
type handleResolver struct{ handles map[string]string }

func (r handleResolver) ResolveDIDHandle(_ context.Context, did string) (string, error) {
	handle, ok := r.handles[did]
	if !ok {
		return "", fmt.Errorf("no handle for %s", did)
	}
	return handle, nil
}

// refusingInboxes fails every inbox resolution: a Group fan-out addresses its
// followers' stored inboxes and never resolves one.
type refusingInboxes struct{}

func (refusingInboxes) ResolveInbox(_ context.Context, actorID string) (string, error) {
	return "", fmt.Errorf("no inbox resolution expected for %s", actorID)
}

// refusingFetcher fails every fetch: the post is already stored.
type refusingFetcher struct{}

func (refusingFetcher) FetchRecord(_ context.Context, uri, cid string) (map[string]any, error) {
	return nil, fmt.Errorf("no fetch expected for %s@%s", uri, cid)
}

// hostRewrite routes the follower hosts onto an httptest listener, keeping
// the authority the request was addressed to.
type hostRewrite struct{ routes map[string]string }

func (rt hostRewrite) RoundTrip(req *http.Request) (*http.Response, error) {
	target, ok := rt.routes[strings.ToLower(req.URL.Hostname())]
	if !ok {
		return nil, fmt.Errorf("refusing outbound request to %s: no route", req.URL)
	}
	clone := req.Clone(req.Context())
	clone.Host = req.URL.Host
	clone.URL.Scheme = "http"
	clone.URL.Host = target
	return http.DefaultTransport.RoundTrip(clone)
}

// receivedPost is one POST that reached the follower inbox.
type receivedPost struct {
	path          string
	keyID         string
	verifiedActor string
	verifyErr     error
	body          map[string]any
}

// followerInbox is the followers' shared inbox server. It verifies each
// POST's HTTP signature against the published key of the Group or of the
// author persona, whichever keyId names, and records it.
type followerInbox struct {
	mu    sync.Mutex
	posts []receivedPost
}

func (f *followerInbox) received() []receivedPost {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]receivedPost(nil), f.posts...)
}

// serveFollowerInbox starts the followers' inbox server and returns it with
// an AP client whose a.test, b.test and lemmy.test requests land on it.
func (w *fanoutWorld) serveFollowerInbox(t *testing.T) (*followerInbox, *ap.Client) {
	t.Helper()
	signers := map[string]struct{ did, actorID string }{
		fanGroupKeyID:                  {fanGroupDID, fanGroupActorID},
		fanAuthorActorID + "#main-key": {fanAuthorDID, fanAuthorActorID},
	}
	actors := store.NewAPActors(w.db)
	verifier := ap.NewVerifier(ap.KeyResolverFunc(func(ctx context.Context, keyID string) (*rsa.PublicKey, string, error) {
		signer, ok := signers[keyID]
		if !ok {
			return nil, "", fmt.Errorf("unexpected keyId %q", keyID)
		}
		actor, err := actors.GetByDID(ctx, signer.did)
		if err != nil {
			return nil, "", err
		}
		key, err := ap.ParsePublicKeyPEM([]byte(actor.PublicKeyPEM))
		if err != nil {
			return nil, "", err
		}
		return key, signer.actorID, nil
	}))

	inbox := &followerInbox{}
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		actorID, verifyErr := verifier.Verify(r.Context(), r, body)
		var doc map[string]any
		_ = json.Unmarshal(body, &doc)
		inbox.mu.Lock()
		inbox.posts = append(inbox.posts, receivedPost{
			path: r.Host + r.URL.Path, keyID: ap.SignatureKeyID(r),
			verifiedActor: actorID, verifyErr: verifyErr, body: doc,
		})
		inbox.mu.Unlock()
		rw.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	addr := server.Listener.Addr().String()
	client := ap.NewClient(ap.ClientOptions{HTTPClient: &http.Client{
		Transport: hostRewrite{routes: map[string]string{"a.test": addr, "b.test": addr, "lemmy.test": addr}},
		Timeout:   10 * time.Second,
	}})
	return inbox, client
}

// worker builds the real delivery worker signing with the personas service.
// mutate adjusts the options (kill switches).
func (w *fanoutWorld) worker(t *testing.T, client *ap.Client, mutate ...func(*outbound.WorkerOptions)) *outbound.Worker {
	t.Helper()
	opts := outbound.WorkerOptions{
		DB:                        w.db,
		Actors:                    store.NewAPActors(w.db),
		Signers:                   w.personas,
		Inboxes:                   refusingInboxes{},
		Sender:                    client,
		Lease:                     time.Minute,
		HostedCommunities:         w.hosted,
		GroupFollowers:            w.followers,
		NativeCommunityFederation: true,
	}
	if w.groupCache != nil {
		opts.GroupCache = w.groupCache
	}
	for _, m := range mutate {
		m(&opts)
	}
	worker, err := outbound.NewWorker(opts)
	require.NoError(t, err)
	return worker
}

// runWorkerUntilIdle claims deliveries until none is claimable. A parked or
// held delivery is not claimable again within the run. The cap leaves room
// for a 50-deep thread delivered to both follower inboxes.
func runWorkerUntilIdle(t *testing.T, worker *outbound.Worker) {
	t.Helper()
	for range 200 {
		worked, err := worker.DeliverNext(context.Background())
		require.NoError(t, err)
		if !worked {
			return
		}
	}
	require.FailNow(t, "the worker never went idle after 200 claims")
}

// announceOf returns the Group activity whose inner activity has innerKind
// and whose inner object is pageID.
func announceOf(t *testing.T, rows []announceRow, innerKind, pageID string) announceRow {
	t.Helper()
	for _, r := range rows {
		if r.InnerKind.String == innerKind && innerObjectID(r.Payload) == pageID {
			return r
		}
	}
	require.FailNow(t, "no Group activity", "no Announce{%s} of %s among %d rows", innerKind, pageID, len(rows))
	return announceRow{}
}

// innerObjectID is the id of the object of an Announce's inner activity: a
// Page's id for a Create/Update, the bare object URL for a Delete.
func innerObjectID(announce map[string]any) string {
	inner, ok := announce["object"].(map[string]any)
	if !ok {
		return ""
	}
	switch object := inner["object"].(type) {
	case string:
		return object
	case map[string]any:
		id, _ := object["id"].(string)
		return id
	}
	return ""
}

// deliveryOutcome is one delivery's fate.
type deliveryOutcome struct {
	Inbox          string
	State          string
	LastErrorClass string
	HeldReason     string
	HeldSubject    string
}

// deliveriesOf reads activityID's deliveries, sorted by target inbox.
func deliveriesOf(t *testing.T, db *sql.DB, activityID string) []deliveryOutcome {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `
		SELECT target_inbox, state, last_error_class, held_reason, held_subject
		  FROM outbound_deliveries WHERE activity_id = $1 ORDER BY target_inbox`, activityID)
	require.NoError(t, err)
	defer rows.Close()
	out := []deliveryOutcome{}
	for rows.Next() {
		var d deliveryOutcome
		require.NoError(t, rows.Scan(&d.Inbox, &d.State, &d.LastErrorClass, &d.HeldReason, &d.HeldSubject))
		out = append(out, d)
	}
	require.NoError(t, rows.Err())
	return out
}

// receivedInner lists, per POST that reached the follower inbox, its path,
// the inner activity's type and the inner object's id.
func receivedInner(posts []receivedPost) []string {
	out := []string{}
	for _, p := range posts {
		inner, _ := p.body["object"].(map[string]any)
		kind, _ := inner["type"].(string)
		out = append(out, p.path+" "+kind+" "+innerObjectID(p.body))
	}
	return out
}

// getUserOrigin GETs path from the real personas handler addressed to the
// user origin's host and returns the status and the decoded JSON body (nil
// when the body is not JSON).
func (w *fanoutWorld) getUserOrigin(t *testing.T, path string) (int, map[string]any) {
	t.Helper()
	code, _, body := w.getUserOriginWithType(t, path)
	return code, body
}

// getUserOriginWithType is getUserOrigin that also returns the response's
// Content-Type.
func (w *fanoutWorld) getUserOriginWithType(t *testing.T, path string) (int, string, map[string]any) {
	t.Helper()
	code, header, body := w.getUserOriginAccepting(t, path, ap.ContentTypeActivityJSON)
	return code, header.Get("Content-Type"), body
}

// getUserOriginAccepting GETs path from the real personas handler at the
// user origin with one Accept header per accept value (none: no Accept
// header at all) and returns the first response's status, headers and
// decoded JSON body (nil when not JSON). Redirects are not followed.
func (w *fanoutWorld) getUserOriginAccepting(t *testing.T, path string, accept ...string) (int, http.Header, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, fanUserOrigin+path, nil)
	for _, value := range accept {
		req.Header.Add("Accept", value)
	}
	rec := httptest.NewRecorder()
	w.personas.ServeHTTP(rec, req)
	var body map[string]any
	if json.Unmarshal(rec.Body.Bytes(), &body) != nil {
		body = nil
	}
	return rec.Code, rec.Header(), body
}

// ---------------------------------------------------------------------------
// Chunk 07: native comments and votes in the hosted Group, and bans
// ---------------------------------------------------------------------------

const (
	fanCommenterDID     = "did:plc:fanoutcommenter000000001"
	fanCommenterHandle  = "commenter.coves.social"
	fanCommenterActorID = "https://coves.social/ap/actor/did:plc:fanoutcommenter000000001"

	fanCommentRKey = "3mfancmnt0001"
	fanCommentURI  = "at://did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001"
	fanNoteID      = "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001"

	fanSecondCommentRKey = "3mfancmnt0002"
	fanSecondCommentURI  = "at://did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0002"

	fanVoterDID     = "did:plc:fanoutvoter0000000000001"
	fanVoterHandle  = "voter.coves.social"
	fanVoterActorID = "https://coves.social/ap/actor/did:plc:fanoutvoter0000000000001"

	fanVoteRKey       = "3mfanvote0001"
	fanVoteURI        = "at://did:plc:fanoutvoter0000000000001/social.coves.feed.vote/3mfanvote0001"
	fanSecondVoteRKey = "3mfanvote0002"
	fanSecondVoteURI  = "at://did:plc:fanoutvoter0000000000001/social.coves.feed.vote/3mfanvote0002"

	fanBannedDID     = "did:plc:fanoutbanned000000000001"
	fanBannedHandle  = "banned.coves.social"
	fanBannedActorID = "https://coves.social/ap/actor/did:plc:fanoutbanned000000000001"
	// fanBannedBanRKey is BanRecordKey(fanBannedDID): lowercase unpadded
	// base32 of SHA-256("did:plc:fanoutbanned000000000001").
	fanBannedBanRKey = "rhvx6syynslmmaznhf7aiwtpkugv54e3wzeiiwcdmzodanbpuxgq"
	fanBannedBanURI  = "at://did:plc:fanoutgroup0000000000001/social.coves.moderation.ban/rhvx6syynslmmaznhf7aiwtpkugv54e3wzeiiwcdmzodanbpuxgq"
	fanModeratorDID  = "did:plc:fanoutmoderator000000001"

	// fanReconBannedDID is banned by a ban record the reconcile reads from
	// the Group repo's PDS; fanReconBannedBanRKey is its BanRecordKey.
	fanReconBannedDID     = "did:plc:fanoutreconban0000000001"
	fanReconBannedHandle  = "reconbanned.coves.social"
	fanReconBannedBanRKey = "357hi4cwrjysjbldop3gtqm2g73hso6wp7hs6kgcr3ly4tci2tga"

	fanLabeledDID    = "did:plc:fanoutlabeled00000000001"
	fanLabeledHandle = "labeled.coves.social"

	fanBanCIDA = "bafyreic6ncjbkxgwtabwht7taohnm4h3htgdla3zyuai4dypch7hr55x3q"
	fanBanCIDB = "bafyreihcc5v7vs3wwofsarbzevgdpc5ptqy5tlubukbx7fvddv5yt5qdue"
	fanCIDC    = "bafyreifdj2r3b4vip3phq5m4qsmbkml3x7j3n4nhuieyrkx3caxvlx6fli"
)

// fanNow is the fan-out clock of the chunk 07 tests: ban expiries and label
// exps are written relative to it.
var fanNow = time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC)

// atClock sets the fan-out clock seam to a fixed instant.
func atClock(now time.Time) func(*Options) {
	return func(o *Options) { o.Now = func() time.Time { return now } }
}

// announcePost stores and accepts a native post, which the Group announces.
func announcePost(t *testing.T, svc *Service, rkey, postURI string) {
	t.Helper()
	authorPost(t, svc, "create", rkey, fanCIDA, "a post for replies")
	accept(t, svc, "create", postURI, fanCIDA)
}

// commentRecord is a native comment replying to parent in the thread of
// root, both pinned at fanCIDA.
func commentRecord(rootURI, parentURI, content string) map[string]any {
	return map[string]any{
		"$type": "social.coves.community.comment",
		"reply": map[string]any{
			"root":   map[string]any{"uri": rootURI, "cid": fanCIDA},
			"parent": map[string]any{"uri": parentURI, "cid": fanCIDA},
		},
		"content":   content,
		"createdAt": "2026-12-01T11:00:00.000Z",
	}
}

// comment feeds one comment commit in authorDID's repo that must succeed. A
// delete carries no CID and no record.
func comment(t *testing.T, svc *Service, authorDID, operation, rkey, cid string, record map[string]any) {
	t.Helper()
	if operation == "delete" {
		cid, record = "", nil
	}
	require.NoError(t, svc.HandleComment(context.Background(), authorDID, rkey, operation, cid, record),
		"comment %s %s by %s", operation, rkey, authorDID)
}

// voteRecord is a native vote on subjectURI pinned at fanCIDA.
func voteRecord(subjectURI, direction string) map[string]any {
	return map[string]any{
		"$type":     "social.coves.feed.vote",
		"subject":   map[string]any{"uri": subjectURI, "cid": fanCIDA},
		"direction": direction,
		"createdAt": "2026-12-01T11:30:00.000Z",
	}
}

// vote feeds one vote commit in voterDID's repo that must succeed. A delete
// carries no CID and no record.
func vote(t *testing.T, svc *Service, voterDID, operation, rkey, cid, subjectURI, direction string) {
	t.Helper()
	var record map[string]any
	if operation != "delete" {
		record = voteRecord(subjectURI, direction)
	} else {
		cid = ""
	}
	require.NoError(t, svc.HandleVote(context.Background(), voterDID, rkey, operation, cid, record),
		"vote %s %s by %s", operation, rkey, voterDID)
}

// announcesBy keeps the Group activities whose inner author is did.
func announcesBy(rows []announceRow, did string) []announceRow {
	out := []announceRow{}
	for _, r := range rows {
		if r.InnerAuthorDID.String == did {
			out = append(out, r)
		}
	}
	return out
}

// innerActivity is an Announce's inner activity.
func innerActivity(t *testing.T, row announceRow) map[string]any {
	t.Helper()
	return objectAt(t, row.Payload, "object")
}

// requireGroupAnnounce asserts the envelope every Group Announce of a
// native comment or vote carries: signed by the Group, one delivery per
// follower shared inbox, the inner author and inner kind stored.
func requireGroupAnnounce(t *testing.T, row announceRow, innerAuthorDID, innerKind string) {
	t.Helper()
	assert.Regexp(t, fanActivityIDPattern, row.ActivityID)
	assert.Equal(t, "Announce", row.Kind)
	assert.Equal(t, "did:plc:fanoutgroup0000000000001", row.ActorDID, "the Group signs the row")
	assert.Equal(t, sql.NullString{String: innerAuthorDID, Valid: true}, row.InnerAuthorDID)
	assert.Equal(t, sql.NullString{String: innerKind, Valid: true}, row.InnerKind)
	assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, row.Inboxes,
		"one delivery per distinct follower shared inbox")
	assert.Equal(t, "Announce", row.Payload["type"])
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001", row.Payload["actor"])
}

// banRefusalsDelta returns a func reading how far BanRefusals(reason) moved
// since now (counters are process-global).
func banRefusalsDelta(reason store.BanReason) func() int64 {
	before := BanRefusals(reason)
	return func() int64 { return BanRefusals(reason) - before }
}
