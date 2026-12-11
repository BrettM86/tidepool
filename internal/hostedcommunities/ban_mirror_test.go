package hostedcommunities_test

import (
	"context"
	"database/sql"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	tperrors "tidepool/internal/errors"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/store"
)

// Chunk 07 B13: a hosted community's social.coves.moderation.ban records
// reach the ban mirror through HandleBanRecord (firehose) and through
// Reconcile (the community repo's listRecords).

const (
	banCommunityDID = "did:plc:b13communitybans"
	banOwnerDID     = "did:plc:b13bansowner"
	banModerator    = "did:plc:b13moderator"
	banNotHosted    = "did:plc:b13nothostedcommunity"

	// Each rkey is BanRecordKey of the subject: lowercase unpadded base32 of
	// SHA-256(subject), computed in a shell:
	// printf %s <did> | sha256sum | xxd -r -p | base32 -w0 | tr -d = | tr A-Z a-z
	banAlphaDID  = "did:plc:b13bannedalpha"
	banAlphaRKey = "i3tho4timzg5yf3w526vlfbkjvlz3li2nb2n6l7umiz5yzgwr7mq"
	banAlphaURI  = "at://did:plc:b13communitybans/social.coves.moderation.ban/i3tho4timzg5yf3w526vlfbkjvlz3li2nb2n6l7umiz5yzgwr7mq"
	banBetaDID   = "did:plc:b13bannedbeta"
	banBetaRKey  = "t467fw2th35mowmpchacvcuorp4sqeaprm77swzw5b6wqyhvryja"
	banGammaDID  = "did:plc:b13bannedgamma"
	banGammaRKey = "smjnqxht7rvdpxbdy6ikasqzx6bqznszhyf6p4tkoqfeptffilka"
	banStaleDID  = "did:plc:b13bannedstale"
	banStaleRKey = "qxovza3ickmupkjvo36pvumg7xp3jtst2iitzonpyutau567jsba"

	banCIDA = "bafyreic6ncjbkxgwtabwht7taohnm4h3htgdla3zyuai4dypch7hr55x3q"
	banCIDB = "bafyreihcc5v7vs3wwofsarbzevgdpc5ptqy5tlubukbx7fvddv5yt5qdue"
	banCIDC = "bafyreifdj2r3b4vip3phq5m4qsmbkml3x7j3n4nhuieyrkx3caxvlx6fli"

	collectionBan = "social.coves.moderation.ban"
)

// mirrorBanRecord is a social.coves.moderation.ban record of subject by
// banModerator; expiresAt "" makes it permanent.
func mirrorBanRecord(subject, expiresAt string) map[string]any {
	record := map[string]any{
		"$type":     collectionBan,
		"subject":   subject,
		"moderator": banModerator,
		"reason":    "spam",
		"createdAt": "2026-12-01T09:00:00.000Z",
	}
	if expiresAt != "" {
		record["expiresAt"] = expiresAt
	}
	return record
}

// listedBan is one com.atproto.repo.listRecords#record.
type listedBan struct {
	RKey   string
	CID    string
	Record map[string]any
}

// fakePDS is the community repo's PDS: it answers
// com.atproto.repo.listRecords for the ban collection of one repo, one page
// per pages entry, the cursor naming the next page. failPage, when not -1,
// answers that page with HTTP 500. It also answers
// com.atproto.repo.getRecord of a known repo's community.profile self record
// (repo, and any repo added with setRepoProfile) with its profile, or the
// XRPC error RecordNotFound while that profile is nil or taken down;
// com.atproto.sync.getRecord of that record with a proof CAR of the record's
// inclusion (a taken-down record included) or absence (profileProofCAR); and
// com.atproto.sync.getRepoStatus with repoStatus, or, while repoStatus is
// nil, an active repo for a known repo and 400 RepoNotFound for any other.
// Both sync reads answer 400 InvalidRequest without their did parameter.
//
// Faults: getRecordAnswer, when set, answers every repo.getRecord and
// sync.getRecord with that status and body; syncGetRecordAnswer answers
// sync.getRecord alone; hang blocks every getRecord until the client gives
// up; hold blocks every getRecord, signalling arrived, until released, then
// answers as the fake is configured at release; proofFault corrupts the
// proof; redirects sends an XRPC path to another server; resolveErr fails
// PDSEndpoint.
type fakePDS struct {
	server *httptest.Server
	repo   string
	// stop is closed when the test ends, unblocking held or hung handlers
	// so the server can close.
	stop chan struct{}

	mu              sync.Mutex
	pages           [][]listedBan
	failPage        int
	repos           map[string]bool
	profiles        map[string]map[string]any
	takenDown       map[string]bool
	getRecordAnswer *pdsAnswer
	syncAnswer      *pdsAnswer
	repoStatus      *pdsAnswer
	proofFault      proofFault
	redirects       map[string]string
	hang            bool
	hold            chan struct{}
	arrived         chan struct{}
	resolveErr      error
	signingKey      *atcrypto.PrivateKeyK256
	// paths is the path of every request the PDS has had, in order.
	paths []string
}

// pdsAnswer is an XRPC answer the fake PDS gives: an HTTP status and a JSON
// body.
type pdsAnswer struct {
	status int
	body   string
}

func newFakePDS(t *testing.T, repo string) *fakePDS {
	t.Helper()
	signingKey, err := atcrypto.GeneratePrivateKeyK256()
	require.NoError(t, err)
	p := &fakePDS{
		repo:       repo,
		stop:       make(chan struct{}),
		failPage:   -1,
		repos:      map[string]bool{repo: true},
		profiles:   map[string]map[string]any{},
		takenDown:  map[string]bool{},
		redirects:  map[string]string{},
		signingKey: signingKey,
	}
	p.server = httptest.NewServer(http.HandlerFunc(p.serve))
	t.Cleanup(p.server.Close)
	// Registered after Close, so it runs first: Close waits for the
	// handlers this unblocks.
	t.Cleanup(func() { close(p.stop) })
	return p
}

// PDSEndpoint resolves every DID to this PDS, or fails with resolveErr.
func (p *fakePDS) PDSEndpoint(_ context.Context, _ string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.resolveErr != nil {
		return "", p.resolveErr
	}
	return p.server.URL, nil
}

func (p *fakePDS) setPages(failPage int, pages ...[]listedBan) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pages = pages
	p.failPage = failPage
}

// setProfile sets the repo's current community.profile record (nil: none).
func (p *fakePDS) setProfile(record map[string]any) {
	p.setRepoProfile(p.repo, record)
}

// setRepoProfile makes repo a repo this PDS hosts, with record its current
// community.profile record (nil: none).
func (p *fakePDS) setRepoProfile(repo string, record map[string]any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.repos[repo] = true
	p.profiles[repo] = record
}

// takeDownProfile takes the repo's profile record down the way the
// reference PDS does (com.atproto.admin.updateSubjectStatus on its
// strongRef): repo.getRecord answers RecordNotFound while the record stays
// in the repo, so sync.getRecord still proves its inclusion.
func (p *fakePDS) takeDownProfile() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.takenDown[p.repo] = true
}

// deleteRepo removes the repo, as an account deletion does: getRepoStatus
// and sync.getRecord answer 400 RepoNotFound.
func (p *fakePDS) deleteRepo() {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.repos, p.repo)
}

// setSyncGetRecordAnswer answers every sync.getRecord with status and body.
func (p *fakePDS) setSyncGetRecordAnswer(status int, body string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.syncAnswer = &pdsAnswer{status: status, body: body}
}

// setProofFault corrupts every sync.getRecord proof with fault.
func (p *fakePDS) setProofFault(fault proofFault) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.proofFault = fault
}

// redirect answers every request for the XRPC method nsid with a 307 to
// the same path and query on base.
func (p *fakePDS) redirect(nsid, base string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.redirects["/xrpc/"+nsid] = base
}

// setGetRecordAnswer answers every repo.getRecord and sync.getRecord with
// status and body.
func (p *fakePDS) setGetRecordAnswer(status int, body string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.getRecordAnswer = &pdsAnswer{status: status, body: body}
}

// setRepoStatus answers every getRepoStatus with status and body.
func (p *fakePDS) setRepoStatus(status int, body string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.repoStatus = &pdsAnswer{status: status, body: body}
}

// hangGetRecord blocks every getRecord until its client gives up.
func (p *fakePDS) hangGetRecord() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.hang = true
}

// holdGetRecord blocks every getRecord until release is called; arrived
// receives once per held request. After release getRecord answers as the
// fake is configured then.
func (p *fakePDS) holdGetRecord() (arrived <-chan struct{}, release func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	hold := make(chan struct{})
	p.hold = hold
	p.arrived = make(chan struct{}, 1)
	var once sync.Once
	return p.arrived, func() { once.Do(func() { close(hold) }) }
}

// setResolveErr makes PDSEndpoint fail with err (nil: resolve again).
func (p *fakePDS) setResolveErr(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.resolveErr = err
}

// answerRecordNotFound clears every fault: the repo is live (getRepoStatus
// active) and its profile record is gone (getRecord RecordNotFound,
// sync.getRecord proves its absence).
func (p *fakePDS) answerRecordNotFound() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.repos[p.repo] = true
	p.profiles[p.repo] = nil
	p.takenDown = map[string]bool{}
	p.getRecordAnswer = nil
	p.syncAnswer = nil
	p.repoStatus = nil
	p.proofFault = proofIntact
	p.redirects = map[string]string{}
	p.hang = false
	p.hold = nil
	p.arrived = nil
	p.resolveErr = nil
}

// requestedPaths lists the path of every request the PDS has had.
func (p *fakePDS) requestedPaths() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.paths...)
}

func (p *fakePDS) serve(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	p.paths = append(p.paths, r.URL.Path)
	base, redirected := p.redirects[r.URL.Path]
	p.mu.Unlock()
	if redirected {
		http.Redirect(w, r, base+r.URL.RequestURI(), http.StatusTemporaryRedirect)
		return
	}
	if r.URL.Path == "/xrpc/com.atproto.repo.getRecord" || r.URL.Path == "/xrpc/com.atproto.sync.getRecord" {
		p.serveGetRecord(w, r)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	query := r.URL.Query()
	if r.URL.Path == "/xrpc/com.atproto.sync.getRepoStatus" {
		if p.repoStatus != nil {
			writeXRPCAnswer(w, *p.repoStatus)
			return
		}
		did := query.Get("did")
		switch {
		case did == "":
			http.Error(w, `{"error":"InvalidRequest","message":"Error: Params must have the property \"did\""}`, http.StatusBadRequest)
		case !p.repos[did]:
			http.Error(w, `{"error":"RepoNotFound","message":"Could not find repo for DID"}`, http.StatusBadRequest)
		default:
			writeJSON(w, map[string]any{"did": did, "active": true})
		}
		return
	}
	if r.URL.Path != "/xrpc/com.atproto.repo.listRecords" ||
		query.Get("repo") != p.repo || query.Get("collection") != collectionBan {
		http.Error(w, `{"error":"InvalidRequest"}`, http.StatusBadRequest)
		return
	}
	page := 0
	if cursor := query.Get("cursor"); cursor != "" {
		n, err := strconv.Atoi(cursor)
		if err != nil || n < 1 || n >= len(p.pages) {
			http.Error(w, `{"error":"InvalidRequest"}`, http.StatusBadRequest)
			return
		}
		page = n
	}
	if page == p.failPage {
		http.Error(w, `{"error":"InternalServerError"}`, http.StatusInternalServerError)
		return
	}
	records := []map[string]any{}
	if page < len(p.pages) {
		for _, ban := range p.pages[page] {
			records = append(records, map[string]any{
				"uri":   "at://" + p.repo + "/" + collectionBan + "/" + ban.RKey,
				"cid":   ban.CID,
				"value": ban.Record,
			})
		}
	}
	out := map[string]any{"records": records}
	if page+1 < len(p.pages) {
		out["cursor"] = strconv.Itoa(page + 1)
	}
	writeJSON(w, out)
}

// serveGetRecord answers repo.getRecord and sync.getRecord. A hung or held request blocks without
// holding mu, so the test can reconfigure and release the fake meanwhile.
func (p *fakePDS) serveGetRecord(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	hang, hold, arrived := p.hang, p.hold, p.arrived
	p.mu.Unlock()
	if hang {
		select {
		case <-r.Context().Done():
		case <-p.stop:
		}
		return
	}
	if hold != nil {
		select {
		case arrived <- struct{}{}:
		default:
		}
		select {
		case <-hold:
		case <-r.Context().Done():
			return
		case <-p.stop:
			return
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.getRecordAnswer != nil {
		writeXRPCAnswer(w, *p.getRecordAnswer)
		return
	}
	if r.URL.Path == "/xrpc/com.atproto.sync.getRecord" {
		p.serveSyncGetRecord(w, r)
		return
	}
	query := r.URL.Query()
	repo := query.Get("repo")
	if !p.repos[repo] || query.Get("collection") != collectionProfile || query.Get("rkey") != "self" {
		http.Error(w, `{"error":"InvalidRequest"}`, http.StatusBadRequest)
		return
	}
	profile := p.profiles[repo]
	if profile == nil || p.takenDown[repo] {
		http.Error(w, `{"error":"RecordNotFound"}`, http.StatusBadRequest)
		return
	}
	writeJSON(w, map[string]any{
		"uri":   "at://" + repo + "/" + collectionProfile + "/self",
		"cid":   "bafyreicurrentprofile",
		"value": profile,
	})
}

// serveSyncGetRecord answers sync.getRecord, with mu held.
func (p *fakePDS) serveSyncGetRecord(w http.ResponseWriter, r *http.Request) {
	if p.syncAnswer != nil {
		writeXRPCAnswer(w, *p.syncAnswer)
		return
	}
	query := r.URL.Query()
	did := query.Get("did")
	switch {
	case did == "" || query.Get("collection") != collectionProfile || query.Get("rkey") != "self":
		http.Error(w, `{"error":"InvalidRequest"}`, http.StatusBadRequest)
		return
	case !p.repos[did]:
		http.Error(w, `{"error":"RepoNotFound","message":"Could not find repo for DID"}`, http.StatusBadRequest)
		return
	}
	proof, err := profileProofCAR(p.signingKey, did, p.profiles[did] != nil, p.proofFault)
	if err != nil {
		http.Error(w, `{"error":"InternalServerError"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/vnd.ipld.car")
	_, _ = w.Write(proof)
}

// writeXRPCAnswer writes answer as a JSON response.
func writeXRPCAnswer(w http.ResponseWriter, answer pdsAnswer) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(answer.status)
	_, _ = io.WriteString(w, answer.body)
}

// banFixture is a switched-on reconciler whose reconcile has minted
// banCommunityDID's Group, with the community repo's PDS faked.
type banFixture struct {
	db         *sql.DB
	bans       *store.HostedCommunityBans
	pds        *fakePDS
	reconciler *hostedcommunities.Reconciler
}

func newBanFixture(t *testing.T) *banFixture {
	t.Helper()
	database := hostedTestDB(t)
	svc, _ := newPersonasService(t, database)
	appView := newFakeAppView(t, [][]*fakeCommunity{{{
		DID: banCommunityDID, Handle: "c-b13bans.coves.social", Name: "b13bans",
		HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 2,
		Roster: []fakeRole{{Subject: banOwnerDID, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
	}}})
	pds := newFakePDS(t, banCommunityDID)
	reconciler := newReconciler(t, hostedcommunities.Options{
		DB:         database,
		AppViewURL: appView.URL(),
		Personas:   svc,
		Resolver:   fakeResolver{banOwnerDID: "b13bansowner.coves.social"},
		PDS:        pds,
	})
	require.NoError(t, reconciler.Reconcile(t.Context()), "mint the community's Group")
	require.True(t, federating(t, database, banCommunityDID), "the community's Group is minted")
	return &banFixture{db: database, bans: store.NewHostedCommunityBans(database), pds: pds, reconciler: reconciler}
}

// mirrored returns the mirror row of subject in banCommunityDID, or nil.
func (f *banFixture) mirrored(t *testing.T, subject string) *store.HostedCommunityBan {
	t.Helper()
	ban, err := f.bans.Get(t.Context(), banCommunityDID, subject)
	if err != nil {
		require.True(t, tperrors.IsNotFound(err), "Get ban of %s: %v", subject, err)
		return nil
	}
	return ban
}

func (f *banFixture) handleBan(t *testing.T, rkey, operation, cid string, record map[string]any) {
	t.Helper()
	require.NoError(t, f.reconciler.HandleBanRecord(t.Context(), banCommunityDID, rkey, operation, cid, record),
		"ban %s %s", operation, rkey)
}

// TestHandleBanRecord_MirrorWrites (B13): a ban record create, update in
// place and delete through HandleBanRecord write the mirror; an invalid
// record writes nothing and is counted; a ban in a repo that is not a hosted
// community is skipped unclaimed.
func TestHandleBanRecord_MirrorWrites(t *testing.T) {
	ctx := context.Background()
	f := newBanFixture(t)

	f.handleBan(t, banAlphaRKey, "create", banCIDA, mirrorBanRecord(banAlphaDID, "2026-12-08T09:00:00.000Z"))
	ban := f.mirrored(t, banAlphaDID)
	require.NotNil(t, ban, "the create is mirrored")
	assert.Equal(t, "did:plc:b13communitybans", ban.CommunityDID)
	assert.Equal(t, "did:plc:b13bannedalpha", ban.SubjectDID)
	assert.Equal(t, "did:plc:b13moderator", ban.ModeratorDID)
	assert.Equal(t, "at://did:plc:b13communitybans/social.coves.moderation.ban/i3tho4timzg5yf3w526vlfbkjvlz3li2nb2n6l7umiz5yzgwr7mq", ban.RecordURI)
	assert.Equal(t, "bafyreic6ncjbkxgwtabwht7taohnm4h3htgdla3zyuai4dypch7hr55x3q", ban.RecordCID)
	require.NotNil(t, ban.ExpiresAt)
	assert.True(t, time.Date(2026, time.December, 8, 9, 0, 0, 0, time.UTC).Equal(*ban.ExpiresAt), "expiry, got %v", *ban.ExpiresAt)

	f.handleBan(t, banAlphaRKey, "update", banCIDB, mirrorBanRecord(banAlphaDID, "2026-12-31T00:00:00.000Z"))
	ban = f.mirrored(t, banAlphaDID)
	require.NotNil(t, ban, "the update keeps the ban mirrored")
	assert.Equal(t, "bafyreihcc5v7vs3wwofsarbzevgdpc5ptqy5tlubukbx7fvddv5yt5qdue", ban.RecordCID, "the update's CID replaces the create's")
	require.NotNil(t, ban.ExpiresAt)
	assert.True(t, time.Date(2026, time.December, 31, 0, 0, 0, 0, time.UTC).Equal(*ban.ExpiresAt), "updated expiry, got %v", *ban.ExpiresAt)
	assert.Equal(t, 1, banRowCount(t, f, banCommunityDID), "the update replaced the row in place")

	f.handleBan(t, banAlphaRKey, "delete", "", nil)
	assert.Nil(t, f.mirrored(t, banAlphaDID), "the delete removes the mirror row")

	skips := hostedcommunities.RecordSkips()
	f.handleBan(t, banGammaRKey, "create", banCIDC, mirrorBanRecord(banBetaDID, ""))
	assert.Nil(t, f.mirrored(t, banBetaDID), "a ban at another subject's rkey writes nothing")
	assert.Equal(t, int64(1), hostedcommunities.RecordSkips()-skips, "the invalid record is counted as a skip")

	err := f.reconciler.HandleBanRecord(ctx, banNotHosted, banAlphaRKey, "create", banCIDA,
		mirrorBanRecord(banAlphaDID, ""))
	assert.ErrorIs(t, err, consume.ErrSkipUnclaimed, "a ban outside a hosted community is skipped unclaimed")
	ban, getErr := f.bans.Get(ctx, banNotHosted, banAlphaDID)
	assert.True(t, ban == nil && tperrors.IsNotFound(getErr), "nothing is mirrored for an unhosted repo, got %v, %v", ban, getErr)
}

// banRowCount counts the mirror rows of communityDID.
func banRowCount(t *testing.T, f *banFixture, communityDID string) int {
	t.Helper()
	var n int
	require.NoError(t, f.db.QueryRowContext(t.Context(),
		`SELECT count(*) FROM hosted_community_bans WHERE community_did = $1`, communityDID).Scan(&n))
	return n
}

// TestReconcile_MirrorsBanRecordsFromListRecords (B13): Reconcile pages the
// community repo's ban records and makes them the mirror; a reconcile whose
// listing fails part way leaves the mirror as it was.
func TestReconcile_MirrorsBanRecordsFromListRecords(t *testing.T) {
	t.Run("two pages replace the mirror", func(t *testing.T) {
		f := newBanFixture(t)
		f.handleBan(t, banStaleRKey, "create", banCIDA, mirrorBanRecord(banStaleDID, ""))
		assert.NotNil(t, f.mirrored(t, banStaleDID), "the stale ban is mirrored before the reconcile")

		f.pds.setPages(-1,
			[]listedBan{{RKey: banAlphaRKey, CID: banCIDA, Record: mirrorBanRecord(banAlphaDID, "2026-12-08T09:00:00.000Z")}},
			[]listedBan{{RKey: banBetaRKey, CID: banCIDB, Record: mirrorBanRecord(banBetaDID, "")}},
		)
		require.NoError(t, f.reconciler.Reconcile(t.Context()))

		alpha := f.mirrored(t, banAlphaDID)
		require.NotNil(t, alpha, "the first page's ban is mirrored")
		assert.Equal(t, "at://did:plc:b13communitybans/social.coves.moderation.ban/i3tho4timzg5yf3w526vlfbkjvlz3li2nb2n6l7umiz5yzgwr7mq", alpha.RecordURI)
		assert.Equal(t, "bafyreic6ncjbkxgwtabwht7taohnm4h3htgdla3zyuai4dypch7hr55x3q", alpha.RecordCID)
		assert.Equal(t, "did:plc:b13moderator", alpha.ModeratorDID)
		require.NotNil(t, alpha.ExpiresAt)
		assert.True(t, time.Date(2026, time.December, 8, 9, 0, 0, 0, time.UTC).Equal(*alpha.ExpiresAt))

		beta := f.mirrored(t, banBetaDID)
		require.NotNil(t, beta, "the second page's ban is mirrored")
		assert.Equal(t, "at://did:plc:b13communitybans/social.coves.moderation.ban/t467fw2th35mowmpchacvcuorp4sqeaprm77swzw5b6wqyhvryja", beta.RecordURI)
		assert.Equal(t, "bafyreihcc5v7vs3wwofsarbzevgdpc5ptqy5tlubukbx7fvddv5yt5qdue", beta.RecordCID)
		assert.Nil(t, beta.ExpiresAt, "a ban without expiresAt is permanent")

		assert.Nil(t, f.mirrored(t, banStaleDID), "a ban no longer listed leaves the mirror")
		assert.Equal(t, 2, banRowCount(t, f, banCommunityDID))
	})

	t.Run("a failed second page leaves the mirror unchanged", func(t *testing.T) {
		f := newBanFixture(t)
		f.handleBan(t, banStaleRKey, "create", banCIDA, mirrorBanRecord(banStaleDID, "2026-12-08T09:00:00.000Z"))
		require.NotNil(t, f.mirrored(t, banStaleDID), "the ban is mirrored before the reconcile")

		f.pds.setPages(1,
			[]listedBan{{RKey: banAlphaRKey, CID: banCIDB, Record: mirrorBanRecord(banAlphaDID, "")}},
			[]listedBan{{RKey: banBetaRKey, CID: banCIDC, Record: mirrorBanRecord(banBetaDID, "")}},
		)
		_ = f.reconciler.Reconcile(t.Context()) // its error is the listing failure

		stale := f.mirrored(t, banStaleDID)
		require.NotNil(t, stale, "the mirrored ban survives a failed listing")
		assert.Equal(t, "bafyreic6ncjbkxgwtabwht7taohnm4h3htgdla3zyuai4dypch7hr55x3q", stale.RecordCID)
		require.NotNil(t, stale.ExpiresAt)
		assert.True(t, time.Date(2026, time.December, 8, 9, 0, 0, 0, time.UTC).Equal(*stale.ExpiresAt))
		assert.Nil(t, f.mirrored(t, banAlphaDID), "the first page of a failed listing is not mirrored")
		assert.Equal(t, 1, banRowCount(t, f, banCommunityDID))
	})
}
