package fanout

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atdata"
	gocid "github.com/ipfs/go-cid"
	"github.com/ipld/go-car"
	carutil "github.com/ipld/go-car/util"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pdsRecord is a post record with its DAG-CBOR bytes and their CID.
type pdsRecord struct {
	value map[string]any
	block []byte
	cid   gocid.Cid
}

func newPDSRecord(t *testing.T, title string) pdsRecord {
	t.Helper()
	value := postRecord(title)
	block, err := atdata.MarshalCBOR(value)
	require.NoError(t, err)
	c, err := gocid.V1Builder{Codec: gocid.DagCBOR, MhType: multihash.SHA2_256}.Sum(block)
	require.NoError(t, err)
	return pdsRecord{value: value, block: block, cid: c}
}

type pdsMode int

const (
	// pdsServesAccepted holds the accepted record.
	pdsServesAccepted pdsMode = iota
	// pdsServesTampered names the accepted CID beside other content.
	pdsServesTampered
	// pdsServesNewer holds a newer version: the author edited the post.
	pdsServesNewer
	// pdsRecordNotFound no longer holds the post.
	pdsRecordNotFound
)

type pdsRequest struct {
	path  string
	query url.Values
}

// fakePDS serves com.atproto.repo.getRecord (the CID it holds) and
// com.atproto.sync.getRecord (a CAR with the record block) for the first
// post, and records each request.
type fakePDS struct {
	mu       sync.Mutex
	mode     pdsMode
	accepted pdsRecord
	tampered pdsRecord
	newer    pdsRecord
	requests []pdsRequest
}

func newFakePDS(t *testing.T, mode pdsMode) *fakePDS {
	return &fakePDS{
		mode:     mode,
		accepted: newPDSRecord(t, "fetched title"),
		tampered: newPDSRecord(t, "content the community never accepted"),
		newer:    newPDSRecord(t, "edited after the acceptance"),
	}
}

func (p *fakePDS) setMode(mode pdsMode) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = mode
}

func (p *fakePDS) received() []pdsRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]pdsRequest(nil), p.requests...)
}

func (p *fakePDS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	p.requests = append(p.requests, pdsRequest{path: r.URL.Path, query: r.URL.Query()})
	mode := p.mode
	p.mu.Unlock()

	if mode == pdsRecordNotFound {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"RecordNotFound","message":"Could not locate record"}`))
		return
	}
	// held is the record the PDS names; its block bytes are what the CAR
	// carries under that CID.
	held, bytesOf := p.accepted, p.accepted.block
	switch mode {
	case pdsServesTampered:
		bytesOf = p.tampered.block
	case pdsServesNewer:
		held, bytesOf = p.newer, p.newer.block
	}
	switch r.URL.Path {
	case "/xrpc/com.atproto.repo.getRecord":
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"uri": fanPostURI, "cid": held.cid.String(), "value": held.value})
	case "/xrpc/com.atproto.sync.getRecord":
		var body bytes.Buffer
		if err := car.WriteHeader(&car.CarHeader{Roots: []gocid.Cid{held.cid}, Version: 1}, &body); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if err := carutil.LdWrite(&body, held.cid.Bytes(), bytesOf); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(body.Bytes())
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// B8: an acceptance consumed before the author's post fetches the post from
// the author's PDS and verifies its bytes against the accepted CID. Content
// that does not hash to the accepted CID announces nothing and is retried; a
// newer version on the PDS defers the acceptance until its record arrives; a
// post the PDS no longer has is recorded deleted.
func TestFanout_AcceptanceBeforePostFetchesFromThePDS(t *testing.T) {
	newPDSService := func(t *testing.T, w *fanoutWorld, pds *fakePDS) *Service {
		server := httptest.NewServer(pds)
		t.Cleanup(server.Close)
		fetcher := NewPDSRecordFetcher(server.Client(),
			pdsResolver{endpoints: map[string]string{fanAuthorDID: server.URL}})
		return w.newService(t, func(o *Options) { o.Fetcher = fetcher })
	}
	wantGetRecord := pdsRequest{path: "/xrpc/com.atproto.repo.getRecord", query: url.Values{
		"repo":       {"did:plc:fanoutauthor000000000001"},
		"collection": {"social.coves.community.postv2"},
		"rkey":       {"3mfanpost0001"},
	}}
	wantSyncGetRecord := pdsRequest{path: "/xrpc/com.atproto.sync.getRecord", query: url.Values{
		"did":        {"did:plc:fanoutauthor000000000001"},
		"collection": {"social.coves.community.postv2"},
		"rkey":       {"3mfanpost0001"},
	}}

	t.Run("fetched, verified against the accepted cid and announced", func(t *testing.T) {
		w := newFanoutWorld(t)
		pds := newFakePDS(t, pdsServesAccepted)
		svc := newPDSService(t, w, pds)
		acceptedCID := pds.accepted.cid.String()

		accept(t, svc, "create", fanPostURI, acceptedCID)

		assert.Equal(t, []pdsRequest{wantGetRecord, wantSyncGetRecord}, pds.received())
		rows := groupAnnounces(t, w.db)
		assert.Equal(t, []string{"Create"}, innerKinds(rows))
		if len(rows) == 1 {
			assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, rows[0].Inboxes)
			assert.Equal(t, "fetched title", objectAt(t, rows[0].Payload, "object", "object")["name"])
		}
		state := announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Equal(t, "announced", state.State)
		assert.Equal(t, acceptedCID, state.LastAnnouncedCID)
	})

	t.Run("content that does not hash to the accepted cid announces nothing and is retried", func(t *testing.T) {
		w := newFanoutWorld(t)
		pds := newFakePDS(t, pdsServesTampered)
		svc := newPDSService(t, w, pds)
		acceptedCID := pds.accepted.cid.String()

		require.Error(t, acceptCommit(svc, "create", fanPostURI, acceptedCID),
			"a record block that does not hash to the accepted CID is a retryable failure")
		assert.Equal(t, []pdsRequest{wantGetRecord, wantSyncGetRecord}, pds.received())
		assert.Empty(t, groupAnnounces(t, w.db), "nothing is announced")
		assert.Nil(t, announceState(t, w.db, fanPostURI), "no state is written")

		pds.setMode(pdsServesAccepted)
		accept(t, svc, "create", fanPostURI, acceptedCID)
		rows := groupAnnounces(t, w.db)
		assert.Equal(t, []string{"Create"}, innerKinds(rows), "the retry announces")
		if len(rows) == 1 {
			assert.Equal(t, "fetched title", objectAt(t, rows[0].Payload, "object", "object")["name"])
		}
	})

	// The author edited the post before the acceptance was consumed: the
	// PDS answers the newer version, so the acceptance waits for its own
	// record instead of failing in line or reading the post as deleted.
	t.Run("a newer version on the PDS defers the acceptance until its record arrives", func(t *testing.T) {
		w := newFanoutWorld(t)
		pds := newFakePDS(t, pdsServesNewer)
		svc := newPDSService(t, w, pds)
		acceptedCID := pds.accepted.cid.String()

		require.NoError(t, acceptCommit(svc, "create", fanPostURI, acceptedCID),
			"a superseded record is a recorded deferral, not a retry")
		assert.Equal(t, []pdsRequest{wantGetRecord}, pds.received())
		assert.Empty(t, groupAnnounces(t, w.db), "nothing is announced")
		state := announceState(t, w.db, fanPostURI)
		require.NotNil(t, state, "the deferral is recorded")
		assert.Empty(t, state.State, "the post is neither announced nor deleted")
		assert.Equal(t, acceptedCID, state.DeferredAcceptedCID)

		// The author's record at the accepted CID is consumed.
		authorPost(t, svc, "create", fanPostRKey, acceptedCID, "fetched title")

		rows := groupAnnounces(t, w.db)
		assert.Equal(t, []string{"Create"}, innerKinds(rows), "the deferred acceptance is applied")
		if len(rows) == 1 {
			assert.Equal(t, "fetched title", objectAt(t, rows[0].Payload, "object", "object")["name"])
		}
		state = announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Equal(t, "announced", state.State)
		assert.Equal(t, acceptedCID, state.LastAnnouncedCID)
		assert.Empty(t, state.DeferredAcceptedCID)
	})

	t.Run("a later acceptance of the newer version supersedes a deferred one", func(t *testing.T) {
		w := newFanoutWorld(t)
		pds := newFakePDS(t, pdsServesNewer)
		svc := newPDSService(t, w, pds)
		newerCID := pds.newer.cid.String()

		accept(t, svc, "create", fanPostURI, pds.accepted.cid.String())
		authorPost(t, svc, "update", fanPostRKey, newerCID, "edited after the acceptance")
		assert.Empty(t, groupAnnounces(t, w.db), "a stored record at another CID applies no deferral")

		accept(t, svc, "update", fanPostURI, newerCID)

		rows := groupAnnounces(t, w.db)
		assert.Equal(t, []string{"Create"}, innerKinds(rows))
		if len(rows) == 1 {
			assert.Equal(t, "edited after the acceptance", objectAt(t, rows[0].Payload, "object", "object")["name"])
		}
		state := announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Equal(t, newerCID, state.LastAnnouncedCID)
		assert.Empty(t, state.DeferredAcceptedCID)
	})

	// The community removed the post while its acceptance waited: the
	// lagging author record must not re-apply the removed acceptance.
	t.Run("an acceptance delete cancels a deferred acceptance", func(t *testing.T) {
		w := newFanoutWorld(t)
		pds := newFakePDS(t, pdsServesNewer)
		svc := newPDSService(t, w, pds)
		acceptedCID := pds.accepted.cid.String()

		accept(t, svc, "create", fanPostURI, acceptedCID)
		state := announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		require.Equal(t, acceptedCID, state.DeferredAcceptedCID, "the acceptance is deferred")

		accept(t, svc, "delete", fanPostURI, "")
		state = announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Empty(t, state.DeferredAcceptedCID, "the acceptance delete cancels the deferral")

		authorPost(t, svc, "create", fanPostRKey, acceptedCID, "fetched title")
		assert.Empty(t, groupAnnounces(t, w.db), "the removed post is never announced")
		state = announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Empty(t, state.State, "the post stays unannounced")
	})

	// The community accepted the post back to what peers hold while an edit
	// waited: the lagging record of the superseded edit is not announced.
	t.Run("an acceptance that announces nothing supersedes a deferred one", func(t *testing.T) {
		w := newFanoutWorld(t)
		pds := newFakePDS(t, pdsServesNewer)
		svc := newPDSService(t, w, pds)
		editCID := pds.accepted.cid.String()

		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
		accept(t, svc, "create", fanPostURI, fanCIDA)
		require.Equal(t, []string{"Create"}, innerKinds(groupAnnounces(t, w.db)))

		accept(t, svc, "update", fanPostURI, editCID)
		state := announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		require.Equal(t, editCID, state.DeferredAcceptedCID, "the edit's acceptance is deferred")

		accept(t, svc, "update", fanPostURI, fanCIDA)
		state = announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Empty(t, state.DeferredAcceptedCID, "accepting back to the announced CID cancels the deferral")

		authorPost(t, svc, "update", fanPostRKey, editCID, "fetched title")
		assert.Equal(t, []string{"Create"}, innerKinds(groupAnnounces(t, w.db)),
			"the superseded edit is never announced")
		state = announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Equal(t, fanCIDA, state.LastAnnouncedCID)
		assert.Equal(t, fanCIDA, state.AcceptedCID)
	})

	t.Run("a post the PDS no longer has is recorded deleted", func(t *testing.T) {
		w := newFanoutWorld(t)
		pds := newFakePDS(t, pdsRecordNotFound)
		svc := newPDSService(t, w, pds)

		accept(t, svc, "create", fanPostURI, pds.accepted.cid.String())
		assert.Equal(t, []pdsRequest{wantGetRecord}, pds.received())
		assert.Empty(t, groupAnnounces(t, w.db))
		state := announceState(t, w.db, fanPostURI)
		require.NotNil(t, state, "the subject is recorded")
		assert.Equal(t, "deleted", state.State)
	})
}
