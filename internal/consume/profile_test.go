package consume

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Task 14 cycles F3/F4: the profile cache and the #identity handler.
//
// Neither enqueues anything. Lemmy has no Update{Person} handler — verified
// against 0.19.20 and 1.0 main, it 400s — so an outbound profile activity
// would be a guaranteed-failed delivery. Peers refresh on their own schedule.

func TestFetchProfile(t *testing.T) {
	const uri = "at://" + dispatchNativeDID + "/social.coves.actor.profile/self"
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		wantError bool
	}{
		{"no avatar", 200, `{"uri":"` + uri + `","value":{"$type":"social.coves.actor.profile"}}`, false},
		{"absent", 400, `{"error":"RecordNotFound"}`, false},
		{"absent InvalidRequest", 400, `{"error":"InvalidRequest","message":"Could not locate record"}`, false},
		{"unrelated InvalidRequest", 400, `{"error":"InvalidRequest","message":"Invalid repo DID"}`, true},
		{"absent 404", 404, `{"error":"RecordNotFound"}`, false},
		{"unrelated 404", 404, `{"error":"NotFound"}`, true},
		{"outage", 503, `{"error":"RecordNotFound"}`, true},
		{"malformed", 200, `{`, true},
		{"other record", 200, `{"uri":"` + uri + `2","value":{}}`, true},
		{"missing value", 200, `{"uri":"` + uri + `"}`, true},
		{"wrong type", 200, `{"uri":"` + uri + `","value":{"$type":"app.bsky.actor.profile"}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			server := httptest.NewServer(mux)
			defer server.Close()
			mux.HandleFunc("/"+dispatchNativeDID, func(w http.ResponseWriter, r *http.Request) {
				_, _ = fmt.Fprintf(w, `{"service":[{"id":"#atproto_pds","type":"AtprotoPersonalDataServer","serviceEndpoint":%q}]}`, server.URL+"/pds")
			})
			mux.HandleFunc("/pds/xrpc/com.atproto.repo.getRecord", func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, dispatchNativeDID, r.URL.Query().Get("repo"))
				assert.Equal(t, CollectionProfile, r.URL.Query().Get("collection"))
				assert.Equal(t, "self", r.URL.Query().Get("rkey"))
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			resolver, err := NewHandleResolver(ResolverOptions{PLCDirectoryURL: server.URL, HTTPClient: server.Client(), AllowInsecureStatusEndpoint: true})
			require.NoError(t, err)
			record, err := resolver.FetchProfile(t.Context(), dispatchNativeDID)
			if tc.wantError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			if tc.status == 200 {
				assert.Equal(t, CollectionProfile, record["$type"])
			} else {
				assert.Nil(t, record)
			}
		})
	}
}

func TestIsAggregator(t *testing.T) {
	const collection = "social.coves.aggregator.service"
	const uri = "at://" + dispatchNativeDID + "/" + collection + "/self"
	declaration := func(did string) string {
		return fmt.Sprintf(`{"$type":%q,"did":%q,"displayName":"News Bot","createdAt":"2026-08-12T10:00:00.000Z"}`, collection, did)
	}
	for _, tc := range []struct {
		name           string
		status         int
		body           string
		wantAggregator bool
		wantError      bool
	}{
		{name: "declared", status: 200, body: `{"uri":"` + uri + `","value":` + declaration(dispatchNativeDID) + `}`, wantAggregator: true},
		{name: "absent", status: 400, body: `{"error":"RecordNotFound"}`},
		{name: "absent InvalidRequest", status: 400, body: `{"error":"InvalidRequest","message":"Could not locate record"}`},
		{name: "unrelated InvalidRequest", status: 400, body: `{"error":"InvalidRequest","message":"Invalid repo DID"}`, wantError: true},
		{name: "absent 404", status: 404, body: `{"error":"RecordNotFound"}`},
		{name: "mismatched DID", status: 200, body: `{"uri":"` + uri + `","value":` + declaration("did:plc:44ybard66vv44zksje25o7dz") + `}`, wantError: true},
		{name: "unrelated 404", status: 404, body: `{"error":"NotFound"}`, wantError: true},
		{name: "outage", status: 503, body: `{"error":"RecordNotFound"}`, wantError: true},
		{name: "malformed", status: 200, body: `{`, wantError: true},
		{name: "other record", status: 200, body: `{"uri":"` + uri + `2","value":` + declaration(dispatchNativeDID) + `}`, wantError: true},
		{name: "missing value", status: 200, body: `{"uri":"` + uri + `"}`, wantError: true},
		{name: "wrong type", status: 200, body: `{"uri":"` + uri + `","value":{"$type":"social.coves.actor.profile","did":"` + dispatchNativeDID + `"}}`, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			server := httptest.NewServer(mux)
			defer server.Close()
			mux.HandleFunc("/"+dispatchNativeDID, func(w http.ResponseWriter, r *http.Request) {
				_, _ = fmt.Fprintf(w, `{"service":[{"id":"#atproto_pds","type":"AtprotoPersonalDataServer","serviceEndpoint":%q}]}`, server.URL+"/pds")
			})
			calls := 0
			mux.HandleFunc("/pds/xrpc/com.atproto.repo.getRecord", func(w http.ResponseWriter, r *http.Request) {
				calls++
				assert.Equal(t, dispatchNativeDID, r.URL.Query().Get("repo"))
				assert.Equal(t, collection, r.URL.Query().Get("collection"))
				assert.Equal(t, "self", r.URL.Query().Get("rkey"))
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			resolver, err := NewHandleResolver(ResolverOptions{PLCDirectoryURL: server.URL, HTTPClient: server.Client(), AllowInsecureStatusEndpoint: true})
			require.NoError(t, err)
			aggregator, err := resolver.IsAggregator(t.Context(), dispatchNativeDID)
			assert.Equal(t, 1, calls, "read the declaration from the DID's resolved PDS")
			if tc.wantError {
				require.Error(t, err)
				assert.False(t, aggregator)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantAggregator, aggregator)
		})
	}
}

func profileFrame(did, rev, operation string, fields string) []byte {
	record := ""
	if operation != "delete" {
		record = fmt.Sprintf(`,"cid":"bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4",`+
			`"record":{"$type":"social.coves.actor.profile"%s}`, fields)
	}
	return []byte(fmt.Sprintf(
		`{"did":%q,"time_us":7100,"kind":"commit","commit":{"rev":%q,"operation":%q,`+
			`"collection":"social.coves.actor.profile","rkey":"self"%s}}`,
		did, rev, operation, record))
}

func profileCache(t *testing.T, database *sql.DB, did string) (displayName, summary, avatarURL string) {
	t.Helper()
	require.NoError(t, database.QueryRowContext(context.Background(),
		`SELECT display_name, summary, avatar_url FROM ap_actors WHERE did = $1`, did).
		Scan(&displayName, &summary, &avatarURL))
	return displayName, summary, avatarURL
}

// ---------------------------------------------------------------------------
// F3 — actor.profile
// ---------------------------------------------------------------------------

func TestProfileHandler_RefreshesTheCache(t *testing.T) {
	database := dispatchTestDB(t)
	seedAPActor(t, database, dispatchNativeDID, "alice")
	fixture := newDispatchFixture(t, database)

	// displayName and description are the lexicon's names; description maps to
	// ap_actors.summary, which is the AP vocabulary for the same thing.
	require.NoError(t, fixture.handle(t, profileFrame(dispatchNativeDID, dispatchRev, "create",
		`,"displayName":"Alice Anderson","description":"posts about boats"`)))

	displayName, summary, _ := profileCache(t, database, dispatchNativeDID)
	assert.Equal(t, "Alice Anderson", displayName)
	assert.Equal(t, "posts about boats", summary,
		"the lexicon's description IS the AP summary")

	assert.Empty(t, fixture.enqueuer.Calls(),
		"NO outbound activity: Lemmy has no Update{Person} handler, so an enqueue here "+
			"would be a guaranteed 400")
}

func TestProfileHandler_UpdateOverwritesAndOmissionsClear(t *testing.T) {
	database := dispatchTestDB(t)
	seedAPActor(t, database, dispatchNativeDID, "alice")
	fixture := newDispatchFixture(t, database)

	require.NoError(t, fixture.handle(t, profileFrame(dispatchNativeDID, dispatchRev, "create",
		`,"displayName":"Alice Anderson","description":"posts about boats"`)))

	// A record is a whole document: the user removed their bio.
	require.NoError(t, fixture.handle(t, profileFrame(dispatchNativeDID, dispatchRevHigher, "update",
		`,"displayName":"Alice A."`)))

	displayName, summary, _ := profileCache(t, database, dispatchNativeDID)
	assert.Equal(t, "Alice A.", displayName)
	assert.Empty(t, summary,
		"an omitted field means the user REMOVED it — the record is the whole profile, "+
			"not a patch, so a merge would keep a bio the user deleted")
}

func TestProfileHandler_AvatarUsesMediaProxy(t *testing.T) {
	database := dispatchTestDB(t)
	seedAPActor(t, database, dispatchNativeDID, "alice")
	fixture := newDispatchFixture(t, database, func(opts *Options) { opts.MediaBaseURL = "https://img.example" })

	const cid = "bafkreihak3l6grklnl53pnqjtrwfph7wyojvrsaazb7nmptucuhobephqy"
	require.NoError(t, fixture.handle(t, profileFrame(dispatchNativeDID, dispatchRev, "create",
		`,"displayName":"Alice","avatar":{"$type":"blob",`+
			`"ref":{"$link":"`+cid+`"},"mimeType":"image/png","size":1234}`)))

	displayName, _, avatarURL := profileCache(t, database, dispatchNativeDID)
	assert.Equal(t, "Alice", displayName)
	assert.Equal(t, "https://img.example/img/avatar/plain/"+dispatchNativeDID+"/"+cid, avatarURL)

	other := parseFrame(t, profileFrame(dispatchNativeDID, dispatchRevHigher, "delete", ""))
	other.Commit.RKey = "other"
	require.NoError(t, fixture.dispatcher.HandleEvent(t.Context(), other))
	_, _, unchanged := profileCache(t, database, dispatchNativeDID)
	assert.Equal(t, avatarURL, unchanged, "only the self record controls the avatar")

	require.NoError(t, fixture.handle(t, profileFrame(dispatchNativeDID, dispatchRevHigher, "delete", "")))
	_, _, removed := profileCache(t, database, dispatchNativeDID)
	assert.Empty(t, removed)
}

func TestProfileHandler_DeleteClearsTheCache(t *testing.T) {
	database := dispatchTestDB(t)
	seedAPActor(t, database, dispatchNativeDID, "alice")
	fixture := newDispatchFixture(t, database)

	require.NoError(t, fixture.handle(t, profileFrame(dispatchNativeDID, dispatchRev, "create",
		`,"displayName":"Alice Anderson","description":"posts about boats"`)))

	require.NoError(t, fixture.handle(t,
		profileFrame(dispatchNativeDID, dispatchRevHigher, "delete", "")))

	displayName, summary, avatarURL := profileCache(t, database, dispatchNativeDID)
	assert.Empty(t, displayName, "deleting the profile record clears the cache")
	assert.Empty(t, summary)
	assert.Empty(t, avatarURL)

	var localPart string
	require.NoError(t, database.QueryRowContext(context.Background(),
		`SELECT local_part FROM ap_actors WHERE did = $1`, dispatchNativeDID).Scan(&localPart))
	assert.Equal(t, "alice", localPart,
		"the ACTOR survives: a deleted profile record is not a deleted identity, and "+
			"the local part is frozen regardless")
}

func TestProfileHandler_ActorlessDIDIsSkipped(t *testing.T) {
	database := dispatchTestDB(t)
	fixture := newDispatchFixture(t, database)

	require.NoError(t, fixture.handle(t, profileFrame(dispatchNativeDID, dispatchRev, "create",
		`,"displayName":"Nobody"`)),
		"a profile edit by a DID with no actor is a no-op, not an error")

	assert.Zero(t, countRows(t, database, "ap_actors"),
		"editing a profile is not a FEDERATING interaction, so it must not mint: "+
			"otherwise every Coves user who ever set a display name would get an AP "+
			"identity they never asked for")
	assert.Empty(t, fixture.minter.Handles())
	assert.Empty(t, fixture.resolver.Calls(),
		"and no handle is resolved for an actor that is not going to exist")
}

// ---------------------------------------------------------------------------
// F4 — #identity
// ---------------------------------------------------------------------------

func TestIdentityHandler_UsesTheReResolvedHandleNotTheEventsOwn(t *testing.T) {
	database := dispatchTestDB(t)
	seedAPActor(t, database, dispatchNativeDID, "alice")
	fixture := newDispatchFixture(t, database)

	// The event says one thing; current DID resolution says another. Identity
	// events can be stale or replayed, so the event's handle is a hint about
	// WHICH DID to re-check, never an answer about what its handle is.
	fixture.resolver.handle = "carol.coves.social"
	require.NoError(t, fixture.handle(t, identityFrameFor(dispatchNativeDID, "bob.coves.social")))

	assert.Equal(t, []string{dispatchNativeDID}, fixture.resolver.Calls(),
		"the handle is re-resolved and re-verified rather than taken from the frame")

	displayName, _, _ := profileCache(t, database, dispatchNativeDID)
	assert.Equal(t, "carol.coves.social", displayName,
		"the VERIFIED handle is cached, not the one the event carried")

	var localPart string
	require.NoError(t, database.QueryRowContext(context.Background(),
		`SELECT local_part FROM ap_actors WHERE did = $1`, dispatchNativeDID).Scan(&localPart))
	assert.Equal(t, "alice", localPart,
		"and the local part is untouched: it was frozen at creation, and re-deriving it "+
			"would strand every federated mention of the old name")

	assert.Empty(t, fixture.enqueuer.Calls(),
		"a rename enqueues nothing; peers pick it up on their own refetch")
}

func TestIdentityHandler_ActorlessDIDResolvesNothing(t *testing.T) {
	database := dispatchTestDB(t)
	fixture := newDispatchFixture(t, database)

	require.NoError(t, fixture.handle(t, identityFrameFor(dispatchNativeDID, "bob.coves.social")),
		"a rename by a DID with no actor is a no-op")

	assert.Empty(t, fixture.resolver.Calls(),
		"the actor check comes FIRST: resolving would spend two network round-trips "+
			"(PLC + well-known) to update a cache that does not exist. Every Coves user "+
			"who renames emits one of these")
	assert.Zero(t, countRows(t, database, "ap_actors"), "and no eager mint")
}

// identityFrameSplitDID is an #identity frame whose NESTED payload names a
// different DID than the envelope — the exact disagreement handleAccount
// rejects as permanent.
func identityFrameSplitDID(envelopeDID, innerDID, handle string) []byte {
	return []byte(fmt.Sprintf(
		`{"did":%q,"time_us":6600,"kind":"identity",`+
			`"identity":{"did":%q,"handle":%q,"seq":10,"time":"2026-08-12T10:00:00.000Z"}}`,
		envelopeDID, innerDID, handle))
}

// identityFrameNoInnerDID omits identity.did entirely. Jetstream always fills
// it, but the DLQ stores raw frames and a redriven or hand-repaired one can be
// thinner than the wire shape.
func identityFrameNoInnerDID(envelopeDID, handle string) []byte {
	return []byte(fmt.Sprintf(
		`{"did":%q,"time_us":6600,"kind":"identity",`+
			`"identity":{"handle":%q,"seq":10,"time":"2026-08-12T10:00:00.000Z"}}`,
		envelopeDID, handle))
}

// Chunk 3 finding 5: handleIdentity trusted the NESTED payload's DID over the
// envelope's and never compared them, while its sibling handleAccount rejects
// exactly that disagreement. A crafted frame could therefore name any DID it
// liked and spend this bridge's PLC and well-known round-trips on it.
func TestIdentityHandler_InnerDIDDisagreeingWithTheEnvelopeIsPermanent(t *testing.T) {
	database := dispatchTestDB(t)
	const victimDID = "did:plc:44ybard66vv44zksje25o7dz"
	seedAPActor(t, database, victimDID, "victim")
	fixture := newDispatchFixture(t, database)

	err := fixture.handle(t, identityFrameSplitDID(dispatchNativeDID, victimDID, "attacker.example"))

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPermanentEvent,
		"a frame ABOUT DID A that carries DID B is malformed or hostile, and no retry "+
			"makes the two agree — the same ruling handleAccount already makes, for the "+
			"same reason: acting on the inner one lets a frame about A mutate B")

	assert.Empty(t, fixture.resolver.Calls(),
		"and it is refused BEFORE the resolver runs: a crafted frame must not be able "+
			"to point this bridge's PLC and well-known lookups at any DID it names")

	displayName, _, _ := profileCache(t, database, victimDID)
	assert.Empty(t, displayName, "no state is touched for the DID the payload named")
}

func TestIdentityHandler_EmptyInnerDIDFallsBackToTheEnvelope(t *testing.T) {
	database := dispatchTestDB(t)
	seedAPActor(t, database, dispatchNativeDID, "alice")
	fixture := newDispatchFixture(t, database)
	fixture.resolver.handle = "alice2.coves.social"

	require.NoError(t, fixture.handle(t,
		identityFrameNoInnerDID(dispatchNativeDID, "alice2.coves.social")),
		"an ABSENT inner DID is not a disagreement: the envelope answers for the frame")

	displayName, _, _ := profileCache(t, database, dispatchNativeDID)
	assert.Equal(t, "alice2.coves.social", displayName)
}

func TestIdentityHandler_ResolverFailureLeavesTheCacheAlone(t *testing.T) {
	database := dispatchTestDB(t)
	seedAPActor(t, database, dispatchNativeDID, "alice")
	fixture := newDispatchFixture(t, database)

	require.NoError(t, fixture.handle(t, profileFrame(dispatchNativeDID, dispatchRev, "create",
		`,"displayName":"Alice Anderson"`)))

	fixture.resolver.err = fmt.Errorf("plc directory unreachable")
	err := fixture.handle(t, identityFrameFor(dispatchNativeDID, "bob.coves.social"))

	require.Error(t, err, "an unverifiable rename fails the event so it can be retried")
	assert.NotErrorIs(t, err, ErrPermanentEvent, "a directory outage is transient")

	displayName, _, _ := profileCache(t, database, dispatchNativeDID)
	assert.Equal(t, "Alice Anderson", displayName,
		"the cache keeps the last VERIFIED value rather than being cleared or filled "+
			"with the unverified handle from the frame")
}
