package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/config"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/personas"
	"tidepool/internal/testutil"
)

const (
	hostedCommunityDID = "did:plc:communitytech"
	hostedOwnerDID     = "did:plc:aliceowner"
	hostedInstanceDID  = "did:web:coves.social"
)

// startAppView is a minimal Coves AppView serving one public community hosted
// here (c-tech, owner alice) in the lexicon wire shapes. It counts requests
// and lets a test change the subscriber count.
type startAppView struct {
	server *httptest.Server

	mu              sync.Mutex
	subscriberCount int64
	requests        int
	// held, while not nil, holds every request until it is closed.
	held chan struct{}
}

// hold makes the AppView hold every request until the returned func runs.
func (f *startAppView) hold() (release func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	held := make(chan struct{})
	f.held = held
	var once sync.Once
	return func() { once.Do(func() { close(held) }) }
}

func newStartAppView(t *testing.T) *startAppView {
	t.Helper()
	f := &startAppView{subscriberCount: 3}
	f.server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.server.Close)
	return f
}

func (f *startAppView) setSubscriberCount(n int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subscriberCount = n
}

func (f *startAppView) requestCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests
}

func (f *startAppView) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	held := f.held
	f.mu.Unlock()
	if held != nil {
		select {
		case <-held:
		case <-r.Context().Done():
			return
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests++
	var out any
	switch r.URL.Path {
	case "/xrpc/social.coves.community.list":
		out = map[string]any{"communities": []map[string]any{{
			"did": hostedCommunityDID, "handle": "c-tech.coves.social", "name": "tech",
			"visibility": "public", "subscriberCount": f.subscriberCount,
		}}}
	case "/xrpc/social.coves.community.get":
		out = map[string]any{
			"did": hostedCommunityDID, "handle": "c-tech.coves.social", "name": "tech",
			"hostedBy": hostedInstanceDID, "visibility": "public", "createdAt": "2026-11-01T00:00:00Z",
			"subscriberCount": f.subscriberCount,
		}
	case "/xrpc/social.coves.community.getModerators":
		out = map[string]any{
			"community":  hostedCommunityDID,
			"owner":      map[string]any{"subject": hostedOwnerDID, "role": "owner", "createdAt": "2026-11-01T00:00:00Z"},
			"moderators": []map[string]any{},
		}
	default:
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

type startResolver map[string]string

// PDSEndpoint resolves no PDS: these tests read no ban records, so the
// start's ban loads fail and are logged.
func (r startResolver) PDSEndpoint(_ context.Context, did string) (string, error) {
	return "", fmt.Errorf("start resolver: no PDS for %s", did)
}

// handleOnlyResolver resolves handles and no PDS endpoints.
type handleOnlyResolver struct{ handles startResolver }

func (r handleOnlyResolver) ResolveDIDHandle(ctx context.Context, did string) (string, error) {
	return r.handles.ResolveDIDHandle(ctx, did)
}

// TestStartHostedCommunities_ResolverWithoutPDSFailsStart (chunk 07 S2):
// with the switch on, a resolver that cannot resolve a community repo's PDS
// (so no ban record could be listed) fails the start instead of silently
// leaving the ban mirror to the firehose.
func TestStartHostedCommunities_ResolverWithoutPDSFailsStart(t *testing.T) {
	database, opts := startPersonasFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := hostedConfig(newStartAppView(t), true)
	svc, err := startPersonas(ctx, cfg, opts, testLogger())
	require.NoError(t, err)
	_, err = startHostedCommunities(ctx, cfg, svc, database,
		handleOnlyResolver{startResolver{hostedOwnerDID: "alice.coves.social"}}, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "PDS")
}

func (r startResolver) ResolveDIDHandle(_ context.Context, did string) (string, error) {
	handle, ok := r[did]
	if !ok {
		return "", fmt.Errorf("start resolver: no handle for %s", did)
	}
	return handle, nil
}

// serveCovesOrigin drives the personas handler with Host coves.social.
func serveCovesOrigin(h http.Handler, target string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "https://coves.social"+target, nil)
	req.Host = "coves.social"
	req.Header.Set("Accept", ap.ContentTypeActivityJSON)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func hostedConfig(appView *startAppView, enabled bool) *config.Config {
	return &config.Config{
		NativeCommunityFederationEnabled:         enabled,
		CovesAppViewURL:                          appView.server.URL,
		CovesInstanceDID:                         hostedInstanceDID,
		AllowPrivateAddresses:                    true,
		HostedCommunitySubscriberRefreshInterval: 200 * time.Millisecond,
	}
}

func actorKind(t *testing.T, database *sql.DB, did string) string {
	t.Helper()
	var kind string
	err := database.QueryRowContext(t.Context(), `SELECT kind FROM ap_actors WHERE did = $1`, did).Scan(&kind)
	if err == sql.ErrNoRows {
		return ""
	}
	require.NoError(t, err)
	return kind
}

// startWith starts personas and hosted communities as main does and returns
// the personas service.
func startWith(t *testing.T, ctx context.Context, cfg *config.Config, opts personas.Options) *personas.Service {
	t.Helper()
	svc, err := startPersonas(ctx, cfg, opts, testLogger())
	require.NoError(t, err)
	_, err = startHostedCommunities(ctx, cfg, svc, opts.DB, startResolver{hostedOwnerDID: "alice.coves.social"}, testLogger())
	require.NoError(t, err)
	return svc
}

// TestStartHostedCommunities_Switch (I3): start reconciles hosted communities
// and runs the refresh loop only with the switch on; switched off, a Group
// minted earlier is not served and its name is left to the same-name Person.
func TestStartHostedCommunities_Switch(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, database *sql.DB, opts personas.Options, appView *startAppView)
	}{
		{
			name: "off",
			run: func(t *testing.T, database *sql.DB, opts personas.Options, appView *startAppView) {
				svc := startWith(t, t.Context(), hostedConfig(appView, false), opts)
				assert.Empty(t, actorKind(t, database, hostedCommunityDID), "no Group is minted")
				assert.Empty(t, actorKind(t, database, hostedOwnerDID), "no roster Person is minted")
				assert.Zero(t, appView.requestCount(), "the AppView is never asked")
				assert.Equal(t, http.StatusNotFound,
					serveCovesOrigin(svc, "/ap/actor/"+hostedCommunityDID).Code)
			},
		},
		{
			name: "on",
			run: func(t *testing.T, database *sql.DB, opts personas.Options, appView *startAppView) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				svc := startWith(t, ctx, hostedConfig(appView, true), opts)
				awaitGroupMinted(t, database)

				appView.setSubscriberCount(7)
				followersPath := "/ap/actor/" + hostedCommunityDID + "/followers"
				var last string
				ok := assert.Eventually(t, func() bool {
					rec := serveCovesOrigin(svc, followersPath)
					last = rec.Body.String()
					if rec.Code != http.StatusOK {
						return false
					}
					decoder := json.NewDecoder(rec.Body)
					decoder.UseNumber()
					var doc map[string]any
					if decoder.Decode(&doc) != nil {
						return false
					}
					return doc["totalItems"] == json.Number("7")
				}, 10*time.Second, 50*time.Millisecond, "the refresh loop serves the new count")
				if !ok {
					t.Logf("last followers response: %s", last)
				}
			},
		},
		{
			name: "off-after-on",
			run: func(t *testing.T, database *sql.DB, opts personas.Options, appView *startAppView) {
				onCtx, cancelOn := context.WithCancel(t.Context())
				startWith(t, onCtx, hostedConfig(appView, true), opts)
				awaitGroupMinted(t, database)
				cancelOn()

				svc := startWith(t, t.Context(), hostedConfig(appView, false), opts)
				for _, path := range []string{
					"/ap/actor/" + hostedCommunityDID,
					"/ap/actor/" + hostedCommunityDID + "/followers",
				} {
					assert.Equal(t, http.StatusNotFound, serveCovesOrigin(svc, path).Code, path)
				}

				person, err := svc.CreateActorForDID(t.Context(), "did:plc:techperson", "tech.coves.social")
				require.NoError(t, err)
				require.Equal(t, "tech", person.LocalPart)
				rec := serveCovesOrigin(svc, "/.well-known/webfinger?resource="+url.QueryEscape("acct:tech@coves.social"))
				require.Equal(t, http.StatusOK, rec.Code, "body=%s", rec.Body.String())
				var jrd ap.WebFingerResponse
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &jrd))
				personType := map[string]any{"https://www.w3.org/ns/activitystreams#type": "Person"}
				assert.Equal(t, []ap.WebFingerLink{
					{Rel: "self", Type: "application/activity+json", Href: "https://coves.social/ap/actor/did:plc:techperson", Properties: personType},
					{Rel: "self", Type: `application/ld+json; profile="https://www.w3.org/ns/activitystreams"`, Href: "https://coves.social/ap/actor/did:plc:techperson", Properties: personType},
				}, selfLinksOf(jrd), "only the Person answers while the switch is off")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database, opts := startPersonasFixture(t)
			testutil.TruncateIfExists(t, database, "hosted_communities", "hosted_community_roles")
			t.Cleanup(func() {
				for _, table := range []string{"hosted_community_roles", "hosted_communities"} {
					_, _ = database.ExecContext(context.Background(), `DELETE FROM `+table)
				}
			})
			tc.run(t, database, opts, newStartAppView(t))
		})
	}
}

// awaitGroupMinted waits for the start reconcile, which runs in the
// background, to mint the hosted community's Group.
func awaitGroupMinted(t *testing.T, database *sql.DB) {
	t.Helper()
	require.Eventually(t, func() bool { return actorKind(t, database, hostedCommunityDID) == "group" },
		10*time.Second, 20*time.Millisecond, "start mints the Group")
}

// TestStartHostedCommunities_ReconcileRunsInTheBackground (C1): the start
// reconcile is paced, so it may take minutes; start returns while it runs
// (the consumer and the HTTP server start without waiting for it), and the
// reconcile still mints the Group once the AppView answers.
func TestStartHostedCommunities_ReconcileRunsInTheBackground(t *testing.T) {
	database, opts := startPersonasFixture(t)
	testutil.TruncateIfExists(t, database, "hosted_communities", "hosted_community_roles")
	t.Cleanup(func() {
		for _, table := range []string{"hosted_community_roles", "hosted_communities"} {
			_, _ = database.ExecContext(context.Background(), `DELETE FROM `+table)
		}
	})
	appView := newStartAppView(t)
	release := appView.hold()
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := hostedConfig(appView, true)
	svc, err := startPersonas(ctx, cfg, opts, testLogger())
	require.NoError(t, err)
	returned := make(chan error, 1)
	go func() {
		_, err := startHostedCommunities(ctx, cfg, svc, opts.DB, startResolver{hostedOwnerDID: "alice.coves.social"}, testLogger())
		returned <- err
	}()
	select {
	case err := <-returned:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("start waited for the AppView instead of reconciling in the background")
	}
	assert.Empty(t, actorKind(t, database, hostedCommunityDID), "nothing is minted while the AppView holds")

	release()
	awaitGroupMinted(t, database)
}

func selfLinksOf(jrd ap.WebFingerResponse) []ap.WebFingerLink {
	var links []ap.WebFingerLink
	for _, link := range jrd.Links {
		if link.Rel == "self" {
			links = append(links, link)
		}
	}
	return links
}

// TestDispatcherOptions_CommunityRecordsFollowTheSwitch: the handoff
// main.go makes (hostedCommunityRecords into dispatcherOptions) gives the
// consumer's dispatcher the started reconciler as its community record
// handler with the switch on, and with it off a nil interface (not a typed
// nil) without building a resolver, so the records are skipped before the
// rev gate.
func TestDispatcherOptions_CommunityRecordsFollowTheSwitch(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			database, opts := startPersonasFixture(t)
			testutil.TruncateIfExists(t, database, "hosted_communities", "hosted_community_roles")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			cfg := hostedConfig(newStartAppView(t), enabled)
			svc, err := startPersonas(ctx, cfg, opts, testLogger())
			require.NoError(t, err)
			resolverBuilt := false
			newResolver := func() (hostedcommunities.HandleResolver, error) {
				resolverBuilt = true
				return startResolver{hostedOwnerDID: "alice.coves.social"}, nil
			}
			records, err := hostedCommunityRecords(ctx, cfg, svc, database, newResolver, testLogger())
			require.NoError(t, err)

			got := dispatcherOptions(cfg, database, records, dispatcherSeams{})
			if enabled {
				assert.True(t, resolverBuilt)
				reconciler, ok := got.CommunityRecords.(*hostedcommunities.Reconciler)
				require.True(t, ok, "the dispatcher hands community records to the reconciler, got %#v", got.CommunityRecords)
				require.NotNil(t, reconciler)
				// The handed-over reconciler is the started one: its start
				// reconcile mints the Group.
				awaitGroupMinted(t, database)
			} else {
				assert.False(t, resolverBuilt, "switched off no resolver is built")
				assert.True(t, got.CommunityRecords == nil, "switched off the handler is a nil interface, got %#v", got.CommunityRecords)
			}
		})
	}
}

// TestHoldGroupFollows_OnlyTheConsumerSwitchParksFollows (final review r8
// suggestion 7): the inbox parks hosted Groups' Follows only with
// CONSUMER_ENABLED=false, whatever the native community federation switch.
func TestHoldGroupFollows_OnlyTheConsumerSwitchParksFollows(t *testing.T) {
	for _, row := range []struct{ consumer, federation, hold bool }{
		{consumer: true, federation: true, hold: false},
		{consumer: true, federation: false, hold: false},
		{consumer: false, federation: true, hold: true},
		{consumer: false, federation: false, hold: true},
	} {
		cfg := &config.Config{ConsumerEnabled: row.consumer, NativeCommunityFederationEnabled: row.federation}
		assert.Equal(t, row.hold, holdGroupFollows(cfg),
			"consumer=%t federation=%t", row.consumer, row.federation)
	}
}
