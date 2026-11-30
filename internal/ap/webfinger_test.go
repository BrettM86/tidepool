package ap

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
)

func TestParseHandle(t *testing.T) {
	cases := []struct {
		in       string
		user     string
		host     string
		expectOK bool
	}{
		{"technology@lemmy.world", "technology", "lemmy.world", true},
		{"!technology@lemmy.world", "technology", "lemmy.world", true},
		{"@alice@lemmy.world", "alice", "lemmy.world", true},
		{"acct:alice@lemmy.world", "alice", "lemmy.world", true},
		{" alice@lemmy.world ", "alice", "lemmy.world", true},
		{"alice@127.0.0.1:8443", "alice", "127.0.0.1:8443", true},
		{"alice", "", "", false},
		{"@lemmy.world", "", "", false},
		{"alice@", "", "", false},
		{"alice@lemmy.world/evil", "", "", false},
		{"alice@lemmy@world", "", "", false},
		{"", "", "", false},
	}
	for _, tc := range cases {
		user, host, err := ParseHandle(tc.in)
		if !tc.expectOK {
			assert.Error(t, err, "handle %q must be rejected", tc.in)
			assert.True(t, errors.IsValidation(err), "handle %q error must be a validation error", tc.in)
			continue
		}
		require.NoError(t, err, "handle %q", tc.in)
		assert.Equal(t, tc.user, user, "handle %q", tc.in)
		assert.Equal(t, tc.host, host, "handle %q", tc.in)
	}
}

// webfingerTestServer runs a TLS test server (ResolveHandle always speaks
// https) and returns it plus a client trusting its certificate.
func webfingerTestServer(t *testing.T, handler http.Handler) (*httptest.Server, *Client, string) {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	host := strings.TrimPrefix(server.URL, "https://")

	httpClient := server.Client()
	client := NewClient(ClientOptions{
		UserAgent:             "tidepool-test/0",
		HTTPClient:            httpClient,
		AllowPrivateAddresses: true, // httptest server on 127.0.0.1
	})
	return server, client, host
}

func TestResolveHandle_Community(t *testing.T) {
	var sawResource string
	var host string
	_, client, h := webfingerTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/.well-known/webfinger", r.URL.Path)
		sawResource = r.URL.Query().Get("resource")
		w.Header().Set("Content-Type", "application/jrd+json")
		// Same shape as the live lemmy.world JRD, but self-hosted so the self
		// link's authority matches the queried WebFinger host (the interoperable
		// rule the host-confusion guard enforces).
		_, _ = fmt.Fprintf(w, `{"subject":"acct:technology@%s","links":[
			{"rel":"http://webfinger.net/rel/profile-page","type":"text/html","href":"https://%s/c/technology"},
			{"rel":"self","type":"application/activity+json","href":"https://%s/c/technology"}
		]}`, host, host, host)
	}))
	host = h

	actorURL, err := client.ResolveHandle(context.Background(), "!technology@"+host)
	require.NoError(t, err)
	assert.Equal(t, "https://"+host+"/c/technology", actorURL)
	assert.Equal(t, "acct:technology@"+host, sawResource,
		"the ! sigil must be stripped from the acct: resource")
}

// TestResolveHandle_RejectsCrossHostSelfLink covers the WebFinger host-confusion
// guard: instance A must not be able to hand back a self link pointing at
// instance B (claiming to speak for B's actors). The subject also does not
// match, so there is no legitimate override.
func TestResolveHandle_RejectsCrossHostSelfLink(t *testing.T) {
	_, client, host := webfingerTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// subject names a foreign account and the self href is on evil.example.
		_, _ = w.Write([]byte(`{"subject":"acct:alice@lemmy.world","links":[
			{"rel":"self","type":"application/activity+json","href":"https://evil.example/u/alice"}
		]}`))
	}))

	_, err := client.ResolveHandle(context.Background(), "alice@"+host)
	require.Error(t, err)
	assert.True(t, errors.IsNotFound(err),
		"a self link on a different authority than the queried host must be rejected")
}

// TestResolveHandle_AcceptsSubjectMatch: when the self href is cross-host but
// the JRD subject exactly matches the requested acct, the interoperable rule
// permits it (some redirect setups legitimately do this).
func TestResolveHandle_AcceptsSubjectMatch(t *testing.T) {
	var host string
	_, client, h := webfingerTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"subject":"acct:alice@%s","links":[
			{"rel":"self","type":"application/activity+json","href":"https://actors.example/u/alice"}
		]}`, host)
	}))
	host = h

	actorURL, err := client.ResolveHandle(context.Background(), "alice@"+host)
	require.NoError(t, err)
	assert.Equal(t, "https://actors.example/u/alice", actorURL,
		"an exact subject match authorizes a cross-host self link")
}

// TestResolveHandle_Forbidden: a 403 on WebFinger (Cloudflare, defederation)
// must be distinguishable from a genuinely missing account, not flattened to
// not-found (finding 9).
func TestResolveHandle_Forbidden(t *testing.T) {
	_, client, host := webfingerTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))

	_, err := client.ResolveHandle(context.Background(), "alice@"+host)
	require.Error(t, err)
	assert.False(t, errors.IsNotFound(err),
		"a 403 must NOT read as account-does-not-exist")
	var httpErr HTTPError
	require.ErrorAs(t, err, &httpErr, "the underlying status must be preserved")
	assert.Equal(t, http.StatusForbidden, httpErr.StatusCode)
}

func TestResolveHandle_NoSelfLink(t *testing.T) {
	_, client, host := webfingerTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"subject":"acct:x@y","links":[{"rel":"http://webfinger.net/rel/profile-page","type":"text/html","href":"https://x.example/@x"}]}`))
	}))

	_, err := client.ResolveHandle(context.Background(), "x@"+host)
	require.Error(t, err)
	assert.True(t, errors.IsNotFound(err))
}

func TestResolveHandle_UnknownAccount(t *testing.T) {
	_, client, host := webfingerTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))

	_, err := client.ResolveHandle(context.Background(), "ghost@"+host)
	require.Error(t, err)
	assert.True(t, errors.IsNotFound(err))
}

// TestResolveHandle_HTTPFallbackOnTransportFailure: with the guard relaxed
// (dev/e2e), an https leg that fails at the transport level falls back to
// http. The server is a PLAIN-http httptest server, so the https attempt
// dies in the TLS handshake — the handler is only ever reached by the http
// leg, mirroring the real debug-mode-Lemmy (no TLS listener) case.
func TestResolveHandle_HTTPFallbackOnTransportFailure(t *testing.T) {
	var hits atomic.Int32
	var host string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		require.Equal(t, "/.well-known/webfinger", r.URL.Path)
		_, _ = fmt.Fprintf(w, `{"subject":"acct:alice@%s","links":[
			{"rel":"self","type":"application/activity+json","href":"http://%s/u/alice"}
		]}`, host, host)
	}))
	t.Cleanup(server.Close)
	host = strings.TrimPrefix(server.URL, "http://")

	client := NewClient(ClientOptions{
		UserAgent:             "tidepool-test/0",
		MaxAttempts:           1,
		AllowPrivateAddresses: true,
	})

	actorURL, err := client.ResolveHandle(context.Background(), "alice@"+host)
	require.NoError(t, err, "the http fallback must rescue a transport-level https failure")
	assert.Equal(t, "http://"+host+"/u/alice", actorURL)
	assert.Equal(t, int32(1), hits.Load(),
		"exactly one request must reach the handler: the http leg (https dies in the TLS handshake)")
}

// TestResolveHandle_NoHTTPFallbackOnSemanticError: even with the guard
// relaxed, an https server that ANSWERED (404 missing account, 403
// Cloudflare/defederation) must not trigger the http fallback — those
// semantics are deliberately preserved.
func TestResolveHandle_NoHTTPFallbackOnSemanticError(t *testing.T) {
	cases := []struct {
		name   string
		status int
		check  func(t *testing.T, err error)
	}{
		{"404 stays not-found", http.StatusNotFound, func(t *testing.T, err error) {
			assert.True(t, errors.IsNotFound(err), "https 404 must surface as IsNotFound, got %v", err)
		}},
		{"403 stays HTTPError", http.StatusForbidden, func(t *testing.T, err error) {
			assert.False(t, errors.IsNotFound(err))
			var httpErr HTTPError
			require.ErrorAs(t, err, &httpErr, "the 403 must stay distinguishable")
			assert.Equal(t, http.StatusForbidden, httpErr.StatusCode)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			transport := &scriptedTransport{handler: func(req *http.Request) (*http.Response, error) {
				require.Equal(t, "https", req.URL.Scheme,
					"a semantic https answer must not trigger an http request")
				return scriptedResponse(tc.status, ""), nil
			}}
			client := NewClient(ClientOptions{
				UserAgent:             "tidepool-test/0",
				HTTPClient:            &http.Client{Transport: transport},
				MaxAttempts:           1,
				AllowPrivateAddresses: true, // fallback armed; it still must not fire
			})

			_, err := client.ResolveHandle(context.Background(), "alice@lemmy.test")
			require.Error(t, err)
			tc.check(t, err)
			seen := transport.seen()
			require.Len(t, seen, 1, "no second (http) request may be issued")
			assert.True(t, strings.HasPrefix(seen[0], "https://"), "request was %s", seen[0])
		})
	}
}

// TestResolveHandle_NoHTTPFallbackWhenGuardOn: production posture
// (AllowPrivateAddresses=false) never falls back to http, even for a
// transport-level https failure. Scripted transport: nothing is dialed.
func TestResolveHandle_NoHTTPFallbackWhenGuardOn(t *testing.T) {
	transport := &scriptedTransport{handler: func(req *http.Request) (*http.Response, error) {
		require.Equal(t, "https", req.URL.Scheme,
			"a guard-on client must never issue a plaintext webfinger request")
		return nil, fmt.Errorf("simulated TLS handshake failure")
	}}
	client := NewClient(ClientOptions{
		UserAgent:   "tidepool-test/0",
		HTTPClient:  &http.Client{Transport: transport},
		MaxAttempts: 1,
		// AllowPrivateAddresses deliberately false: guard on.
	})

	_, err := client.ResolveHandle(context.Background(), "alice@lemmy.test")
	require.Error(t, err)
	seen := transport.seen()
	require.Len(t, seen, 1, "the https failure must be terminal: no http fallback attempt")
	assert.True(t, strings.HasPrefix(seen[0], "https://"), "request was %s", seen[0])
}

// TestResolveHandle_FallbackFailureSurfacesBothLegs: when the http fallback
// itself fails with a non-404, neither leg's error may be discarded — the
// https transport failure is reported alongside the fallback's HTTPError
// (which stays errors.As-able).
func TestResolveHandle_FallbackFailureSurfacesBothLegs(t *testing.T) {
	transport := &scriptedTransport{handler: func(req *http.Request) (*http.Response, error) {
		if req.URL.Scheme == "https" {
			return nil, fmt.Errorf("simulated TLS handshake failure")
		}
		return scriptedResponse(http.StatusInternalServerError, ""), nil
	}}
	client := NewClient(ClientOptions{
		UserAgent:             "tidepool-test/0",
		HTTPClient:            &http.Client{Transport: transport},
		MaxAttempts:           1,
		AllowPrivateAddresses: true,
	})

	_, err := client.ResolveHandle(context.Background(), "alice@lemmy.test")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "http fallback")
	assert.Contains(t, err.Error(), "simulated TLS handshake failure",
		"the https leg's transport error must stay visible")
	var httpErr HTTPError
	require.ErrorAs(t, err, &httpErr, "the fallback's HTTPError must be wrapped, not discarded")
	assert.Equal(t, http.StatusInternalServerError, httpErr.StatusCode)
}

func TestResolveHandle_PrefersActivityJSONLink(t *testing.T) {
	var host string
	_, client, h := webfingerTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// Both self links are on the queried host; the AP-typed one wins.
		_, _ = fmt.Fprintf(w, `{"subject":"acct:x@%s","links":[
			{"rel":"self","type":"text/html","href":"https://%s/html"},
			{"rel":"self","type":"application/activity+json","href":"https://%s/ap"}
		]}`, host, host, host)
	}))
	host = h

	actorURL, err := client.ResolveHandle(context.Background(), "x@"+host)
	require.NoError(t, err)
	assert.Equal(t, "https://"+host+"/ap", actorURL)
}

func TestActorHandle(t *testing.T) {
	group := parseFixture(t, "group_lemmy_world.json")
	handle, err := ActorHandle(group)
	require.NoError(t, err)
	assert.Equal(t, "!technology@lemmy.world", handle, "groups get the Lemmy ! sigil")

	person := parseFixture(t, "person_lemmy_world.json")
	handle, err = ActorHandle(person)
	require.NoError(t, err)
	assert.Equal(t, "LeftLeaningFreedomFighters@lemmy.world", handle)

	_, err = ActorHandle(&Object{ID: "https://x.example/u/anon", Type: TypePerson})
	assert.True(t, errors.IsValidation(err), "actor without preferredUsername must fail")

	_, err = ActorHandle(nil)
	assert.True(t, errors.IsValidation(err))
}

func TestResolveActorHandle(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(loadFixture(t, "person_lemmy_world.json"))
	}))
	defer server.Close()

	client := NewClient(ClientOptions{UserAgent: "tidepool-test/0", AllowPrivateAddresses: true})
	handle, actor, err := client.ResolveActorHandle(context.Background(), server.URL+"/u/x")
	require.NoError(t, err)
	// The handle host comes from the actor's canonical id, not the URL we
	// fetched from.
	assert.Equal(t, "LeftLeaningFreedomFighters@lemmy.world", handle)
	assert.Equal(t, TypePerson, actor.Type)
}

// TestResolveHandle_TwoSelfLinks is row ap/webfinger_two_self_links. When a
// user and a magazine share a name, Mbin answers acct:tech@<host> with two
// rel=self application/activity+json links and no properties: the user's
// /u/tech first, then the magazine's /m/tech (mbin
// src/EventSubscriber/ActivityPub/UserWebFingerProfileSubscriber.php:51-52,68-69,
// GroupWebFingerProfileSubscriber.php:48-49; both subscribers run at
// priority 999). A "!" lookup asks for the community, so it must land on the
// candidate whose actor document is a Group; a lookup without "!" keeps the
// first self link.
func TestResolveHandle_TwoSelfLinks(t *testing.T) {
	var host string
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/webfinger", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/jrd+json")
		_, _ = fmt.Fprintf(w, `{"subject":"acct:tech@%s","links":[
			{"rel":"self","type":"application/activity+json","href":"https://%s/u/tech"},
			{"rel":"self","type":"application/activity+json","href":"https://%s/m/tech"}
		]}`, host, host, host)
	})
	serveActor := func(path, actorType string) {
		mux.HandleFunc(path, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", ContentTypeActivityJSON)
			_, _ = fmt.Fprintf(w, `{"@context":"https://www.w3.org/ns/activitystreams",
				"id":"https://%s%s","type":%q,"preferredUsername":"tech",
				"inbox":"https://%s%s/inbox","outbox":"https://%s%s/outbox"}`,
				host, path, actorType, host, path, host, path)
		})
	}
	serveActor("/u/tech", TypePerson)
	serveActor("/m/tech", TypeGroup)
	_, client, h := webfingerTestServer(t, mux)
	host = h

	cases := []struct {
		name   string
		handle string
		want   string
	}{
		{"community lookup picks the Group", "!tech@" + host, "https://" + host + "/m/tech"},
		{"plain lookup keeps the first self link", "tech@" + host, "https://" + host + "/u/tech"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			actorURL, err := client.ResolveHandle(context.Background(), tc.handle)
			require.NoError(t, err)
			assert.Equal(t, tc.want, actorURL)
		})
	}
}

// TestResolveHandle_TwoSelfLinks_CandidateFails covers a "!" lookup whose
// Mbin JRD lists the same-name user before the magazine. A deleted user
// answers 410 with a Tombstone and an unapproved user answers 404 while still
// appearing in WebFinger (mbin UserController); neither may sink the lookup
// of a healthy /m/tech Group. When no candidate is a Group, the first self
// link wins, as for a handle without "!".
func TestResolveHandle_TwoSelfLinks_CandidateFails(t *testing.T) {
	type route struct {
		status int
		body   string // %[1]s is the host, %[2]s the path
	}
	actorBody := func(actorType string) string {
		return `{"@context":"https://www.w3.org/ns/activitystreams",
			"id":"https://%[1]s%[2]s","type":"` + actorType + `","preferredUsername":"tech",
			"inbox":"https://%[1]s%[2]s/inbox","outbox":"https://%[1]s%[2]s/outbox"}`
	}
	tombstone := `{"@context":"https://www.w3.org/ns/activitystreams",
		"id":"https://%[1]s%[2]s","type":"Tombstone"}`

	cases := []struct {
		name     string
		user     route
		magazine route
		wantPath string
	}{
		{"deleted user 410 Tombstone then Group",
			route{http.StatusGone, tombstone}, route{http.StatusOK, actorBody(TypeGroup)}, "/m/tech"},
		{"unapproved user 404 then Group",
			route{http.StatusNotFound, `{"error":"not found"}`}, route{http.StatusOK, actorBody(TypeGroup)}, "/m/tech"},
		{"no Group keeps the first self link",
			route{http.StatusOK, actorBody(TypePerson)}, route{http.StatusOK, actorBody(TypePerson)}, "/u/tech"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var host string
			mux := http.NewServeMux()
			mux.HandleFunc("/.well-known/webfinger", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/jrd+json")
				_, _ = fmt.Fprintf(w, `{"subject":"acct:tech@%s","links":[
					{"rel":"self","type":"application/activity+json","href":"https://%s/u/tech"},
					{"rel":"self","type":"application/activity+json","href":"https://%s/m/tech"}
				]}`, host, host, host)
			})
			serve := func(path string, r route) {
				mux.HandleFunc(path, func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", ContentTypeActivityJSON)
					w.WriteHeader(r.status)
					_, _ = fmt.Fprintf(w, r.body, host, path)
				})
			}
			serve("/u/tech", tc.user)
			serve("/m/tech", tc.magazine)
			_, client, h := webfingerTestServer(t, mux)
			host = h

			actorURL, err := client.ResolveHandle(context.Background(), "!tech@"+host)
			require.NoError(t, err)
			assert.Equal(t, "https://"+host+tc.wantPath, actorURL)
		})
	}
}
