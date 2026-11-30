package nodeinfo_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/nodeinfo"
)

const (
	testUserAgent = "tidepool-test/1.0 (+https://tidepool.test)"
	testHost      = "instance.test"

	rel20 = "http://nodeinfo.diaspora.software/ns/schema/2.0"
	rel21 = "http://nodeinfo.diaspora.software/ns/schema/2.1"
	rel10 = "http://nodeinfo.diaspora.software/ns/schema/1.0"
)

// oversizePadding is far above any sane per-document cap (the design names
// 1 MiB) while keeping the fixture cheap to serve.
var oversizePadding = strings.Repeat("p", 8<<20)

// originalSchemeHeader carries the scheme a request was made with across
// rewriteTransport's rewrite to plain HTTP, so the fixture can record it.
const originalSchemeHeader = "X-Test-Original-Scheme"

// rewriteTransport routes every request, whatever its host, to the local
// fixture server over plain HTTP, keeping the original host in r.Host and
// the original scheme in originalSchemeHeader. Its base is the round tripper
// that actually dials, so a guarded client keeps its dial-time egress guard
// underneath the rewrite.
type rewriteTransport struct {
	base   http.RoundTripper
	target string
}

func (rt rewriteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Host = req.URL.Host
	clone.Header.Set(originalSchemeHeader, req.URL.Scheme)
	clone.URL.Scheme = "http"
	clone.URL.Host = rt.target
	return rt.base.RoundTrip(clone)
}

// seenRequest is one request the fixture server received.
type seenRequest struct {
	Scheme    string
	Host      string
	Path      string
	UserAgent string
}

// fixtureDocument is one response the fixture instance serves at a path.
type fixtureDocument struct {
	status int // 0 = 200
	body   string
}

// fixtureInstance is a local httptest stand-in for a fediverse instance. It
// serves fixed documents by path and records every request it receives,
// including ones for paths it has no document for (answered 404).
type fixtureInstance struct {
	server *httptest.Server
	mu     sync.Mutex
	seen   []seenRequest
}

func newFixtureInstance(t *testing.T, docs map[string]fixtureDocument) *fixtureInstance {
	t.Helper()
	f := &fixtureInstance{}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.seen = append(f.seen, seenRequest{Scheme: r.Header.Get(originalSchemeHeader), Host: r.Host, Path: r.URL.Path, UserAgent: r.UserAgent()})
		f.mu.Unlock()
		doc, ok := docs[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if doc.status != 0 {
			w.WriteHeader(doc.status)
		}
		_, _ = w.Write([]byte(doc.body))
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fixtureInstance) requests() []seenRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]seenRequest{}, f.seen...)
}

func (f *fixtureInstance) addr() string { return f.server.Listener.Addr().String() }

// testClient is an unguarded client that can only reach the fixture server.
func (f *fixtureInstance) testClient() *http.Client {
	return &http.Client{
		Timeout:   10 * time.Second,
		Transport: rewriteTransport{base: &http.Transport{}, target: f.addr()},
	}
}

// wellKnown renders a /.well-known/nodeinfo listing with the given
// (rel, href) pairs in order.
func wellKnown(links ...[2]string) string {
	var b strings.Builder
	b.WriteString(`{"links":[`)
	for i, l := range links {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(`{"rel":"` + l[0] + `","href":"` + l[1] + `"}`)
	}
	b.WriteString(`]}`)
	return b.String()
}

// nodeinfoDoc renders a nodeinfo document whose software.name is the raw
// JSON value given (already quoted, or omitted when empty).
func nodeinfoDoc(version, rawName string) string {
	software := `{"version":"0.19.5"}`
	if rawName != "" {
		software = `{"name":` + rawName + `,"version":"0.19.5"}`
	}
	return `{"version":"` + version + `","software":` + software +
		`,"protocols":["activitypub"],"usage":{"users":{}},"openRegistrations":true}`
}

func TestFetcherSoftwareName(t *testing.T) {
	link20 := [2]string{rel20, "https://" + testHost + "/nodeinfo/2.0"}
	link10 := [2]string{rel10, "https://" + testHost + "/nodeinfo/1.0"}
	wellKnownPath := "/.well-known/nodeinfo"
	// request is one request the fixture should see from the fetcher.
	request := func(scheme, path string) seenRequest {
		return seenRequest{Scheme: scheme, Host: testHost, Path: path, UserAgent: testUserAgent}
	}

	tests := []struct {
		name string
		// scheme is the instance's scheme passed to the fetcher ("" = https).
		scheme string
		docs   map[string]fixtureDocument
		// want is the expected software name; "" means no value and an error.
		want string
		// wantRequests, when set, are exactly the requests the fixture must
		// see. Unset on a success row means the https well-known request
		// then the https 2.0 document request.
		wantRequests []seenRequest
	}{
		{
			name: "2.0 link, Lemmy is lowercased",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"Lemmy"`)},
			},
			want: "lemmy",
		},
		{
			name: "padded PieFed is trimmed and lowercased",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"  PieFed "`)},
			},
			want: "piefed",
		},
		{
			name: "64-byte ASCII name accepted verbatim",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"`+strings.Repeat("x", 64)+`"`)},
			},
			want: strings.Repeat("x", 64),
		},
		{
			name: "1.0 link listed before 2.0 link follows 2.0",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link10, link20)},
				"/nodeinfo/1.0": {body: nodeinfoDoc("1.0", `"wrong"`)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"Lemmy"`)},
			},
			want: "lemmy",
		},
		{
			name:   "http instance follows an http link",
			scheme: "http",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown([2]string{rel20, "http://" + testHost + "/nodeinfo/2.0"})},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"Lemmy"`)},
			},
			want:         "lemmy",
			wantRequests: []seenRequest{request("http", wellKnownPath), request("http", "/nodeinfo/2.0")},
		},
		{
			name:   "http instance follows an https link",
			scheme: "http",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"Lemmy"`)},
			},
			want:         "lemmy",
			wantRequests: []seenRequest{request("http", wellKnownPath), request("https", "/nodeinfo/2.0")},
		},
		{
			name: "https instance refuses an http link (downgrade)",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown([2]string{rel20, "http://" + testHost + "/nodeinfo/2.0"})},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"Lemmy"`)},
			},
			wantRequests: []seenRequest{request("https", wellKnownPath)},
		},
		{
			name: "scheme-relative link refused",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown([2]string{rel20, "//" + testHost + "/nodeinfo/2.0"})},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"Lemmy"`)},
			},
			wantRequests: []seenRequest{request("https", wellKnownPath)},
		},
		{
			name:   "unsupported instance scheme makes no request",
			scheme: "ftp",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"Lemmy"`)},
			},
			wantRequests: []seenRequest{},
		},
		{
			name: "well-known 404",
			docs: map[string]fixtureDocument{
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"Lemmy"`)},
			},
		},
		{
			name: "well-known malformed JSON",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: `{"links":[{"rel":"` + rel20 + `","href":"https://` + testHost + `/nodeinfo/2.0"`},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"Lemmy"`)},
			},
		},
		{
			name: "well-known lists only a 1.0 link",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link10)},
				"/nodeinfo/1.0": {body: nodeinfoDoc("1.0", `"wrong"`)},
			},
		},
		{
			name: "linked document 500",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {status: http.StatusInternalServerError, body: nodeinfoDoc("2.0", `"Lemmy"`)},
			},
		},
		{
			name: "linked document without software.name",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", "")},
			},
		},
		{
			name: "empty name",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `""`)},
			},
		},
		{
			name: "whitespace-only name",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"   \t "`)},
			},
		},
		{
			name: "65-byte ASCII name",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"`+strings.Repeat("x", 65)+`"`)},
			},
		},
		{
			// 33 characters, 66 UTF-8 bytes.
			name: "multibyte name under 64 characters but over 64 bytes",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"`+strings.Repeat("é", 33)+`"`)},
			},
		},
		{
			name: "name with a control character",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"lem\u0007my"`)},
			},
		},
		{
			name: "linked document larger than the size cap",
			docs: map[string]fixtureDocument{
				wellKnownPath: {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: `{"version":"2.0","software":{"name":"Lemmy","version":"0.19.5"},` +
					`"protocols":["activitypub"],"padding":"` + oversizePadding + `"}`},
			},
		},
		{
			name: "well-known document larger than the size cap",
			docs: map[string]fixtureDocument{
				wellKnownPath: {body: `{"links":[{"rel":"` + rel20 + `","href":"https://` + testHost +
					`/nodeinfo/2.0"}],"padding":"` + oversizePadding + `"}`},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"Lemmy"`)},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			instance := newFixtureInstance(t, tt.docs)
			fetcher, err := nodeinfo.NewFetcher(instance.testClient(), testUserAgent)
			require.NoError(t, err)

			scheme := tt.scheme
			if scheme == "" {
				scheme = "https"
			}
			discovery, err := fetcher.Discover(context.Background(), scheme, testHost)
			got := discovery.SoftwareName

			if tt.wantRequests != nil {
				assert.Equal(t, tt.wantRequests, instance.requests())
			}
			if tt.want == "" {
				require.Error(t, err)
				assert.Equal(t, "", got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			if tt.wantRequests == nil {
				assert.Equal(t, []seenRequest{
					request("https", wellKnownPath),
					request("https", "/nodeinfo/2.0"),
				}, instance.requests())
			}
		})
	}
}

func TestFetcherSoftwareNameEgressGuard(t *testing.T) {
	tests := []struct {
		name         string
		allowPrivate bool
		want         string // "" means no value and an error
		wantRequests int
	}{
		{name: "guard refuses the loopback instance", allowPrivate: false, want: "", wantRequests: 0},
		{name: "control: private addresses allowed", allowPrivate: true, want: "lemmy", wantRequests: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			instance := newFixtureInstance(t, map[string]fixtureDocument{
				"/.well-known/nodeinfo": {body: wellKnown([2]string{rel20, "https://" + testHost + "/nodeinfo/2.0"})},
				"/nodeinfo/2.0":         {body: nodeinfoDoc("2.0", `"Lemmy"`)},
			})
			client := ap.NewGuardedHTTPClient(tt.allowPrivate, 10*time.Second)
			// Keep the guarded transport underneath: only the destination is
			// rewritten, the dial still goes through the egress guard.
			client.Transport = rewriteTransport{base: client.Transport, target: instance.addr()}

			fetcher, err := nodeinfo.NewFetcher(client, testUserAgent)
			require.NoError(t, err)

			discovery, err := fetcher.Discover(context.Background(), "https", testHost)
			got := discovery.SoftwareName

			if tt.want == "" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.want, got)
			assert.Len(t, instance.requests(), tt.wantRequests)
		})
	}
}

// nodeinfoDocWithRepository renders a nodeinfo document with the given
// software.name and, when repository is not "", software.repository.
func nodeinfoDocWithRepository(version, name, repository string) string {
	software := `{"name":"` + name + `","version":"0.3.0"`
	if repository != "" {
		software += `,"repository":"` + repository + `"`
	}
	software += `}`
	return `{"version":"` + version + `","software":` + software +
		`,"protocols":["activitypub"],"usage":{"users":{}},"openRegistrations":true}`
}

func TestFetcherDiscover(t *testing.T) {
	link20 := [2]string{rel20, "https://" + testHost + "/nodeinfo/2.0"}
	link21 := [2]string{rel21, "https://" + testHost + "/nodeinfo/2.1"}
	wellKnownPath := "/.well-known/nodeinfo"
	request := func(path string) seenRequest {
		return seenRequest{Scheme: "https", Host: testHost, Path: path, UserAgent: testUserAgent}
	}

	tests := []struct {
		name string
		docs map[string]fixtureDocument
		want nodeinfo.Discovery
		// wantRequests, when set, are exactly the requests the fixture must see.
		wantRequests []seenRequest
	}{
		{
			name: "PyLova lists 2.0 then 2.1: the 2.1 document's repository relabels piefed as pylova",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20, link21)},
				"/nodeinfo/2.0": {body: nodeinfoDocWithRepository("2.0", "piefed", "")},
				"/nodeinfo/2.1": {body: nodeinfoDocWithRepository("2.1", "piefed", "https://codeberg.test/quokkau/PyLova")},
			},
			want:         nodeinfo.Discovery{SoftwareName: "piefed", Platform: "pylova", SoftwareVersion: "0.3.0"},
			wantRequests: []seenRequest{request(wellKnownPath), request("/nodeinfo/2.1")},
		},
		{
			name: "PyLova lists 2.1 then 2.0: 2.1 is still the document read",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link21, link20)},
				"/nodeinfo/2.0": {body: nodeinfoDocWithRepository("2.0", "piefed", "")},
				"/nodeinfo/2.1": {body: nodeinfoDocWithRepository("2.1", "piefed", "https://codeberg.test/quokkau/PyLova")},
			},
			want:         nodeinfo.Discovery{SoftwareName: "piefed", Platform: "pylova", SoftwareVersion: "0.3.0"},
			wantRequests: []seenRequest{request(wellKnownPath), request("/nodeinfo/2.1")},
		},
		{
			name: "PieFed's own repository keeps the piefed label",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link21)},
				"/nodeinfo/2.1": {body: nodeinfoDocWithRepository("2.1", "piefed", "https://codeberg.test/rimu/pyfedi")},
			},
			want: nodeinfo.Discovery{SoftwareName: "piefed", Platform: "piefed", SoftwareVersion: "0.3.0"},
		},
		{
			name: "PyLova repository with .git and a trailing slash is still pylova",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link21)},
				"/nodeinfo/2.1": {body: nodeinfoDocWithRepository("2.1", "piefed", "https://codeberg.test/quokkau/PyLova.git/")},
			},
			want: nodeinfo.Discovery{SoftwareName: "piefed", Platform: "pylova", SoftwareVersion: "0.3.0"},
		},
		{
			name: "a non-piefed name with a PyLova repository is not relabelled",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link21)},
				"/nodeinfo/2.1": {body: nodeinfoDocWithRepository("2.1", "Lemmy", "https://codeberg.test/quokkau/PyLova")},
			},
			want: nodeinfo.Discovery{SoftwareName: "lemmy", Platform: "lemmy", SoftwareVersion: "0.3.0"},
		},
		{
			name: "2.0-only Lemmy listing",
			docs: map[string]fixtureDocument{
				wellKnownPath:   {body: wellKnown(link20)},
				"/nodeinfo/2.0": {body: nodeinfoDoc("2.0", `"Lemmy"`)},
			},
			want: nodeinfo.Discovery{SoftwareName: "lemmy", Platform: "lemmy", SoftwareVersion: "0.19.5"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			instance := newFixtureInstance(t, tt.docs)
			fetcher, err := nodeinfo.NewFetcher(instance.testClient(), testUserAgent)
			require.NoError(t, err)

			got, err := fetcher.Discover(context.Background(), "https", testHost)

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			if tt.wantRequests != nil {
				assert.Equal(t, tt.wantRequests, instance.requests())
			}
		})
	}
}

// nodeinfoDocWithVersion renders a 2.1 Lemmy nodeinfo document whose
// software.version is the raw JSON value given (already quoted, or omitted
// when empty).
func nodeinfoDocWithVersion(rawVersion string) string {
	software := `{"name":"lemmy"`
	if rawVersion != "" {
		software += `,"version":` + rawVersion
	}
	software += `}`
	return `{"version":"2.1","software":` + software +
		`,"protocols":["activitypub"],"usage":{"users":{}},"openRegistrations":true}`
}

// TestFetcherDiscoverSoftwareVersion: discovery reports software.version
// trimmed, alongside the name. A version that is absent, null, not a JSON
// string, over 64 bytes or contains a control character is unknown (""),
// and discovery still succeeds with the name.
func TestFetcherDiscoverSoftwareVersion(t *testing.T) {
	link21 := [2]string{rel21, "https://" + testHost + "/nodeinfo/2.1"}

	tests := []struct {
		name       string
		rawVersion string
		want       nodeinfo.Discovery
	}{
		{
			name:       "Lemmy 1.0 beta version is trimmed",
			rawVersion: `"  1.0.0-beta.3 "`,
			want:       nodeinfo.Discovery{SoftwareName: "lemmy", Platform: "lemmy", SoftwareVersion: "1.0.0-beta.3"},
		},
		{
			name:       "Lemmy 0.19 version",
			rawVersion: `"0.19.20"`,
			want:       nodeinfo.Discovery{SoftwareName: "lemmy", Platform: "lemmy", SoftwareVersion: "0.19.20"},
		},
		{
			name:       "a 64-byte version is kept",
			rawVersion: `"` + strings.Repeat("9", 64) + `"`,
			want:       nodeinfo.Discovery{SoftwareName: "lemmy", Platform: "lemmy", SoftwareVersion: strings.Repeat("9", 64)},
		},
		{
			name:       "a 65-byte version is unknown",
			rawVersion: `"` + strings.Repeat("9", 65) + `"`,
			want:       nodeinfo.Discovery{SoftwareName: "lemmy", Platform: "lemmy", SoftwareVersion: ""},
		},
		{
			name:       "a version with a control character is unknown",
			rawVersion: `"1.0.0\u0007beta"`,
			want:       nodeinfo.Discovery{SoftwareName: "lemmy", Platform: "lemmy", SoftwareVersion: ""},
		},
		{
			name:       "an absent version is unknown",
			rawVersion: "",
			want:       nodeinfo.Discovery{SoftwareName: "lemmy", Platform: "lemmy", SoftwareVersion: ""},
		},
		{
			name:       "a null version is unknown",
			rawVersion: "null",
			want:       nodeinfo.Discovery{SoftwareName: "lemmy", Platform: "lemmy", SoftwareVersion: ""},
		},
		{
			name:       "a number version is unknown",
			rawVersion: "19",
			want:       nodeinfo.Discovery{SoftwareName: "lemmy", Platform: "lemmy", SoftwareVersion: ""},
		},
		{
			name:       "a bool version is unknown",
			rawVersion: "true",
			want:       nodeinfo.Discovery{SoftwareName: "lemmy", Platform: "lemmy", SoftwareVersion: ""},
		},
		{
			name:       "an object version is unknown",
			rawVersion: `{"major":1}`,
			want:       nodeinfo.Discovery{SoftwareName: "lemmy", Platform: "lemmy", SoftwareVersion: ""},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			instance := newFixtureInstance(t, map[string]fixtureDocument{
				"/.well-known/nodeinfo": {body: wellKnown(link21)},
				"/nodeinfo/2.1":         {body: nodeinfoDocWithVersion(tt.rawVersion)},
			})
			fetcher, err := nodeinfo.NewFetcher(instance.testClient(), testUserAgent)
			require.NoError(t, err)

			got, err := fetcher.Discover(context.Background(), "https", testHost)

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
