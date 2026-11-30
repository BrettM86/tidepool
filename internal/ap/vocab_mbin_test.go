package ap

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/nodeinfo"
)

// Fixture provenance: page_mbin_fedia_io.json is hand-built (no live fetch)
// from the output shape of Mbin's EntryPageFactory for a link entry. Mbin
// sends `source` as the bare external URL string instead of Lemmy's
// {content, mediaType} markdown object; that string must never become the
// object's markdown source.
const (
	mbinPageFixture = "page_mbin_fedia_io.json"
	mbinPageID      = "https://fedia.io/m/startrek@startrek.website/t/4194502"
	mbinAuthorID    = "https://fedia.io/u/troed"
	mbinGroupID     = "https://startrek.website/c/startrek"
	mbinVideoURL    = "https://video.troed.se/w/5FqDa2jVqCcQWxetJEivnw"
)

// assertNoMarkdownSource accepts either a nil Source or one with no
// content: which of the two a parser produces is not the contract, only that
// the URL string is never read as markdown.
func assertNoMarkdownSource(t *testing.T, page *Object) {
	t.Helper()
	if page.Source != nil {
		assert.Empty(t, page.Source.Content,
			"Mbin's string source is a URL, never markdown source content")
	}
}

func TestParseMbinLinkPageWithStringSource(t *testing.T) {
	page, err := ParseObject(loadFixture(t, mbinPageFixture))
	require.NoError(t, err, "an Mbin Page with a string source must parse")

	assert.Equal(t, TypePage, page.Type)
	assert.Equal(t, mbinPageID, page.ID)
	assert.Equal(t, mbinAuthorID, page.AttributedTo.FirstID())
	assert.Equal(t, "Star Trek clip shared from fedia.io", page.Name)
	assert.Equal(t, "<p>Mbin link post body text</p>", page.Content)
	require.Len(t, page.Attach, 1)
	assert.Equal(t, "Link", page.Attach[0].Type)
	assert.Equal(t, mbinVideoURL, page.Attach[0].Href)
	assertNoMarkdownSource(t, page)
}

func TestParseAnnouncedMbinLinkPageWithStringSource(t *testing.T) {
	// The inbox shape: the community announces the Mbin author's Create with
	// the Page inline.
	announce, err := json.Marshal(map[string]any{
		"type":  "Announce",
		"id":    "https://startrek.website/activities/announce/create/mbin-4194502",
		"actor": mbinGroupID,
		"to":    []any{PublicAudience},
		"cc":    []any{mbinGroupID + "/followers"},
		"object": map[string]any{
			"type":     "Create",
			"id":       "https://fedia.io/f/object/7c1b2f4e-3d5a-4b8e-9f10-2a6c8d4e5b71",
			"actor":    mbinAuthorID,
			"to":       []any{mbinGroupID, PublicAudience},
			"cc":       []any{mbinAuthorID + "/followers"},
			"audience": mbinGroupID,
			"object":   json.RawMessage(loadFixture(t, mbinPageFixture)),
		},
	})
	require.NoError(t, err)

	activity, err := ParseObject(announce)
	require.NoError(t, err, "an announced Mbin Page with a string source must parse")

	require.NotNil(t, activity.Object, "Announce carries the Create")
	require.NotNil(t, activity.Object.Object, "Create carries the Page")
	page := activity.Object.Object
	assert.Equal(t, TypePage, page.Type)
	assert.Equal(t, mbinPageID, page.ID)
	assertNoMarkdownSource(t, page)
}

func TestMarshalMbinLinkPageNeverEmitsStringSource(t *testing.T) {
	page, err := ParseObject(loadFixture(t, mbinPageFixture))
	require.NoError(t, err, "an Mbin Page with a string source must parse")

	out, err := json.Marshal(page)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(out, &fields))

	// Only the `source` key is inspected: the URL legitimately stays under
	// `attachment`.
	assert.NotContains(t, fields, "source",
		"a string source parses to no Source, so none may be re-emitted")
}

const sourceShapePageID = "https://lemmy.test/post/1"

// sourceShapePage builds a minimal Page with sourceJSON spliced in raw as the
// `source` value; an empty sourceJSON omits the key entirely.
func sourceShapePage(sourceJSON string) []byte {
	fields := `"type":"Page","id":"` + sourceShapePageID + `","content":"<p>body</p>"`
	if sourceJSON != "" {
		fields += `,"source":` + sourceJSON
	}
	return []byte("{" + fields + "}")
}

// TestParseObjectSourceShapes pins that `source` is optional in every shape:
// only a JSON object is read as markdown source, and any other shape leaves
// Source nil instead of failing the object (and with it, a whole outbox page).
func TestParseObjectSourceShapes(t *testing.T) {
	cases := []struct {
		name       string
		sourceJSON string
		want       *Source
	}{
		{name: "absent", sourceJSON: "", want: nil},
		{name: "null", sourceJSON: `null`, want: nil},
		{name: "empty string", sourceJSON: `""`, want: nil},
		{
			name:       "markdown object",
			sourceJSON: `{"content":"**hi**","mediaType":"text/markdown"}`,
			want:       &Source{Content: "**hi**", MediaType: "text/markdown"},
		},
		{name: "number", sourceJSON: `42`, want: nil},
		{name: "array", sourceJSON: `["a","b"]`, want: nil},
		{name: "bool", sourceJSON: `true`, want: nil},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			page, err := ParseObject(sourceShapePage(testCase.sourceJSON))
			require.NoError(t, err, "a Page with source %s must parse", testCase.sourceJSON)
			assert.Equal(t, testCase.want, page.Source)
		})
	}
}

// TestParseObjectContentMapShapes pins the tolerant contentMap decode: a
// value that is not a JSON string is kept as "" under its key, and a
// contentMap that is not a JSON object leaves ContentMap nil, in both cases
// without failing the object.
func TestParseObjectContentMapShapes(t *testing.T) {
	cases := []struct {
		name           string
		contentMapJSON string
		want           ContentMap
	}{
		{name: "strings", contentMapJSON: `{"en":"<p>hi</p>"}`, want: ContentMap{"en": "<p>hi</p>"}},
		{name: "null value", contentMapJSON: `{"en":null}`, want: ContentMap{"en": ""}},
		{name: "number value", contentMapJSON: `{"en":5,"de":"<p>hallo</p>"}`, want: ContentMap{"en": "", "de": "<p>hallo</p>"}},
		{name: "object value", contentMapJSON: `{"en":{"x":1}}`, want: ContentMap{"en": ""}},
		{name: "string", contentMapJSON: `"x"`, want: nil},
		{name: "number", contentMapJSON: `42`, want: nil},
		{name: "array", contentMapJSON: `["en"]`, want: nil},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			raw := []byte(`{"type":"Page","id":"` + sourceShapePageID + `","content":"<p>body</p>","contentMap":` + testCase.contentMapJSON + `}`)
			page, err := ParseObject(raw)
			require.NoError(t, err, "a Page with contentMap %s must parse", testCase.contentMapJSON)
			assert.Equal(t, testCase.want, page.ContentMap)
			assert.Equal(t, "<p>body</p>", page.Content, "the rest of the object still decodes")
		})
	}
}

// TestParseObjectMalformedSourceObjectErrorNamesSource pins that a source
// object with a wrong-typed field still fails, and that the error names the
// `source` field and the object rather than reading like the top-level
// `content` was wrong.
func TestParseObjectMalformedSourceObjectErrorNamesSource(t *testing.T) {
	_, err := ParseObject(sourceShapePage(`{"content":5}`))
	require.Error(t, err)
	assert.ErrorContains(t, err, "source")
	assert.ErrorContains(t, err, sourceShapePageID)
	var typeError *json.UnmarshalTypeError
	assert.ErrorAs(t, err, &typeError, "the wrap must keep the decode cause")
}

// Fixture provenance: every file under testdata/mbin-1.11.0/ is copied from
// Mbin v1.11.0 (134dae3) Outbox JsonSnapshots with hosts and scrubbed values
// rewritten, or hand-derived from its factories; MANIFEST.md in that directory
// cites the upstream file:line for each. These tests pin parse tolerance and
// only the fields the Mbin conformance rows rely on (PRD §1.4).

const mbinFixtureDir = "mbin-1.11.0"

func parseMbinFixture(t *testing.T, name string) *Object {
	t.Helper()
	return parseFixture(t, filepath.Join(mbinFixtureDir, name))
}

// isMbinNodeInfoDocument names the nodeinfo document (NodeInfoFactory.php:27-72).
// It is not an ActivityPub object, so TestMbinFixturesParse leaves it to
// TestMbinNodeInfoFixtureSoftwareName.
func isMbinNodeInfoDocument(name string) bool {
	return strings.HasPrefix(name, "nodeinfo_")
}

// Every Mbin ActivityPub fixture must parse; the tests below check the fields
// each one is relied on for.
func TestMbinFixturesParse(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("testdata", mbinFixtureDir, "*.json"))
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		name := filepath.Base(path)
		if strings.HasSuffix(name, ".expected.json") || isMbinNodeInfoDocument(name) || isPeerAPIResponse(name) {
			continue
		}
		t.Run(name, func(t *testing.T) {
			parseMbinFixture(t, name)
		})
	}
}

// TestMbinNodeInfoFixtureSoftwareName runs production nodeinfo discovery
// (internal/nodeinfo Fetcher.SoftwareName, which originSoftware reads through
// nodeinfo.Cache) against Mbin's two nodeinfo endpoints: the well-known
// listing NodeInfoController::getLinks builds (2.1 link first, then 2.0;
// src/Controller/ActivityPub/NodeInfoController.php:46-58, routes
// config/mbin_routes/activity_pub.yaml:13-22) and the nodeinfo_2_1.json
// document. Mbin names itself "mbin" (src/Service/ProjectInfoService.php:13-16).
// The fetcher reads only software.name; the version is checked on the
// fixture itself.
func TestMbinNodeInfoFixtureSoftwareName(t *testing.T) {
	document, err := os.ReadFile(filepath.Join("testdata", mbinFixtureDir, "nodeinfo_2_1.json"))
	require.NoError(t, err)
	var fixture struct {
		Software struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"software"`
	}
	require.NoError(t, json.Unmarshal(document, &fixture))
	assert.Equal(t, "1.11.0", fixture.Software.Version, "the fixture is Mbin 1.11.0's document")

	listing := `{"links":[` +
		`{"rel":"http://nodeinfo.diaspora.software/ns/schema/2.1","href":"https://mbin.test/nodeinfo/2.1.json"},` +
		`{"rel":"http://nodeinfo.diaspora.software/ns/schema/2.0","href":"https://mbin.test/nodeinfo/2.0.json"}]}`
	bodies := map[string]string{"/.well-known/nodeinfo": listing, "/nodeinfo/2.1.json": string(document)}
	var mu sync.Mutex
	var requested []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requested = append(requested, r.Host+r.URL.Path)
		mu.Unlock()
		body, ok := bodies[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)

	fetcher, err := nodeinfo.NewFetcher(&http.Client{Transport: mbinNodeInfoRoute{target: server.Listener.Addr().String()}}, "tidepool-test/0")
	require.NoError(t, err)
	discovery, err := fetcher.Discover(context.Background(), "https", "mbin.test")
	assert.NoError(t, err)
	assert.Equal(t, "mbin", discovery.SoftwareName, "production nodeinfo discovery reads Mbin's software.name")
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"mbin.test/.well-known/nodeinfo", "mbin.test/nodeinfo/2.1.json"}, requested,
		"discovery follows the 2.1 link Mbin lists first")
}

// mbinNodeInfoRoute sends every request to the local fixture server over
// plain HTTP, keeping the requested host in r.Host.
type mbinNodeInfoRoute struct{ target string }

func (rt mbinNodeInfoRoute) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Host = req.URL.Host
	clone.URL.Scheme = "http"
	clone.URL.Host = rt.target
	return http.DefaultTransport.RoundTrip(clone)
}

// GroupFactory.php:79-85 sends Mbin's shared inbox /f/inbox
// (config/mbin_routes/activity_pub.yaml:45-48) under endpoints.sharedInbox.
func TestMbinGroupActorSharedInbox(t *testing.T) {
	group := parseMbinFixture(t, "actor_group.json")

	assert.Equal(t, TypeGroup, group.Type)
	assert.True(t, group.IsActor())
	assert.Equal(t, "https://mbin.test/m/tech", group.ID)
	require.NotNil(t, group.Endpoints, "Mbin always sends endpoints on a Group")
	assert.Equal(t, "https://mbin.test/f/inbox", group.Endpoints.SharedInbox)
	assert.Equal(t, "https://mbin.test/f/inbox", group.SharedInboxOrInbox())
}

// A bot account is a User of type Service (CreateClientApi.php:107-136,
// UserManager.php:173) serialized by PersonFactory.php:33 with that type.
func TestMbinServiceActorParsesAsActor(t *testing.T) {
	service := parseMbinFixture(t, "actor_service.json")

	assert.Equal(t, TypeService, service.Type)
	assert.True(t, service.IsActor(), "an Mbin Service account is an actor")
	assert.Equal(t, "https://mbin.test/u/newsbot", service.ID)
}

// EntryPageFactory.php:88-94 overwrites source with the link URL string, and
// a link entry with no body sends content null (:61-64). The string never
// becomes markdown source, so the body falls back to content.
func TestMbinLinkEntryStringSourceFallsBackToContent(t *testing.T) {
	create := parseMbinFixture(t, "in_create_entry_link.json")
	require.Equal(t, TypeCreate, create.Type)
	page := create.Object
	require.NotNil(t, page)

	assert.Equal(t, TypePage, page.Type)
	assert.Equal(t, "https://mbin.test/m/tech/t/45", page.ID)
	assert.Nil(t, page.Source, "a string source is never markdown source")
	assert.Empty(t, page.Content, "a link entry without a body sends content null")
	require.NotEmpty(t, page.Attach)
	assert.Equal(t, "Link", page.Attach[0].Type)
	assert.Equal(t, "https://example.invalid/article", page.Attach[0].Href)
}

// The synthetic string-form source on a Person parses to no Source at all,
// so a tag inside it is invisible to anything that reads Source.
func TestMbinPersonStringSourceParsesToNoSource(t *testing.T) {
	person := parseMbinFixture(t, "actor_person_nobot_source_string.json")

	assert.Equal(t, TypePerson, person.Type)
	assert.Nil(t, person.Source)

	objectForm := parseMbinFixture(t, "actor_person_nobot_source_object.json")
	require.NotNil(t, objectForm.Source)
	assert.Equal(t, "I post about hardware. #nobot", objectForm.Source.Content)
}
