package materialize

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/nodeinfo"
)

// duplicateIRIChildEnv marks the re-executed test binary that registers the
// same full IRI twice.
const duplicateIRIChildEnv = "TIDEPOOL_HARNESS_DUPLICATE_IRI_CHILD"

// misroutedIRIChildEnv carries the IRI the re-executed test binary keys.
const misroutedIRIChildEnv = "TIDEPOOL_HARNESS_MISROUTED_IRI_CHILD"

func routingGroup(id, name string) map[string]any {
	return map[string]any{
		"@context":          "https://www.w3.org/ns/activitystreams",
		"id":                id,
		"type":              "Group",
		"name":              name,
		"preferredUsername": "tech",
		"inbox":             id + "/inbox",
		"outbox":            id + "/outbox",
	}
}

// fixtureClient is an http.Client routed to the harness fixture server the
// way newHarness routes its own clients.
func fixtureClient(h *harness) *http.Client {
	return &http.Client{Transport: rewriteTransport{target: h.fixtures.Listener.Addr().String()}}
}

// Two hosts serving the same path register without a ServeMux conflict and
// each answer with their own object.
func TestHarnessServesSamePathPerHost(t *testing.T) {
	h := newHarness(t)
	h.serveObjectIRI("https://a.test/c/tech", routingGroup("https://a.test/c/tech", "A"))
	h.serveObjectIRI("https://b.test/c/tech", routingGroup("https://b.test/c/tech", "B"))
	client := ap.NewClient(ap.ClientOptions{
		HTTPClient:            fixtureClient(h),
		AllowPrivateAddresses: true,
		MaxAttempts:           1,
	})
	ctx := context.Background()

	fromA, err := client.FetchObject(ctx, "https://a.test/c/tech")
	require.NoError(t, err, "fetch https://a.test/c/tech")
	assert.Equal(t, "A", fromA.Name)
	fromB, err := client.FetchObject(ctx, "https://b.test/c/tech")
	require.NoError(t, err, "fetch https://b.test/c/tech")
	assert.Equal(t, "B", fromB.Name)
}

// Registering one full IRI twice fails the test with a message naming the
// IRI instead of panicking in ServeMux. The registration runs in a child
// process so the expected failure does not fail this test.
func TestHarnessDuplicateIRIFailsTest(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestHarnessDuplicateIRIChild$", "-test.count=1", "-test.v")
	cmd.Env = append(os.Environ(), duplicateIRIChildEnv+"=1")
	output, err := cmd.CombinedOutput()
	text := string(output)

	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "the child must exit non-zero; output:\n%s", text)
	assert.NotEqual(t, 0, exitErr.ExitCode())
	assert.Contains(t, text, "--- FAIL")
	assert.Contains(t, text, "https://a.test/c/tech")
	assert.NotContains(t, text, "panic:")
}

// TestHarnessDuplicateIRIChild is the child half of
// TestHarnessDuplicateIRIFailsTest; outside the child process it does nothing.
func TestHarnessDuplicateIRIChild(t *testing.T) {
	if os.Getenv(duplicateIRIChildEnv) != "1" {
		return
	}
	h := &harness{t: t, mux: http.NewServeMux(), hits: map[string]int{}}
	h.serveJSONIRI("https://a.test/c/tech", []byte(`{"id":"https://a.test/c/tech"}`))
	h.serveJSONIRI("https://a.test/c/tech", []byte(`{"id":"https://a.test/c/tech"}`))
}

// Keying an IRI the ServeMux would misroute (port, query, fragment,
// trailing slash, braces) fails the test with a message naming the IRI. Each
// key runs in a child process so the expected failure does not fail this test.
func TestHarnessMisroutedIRIFailsTest(t *testing.T) {
	for _, iri := range []string{
		"https://a.test:8443/c/tech",
		"https://a.test/c/tech/outbox?page=2",
		"https://a.test/c/tech#main",
		"https://a.test/c/tech/",
		"https://a.test/c/{name}",
	} {
		t.Run(iri, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestHarnessMisroutedIRIChild$", "-test.count=1", "-test.v")
			cmd.Env = append(os.Environ(), misroutedIRIChildEnv+"="+iri)
			output, err := cmd.CombinedOutput()
			text := string(output)

			var exitErr *exec.ExitError
			require.ErrorAs(t, err, &exitErr, "the child must exit non-zero; output:\n%s", text)
			assert.Contains(t, text, "--- FAIL")
			assert.Contains(t, text, "harness IRI \""+iri+"\" must have no port")
		})
	}
}

// TestHarnessMisroutedIRIChild is the child half of
// TestHarnessMisroutedIRIFailsTest; outside the child process it does nothing.
func TestHarnessMisroutedIRIChild(t *testing.T) {
	iri := os.Getenv(misroutedIRIChildEnv)
	if iri == "" {
		return
	}
	h := &harness{t: t, mux: http.NewServeMux(), hits: map[string]int{}}
	h.iriKey(iri)
}

// The nodeinfo fixture advertises a schema-2.1 document carrying the
// software name, version and repository it was given.
func TestNodeInfoFixtureServesSchema21(t *testing.T) {
	h := newHarness(t)
	h.serveNodeInfoHandler("piefed.test", nodeInfoFixture("piefed", "1.8.8", "https://codeberg.org/rimu/pyfedi"))
	client := fixtureClient(h)
	ctx := context.Background()

	fetcher, err := nodeinfo.NewFetcher(client, "tidepool-test/1.0")
	require.NoError(t, err)
	discovery, err := fetcher.Discover(ctx, "https", "piefed.test")
	require.NoError(t, err)
	assert.Equal(t, "piefed", discovery.SoftwareName)

	getJSON := func(url string, out any) {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		require.NoError(t, err)
		response, err := client.Do(request)
		require.NoError(t, err)
		defer func() { _ = response.Body.Close() }()
		require.Equal(t, http.StatusOK, response.StatusCode, "GET %s", url)
		require.NoError(t, json.NewDecoder(response.Body).Decode(out), "decode %s", url)
	}

	var listing struct {
		Links []struct {
			Rel  string `json:"rel"`
			Href string `json:"href"`
		} `json:"links"`
	}
	getJSON("https://piefed.test/.well-known/nodeinfo", &listing)
	var documentURL string
	for _, link := range listing.Links {
		if link.Rel == "http://nodeinfo.diaspora.software/ns/schema/2.1" {
			documentURL = link.Href
		}
	}
	require.NotEmpty(t, documentURL, "well-known listing must link a schema-2.1 document: %+v", listing.Links)

	var document struct {
		Version  string `json:"version"`
		Software struct {
			Name       string `json:"name"`
			Version    string `json:"version"`
			Repository string `json:"repository"`
		} `json:"software"`
	}
	getJSON(documentURL, &document)
	assert.Equal(t, "2.1", document.Version)
	assert.Equal(t, "piefed", document.Software.Name)
	assert.Equal(t, "1.8.8", document.Software.Version)
	assert.Equal(t, "https://codeberg.org/rimu/pyfedi", document.Software.Repository)
}
