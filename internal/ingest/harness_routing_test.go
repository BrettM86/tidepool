package ingest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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

// Two hosts serving the same path each answer with their own object, and
// hits are counted per full IRI.
func TestHarnessServesSamePathPerHost(t *testing.T) {
	h := newHarness(t)
	h.serveObjectIRI("https://a.test/c/tech", routingGroup("https://a.test/c/tech", "A"))
	h.serveObjectIRI("https://b.test/c/tech", routingGroup("https://b.test/c/tech", "B"))
	ctx := context.Background()

	for range 2 {
		fromA, err := h.client.FetchObject(ctx, "https://a.test/c/tech")
		require.NoError(t, err, "fetch https://a.test/c/tech")
		assert.Equal(t, "A", fromA.Name)
	}
	fromB, err := h.client.FetchObject(ctx, "https://b.test/c/tech")
	require.NoError(t, err, "fetch https://b.test/c/tech")
	assert.Equal(t, "B", fromB.Name)

	assert.Equal(t, 2, h.hitCountIRI("https://a.test/c/tech"))
	assert.Equal(t, 1, h.hitCountIRI("https://b.test/c/tech"))
}

// A path-only registration keeps answering on any host.
func TestHarnessPathOnlyServeAnswersAnyHost(t *testing.T) {
	h := newHarness(t)
	h.serveObject("/c/legacy", routingGroup("https://c.test/c/legacy", "legacy"))

	for _, iri := range []string{"https://c.test/c/legacy", "https://d.test/c/legacy"} {
		object, err := h.client.FetchObject(context.Background(), iri)
		require.NoError(t, err, "fetch %s", iri)
		assert.Equal(t, "legacy", object.Name)
	}
	assert.Equal(t, 2, h.hitCount("/c/legacy"))
}
