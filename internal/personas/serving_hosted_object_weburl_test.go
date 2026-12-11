package personas

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A hosted object's browser redirect names the configured user origin, never
// a fixed host: a development origin sends the browser to the development
// web page.
func TestSubjectWebURL_UsesTheConfiguredOrigin(t *testing.T) {
	const origin = "http://localhost:8091"
	s := &Service{userOrigin: origin}
	const (
		postRest    = "did:plc:weburlauthor0000000000001/social.coves.community.postv2/3mpost"
		commentRest = "did:plc:weburlreplier000000000001/social.coves.community.comment/3mreply"
	)
	comment := []byte(`{"reply":{"root":{"uri":"at://did:plc:weburlauthor0000000000001/social.coves.community.postv2/3mpost"},` +
		`"parent":{"uri":"at://did:plc:weburlother00000000000001/social.coves.community.comment/3mparent"}}}`)

	assert.Equal(t, origin+"/c/c-tech.dev.test/post/did:plc:weburlauthor0000000000001/3mpost",
		s.subjectWebURL("c-tech.dev.test", postRest, "social.coves.community.postv2", nil))
	assert.Equal(t, origin+"/c/c-tech.dev.test/post/did:plc:weburlauthor0000000000001/3mpost"+
		"/comment/did:plc:weburlreplier000000000001/3mreply",
		s.subjectWebURL("c-tech.dev.test", commentRest, commentCollection, comment))
	assert.Empty(t, s.subjectWebURL("", postRest, "social.coves.community.postv2", nil), "no handle, no page")
	assert.Empty(t, s.subjectWebURL("c-tech.dev.test", commentRest, commentCollection, []byte(`{"reply":{}}`)),
		"a comment with no root has no page")
}
