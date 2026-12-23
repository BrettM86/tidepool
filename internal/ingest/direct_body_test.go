package ingest

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"tidepool/internal/ap"
)

// directBodyRefusal passes the vote shapes peers send and escapes jsonb can
// hold, and refuses the rest.
func TestDirectBodyRefusal(t *testing.T) {
	const like = `{"id":"https://l.test/a/1","type":"Like","actor":"https://l.test/u/b","object":"https://c.test/ap/object/p"`
	rows := []struct {
		name string
		body string
		kind directKind
		want directRefusal
	}{
		{"plain vote", like + `}`, directKindVote, ""},
		{"surrogate pair", like + `,"note":"😀"}`, directKindVote, ""},
		{"escaped backslash before u0000", like + `,"note":"\\u0000"}`, directKindVote, ""},
		{"extension key differing only from a non-field", like + `,"Lemmy:x":1,"note":"n"}`, directKindVote, ""},
		{"undo by bare id", `{"id":"https://l.test/a/2","type":"Undo","actor":"https://l.test/u/b","object":"https://l.test/a/1"}`,
			directKindVoteUndo, ""},
		{"undo embedding the vote", `{"id":"https://l.test/a/2","type":"Undo","actor":"https://l.test/u/b","object":` + like + `}}`,
			directKindVoteUndo, ""},
		{"float64-range exponents", like + `,"a":1e-300,"b":-2.5E+308,"c":4e-0400}`, directKindVote, ""},
		{"exponent beyond float64 range", like + `,"x":1e-401}`, directKindVote, refusalMalformedBody},
		{"many small exponents expanding past the bound",
			like + `,"x":[` + strings.TrimSuffix(strings.Repeat("1e-400,", 200), ",") + `]}`, directKindVote, refusalMalformedBody},
		{"long digit strings expanding past the bound",
			like + `,"x":[` + strings.TrimSuffix(strings.Repeat("0."+strings.Repeat("0", 900)+"1,", 80), ",") + `]}`,
			directKindVote, refusalMalformedBody},
		{"number of 64 characters", like + `,"x":0.` + strings.Repeat("0", 61) + `1}`, directKindVote, ""},
		{"number of 65 characters", like + `,"x":0.` + strings.Repeat("0", 62) + `1}`, directKindVote, refusalMalformedBody},
		{"fraction of 20,000 digits", like + `,"x":0.` + strings.Repeat("0", 20000) + `1}`, directKindVote, refusalMalformedBody},
		{"nested 32 deep", like + `,"x":` + strings.Repeat("[", 31) + strings.Repeat("]", 31) + `}`, directKindVote, ""},
		{"nested 33 deep", like + `,"x":` + strings.Repeat("[", 32) + strings.Repeat("]", 32) + `}`, directKindVote, refusalMalformedBody},
		{"nested 10,000 deep", like + `,"x":` + strings.Repeat("[", 9999) + strings.Repeat("]", 9999) + `}`,
			directKindVote, refusalMalformedBody},
		{"undo embedding a vote nested 33 deep",
			`{"id":"https://l.test/a/2","type":"Undo","actor":"https://l.test/u/b","object":` + like +
				`,"x":` + strings.Repeat("[", 31) + strings.Repeat("]", 31) + `}}`, directKindVoteUndo, refusalMalformedBody},
		{"body over 64 KiB", like + `,"note":"` + strings.Repeat("a", 64<<10) + `"}`, directKindVote, refusalMalformedBody},
		{"exponent underflowing jsonb numeric", like + `,"x":1e-20000}`, directKindVote, refusalMalformedBody},
		{"exponent overflowing jsonb numeric", like + `,"x":[1e200000]}`, directKindVote, refusalMalformedBody},
		{"low surrogate alone", like + `,"note":"\udc00"}`, directKindVote, refusalMalformedBody},
		{"high surrogate at the end", like + `,"note":"\ud800"}`, directKindVote, refusalMalformedBody},
		{"NUL escape uppercase hex", like + `,"note":"\U0000"}`, directKindVote, refusalMalformedBody},
		{"invalid UTF-8", like + ",\"note\":\"\xff\"}", directKindVote, refusalMalformedBody},
		{"nested case variant", like + `,"tag":[{"Href":"x","href":"y"}]}`, directKindVote, refusalMalformedBody},
		{"lone case variant of a field", like + `,"Content":"x"}`, directKindVote, refusalMalformedBody},
		{"missing actor", `{"id":"https://l.test/a/1","type":"Like","object":"https://c.test/ap/object/p"}`,
			directKindVote, refusalMalformedBody},
		{"undo embedded vote without id", `{"id":"https://l.test/a/2","type":"Undo","actor":"https://l.test/u/b","object":{"type":"Like"}}`,
			directKindVoteUndo, refusalMalformedBody},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			assert.Equal(t, row.want, directBodyRefusal([]byte(row.body), row.kind))
		})
	}
}

// directBodyRefusal's per-kind rules for remote comments: a Create{Note}
// embeds its Note, and a comment body may run to 256 KiB (a 10000-grapheme
// comment with HTML content and its markdown source passes 64 KiB); a
// Delete may name its object by a bare IRI.
func TestDirectBodyRefusalCommentKinds(t *testing.T) {
	const create = `{"id":"https://l.test/activities/create/1","type":"Create","actor":"https://l.test/u/b",` +
		`"audience":"https://c.test/ap/actor/did:plc:g","object":`
	noteWith := func(content string) string {
		return `{"id":"https://l.test/comment/1","type":"Note","attributedTo":"https://l.test/u/b",` +
			`"inReplyTo":"https://c.test/ap/object/p","content":"<p>` + content + `</p>",` +
			`"source":{"content":"` + content + `","mediaType":"text/markdown"}}`
	}
	rows := []struct {
		name string
		body string
		kind directKind
		want directRefusal
	}{
		{"create whose object is a bare IRI", create + `"https://l.test/comment/1"}`, directKindComment, refusalMalformedBody},
		{"create of a long comment of about 150 KiB", create + noteWith(strings.Repeat("a", 75<<10)) + `}`, directKindComment, ""},
		{"create over 256 KiB", create + noteWith(strings.Repeat("a", 129<<10)) + `}`, directKindComment, refusalMalformedBody},
		{"delete whose object is a bare IRI",
			`{"id":"https://l.test/activities/delete/1","type":"Delete","actor":"https://l.test/u/b",` +
				`"audience":"https://c.test/ap/actor/did:plc:g","object":"https://l.test/comment/1"}`, directKindDelete, ""},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			assert.Equal(t, row.want, directBodyRefusal([]byte(row.body), row.kind))
		})
	}
}

// Chunk 12 B2: a post or post edit body is held to the comment cap (256
// KiB): a Create{Page} of about 200 KiB passes, one of about 300 KiB is
// malformed_body.
func TestDirectBodyRefusalPostKinds(t *testing.T) {
	createPage := func(typ, content string) string {
		return `{"id":"https://l.test/activities/` + strings.ToLower(typ) + `/1","type":"` + typ + `",` +
			`"actor":"https://l.test/u/b","audience":"https://c.test/ap/actor/did:plc:g","object":` +
			`{"id":"https://l.test/post/1","type":"Page","attributedTo":"https://l.test/u/b",` +
			`"name":"a post","content":"<p>` + content + `</p>",` +
			`"source":{"content":"` + content + `","mediaType":"text/markdown"}}}`
	}
	rows := []struct {
		name string
		body string
		kind directKind
		want directRefusal
	}{
		{"create of a post of about 200 KiB", createPage("Create", strings.Repeat("a", 100<<10)), directKindPost, ""},
		{"update of a post of about 200 KiB", createPage("Update", strings.Repeat("a", 100<<10)), directKindPostEdit, ""},
		{"create of a post of about 300 KiB", createPage("Create", strings.Repeat("a", 150<<10)), directKindPost, refusalMalformedBody},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			assert.Equal(t, row.want, directBodyRefusal([]byte(row.body), row.kind))
		})
	}
}

// Every string of a direct body is held to maxDirectIRIBytes, whatever its
// key, unless the key holds text. The decoded length counts.
func TestDirectBodyRefusalStringLengths(t *testing.T) {
	atCap := strings.Repeat("a", maxDirectIRIBytes)
	over := atCap + "a"
	longText := strings.Repeat("a", ap.MaxIRIBytes+1)
	quoted := func(text string) string { return `"` + text + `"` }
	rows := []struct {
		name   string
		member string
		want   directRefusal
	}{
		{"href at the cap", `"tag":[{"href":` + quoted(atCap) + `}]`, ""},
		{"href over the cap", `"tag":[{"href":` + quoted(over) + `}]`, refusalMalformedBody},
		{"bare image IRI over the cap", `"image":` + quoted(over), refusalMalformedBody},
		{"bare attachment IRI over the cap", `"attachment":[` + quoted(over) + `]`, refusalMalformedBody},
		{"unknown key at the cap", `"extension":` + quoted(atCap), ""},
		{"unknown key over the cap", `"extension":` + quoted(over), refusalMalformedBody},
		{"array item at the cap", `"cc":["x",` + quoted(atCap) + `]`, ""},
		{"array item over the cap", `"cc":["x",` + quoted(over) + `]`, refusalMalformedBody},
		{"nested array item over the cap", `"extension":[[` + quoted(over) + `]]`, refusalMalformedBody},
		{"escaped string at the cap once decoded", `"url":` + quoted(strings.Repeat(`\u00e9`, maxDirectIRIBytes/2)), ""},
		{"escaped string over the cap once decoded", `"url":` + quoted(strings.Repeat(`\u00e9`, maxDirectIRIBytes/2)+"a"), refusalMalformedBody},

		{"content", `"content":` + quoted(longText), ""},
		{"summary", `"summary":` + quoted(longText), ""},
		{"name", `"name":` + quoted(longText), ""},
		{"description", `"description":` + quoted(longText), ""},
		{"publicKeyPem", `"publicKey":{"publicKeyPem":` + quoted(longText) + `}`, ""},
		{"source content", `"source":{"content":` + quoted(longText) + `,"mediaType":"text/markdown"}`, ""},
		{"contentMap value", `"contentMap":{"en":` + quoted(longText) + `}`, ""},
		{"summaryMap value", `"summaryMap":{"en":` + quoted(longText) + `}`, ""},
		{"nameMap value", `"nameMap":{"en":` + quoted(longText) + `}`, ""},
		{"_misskey_content", `"_misskey_content":` + quoted(longText), ""},
		{"_misskey_summary", `"_misskey_summary":` + quoted(longText), ""},
		{"attachment name", `"attachment":[{"name":` + quoted(longText) + `}]`, ""},
		{"array under a text key", `"summary":[` + quoted(longText) + `]`, ""},

		{"string source, a link post's URL", `"source":` + quoted(over), refusalMalformedBody},
		{"source mediaType", `"source":{"content":"x","mediaType":` + quoted(over) + `}`, refusalMalformedBody},
		{"object under a text key", `"content":{"href":` + quoted(over) + `}`, refusalMalformedBody},
		{"object in an array under a text key", `"name":[{"href":` + quoted(over) + `}]`, refusalMalformedBody},
		{"object under a language", `"contentMap":{"en":{"href":` + quoted(over) + `}}`, refusalMalformedBody},
		{"contentMap that is a string", `"contentMap":` + quoted(over), refusalMalformedBody},
		{"key after a text key", `"name":"x","url":` + quoted(over), refusalMalformedBody},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			body := `{"id":"https://l.test/a/1","type":"Like","actor":"https://l.test/u/b",` +
				`"object":"https://c.test/ap/object/p",` + row.member + `}`
			assert.Equal(t, row.want, directBodyRefusal([]byte(body), directKindVote))
		})
	}
}
