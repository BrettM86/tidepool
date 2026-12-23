package ap

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
)

const testIRIPrefix = "https://x.example/"

// padded returns prefix followed by filler up to size bytes.
func padded(prefix string, size int) string {
	return prefix + strings.Repeat("x", size-len(prefix))
}

// requireText compares long strings without printing them.
func requireText(t *testing.T, want, got, field string) {
	t.Helper()
	require.True(t, want == got, "%s: got %d bytes, want %d bytes (or same length, different text)", field, len(got), len(want))
}

// requireAdmission checks whether object carries an admission refusal.
func requireAdmission(t *testing.T, object *Object, refused bool) {
	t.Helper()
	err := object.AdmissionError()
	if !refused {
		require.NoError(t, err)
		return
	}
	require.ErrorIs(t, err, ErrFieldTooLarge)
	require.True(t, errors.IsValidation(err), "errors.IsValidation(%v)", err)
}

// wireObject returns a JSON object of objectType with one field, given as a
// JSON fragment whose %s takes the encoded value.
func wireObject(objectType, field, value string) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return fmt.Sprintf(`{"type":%q,`+field+`}`, objectType, encoded)
}

type admissionField struct {
	name, objectType string
	field            string // JSON fragment, see wireObject
	read             func(*Object) string
	atLimit, over    string
	want             string // the text left of over
	refused          bool   // over sets AdmissionError
}

func admissionFields() []admissionField {
	const kib = 1024
	atIRI, overIRI := padded(testIRIPrefix, 8*kib), padded(testIRIPrefix, 8*kib+1)
	iri := func(name, objectType, field string, refused bool, read func(*Object) string) admissionField {
		return admissionField{name, objectType, field, read, atIRI, overIRI, "", refused}
	}
	text := func(name, objectType, field string, limit int, refused bool, read func(*Object) string) admissionField {
		return admissionField{name, objectType, field, read, padded("", limit), padded("", limit+1), "", refused}
	}
	cut := func(name, objectType, field string, limit int, read func(*Object) string) admissionField {
		return admissionField{name, objectType, field, read, padded("", limit), padded("", limit+1), padded("", limit), false}
	}
	source := func(o *Object) string {
		if o.Source == nil {
			return ""
		}
		return o.Source.Content
	}
	key := func(read func(PublicKey) string) func(*Object) string {
		return func(o *Object) string {
			if o.PublicKey == nil {
				return ""
			}
			return read(*o.PublicKey)
		}
	}
	return []admissionField{
		cut("name", TypePage, `"name":%s`, 8*kib, func(o *Object) string { return o.Name }),
		{
			"name, two-byte rune across the limit", TypePage, `"name":%s`, func(o *Object) string { return o.Name },
			strings.Repeat("é", 4096), "x" + strings.Repeat("é", 4096), "x" + strings.Repeat("é", 4095), false,
		},
		cut("tag name", TypePage, `"tag":[{"type":"Hashtag","name":%s}]`, 8*kib, func(o *Object) string { return o.Tag[0].Name }),

		iri("id", TypePage, `"id":%s`, true, func(o *Object) string { return o.ID }),
		iri("bare reference", TypePage, `"attributedTo":%s`, false, func(o *Object) string { return o.AttributedTo.FirstID() }),
		iri("bare url", TypePage, `"url":%s`, false, (*Object).URLString),
		iri("link href", TypePage, `"attachment":[{"type":"Link","href":%s}]`, false, func(o *Object) string { return o.Attach[0].Href }),
		iri("link url", TypePage, `"attachment":[{"type":"Image","url":%s}]`, false, func(o *Object) string { return o.Attach[0].URL }),
		iri("outbox", TypeGroup, `"outbox":%s`, false, func(o *Object) string { return o.Outbox }),
		iri("followers", TypeGroup, `"followers":%s`, false, func(o *Object) string { return o.Followers }),
		iri("following", TypePerson, `"following":%s`, false, func(o *Object) string { return o.Following }),
		iri("featured", TypeGroup, `"featured":%s`, false, func(o *Object) string { return o.Featured }),
		iri("moderators", TypeGroup, `"moderators":%s`, false, func(o *Object) string { return o.Moderators }),
		iri("shared inbox", TypePerson, `"endpoints":{"sharedInbox":%s}`, false, func(o *Object) string {
			if o.Endpoints == nil {
				return ""
			}
			return o.Endpoints.SharedInbox
		}),
		iri("partOf", TypeCollectionPage, `"partOf":%s`, false, func(o *Object) string { return o.PartOf }),
		{
			"audience entry", TypePage, `"to":["https://x.example/kept",%s]`,
			func(o *Object) string { return strings.TrimPrefix(strings.Join(o.To, ","), "https://x.example/kept") },
			"," + atIRI, "," + overIRI, "", false,
		},

		text("preferredUsername", TypePerson, `"preferredUsername":%s`, 1*kib, true, func(o *Object) string { return o.PreferredUsername }),
		iri("inbox", TypePerson, `"inbox":%s`, true, func(o *Object) string { return o.Inbox }),
		text("public key PEM", TypePerson, `"publicKey":{"publicKeyPem":%s}`, 8*kib, true, key(func(k PublicKey) string { return k.PublicKeyPem })),
		iri("public key id", TypePerson, `"publicKey":{"id":%s}`, true, key(func(k PublicKey) string { return k.ID })),
		iri("public key owner", TypePerson, `"publicKey":{"owner":%s}`, true, key(func(k PublicKey) string { return k.Owner })),
		text("actor summary", TypePerson, `"summary":%s`, 256*kib, false, func(o *Object) string { return o.Summary }),
		text("actor source", TypeGroup, `"source":{"content":%s}`, 256*kib, false, source),
		text("actor description", TypeGroup, `"description":%s`, 256*kib, false, func(o *Object) string { return o.Description }),

		text("page content", TypePage, `"content":%s`, 512*kib, true, func(o *Object) string { return o.Content }),
		text("note source", TypeNote, `"source":{"content":%s}`, 512*kib, true, source),
		text("article content", TypeArticle, `"content":%s`, 512*kib, true, func(o *Object) string { return o.Content }),
		text("contentMap value", TypePage, `"contentMap":{"en":%s}`, 512*kib, false, func(o *Object) string {
			value, kept := o.ContentMap["en"]
			if !kept {
				return "contentMap key dropped"
			}
			return value
		}),
		cut("flag content", TypeFlag, `"content":%s`, 512*kib, func(o *Object) string { return o.Content }),
		cut("delete summary", TypeDelete, `"summary":%s`, 256*kib, func(o *Object) string { return o.Summary }),
		cut("block description", TypeBlock, `"description":%s`, 256*kib, func(o *Object) string { return o.Description }),
	}
}

// admissionCarriers are the ways an object reaches the client: as the parsed
// document, inside an announced activity, and as a fetched collection's item.
var admissionCarriers = []struct {
	name string
	read func(t *testing.T, document string) *Object
}{
	{"top level", func(t *testing.T, document string) *Object {
		object, err := ParseObject([]byte(document))
		require.NoError(t, err)
		return object
	}},
	{"embedded", func(t *testing.T, document string) *Object {
		announce, err := ParseObject([]byte(`{"type":"Announce","object":{"type":"Create","object":` + document + `}}`))
		require.NoError(t, err)
		requireAdmission(t, announce, false)
		requireAdmission(t, announce.Object, false)
		return announce.Object.Object
	}},
	{"collection item", func(t *testing.T, document string) *Object {
		client, _ := newCapClient(t, ClientOptions{}, jsonResponder(
			`{"type":"OrderedCollection","orderedItems":[`+document+`,{"type":"Note","id":"https://x.example/next","content":"kept"}]}`))
		var items []*Object
		require.NoError(t, client.FetchCollection(t.Context(), "https://x.example/outbox", func(item *Object) error {
			items = append(items, item)
			return nil
		}))
		require.Len(t, items, 2)
		require.Equal(t, "kept", items[1].Content)
		requireAdmission(t, items[1], false)
		return items[0]
	}},
}

func forEachAdmissionField(t *testing.T, check func(t *testing.T, field admissionField, read func(*testing.T, string) *Object)) {
	for _, field := range admissionFields() {
		for _, carrier := range admissionCarriers {
			t.Run(field.name+"/"+carrier.name, func(t *testing.T) { check(t, field, carrier.read) })
		}
	}
}

// TestAdmission_FieldOverLimit checks one byte over each cap: names and
// activity text are cut, IRIs and actor text are dropped, and what a record
// or an identity depends on is dropped and refused.
func TestAdmission_FieldOverLimit(t *testing.T) {
	forEachAdmissionField(t, func(t *testing.T, field admissionField, read func(*testing.T, string) *Object) {
		object := read(t, wireObject(field.objectType, field.field, strings.TrimPrefix(field.over, ",")))
		requireText(t, field.want, field.read(object), field.name)
		requireAdmission(t, object, field.refused)
	})
}

// TestAdmission_FieldAtLimit is a guard: a field of exactly its cap is kept.
func TestAdmission_FieldAtLimit(t *testing.T) {
	forEachAdmissionField(t, func(t *testing.T, field admissionField, read func(*testing.T, string) *Object) {
		object := read(t, wireObject(field.objectType, field.field, strings.TrimPrefix(field.atLimit, ",")))
		requireText(t, field.atLimit, field.read(object), field.name)
		requireAdmission(t, object, false)
	})
}

// TestAdmission_ActorTextDrops checks each oversized actor text is dropped
// alone and that dropped summary and source text stays readable for the
// opt-out check.
func TestAdmission_ActorTextDrops(t *testing.T) {
	oversized := padded("#nobridge ", 262145)
	cases := []struct {
		name                         string
		summary, source, description string
		wantOptOut                   bool
	}{
		{"summary", oversized, "source", "description", true},
		{"source", "summary", oversized, "description", true},
		{"description", "summary", "source", oversized, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload, err := json.Marshal(map[string]any{
				"type": "Person", "id": testIRIPrefix + "u/a", "preferredUsername": "a",
				"summary": tc.summary, "source": map[string]string{"content": tc.source}, "description": tc.description,
			})
			require.NoError(t, err)
			actor, err := ParseObject(payload)
			require.NoError(t, err)

			kept := func(text string) string {
				if len(text) > 262144 {
					return ""
				}
				return text
			}
			source := ""
			if actor.Source != nil {
				source = actor.Source.Content
			}
			requireText(t, kept(tc.summary), actor.Summary, "summary")
			requireText(t, kept(tc.source), source, "source")
			requireText(t, kept(tc.description), actor.Description, "description")
			assert.True(t, actor.HasSummary())
			assert.Equal(t, "a", actor.PreferredUsername)
			requireAdmission(t, actor, false)
			if tc.wantOptOut {
				assert.True(t, strings.Contains(actor.OptOutText(), oversized), "OptOutText holds the dropped text")
			}
		})
	}
}

// TestAdmission_PreferredUsernameRefused checks the username refusal is
// reported for the username alone, also when an earlier field is the one
// AdmissionError names.
func TestAdmission_PreferredUsernameRefused(t *testing.T) {
	overIRI, overUsername := padded(testIRIPrefix, 8193), padded("", 1025)
	cases := []struct {
		name          string
		document      map[string]string
		wantAdmission bool
		wantUsername  bool
	}{
		{"absent username", map[string]string{"id": testIRIPrefix + "u/a"}, false, false},
		{"absent username, inbox over", map[string]string{"id": testIRIPrefix + "u/a", "inbox": overIRI}, true, false},
		{"username kept, inbox over", map[string]string{"preferredUsername": "a", "inbox": overIRI}, true, false},
		{"username at the limit", map[string]string{"preferredUsername": padded("", 1024)}, false, false},
		{"username over", map[string]string{"preferredUsername": overUsername}, true, true},
		{"id and username over", map[string]string{"id": overIRI, "preferredUsername": overUsername}, true, true},
	}
	for _, tc := range cases {
		for _, carrier := range admissionCarriers {
			t.Run(tc.name+"/"+carrier.name, func(t *testing.T) {
				tc.document["type"] = TypePerson
				document, err := json.Marshal(tc.document)
				require.NoError(t, err)
				actor := carrier.read(t, string(document))
				requireAdmission(t, actor, tc.wantAdmission)
				assert.Equal(t, tc.wantUsername, actor.PreferredUsernameRefused())
			})
		}
	}
	assert.False(t, (*Object)(nil).PreferredUsernameRefused(), "nil object")
}

// TestAdmission_DeleteStillTakesEffect checks a Delete with an oversized
// reason and an oversized embedded Page keeps what its handling reads.
func TestAdmission_DeleteStillTakesEffect(t *testing.T) {
	activity, err := ParseObject([]byte(`{"type":"Delete","id":"https://x.example/delete/1","summary":"` + padded("", 262145) +
		`","object":{"type":"Page","id":"https://x.example/post/1","content":"` + padded("", 524289) + `"}}`))
	require.NoError(t, err)
	requireText(t, padded("", 262144), activity.Summary, "summary")
	assert.True(t, activity.HasSummary())
	requireAdmission(t, activity, false)
	assert.Equal(t, "https://x.example/post/1", activity.Object.ID)
	requireText(t, "", activity.Object.Content, "embedded content")
	requireAdmission(t, activity.Object, true)
}

// TestFetchObject_RefusesOversizedContent checks a fetched post or comment
// over its content cap is a terminal error.
func TestFetchObject_RefusesOversizedContent(t *testing.T) {
	for name, document := range map[string]string{
		"page content": wireObject(TypePage, `"content":%s`, padded("", 524289)),
		"note source":  wireObject(TypeNote, `"source":{"content":%s}`, padded("", 524289)),
	} {
		t.Run(name, func(t *testing.T) {
			client, transport := newCapClient(t, ClientOptions{}, jsonResponder(document))
			_, err := client.FetchObject(t.Context(), testIRIPrefix+"post/1")
			require.ErrorIs(t, err, ErrFieldTooLarge)
			assert.True(t, errors.IsValidation(err), "errors.IsValidation(%v)", err)
			assert.Len(t, transport.seen(), 1)
		})
	}
}

// TestFetchActor_RefusedFieldsKeepKeyResolution checks an actor whose
// username is refused is still returned, so an actor already bridged keeps
// verifying signatures.
func TestFetchActor_RefusedFieldsKeepKeyResolution(t *testing.T) {
	const actorID, keyID = testIRIPrefix + "u/a", testIRIPrefix + "u/a#main-key"
	publicKey := &testRSAKey(t).PublicKey
	encoded, err := EncodePublicKeyPEM(publicKey)
	require.NoError(t, err)
	client, _ := newCapClient(t, ClientOptions{}, jsonResponder(actorWithKey(t, actorID, keyID, string(encoded))))

	for name, fetch := range map[string]func() (*Object, error){
		"FetchActor":  func() (*Object, error) { return client.FetchActor(t.Context(), actorID) },
		"FetchObject": func() (*Object, error) { return client.FetchObject(t.Context(), actorID) },
	} {
		actor, err := fetch()
		require.NoError(t, err, name)
		assert.Equal(t, actorID, actor.ID, name)
		requireText(t, "", actor.PreferredUsername, name+" username")
		requireText(t, "", actor.Summary, name+" summary")
		requireAdmission(t, actor, true)
	}

	resolved, owner, _, err := client.ResolveKeyDetailed(t.Context(), keyID)
	require.NoError(t, err)
	assert.Equal(t, actorID, owner)
	assert.True(t, publicKey.Equal(resolved))
}

// TestResolveKey_RefusesOversizedPEM pads a valid key with trailing newlines,
// which the PEM decoder ignores, to one byte over the cap.
func TestResolveKey_RefusesOversizedPEM(t *testing.T) {
	const actorID, keyID = testIRIPrefix + "u/a", testIRIPrefix + "u/a#main-key"
	encoded, err := EncodePublicKeyPEM(&testRSAKey(t).PublicKey)
	require.NoError(t, err)
	oversized := string(encoded) + strings.Repeat("\n", 8193-len(encoded))
	client, _ := newCapClient(t, ClientOptions{}, jsonResponder(actorWithKey(t, actorID, keyID, oversized)))
	_, _, _, err = client.ResolveKeyDetailed(t.Context(), keyID)
	require.Error(t, err)
	assert.True(t, errors.IsValidation(err), "errors.IsValidation(%v)", err)
}

// actorWithKey returns a Person whose username and summary are over their
// caps.
func actorWithKey(t *testing.T, actorID, keyID, publicKeyPEM string) string {
	t.Helper()
	document, err := json.Marshal(map[string]any{
		"type": "Person", "id": actorID, "preferredUsername": padded("", 1025), "summary": padded("", 262145),
		"publicKey": map[string]string{"id": keyID, "owner": actorID, "publicKeyPem": publicKeyPEM},
	})
	require.NoError(t, err)
	return string(document)
}

// TestAdmission_PeerMaxima is a guard: the longest documents the peers'
// own limits allow are fetched whole.
func TestAdmission_PeerMaxima(t *testing.T) {
	const escapedFlag, flag = `\ud83c\uddeb\ud83c\uddf7`, "🇫🇷"
	require.Len(t, escapedFlag, 24, "wire bytes of one flag")
	repeat := strings.Repeat
	cases := []struct {
		name, document, want string
		read                 func(*Object) []string
	}{
		{
			"Mbin magazine",
			`{"type":"Group","id":"https://x.example/m/a","summary":"` + repeat(escapedFlag, 20000) +
				`","source":{"content":"` + repeat(escapedFlag, 20000) + `","mediaType":"text/markdown"}}`,
			repeat(flag, 20000),
			func(o *Object) []string { return []string{o.Summary, o.Source.Content} },
		},
		{
			"Mbin entry",
			`{"type":"Page","id":"https://x.example/m/a/t/1","content":"` + repeat(escapedFlag, 35000) +
				`","contentMap":{"en":"` + repeat(escapedFlag, 35000) + `"},"source":{"content":"` + repeat(escapedFlag, 35000) + `"}}`,
			repeat(flag, 35000),
			func(o *Object) []string { return []string{o.Content, o.ContentMap["en"], o.Source.Content} },
		},
		{
			"Lemmy post",
			`{"type":"Page","id":"https://x.example/post/1","content":"` + repeat("語", 50000) +
				`","source":{"content":"` + repeat("語", 50000) + `"}}`,
			repeat("語", 50000),
			func(o *Object) []string { return []string{o.Content, o.Source.Content} },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := newCapClient(t, ClientOptions{}, jsonResponder(tc.document))
			fetch := client.FetchObject
			if strings.HasPrefix(tc.document, `{"type":"Group"`) {
				fetch = client.FetchActor
			}
			object, err := fetch(t.Context(), testIRIPrefix+"document")
			require.NoError(t, err)
			for _, got := range tc.read(object) {
				requireText(t, tc.want, got, tc.name)
			}
			requireAdmission(t, object, false)
		})
	}
}

// newCapClient builds a client whose every request responder answers.
func newCapClient(t *testing.T, options ClientOptions, responder func(*http.Request) (*http.Response, error)) (*Client, *scriptedTransport) {
	t.Helper()
	transport := &scriptedTransport{handler: responder}
	options.HTTPClient = &http.Client{Transport: transport}
	return newTestClient(t, options), transport
}
