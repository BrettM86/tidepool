package ingest

import (
	"bytes"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"tidepool/internal/ap"
)

// refusalMalformedBody: the body could read differently to Tidepool's parser
// and a peer's, or the outbound queue's jsonb column cannot hold it
// (directBodyRefusal).
const refusalMalformedBody directRefusal = "malformed_body"

// objectFieldNames is the fold key (foldKey) of every JSON field name the
// decoder reads anywhere in a body, mapped to its exact spelling: the fields
// of ap.Object and of every struct type reachable from it (ap.Link for url,
// tag and attachment entries, ap.Source, ap.Language, ap.Endpoints,
// ap.PublicKey). encoding/json matches object keys to these fields
// case-insensitively, while peers (serde, Python dicts) read keys exactly.
var objectFieldNames = func() map[string]string {
	names := map[string]string{}
	seen := map[reflect.Type]bool{}
	var walk func(reflect.Type)
	walk = func(t reflect.Type) {
		for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice || t.Kind() == reflect.Array || t.Kind() == reflect.Map {
			t = t.Elem()
		}
		if t.Kind() != reflect.Struct || seen[t] {
			return
		}
		seen[t] = true
		for i := 0; i < t.NumField(); i++ {
			field := t.Field(i)
			name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			if name != "" && name != "-" && field.IsExported() {
				names[foldKey(name)] = name
			}
			walk(field.Type)
		}
	}
	walk(reflect.TypeOf(ap.Object{}))
	return names
}()

// directBodyRefusal checks the body of an admitted direct activity before it
// is counted, stored or re-announced (the re-announce embeds the body verbatim, docs/PROTOCOL.md "Re-announced remote votes", so it
// must mean to every peer what it meant to the gate). It answers
// malformed_body, or "" for a body that passes, when:
//   - it is not valid UTF-8, or has a \u0000 escape or an unpaired surrogate
//     escape (Postgres jsonb refuses both);
//   - any JSON object in it has two keys equal under case folding (an exact
//     duplicate included), or a key that case-folds to a field ap.Object or
//     a type nested in it (objectFieldNames) decodes without being spelled
//     exactly as that field: encoding/json reads such a key as the field, a
//     peer does not;
//   - it nests objects and arrays deeper than ap.MaxObjectNestingDepth (the
//     outermost object is depth 1), or has a number longer than
//     maxDirectBodyNumberLength characters, an exponent beyond
//     maxNumberExponent, or numbers that print in jsonb to more than
//     maxDirectBodyNumberText characters in all: a vote carries none of these,
//     and jsonb or the Announce's encoder can refuse them;
//   - it has a string over maxDirectIRIBytes, decoded, that is not text
//     (textKeys, languageMapKeys): ap.Object clears an IRI over
//     ap.MaxIRIBytes, so the gate cannot see it, but the Group would announce
//     it;
//   - its id, type or actor is not a JSON string (ap.Object takes the first
//     element of an array);
//   - a vote's object is not a JSON string (an IRI); an Undo's object is not
//     an IRI or an object whose id is a string and whose type, actor and
//     object, when present, are strings; a comment's or comment edit's
//     object is not an object whose id, type, attributedTo, content and
//     inReplyTo are strings; a post's or post edit's object is not an object
//     whose id, type and attributedTo are strings and whose name and
//     content, when present, are strings or null; a Delete's object is not an IRI or an object
//     whose id is a string and whose type, when present, is a string; a
//     Flag's object is not an IRI or an array of one IRI, or its summary or
//     content is present and neither a string nor null;
//   - it is longer than its kind's cap (directBodyCap).
func directBodyRefusal(body []byte, kind directKind) directRefusal {
	if len(body) > directBodyCap(kind) || !utf8.Valid(body) || hasUnstorableEscape(body) {
		return refusalMalformedBody
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var numberText int
	if err := checkBodyValue(dec, 0, "", false, &numberText); err != nil {
		return refusalMalformedBody
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(body, &top); err != nil || !allJSONStrings(top, true, "id", "type", "actor") {
		return refusalMalformedBody
	}
	object := bytes.TrimSpace(top["object"])
	var admitted bool
	switch kind {
	case directKindVote:
		admitted = isJSONString(object)
	case directKindVoteUndo:
		admitted = isJSONString(object) ||
			embeddedObjectWith(object, []string{"id"}, []string{"type", "actor", "object"}, nil)
	case directKindComment, directKindCommentEdit:
		admitted = embeddedObjectWith(object, []string{"id", "type", "attributedTo", "content", "inReplyTo"}, nil, nil)
	case directKindPost, directKindPostEdit:
		admitted = embeddedObjectWith(object, []string{"id", "type", "attributedTo"}, nil, []string{"name", "content"})
	case directKindDelete:
		admitted = isJSONString(object) || embeddedObjectWith(object, []string{"id"}, []string{"type"}, nil)
	case directKindFlag:
		admitted = (isJSONString(object) || isOneStringArray(object)) &&
			embeddedObjectWith(bytes.TrimSpace(body), nil, nil, []string{"summary", "content"})
	}
	if !admitted {
		return refusalMalformedBody
	}
	return ""
}

// embeddedObjectWith reports whether object is a JSON object whose required
// members are strings, whose optional members, when present, are too, and
// whose nullable members, when present, are strings or null (Mbin sends a
// body-less entry's content as null).
func embeddedObjectWith(object []byte, required, optional, nullable []string) bool {
	if len(object) == 0 || object[0] != '{' {
		return false
	}
	var inner map[string]json.RawMessage
	if json.Unmarshal(object, &inner) != nil ||
		!allJSONStrings(inner, true, required...) || !allJSONStrings(inner, false, optional...) {
		return false
	}
	for _, name := range nullable {
		if value, ok := inner[name]; ok && string(bytes.TrimSpace(value)) != "null" && !isJSONString(bytes.TrimSpace(value)) {
			return false
		}
	}
	return true
}

// directBodyCap is the largest body admitted for kind: maxDirectCommentBodyBytes
// for a comment, a post or an edit of either, maxDirectBodyBytes for the rest.
func directBodyCap(kind directKind) int {
	switch kind {
	case directKindComment, directKindCommentEdit, directKindPost, directKindPostEdit:
		return maxDirectCommentBodyBytes
	}
	return maxDirectBodyBytes
}

// allJSONStrings reports whether each named member of object is a JSON
// string; required members must be present.
func allJSONStrings(object map[string]json.RawMessage, required bool, names ...string) bool {
	for _, name := range names {
		value, ok := object[name]
		if !ok && !required {
			continue
		}
		if !isJSONString(bytes.TrimSpace(value)) {
			return false
		}
	}
	return true
}

func isJSONString(value []byte) bool { return len(value) > 0 && value[0] == '"' }

// isOneStringArray reports whether value is a JSON array of exactly one
// string.
func isOneStringArray(value []byte) bool {
	var items []json.RawMessage
	return len(value) > 0 && value[0] == '[' && json.Unmarshal(value, &items) == nil &&
		len(items) == 1 && isJSONString(bytes.TrimSpace(items[0]))
}

// textKeys are the keys whose string, or array of strings, is text and not
// held to maxDirectIRIBytes. source is absent: source.content is text by its
// own key, and a string source is a URL (Mbin's link posts).
var textKeys = map[string]bool{
	"content":          true,
	"summary":          true,
	"name":             true,
	"description":      true,
	"publicKeyPem":     true,
	"_misskey_content": true,
	"_misskey_summary": true,
}

// languageMapKeys are the keys whose object maps language tags to text.
var languageMapKeys = map[string]bool{
	"contentMap": true,
	"summaryMap": true,
	"nameMap":    true,
}

// checkBodyValue walks one JSON value from dec (UseNumber set), nested
// in depth enclosing objects and arrays, and fails on an object with two keys
// equal under case folding, on a key that folds to an ap.Object field it does
// not spell exactly, on an object or array deeper than
// ap.MaxObjectNestingDepth, or on a number longer than
// maxDirectBodyNumberLength or whose exponent is beyond float64's range;
// numberText accumulates the length the numbers print to in jsonb, and the
// walk fails once it passes maxDirectBodyNumberText. It also fails on a string
// over maxDirectIRIBytes unless text is set. key is the object key the value
// is directly under ("" in an array); text says whether a string here, or in
// an array here, is text.
func checkBodyValue(dec *json.Decoder, depth int, key string, text bool, numberText *int) error {
	token, err := dec.Token()
	if err != nil {
		return err
	}
	if number, ok := token.(json.Number); ok {
		if len(number) > maxDirectBodyNumberLength {
			return fmt.Errorf("number %.40s is longer than %d characters", number, maxDirectBodyNumberLength)
		}
		printed, ok := jsonbPrintedNumberLength(string(number))
		if !ok {
			return fmt.Errorf("number %.40s has an exponent beyond float64's range", number)
		}
		if *numberText += printed; *numberText > maxDirectBodyNumberText {
			return fmt.Errorf("numbers print to more than %d characters", maxDirectBodyNumberText)
		}
		return nil
	}
	if value, ok := token.(string); ok && !text && len(value) > maxDirectIRIBytes {
		return fmt.Errorf("string of %d bytes is longer than %d", len(value), maxDirectIRIBytes)
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	if depth++; depth > ap.MaxObjectNestingDepth {
		return fmt.Errorf("nested deeper than %d", ap.MaxObjectNestingDepth)
	}
	switch delim {
	case '[':
		for dec.More() {
			if err := checkBodyValue(dec, depth, "", text, numberText); err != nil {
				return err
			}
		}
	case '{':
		seen := map[string]bool{}
		for dec.More() {
			keyToken, err := dec.Token()
			if err != nil {
				return err
			}
			member, _ := keyToken.(string)
			folded := foldKey(member)
			if seen[folded] {
				return fmt.Errorf("key %q appears twice under case folding", member)
			}
			seen[folded] = true
			if field, ok := objectFieldNames[folded]; ok && field != member {
				return fmt.Errorf("key %q is a case variant of %q", member, field)
			}
			if err := checkBodyValue(dec, depth, member, textKeys[member] || languageMapKeys[key], numberText); err != nil {
				return err
			}
		}
	}
	// The closing delimiter.
	if _, err := dec.Token(); err != nil && !stderrors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// maxDirectBodyBytes caps every admitted direct body that is not a post, a
// comment or an edit of either: votes, their Undos, Deletes and Flags. Peers
// send these in a few hundred bytes; the cap bounds what the Group embeds and
// fans out under its signature to every follower.
const maxDirectBodyBytes = 64 << 10

// maxDirectCommentBodyBytes caps an admitted direct Create or Update of a
// Note or a Page. A comment at the lexicon's 10000 graphemes of four-byte
// characters carries its HTML content and its markdown source, past 64 KiB.
const maxDirectCommentBodyBytes = 256 << 10

// maxDirectBodyNumberLength caps the text of each number in a direct body.
// Peers' votes carry no long numbers; the cap keeps every number within what
// jsonb numeric holds (at most 16,383 fractional digits).
const maxDirectBodyNumberLength = 64

// maxDirectBodyNumberText caps the total length the body's numbers print to
// in jsonb (jsonbPrintedNumberLength).
const maxDirectBodyNumberText = 64 << 10

// maxNumberExponent is the largest exponent magnitude a direct body's
// number may carry: beyond float64's range (about ±308), which no peer
// emits.
const maxNumberExponent = 400

// jsonbPrintedNumberLength is an upper bound on the length jsonb prints the
// JSON number text as (every significant digit, plus one zero or digit per
// unit of exponent, plus sign and point), or false when its exponent
// magnitude passes maxNumberExponent.
func jsonbPrintedNumberLength(text string) (int, bool) {
	mantissa, exponentText, _ := strings.Cut(strings.ToLower(text), "e")
	exponent := 0
	if exponentText != "" {
		digits := strings.TrimLeft(strings.TrimLeft(exponentText, "+-"), "0")
		if len(digits) > 3 {
			return 0, false
		}
		if digits != "" {
			value, err := strconv.Atoi(digits)
			if err != nil || value > maxNumberExponent {
				return 0, false
			}
			exponent = value
		}
	}
	return len(mantissa) + exponent + 2, true
}

// foldKey maps s to one spelling per case-folding class: two strings have the
// same foldKey exactly when strings.EqualFold holds, the comparison
// encoding/json uses to match keys to fields.
func foldKey(s string) string {
	return strings.Map(func(r rune) rune {
		least := r
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			if f < least {
				least = f
			}
		}
		return least
	}, s)
}

// hasUnstorableEscape reports whether the JSON text body has a \u0000 escape
// or a surrogate escape that is not a high surrogate followed by a low one.
// Backslashes occur only inside strings in valid JSON, so the scan needs no
// string tracking.
func hasUnstorableEscape(body []byte) bool {
	for i := 0; i < len(body); i++ {
		if body[i] != '\\' {
			continue
		}
		if i+1 >= len(body) {
			return true
		}
		if body[i+1] != 'u' {
			i++
			continue
		}
		r := hex4(body, i+2)
		switch {
		case r < 0, r == 0:
			return true
		case r >= 0xD800 && r < 0xDC00:
			if i+11 >= len(body) || body[i+6] != '\\' || body[i+7] != 'u' {
				return true
			}
			if low := hex4(body, i+8); low < 0xDC00 || low >= 0xE000 {
				return true
			}
			i += 11
			continue
		case r >= 0xDC00 && r < 0xE000:
			return true
		}
		i += 5
	}
	return false
}

// hex4 is the value of the four hex digits at body[at:], or -1.
func hex4(body []byte, at int) rune {
	if at+4 > len(body) {
		return -1
	}
	var r rune
	for _, c := range body[at : at+4] {
		r <<= 4
		switch {
		case c >= '0' && c <= '9':
			r |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			r |= rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			r |= rune(c-'A') + 10
		default:
			return -1
		}
	}
	return r
}

// maxDirectIRIBytes caps every IRI the direct-delivery gate reads (the actor
// and signer, the activity id, the object, an Undo's inner id, actor and
// object, an embedded Note's attributedTo and inReplyTo, each address) and
// every string of a direct body that is not text (directBodyRefusal). Peers'
// IRIs are under 200 bytes; a few-KB one cannot be a key of the btree indexes
// on vote_events (voter_ap_id, subject_ap_id) and similar columns.
const maxDirectIRIBytes = 2048
