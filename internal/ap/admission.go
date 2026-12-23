package ap

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// Response body caps per kind of fetch. A lower ClientOptions.MaxResponseBytes
// lowers them; collections and their pages use DefaultMaxResponseBytes.
const (
	// MaxActorResponseBytes caps FetchActor* and key lookups. Mbin's largest
	// Group is 20,000 graphemes sent twice (summary and source); as \u-escaped
	// flag emoji (24 bytes each) that is 960,000 bytes. PieFed's is 240,000.
	MaxActorResponseBytes = 1 << 20
	// MaxObjectResponseBytes caps FetchObject*. Mbin's largest entry is 35,000
	// graphemes sent three times (content, contentMap, source): 35,000 x 24 x 3
	// = 2,520,000 bytes.
	MaxObjectResponseBytes = 3 << 20
	// MaxDiscoveryResponseBytes caps WebFinger and nodeinfo answers, which are
	// a few KB.
	MaxDiscoveryResponseBytes = 128 << 10
)

// Decoded field caps, in bytes. A field of exactly its cap is kept.
const (
	// MaxPreferredUsernameBytes admits PieFed's 255 characters at 4 bytes each
	// (1,020).
	MaxPreferredUsernameBytes = 1 << 10
	// MaxPublicKeyPEMBytes admits any RSA key the signature check accepts: a
	// 4096-bit PEM is about 800 bytes.
	MaxPublicKeyPEMBytes = 8 << 10
	// MaxIRIBytes caps every id, reference and link.
	MaxIRIBytes = 8 << 10
	// MaxNameBytes caps Object.Name and Link.Name. The longest record title is
	// 3,000 bytes.
	MaxNameBytes = 8 << 10
	// MaxActorTextBytes caps an actor's summary, source and description, and
	// any other object's summary and description. Mbin's 20,000 graphemes are
	// 160,000 bytes as flag emoji.
	MaxActorTextBytes = 256 << 10
	// MaxContentBytes caps content, contentMap values and the source of
	// anything but an actor. The post lexicon allows 500,000 bytes; Lemmy's
	// 50,000 characters rendered as &quot; are 300,000.
	MaxContentBytes = 512 << 10
)

// Size refusals. Both wrap ErrPayloadShape, so errors.IsValidation holds.
var (
	ErrResponseTooLarge = fmt.Errorf("ap: response exceeds its size cap: %w", ErrPayloadShape)
	ErrFieldTooLarge    = fmt.Errorf("ap: field exceeds its size cap: %w", ErrPayloadShape)
)

// AdmissionError returns an error wrapping ErrFieldTooLarge when a field this
// object cannot be used without was over its cap and was cleared: its id; an
// actor's preferredUsername, inbox or publicKey; a Page's, Note's or
// Article's content or source. It says nothing about nested objects, which
// carry their own. Nil-safe.
func (o *Object) AdmissionError() error {
	if o == nil {
		return nil
	}
	return o.admissionErr
}

// PreferredUsernameRefused reports whether an actor's preferredUsername was
// over its cap and was cleared, whichever field AdmissionError names. An actor
// sent without one is not refused. Nil-safe.
func (o *Object) PreferredUsernameRefused() bool {
	return o != nil && o.preferredUsernameRefused
}

// OptOutText returns the actor summary and source text dropped for being over
// MaxActorTextBytes, so the #nobridge/#nobot check can still read it. Nil-safe.
func (o *Object) OptOutText() string {
	if o == nil {
		return ""
	}
	return o.optOutText
}

// applyFieldCaps enforces the field caps on a decoded object. Nested objects
// and links were capped by their own UnmarshalJSON.
func (o *Object) applyFieldCaps() {
	cut(&o.Name, MaxNameBytes)
	if size := len(o.ID); clearOver(&o.ID, MaxIRIBytes) {
		o.refuse("id", size, MaxIRIBytes)
	}
	for _, iri := range []*string{&o.Outbox, &o.Followers, &o.Following, &o.Featured, &o.Moderators, &o.PartOf} {
		clearOver(iri, MaxIRIBytes)
	}
	if o.Endpoints != nil {
		clearOver(&o.Endpoints.SharedInbox, MaxIRIBytes)
	}
	for language, text := range o.ContentMap {
		if len(text) > MaxContentBytes {
			o.ContentMap[language] = ""
		}
	}

	isActor := o.IsActor()
	identity := func(field string, value *string, limit int) {
		if size := len(*value); clearOver(value, limit) && isActor {
			o.refuse(field, size, limit)
		}
	}
	o.preferredUsernameRefused = isActor && len(o.PreferredUsername) > MaxPreferredUsernameBytes
	identity("preferredUsername", &o.PreferredUsername, MaxPreferredUsernameBytes)
	identity("inbox", &o.Inbox, MaxIRIBytes)
	if o.PublicKey != nil {
		identity("publicKey.id", &o.PublicKey.ID, MaxIRIBytes)
		identity("publicKey.owner", &o.PublicKey.Owner, MaxIRIBytes)
		identity("publicKey.publicKeyPem", &o.PublicKey.PublicKeyPem, MaxPublicKeyPEMBytes)
	}

	source := new(string)
	if o.Source != nil {
		source = &o.Source.Content
	}
	if isActor {
		for _, text := range []*string{&o.Summary, source} {
			dropped := *text
			if !clearOver(text, MaxActorTextBytes) {
				continue
			}
			if o.optOutText != "" {
				o.optOutText += " "
			}
			o.optOutText += dropped
		}
		clearOver(&o.Description, MaxActorTextBytes)
		cut(&o.Content, MaxContentBytes)
		return
	}
	cut(&o.Summary, MaxActorTextBytes)
	cut(&o.Description, MaxActorTextBytes)
	switch o.Type {
	case TypePage, TypeNote, TypeArticle:
		// Refused, never cut: a record must not hold part of a body.
		if size := len(o.Content); clearOver(&o.Content, MaxContentBytes) {
			o.refuse("content", size, MaxContentBytes)
		}
		if size := len(*source); clearOver(source, MaxContentBytes) {
			o.refuse("source.content", size, MaxContentBytes)
		}
	default:
		cut(&o.Content, MaxContentBytes)
		cut(source, MaxContentBytes)
	}
}

// refuse records the first refused field.
func (o *Object) refuse(field string, size, limit int) {
	if o.admissionErr == nil {
		o.admissionErr = fmt.Errorf("ap: %s is %d bytes, over %d: %w", field, size, limit, ErrFieldTooLarge)
	}
}

// applyFieldCaps enforces the name and IRI caps on a decoded link.
func (l *Link) applyFieldCaps() {
	cut(&l.Name, MaxNameBytes)
	clearOver(&l.Href, MaxIRIBytes)
	clearOver(&l.URL, MaxIRIBytes)
}

// clearOver empties value and reports true when it is over limit bytes.
func clearOver(value *string, limit int) bool {
	if len(*value) <= limit {
		return false
	}
	*value = ""
	return true
}

// cut shortens text to at most limit bytes on a UTF-8 boundary. The kept part
// is copied, so the oversized original can be freed.
func cut(text *string, limit int) {
	if len(*text) <= limit {
		return
	}
	for limit > 0 && !utf8.RuneStart((*text)[limit]) {
		limit--
	}
	*text = strings.Clone((*text)[:limit])
}
