package identity

import (
	"context"
	stderrors "errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/idna"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// The DIDs holding handles in the fake store.
const (
	schemePersonDID      = "did:plc:schemeperson0000000000000"
	schemeOtherPersonDID = "did:plc:schemeotherperson00000000"
	schemeGroupDID       = "did:plc:schemegroup00000000000000"
)

// holdings maps each held handle to the actor holding it.
type holdings map[string]store.HandleHolder

// person marks handles held by the person schemePersonDID.
func (h holdings) person(handles ...string) holdings {
	return h.heldBy(schemePersonDID, store.ActorTypePerson, handles...)
}

// group marks handles held by the group schemeGroupDID.
func (h holdings) group(handles ...string) holdings {
	return h.heldBy(schemeGroupDID, store.ActorTypeGroup, handles...)
}

// deletedPerson marks handles held by the person schemePersonDID, tombstoned.
func (h holdings) deletedPerson(handles ...string) holdings {
	for _, handle := range handles {
		h[handle] = store.HandleHolder{DID: schemePersonDID, ActorType: store.ActorTypePerson, Deleted: true}
	}
	return h
}

// deletedGroup marks handles held by the group schemeGroupDID, tombstoned.
func (h holdings) deletedGroup(handles ...string) holdings {
	for _, handle := range handles {
		h[handle] = store.HandleHolder{DID: schemeGroupDID, ActorType: store.ActorTypeGroup, Deleted: true}
	}
	return h
}

// pendingPerson marks handles the person schemePersonDID holds only as its
// pending handle, not as its current handle.
func (h holdings) pendingPerson(handles ...string) holdings {
	for _, handle := range handles {
		h[handle] = store.HandleHolder{DID: schemePersonDID, ActorType: store.ActorTypePerson, Pending: true}
	}
	return h
}

func (h holdings) heldBy(did string, actorType store.ActorType, handles ...string) holdings {
	for _, handle := range handles {
		h[handle] = store.HandleHolder{DID: did, ActorType: actorType}
	}
	return h
}

type schemeActors struct {
	held holdings
}

func (a schemeActors) HandleTaken(_ context.Context, handle string) (bool, error) {
	_, held := a.held[handle]
	return held, nil
}

func (a schemeActors) HandleHolder(_ context.Context, handle string) (*store.HandleHolder, error) {
	holder, held := a.held[handle]
	if !held {
		return nil, nil
	}
	return &holder, nil
}

func newSchemeMinter(t *testing.T, held holdings, realActors ...store.BridgedActors) (*Minter, *atomic.Int64) {
	t.Helper()
	requests := new(atomic.Int64)
	plc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodPost || !strings.HasPrefix(r.URL.Path, "/did:plc:") {
			http.Error(w, "unexpected PLC request", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(plc.Close)

	rotationKey, err := atcrypto.GeneratePrivateKeyK256()
	require.NoError(t, err)
	var actors interface {
		HandleTaken(context.Context, string) (bool, error)
		HandleHolder(context.Context, string) (*store.HandleHolder, error)
	} = schemeActors{held: held}
	if len(realActors) != 0 {
		actors = realActors[0]
	}
	minter, err := NewMinter(MinterOptions{
		PLCDirectoryURL: plc.URL,
		BridgeHostname:  "tdpl.io",
		HandleZoneRoot:  "ap.tdpl.io",
		RotationKey:     rotationKey,
		Custodian:       testCustodian(t),
		Actors:          actors,
		HTTPClient:      ap.NewGuardedHTTPClient(true, 10*time.Second),
		Budget:          testBudget(t),
	})
	require.NoError(t, err)
	return minter, requests
}

func TestMintActor_SchemeStoredHandleAvailability(t *testing.T) {
	for _, tc := range []struct {
		name, seededHandle, username, instance, want string
	}{
		{"same host normalizes into occupied handle", "alice-b.lemmy.world.ap.tdpl.io", "Alice_B", "lemmy.world", "alice-b-2.lemmy.world.ap.tdpl.io"},
		{"different host keeps the unsuffixed label", "alice.lemmy.world.ap.tdpl.io", "alice", "lemmy.ml", "alice.lemmy.ml.ap.tdpl.io"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := testutil.DB(t)
			testutil.Truncate(t, db, "bridged_actors", "handle_claims")
			actors := store.NewBridgedActors(db)
			_, err := actors.UpsertActor(t.Context(), store.BridgedActor{
				APActorID: "https://lemmy.world/u/owner", ActorType: store.ActorTypePerson,
				DID: "did:plc:ewvi7nxzyoun6zhxrhs64oiz", Handle: tc.seededHandle,
				SigningKeyEncrypted: []byte("owner-key"), ConsentState: store.ConsentStateOK,
			})
			require.NoError(t, err)
			minter, _ := newSchemeMinter(t, nil, actors)
			minted, err := minter.MintActor(t.Context(), MintRequest{
				ActorType: store.ActorTypePerson, PreferredUsername: tc.username, Instance: tc.instance,
			})
			require.NoError(t, err)
			assert.Equal(t, tc.want, minted.Handle)
		})
	}
}

func TestMintActor_SchemeInstanceAndUsername(t *testing.T) {
	seventyAs := strings.Repeat("a", 70)
	for _, tc := range []struct {
		name, username, instance, want string
		actorType                      store.ActorType
		held                           holdings
	}{
		{"lowercase instance preserves dots", "alice", "Lemmy.World", "alice.lemmy.world.ap.tdpl.io", store.ActorTypePerson, nil},
		{"normalize username", "Alice_B", "lemmy.world", "alice-b.lemmy.world.ap.tdpl.io", store.ActorTypePerson, nil},
		{"group label is bare", "technology", "lemmy.world", "technology.lemmy.world.ap.tdpl.io", store.ActorTypeGroup, nil},
		{"group label follows normalization", "Rust_Lang", "lemmy.world", "rust-lang.lemmy.world.ap.tdpl.io", store.ActorTypeGroup, nil},
		{"person keeps unprefixed label", "technology", "lemmy.world", "technology.lemmy.world.ap.tdpl.io", store.ActorTypePerson, nil},
		{"person normalizing to c- gets u- prefix", "c_technology", "lemmy.world", "u-c-technology.lemmy.world.ap.tdpl.io", store.ActorTypePerson, nil},
		{"person named c stays unprefixed", "c", "lemmy.world", "c.lemmy.world.ap.tdpl.io", store.ActorTypePerson, nil},
		{"person starting with c but not c- stays unprefixed", "ctech", "lemmy.world", "ctech.lemmy.world.ap.tdpl.io", store.ActorTypePerson, nil},
		{"group label within label limit", seventyAs, "lemmy.world",
			strings.Repeat("a", 63) + ".lemmy.world.ap.tdpl.io", store.ActorTypeGroup, nil},
		{"group collision suffixes bare label", "technology", "lemmy.world",
			"technology-2.lemmy.world.ap.tdpl.io", store.ActorTypeGroup,
			holdings{}.group("technology.lemmy.world.ap.tdpl.io")},
		{"u- prefixed person collision suffixes prefixed label", "c_tech", "lemmy.world",
			"u-c-tech-2.lemmy.world.ap.tdpl.io", store.ActorTypePerson,
			holdings{}.person("u-c-tech.lemmy.world.ap.tdpl.io")},
		// A suffix must not turn a person's "c" into a community-style "c-" label.
		{"person c collision gets u- prefix", "c", "lemmy.world",
			"u-c-2.lemmy.world.ap.tdpl.io", store.ActorTypePerson,
			holdings{}.person("c.lemmy.world.ap.tdpl.io")},
		{"person c second collision gets u- prefix", "c", "lemmy.world",
			"u-c-3.lemmy.world.ap.tdpl.io", store.ActorTypePerson,
			holdings{}.person("c.lemmy.world.ap.tdpl.io", "u-c-2.lemmy.world.ap.tdpl.io")},
		{"group collision at label limit trims before suffix", seventyAs, "lemmy.world",
			strings.Repeat("a", 61) + "-2.lemmy.world.ap.tdpl.io", store.ActorTypeGroup,
			holdings{}.group(strings.Repeat("a", 63) + ".lemmy.world.ap.tdpl.io")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			minter, _ := newSchemeMinter(t, tc.held)
			identity, err := minter.MintActor(t.Context(), MintRequest{
				ActorType:         tc.actorType,
				PreferredUsername: tc.username,
				Instance:          tc.instance,
			})
			require.NoError(t, err)
			assert.Equal(t, tc.want, identity.Handle)
			for _, label := range strings.Split(identity.Handle, ".") {
				assert.LessOrEqual(t, len(label), 63)
			}
		})
	}
}

func TestMintActor_SchemeUnicodeAndFallback(t *testing.T) {
	for _, tc := range []struct {
		name, username, want string
		actorType            store.ActorType // empty means person
	}{
		{"Japanese", "日本語", "xn--wgv71a119e.lemmy.world.ap.tdpl.io", ""},
		{"ideographic zero", "〇", "xn--w6j.lemmy.world.ap.tdpl.io", ""},
		{"uppercase umlauts", "ÄÖ", "xn--4ca0b.lemmy.world.ap.tdpl.io", ""},
		{"combining umlauts", "äö", "xn--4ca0b.lemmy.world.ap.tdpl.io", ""},
		{"mixed ASCII and CJK", "A日本_B", "a-b.lemmy.world.ap.tdpl.io", ""},
		{"underscores", "___", "ubda251550b.lemmy.world.ap.tdpl.io", ""},
		{"punctuation", "-.-", "uc3ba3324f6.lemmy.world.ap.tdpl.io", ""},
		{"CJK with underscore", "日本_語", "u694f007a01.lemmy.world.ap.tdpl.io", ""},
		{"emoji", "🦀🦀", "u3236f8cd56.lemmy.world.ap.tdpl.io", ""},
		{"symbols", "☃☃", "u9105a15f2a.lemmy.world.ap.tdpl.io", ""},
		{"fullwidth ASCII", "Ａ", "u3075754175.lemmy.world.ap.tdpl.io", ""},
		{"CJK with dot", "日本.語", "u51f13b1424.lemmy.world.ap.tdpl.io", ""},
		// RFC 5892 §2.9 OldHangulJamo: Lo, but DISALLOWED under IDNA2008.
		{"old Hangul Jamo", "\u1100\u1100", "u0a77d591f7.lemmy.world.ap.tdpl.io", ""},
		// 32 distinct non-ASCII CJK characters need more than 59 punycode
		// characters, so their single xn-- label cannot fit within 63.
		// The hash prefix was computed independently from the exact UTF-8 bytes.
		{"overlong IDNA label", "天地玄黄宇宙洪荒日月盈昃辰宿列張寒來暑往秋收冬藏閏餘成歲律呂調陽", "u05e092abf1.lemmy.world.ap.tdpl.io", ""},
		{"group punycode label is bare", "日本", "xn--wgv71a.lemmy.world.ap.tdpl.io", store.ActorTypeGroup},
		{"group hash fallback label is bare", "😀", "uf0443a342c.lemmy.world.ap.tdpl.io", store.ActorTypeGroup},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actorType := tc.actorType
			if actorType == "" {
				actorType = store.ActorTypePerson
			}
			minter, _ := newSchemeMinter(t, nil)
			identity, err := minter.MintActor(t.Context(), MintRequest{
				ActorType:         actorType,
				PreferredUsername: tc.username,
				Instance:          "lemmy.world",
			})
			require.NoError(t, err)
			assert.Equal(t, tc.want, identity.Handle)
			_, err = syntax.ParseHandle(identity.Handle)
			assert.NoError(t, err)
		})
	}
}

func TestMintActor_SchemeLengthAndCollision(t *testing.T) {
	host := strings.Repeat("x", 63) + "." + strings.Repeat("y", 63) + "." +
		strings.Repeat("z", 63) + "." + strings.Repeat("w", 29)
	require.Len(t, host, 221) // 20 bytes remain for the user label.
	username := strings.Repeat("a", 19) + "-" + strings.Repeat("b", 70)
	firstHandle := "aaaaaaaaaaaaaaaaaaa." + host + ".ap.tdpl.io"
	secondHandle := "aaaaaaaaaaaaaaaaaa-2." + host + ".ap.tdpl.io"
	held := holdings{}
	minter, _ := newSchemeMinter(t, held)
	request := MintRequest{
		ActorType:         store.ActorTypePerson,
		PreferredUsername: username,
		Instance:          host,
	}

	for _, tc := range []struct{ name, want string }{
		{"trim at boundary", firstHandle},
		{"suffix after trimming", secondHandle},
	} {
		t.Run(tc.name, func(t *testing.T) {
			identity, err := minter.MintActor(t.Context(), request)
			require.NoError(t, err)
			assert.Equal(t, tc.want, identity.Handle)
			assert.LessOrEqual(t, len(identity.Handle), 253)
			for _, label := range strings.Split(identity.Handle, ".") {
				assert.LessOrEqual(t, len(label), 63)
			}
			_, err = syntax.ParseHandle(identity.Handle)
			assert.NoError(t, err)
		})
		held.person(firstHandle)
	}
}

func TestMintActor_SchemePunycodeLabelIsNeverSuffixedOrTruncated(t *testing.T) {
	longHost := strings.Repeat("x", 63) + "." + strings.Repeat("y", 63) + "." +
		strings.Repeat("z", 63) + "." + strings.Repeat("w", 37)
	require.Len(t, longHost, 229) // 12 bytes remain for the user label.
	prefixHost := strings.Repeat("x", 63) + "." + strings.Repeat("y", 63) + "." +
		strings.Repeat("z", 63) + "." + strings.Repeat("w", 35)
	require.Len(t, prefixHost, 227) // 14 bytes remain for the user label.
	for _, tc := range []struct {
		name, username, instance, want string
		actorType                      store.ActorType
		held                           holdings
	}{
		// "xn--wgv71a119e-2" no longer decodes: punycode reads its last '-'
		// as the delimiter. The colliding name falls back to the hash.
		{"collision suffixes the hash", "日本語", "lemmy.world", "u77710aedc7-2.lemmy.world.ap.tdpl.io",
			store.ActorTypePerson, holdings{}.person("xn--wgv71a119e.lemmy.world.ap.tdpl.io")},
		// Truncating "xn--wgv71a119e" to 12 bytes decodes to other text.
		{"long host truncates the hash", "日本語", longHost, "u77710aedc7." + longHost + ".ap.tdpl.io",
			store.ActorTypePerson, nil},
		// "ucf2abf0c5b" is the first 10 hex of sha256("日本"), computed independently.
		{"group collision suffixes the hash", "日本", "lemmy.world", "ucf2abf0c5b-2.lemmy.world.ap.tdpl.io",
			store.ActorTypeGroup, holdings{}.group("xn--wgv71a.lemmy.world.ap.tdpl.io")},
		// "xn--wgv71a119e" (14) fits the budget exactly: a group label is bare.
		{"group punycode fits the budget without a prefix", "日本語", prefixHost, "xn--wgv71a119e." + prefixHost + ".ap.tdpl.io",
			store.ActorTypeGroup, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			minter, _ := newSchemeMinter(t, tc.held)
			identity, err := minter.MintActor(t.Context(), MintRequest{
				ActorType:         tc.actorType,
				PreferredUsername: tc.username,
				Instance:          tc.instance,
			})
			require.NoError(t, err)
			assert.Equal(t, tc.want, identity.Handle)
			assert.LessOrEqual(t, len(identity.Handle), 253)
			userLabel, _, _ := strings.Cut(identity.Handle, ".")
			if tc.actorType == store.ActorTypeGroup {
				userLabel = strings.TrimPrefix(userLabel, "c-")
			}
			if strings.HasPrefix(userLabel, "xn--") {
				_, err := idna.Lookup.ToUnicode(userLabel)
				assert.NoError(t, err, "punycode user label must decode")
			} else {
				assert.Regexp(t, `^u[0-9a-f]{10}(-[0-9]+)?$`, userLabel)
			}
		})
	}
}

func TestMintActor_SchemeRejectsIPAndPortHostsBeforePLC(t *testing.T) {
	for _, instance := range []string{"2001:db8::1", "127.0.0.1", "example.com:8443"} {
		t.Run(instance, func(t *testing.T) {
			minter, requests := newSchemeMinter(t, nil)
			_, err := minter.MintActor(t.Context(), MintRequest{
				ActorType:         store.ActorTypePerson,
				PreferredUsername: "alice",
				Instance:          instance,
			})
			require.Error(t, err)
			assert.True(t, errors.IsValidation(err), "got %v", err)
			assert.Zero(t, requests.Load())
		})
	}
}

func TestMintActor_SchemeHostTooLongBeforePLC(t *testing.T) {
	for _, tc := range []struct {
		name      string
		host      string
		length    int
		actorType store.ActorType
	}{
		// With zone (10), one label and two dots (3), the total is 254.
		{"one byte over", strings.Repeat("x", 63) + "." + strings.Repeat("y", 63) + "." +
			strings.Repeat("z", 63) + "." + strings.Repeat("w", 49), 241, store.ActorTypePerson},
		// Leaves a negative budget for the user label.
		{"far over", strings.Repeat("x", 63) + "." + strings.Repeat("y", 63) + "." +
			strings.Repeat("z", 63) + "." + strings.Repeat("w", 58), 250, store.ActorTypePerson},
		// The bare group label "a" (1), zone (10) and two dots total 254.
		{"group one byte over", strings.Repeat("x", 63) + "." + strings.Repeat("y", 63) + "." +
			strings.Repeat("z", 63) + "." + strings.Repeat("w", 49), 241, store.ActorTypeGroup},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Len(t, tc.host, tc.length)
			minter, requests := newSchemeMinter(t, nil)
			_, err := minter.MintActor(t.Context(), MintRequest{
				ActorType:         tc.actorType,
				PreferredUsername: "a",
				Instance:          tc.host,
			})
			require.Error(t, err)
			assert.True(t, errors.IsValidation(err), "got %v", err)
			assert.Zero(t, requests.Load())
		})
	}

	t.Run("exact fit", func(t *testing.T) {
		host := strings.Repeat("x", 63) + "." + strings.Repeat("y", 63) + "." +
			strings.Repeat("z", 63) + "." + strings.Repeat("w", 48)
		require.Len(t, host, 240)
		minter, _ := newSchemeMinter(t, nil)
		identity, err := minter.MintActor(t.Context(), MintRequest{
			ActorType:         store.ActorTypePerson,
			PreferredUsername: "alice",
			Instance:          host,
		})
		require.NoError(t, err)
		assert.Equal(t, "a."+host+".ap.tdpl.io", identity.Handle)
		assert.Len(t, identity.Handle, 253)
	})

	t.Run("group exact fit", func(t *testing.T) {
		host := strings.Repeat("x", 63) + "." + strings.Repeat("y", 63) + "." +
			strings.Repeat("z", 63) + "." + strings.Repeat("w", 48)
		require.Len(t, host, 240)
		minter, _ := newSchemeMinter(t, nil)
		identity, err := minter.MintActor(t.Context(), MintRequest{
			ActorType:         store.ActorTypeGroup,
			PreferredUsername: "a",
			Instance:          host,
		})
		require.NoError(t, err)
		assert.Equal(t, "a."+host+".ap.tdpl.io", identity.Handle)
		assert.Len(t, identity.Handle, 253)
	})
}

func TestHandleFor_RejectsUnknownActorType(t *testing.T) {
	for _, tc := range []struct {
		name      string
		actorType store.ActorType
	}{
		{"empty", ""},
		{"service", "service"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			minter, _ := newSchemeMinter(t, nil)
			handle, err := minter.HandleFor(t.Context(), tc.actorType, "alice", "lemmy.world")
			require.Error(t, err)
			assert.True(t, errors.IsValidation(err), "got %v", err)
			assert.Empty(t, handle)
		})
	}
}

// A group's label is bare. A group label that would start with "c-" or "u-"
// gets "c-" in front, so bare group labels never look prefixed. A group's bare
// label held by another group, or reserved by a group holding the legacy
// "c-" form, takes a suffix; any holder of a suffixed label makes it taken.
func TestMintActor_SchemeGroupLabels(t *testing.T) {
	for _, tc := range []struct {
		name, username, want string
		held                 holdings
	}{
		{"bare label", "Technology", "technology.lemmy.world.ap.tdpl.io", nil},
		{"group-held label takes a suffix", "Technology", "technology-2.lemmy.world.ap.tdpl.io",
			holdings{}.group("technology.lemmy.world.ap.tdpl.io")},
		{"suffixed label held by a person is skipped", "foo", "foo-3.lemmy.world.ap.tdpl.io",
			holdings{}.group("foo.lemmy.world.ap.tdpl.io").person("foo-2.lemmy.world.ap.tdpl.io")},
		{"label reserved by a legacy c- group takes a suffix", "foo", "foo-2.lemmy.world.ap.tdpl.io",
			holdings{}.group("c-foo.lemmy.world.ap.tdpl.io")},
		{"label starting c- gets c- in front", "c_foo", "c-c-foo.lemmy.world.ap.tdpl.io", nil},
		{"label starting u- gets c- in front", "u_foo", "c-u-foo.lemmy.world.ap.tdpl.io", nil},
		{"group u suffixed to u-2 gets c- in front", "u", "c-u-2.lemmy.world.ap.tdpl.io",
			holdings{}.group("u.lemmy.world.ap.tdpl.io")},
		{"group c suffixed to c-2 gets c- in front", "c", "c-c-2.lemmy.world.ap.tdpl.io",
			holdings{}.group("c.lemmy.world.ap.tdpl.io")},
		// Only a live person holding the bare label as its current handle is
		// displaced; any other person holder is an ordinary collision.
		{"bare label held by a deleted person takes a suffix", "foo", "foo-2.lemmy.world.ap.tdpl.io",
			holdings{}.deletedPerson("foo.lemmy.world.ap.tdpl.io")},
		{"bare label held only as a person's pending handle takes a suffix", "foo", "foo-2.lemmy.world.ap.tdpl.io",
			holdings{}.pendingPerson("foo.lemmy.world.ap.tdpl.io")},
		// Pre-migration state: the person holds foo beside the legacy c-foo
		// group, which reserves foo; the person is not displaced.
		{"bare label held by a person beside a legacy c- group takes a suffix", "foo", "foo-2.lemmy.world.ap.tdpl.io",
			holdings{}.person("foo.lemmy.world.ap.tdpl.io").group("c-foo.lemmy.world.ap.tdpl.io")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			minter, _ := newSchemeMinter(t, tc.held)
			identity, err := minter.MintActor(t.Context(), MintRequest{
				ActorType: store.ActorTypeGroup, PreferredUsername: tc.username, Instance: "lemmy.world",
			})
			require.NoError(t, err)
			assert.Equal(t, tc.want, identity.Handle)
		})
	}
}

// Communities have priority: a person whose first label L is held by a group,
// or reserved by a group holding "c-L" (L not starting "c-"/"u-"), gets "u-L".
// L held by a person suffixes as before, and group reservations apply to
// suffixed attempts too.
func TestMintActor_SchemePersonLabelsYieldToCommunities(t *testing.T) {
	for _, tc := range []struct {
		name, username, want string
		held                 holdings
	}{
		{"label held by a group", "technology", "u-technology.lemmy.world.ap.tdpl.io",
			holdings{}.group("technology.lemmy.world.ap.tdpl.io")},
		{"label reserved by a legacy c- group", "technology", "u-technology.lemmy.world.ap.tdpl.io",
			holdings{}.group("c-technology.lemmy.world.ap.tdpl.io")},
		// Only a live legacy c- group reserves the bare label.
		{"label beside a deleted legacy c- group stays bare", "technology", "technology.lemmy.world.ap.tdpl.io",
			holdings{}.deletedGroup("c-technology.lemmy.world.ap.tdpl.io")},
		{"u- label also taken", "technology", "u-technology-2.lemmy.world.ap.tdpl.io",
			holdings{}.group("technology.lemmy.world.ap.tdpl.io").person("u-technology.lemmy.world.ap.tdpl.io")},
		{"label held by a person suffixes", "technology", "technology-2.lemmy.world.ap.tdpl.io",
			holdings{}.person("technology.lemmy.world.ap.tdpl.io")},
		// "u-foo" is not an eligible bare group label, so c-u-foo reserves nothing.
		{"person u_foo beside group c-u-foo keeps u-foo", "u_foo", "u-foo.lemmy.world.ap.tdpl.io",
			holdings{}.group("c-u-foo.lemmy.world.ap.tdpl.io")},
		{"suffixed label reserved by a legacy c- group is skipped", "foo", "foo-3.lemmy.world.ap.tdpl.io",
			holdings{}.person("foo.lemmy.world.ap.tdpl.io").group("c-foo-2.lemmy.world.ap.tdpl.io")},
		{"person label starting c- gets u-", "c_tech", "u-c-tech.lemmy.world.ap.tdpl.io", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			minter, _ := newSchemeMinter(t, tc.held)
			identity, err := minter.MintActor(t.Context(), MintRequest{
				ActorType: store.ActorTypePerson, PreferredUsername: tc.username, Instance: "lemmy.world",
			})
			require.NoError(t, err)
			assert.Equal(t, tc.want, identity.Handle)
		})
	}
}

// A group whose bare label a person holds is not minted: the person must be
// displaced first, and nothing reaches the PLC directory.
func TestMintActor_SchemeGroupBareLabelHeldByPerson(t *testing.T) {
	minter, requests := newSchemeMinter(t, holdings{}.person("foo.lemmy.world.ap.tdpl.io"))
	beforeSubmitCalled := false
	identity, err := minter.MintActor(t.Context(), MintRequest{
		ActorType: store.ActorTypeGroup, PreferredUsername: "foo", Instance: "lemmy.world",
		BeforeSubmit: func(context.Context) (bool, error) {
			beforeSubmitCalled = true
			return false, nil
		},
	})
	var held *HandleHeldByPersonError
	require.True(t, stderrors.As(err, &held), "want *HandleHeldByPersonError, got %v", err)
	assert.Equal(t, "foo.lemmy.world.ap.tdpl.io", held.Handle)
	assert.Equal(t, schemePersonDID, held.PersonDID)
	assert.Nil(t, identity)
	assert.False(t, beforeSubmitCalled, "no genesis may be prepared for submission")
	assert.Zero(t, requests.Load(), "no PLC request")
}

// A displaced person moves to "u-" plus their current label, suffixed when
// taken by another actor; a candidate the same person already holds is free.
// Truncation trims the base label, never the prefix or suffix, within the
// 63-byte label and 253-byte handle limits.
func TestDisplacedPersonHandle(t *testing.T) {
	longHost := strings.Repeat("x", 63) + "." + strings.Repeat("y", 63) + "." +
		strings.Repeat("z", 63) + "." + strings.Repeat("w", 29)
	require.Len(t, longHost, 221) // 20 bytes remain for the user label.
	sixtyThreeAs := strings.Repeat("a", 63)
	for _, tc := range []struct {
		name, current, want string
		held                holdings
	}{
		{"u- prefix", "foo.lemmy.world.ap.tdpl.io", "u-foo.lemmy.world.ap.tdpl.io", nil},
		{"suffixed current label keeps its suffix", "foo-2.lemmy.world.ap.tdpl.io",
			"u-foo-2.lemmy.world.ap.tdpl.io", nil},
		{"u- label held by another actor takes a suffix", "foo.lemmy.world.ap.tdpl.io",
			"u-foo-2.lemmy.world.ap.tdpl.io",
			holdings{}.heldBy(schemeOtherPersonDID, store.ActorTypePerson, "u-foo.lemmy.world.ap.tdpl.io")},
		{"u- label held by the same person is free", "foo.lemmy.world.ap.tdpl.io",
			"u-foo.lemmy.world.ap.tdpl.io",
			holdings{}.person("u-foo.lemmy.world.ap.tdpl.io")},
		{"63-byte label trims the base for the prefix", sixtyThreeAs + ".lemmy.world.ap.tdpl.io",
			"u-" + strings.Repeat("a", 61) + ".lemmy.world.ap.tdpl.io", nil},
		{"63-byte label trims the base for prefix and suffix", sixtyThreeAs + ".lemmy.world.ap.tdpl.io",
			"u-" + strings.Repeat("a", 59) + "-2.lemmy.world.ap.tdpl.io",
			holdings{}.heldBy(schemeOtherPersonDID, store.ActorTypePerson,
				"u-"+strings.Repeat("a", 61)+".lemmy.world.ap.tdpl.io")},
		{"long host trims the base to fit 253", "aaaaaaaaaaaaaaaaaaaa." + longHost + ".ap.tdpl.io",
			"u-aaaaaaaaaaaaaaaaaa." + longHost + ".ap.tdpl.io", nil},
		{"long host collision trims the base for the suffix", "aaaaaaaaaaaaaaaaaaaa." + longHost + ".ap.tdpl.io",
			"u-aaaaaaaaaaaaaaaa-2." + longHost + ".ap.tdpl.io",
			holdings{}.heldBy(schemeOtherPersonDID, store.ActorTypePerson,
				"u-aaaaaaaaaaaaaaaaaa."+longHost+".ap.tdpl.io")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			minter, requests := newSchemeMinter(t, tc.held)
			handle, err := minter.DisplacedPersonHandle(t.Context(), schemePersonDID, tc.current)
			require.NoError(t, err)
			assert.Equal(t, tc.want, handle)
			assert.LessOrEqual(t, len(handle), 253)
			_, err = syntax.ParseHandle(handle)
			assert.NoError(t, err)
			assert.Zero(t, requests.Load(), "computing the target writes nothing")
		})
	}
}
