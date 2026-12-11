package covesreports

import (
	"context"
	"encoding/base64"
	"encoding/json"
	stderrors "errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/repo"
)

const (
	testReporterDID = "did:plc:reporterbob00000000000001"
	testOtherDID    = "did:plc:reportercarol000000000001"
	testLabelerDID  = "did:web:coves.test"
	testSubjectURI  = "at://did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1"
	testSubjectCID  = "bafyreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy"
)

// directoryWith is a mock identity directory holding did with key's public
// key as its #atproto key.
func directoryWith(t *testing.T, did string, key atcrypto.PrivateKey) *identity.MockDirectory {
	t.Helper()
	public, err := key.PublicKey()
	require.NoError(t, err)
	directory := identity.NewMockDirectory()
	directory.Insert(identity.Identity{
		DID:    syntax.DID(did),
		Handle: syntax.HandleInvalid,
		Keys: map[string]identity.VerificationMethod{
			"atproto": {Type: "Multikey", PublicKeyMultibase: public.Multibase()},
		},
	})
	return directory
}

// tokenClaims decodes a JWT's payload without verifying it.
func tokenClaims(t *testing.T, token string) map[string]any {
	t.Helper()
	parts := strings.Split(token, ".")
	require.Len(t, parts, 3, "a compact JWT")
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	require.NoError(t, err)
	var claims map[string]any
	require.NoError(t, json.Unmarshal(payload, &claims))
	return claims
}

// B1: the service-auth token verifies, as indigo's validator checks it, as
// the reporter's createReport on the labeler, with a near expiry; checked
// against another DID's key it does not verify.
func TestServiceAuthTokenVerifiesAsTheReporter(t *testing.T) {
	ctx := context.Background()
	key, err := atcrypto.GeneratePrivateKeyK256()
	require.NoError(t, err)
	otherKey, err := atcrypto.GeneratePrivateKeyK256()
	require.NoError(t, err)
	lxm := syntax.NSID("com.atproto.moderation.createReport")

	before := time.Now()
	token, err := ServiceAuthToken(testReporterDID, testLabelerDID, key)
	require.NoError(t, err)

	validator := auth.ServiceAuthValidator{
		Audience: "did:web:coves.test#atproto_labeler",
		Dir:      directoryWith(t, testReporterDID, key),
	}
	issuer, err := validator.Validate(ctx, token, &lxm)
	require.NoError(t, err, "the token verifies against the reporter's key")
	assert.Equal(t, syntax.DID(testReporterDID), issuer)

	exp, ok := tokenClaims(t, token)["exp"].(float64)
	require.True(t, ok, "the token carries a numeric exp")
	expiry := time.Unix(int64(exp), 0)
	assert.True(t, expiry.After(before), "exp %s is in the future", expiry)
	assert.False(t, expiry.After(before.Add(5*time.Minute)), "exp %s is within five minutes", expiry)

	wrongKey := auth.ServiceAuthValidator{
		Audience: "did:web:coves.test#atproto_labeler",
		Dir:      directoryWith(t, testReporterDID, otherKey),
	}
	_, err = wrongKey.Validate(ctx, token, &lxm)
	assert.Error(t, err, "the token does not verify against another key")
}

// fixedKeys hands out one key for the reporter.
type fixedKeys struct {
	did string
	key atcrypto.PrivateKey
}

func (k fixedKeys) SigningKey(_ context.Context, did string, _ repo.KeyUse) (atcrypto.PrivateKey, error) {
	if did != k.did {
		return nil, stderrors.New("no key for " + did)
	}
	return k.key, nil
}

// reportRequest is one request the fake createReport endpoint received.
type reportRequest struct {
	path          string
	authorization string
	body          map[string]any
	at            time.Time
}

// fakeEndpoint is an httptest createReport endpoint answering with replies
// in order (the last repeats), recording each request. Its handler runs on
// the server goroutine, so it records rather than asserts.
type fakeEndpoint struct {
	server   *httptest.Server
	mu       sync.Mutex
	replies  []func(http.ResponseWriter)
	requests []reportRequest
}

func newFakeEndpoint(t *testing.T, replies ...func(http.ResponseWriter)) *fakeEndpoint {
	t.Helper()
	endpoint := &fakeEndpoint{replies: replies}
	endpoint.server = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		endpoint.mu.Lock()
		endpoint.requests = append(endpoint.requests, reportRequest{
			path: r.URL.Path, authorization: r.Header.Get("Authorization"), body: body, at: time.Now(),
		})
		reply := replyOK
		if n := len(endpoint.requests); len(endpoint.replies) > 0 {
			reply = endpoint.replies[min(n, len(endpoint.replies))-1]
		}
		endpoint.mu.Unlock()
		reply(rw)
	}))
	t.Cleanup(endpoint.server.Close)
	return endpoint
}

func (e *fakeEndpoint) received() []reportRequest {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]reportRequest(nil), e.requests...)
}

func replyOK(rw http.ResponseWriter) {
	rw.Header().Set("Content-Type", "application/json")
	_, _ = rw.Write([]byte(`{"id":1,"reasonType":"com.atproto.moderation.defs#reasonOther",` +
		`"subject":{"$type":"com.atproto.repo.strongRef"},"reportedBy":"` + testReporterDID +
		`","createdAt":"2026-12-06T12:00:00Z"}`))
}

func replyStatus(status int, header, value string) func(http.ResponseWriter) {
	return func(rw http.ResponseWriter) {
		if header != "" {
			rw.Header().Set(header, value)
		}
		rw.Header().Set("Content-Type", "application/json")
		rw.WriteHeader(status)
		_, _ = rw.Write([]byte(`{"error":"Refused","message":"scripted"}`))
	}
}

// replyHangUp closes the connection without answering.
func replyHangUp(rw http.ResponseWriter) {
	hijacker, ok := rw.(http.Hijacker)
	if !ok {
		return
	}
	conn, _, err := hijacker.Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

// newTestClient is a Client filing on endpoint as testReporterDID with key,
// with a 10ms first backoff.
func newTestClient(t *testing.T, endpoint *fakeEndpoint, key atcrypto.PrivateKey) *Client {
	t.Helper()
	return newTestClientWith(t, endpoint, fixedKeys{did: testReporterDID, key: key}, nil)
}

// newTestClientWith is newTestClient over keys; adjust, when not nil,
// changes the options.
func newTestClientWith(t *testing.T, endpoint *fakeEndpoint, keys SigningKeys, adjust func(*Options)) *Client {
	t.Helper()
	options := Options{
		AppViewURL: endpoint.server.URL,
		LabelerDID: testLabelerDID,
		HTTPClient: endpoint.server.Client(),
		Keys:       keys,
		Backoff:    10 * time.Millisecond,
	}
	if adjust != nil {
		adjust(&options)
	}
	client, err := New(options)
	require.NoError(t, err)
	return client
}

// B2: File sends the reporter's text cut to its first 1000 runes on a rune
// boundary, with reasonType #reasonOther and the subject's strongRef; text
// of at most 1000 runes goes unchanged.
func TestFileSendsTheReasonCutTo1000Runes(t *testing.T) {
	// Runes of one to four bytes: "a" (1), "é" (2), "€" (3), "😀" (4).
	const head, unit, tail = "é", "😀a€é", "😀a€"
	cut := head + strings.Repeat(unit, 249) + tail // 1 + 996 + 3 = 1000 runes
	rows := []struct {
		name, reason, want string
	}{
		{"1200 runes", head + strings.Repeat(unit, 299) + tail, cut},
		{"exactly 1000 runes", cut, cut},
		{"short", "spam: buy now", "spam: buy now"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			key, err := atcrypto.GeneratePrivateKeyK256()
			require.NoError(t, err)
			endpoint := newFakeEndpoint(t)
			client := newTestClient(t, endpoint, key)

			require.NoError(t, client.File(context.Background(), Report{
				ReporterDID: testReporterDID, SubjectURI: testSubjectURI, SubjectCID: testSubjectCID, Reason: row.reason,
			}))

			requests := endpoint.received()
			require.Len(t, requests, 1, "one createReport request")
			assert.Equal(t, "/xrpc/com.atproto.moderation.createReport", requests[0].path)
			assert.Equal(t, map[string]any{
				"reasonType": "com.atproto.moderation.defs#reasonOther",
				"reason":     row.want,
				"subject": map[string]any{
					"$type": "com.atproto.repo.strongRef",
					"uri":   testSubjectURI,
					"cid":   testSubjectCID,
				},
			}, requests[0].body)
			reason, _ := requests[0].body["reason"].(string)
			assert.True(t, utf8.ValidString(reason), "the reason is valid UTF-8")
			assert.True(t, strings.HasPrefix(requests[0].authorization, "Bearer "), "a bearer token")
		})
	}
}

// B3: File retries a transport failure and 429s (honouring an HTTP-date
// Retry-After) and files once; a 400 is ErrRejected after one request.
func TestFileRetriesTransientFailuresAndStopsOnRejection(t *testing.T) {
	report := Report{ReporterDID: testReporterDID, SubjectURI: testSubjectURI, SubjectCID: testSubjectCID, Reason: "spam"}
	rows := []struct {
		name string
		// replies returns the endpoint's script and the earliest time the
		// second request may arrive (zero: unconstrained).
		replies      func() ([]func(http.ResponseWriter), time.Time)
		wantErr      error
		wantRequests int
	}{
		{name: "connection closed before answering, then 200",
			replies: func() ([]func(http.ResponseWriter), time.Time) {
				return []func(http.ResponseWriter){replyHangUp, replyOK}, time.Time{}
			},
			wantRequests: 2},
		{name: "429 without Retry-After, then 200",
			replies: func() ([]func(http.ResponseWriter), time.Time) {
				return []func(http.ResponseWriter){replyStatus(http.StatusTooManyRequests, "", ""), replyOK}, time.Time{}
			},
			wantRequests: 2},
		{name: "429 with an HTTP-date Retry-After two seconds ahead, then 200",
			replies: func() ([]func(http.ResponseWriter), time.Time) {
				retryAt := time.Now().Add(2 * time.Second).UTC().Truncate(time.Second)
				return []func(http.ResponseWriter){
					replyStatus(http.StatusTooManyRequests, "Retry-After", retryAt.Format(http.TimeFormat)), replyOK,
				}, retryAt
			},
			wantRequests: 2},
		{name: "400",
			replies: func() ([]func(http.ResponseWriter), time.Time) {
				return []func(http.ResponseWriter){replyStatus(http.StatusBadRequest, "", "")}, time.Time{}
			},
			wantErr:      ErrRejected,
			wantRequests: 1},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			key, err := atcrypto.GeneratePrivateKeyK256()
			require.NoError(t, err)
			replies, notBefore := row.replies()
			endpoint := newFakeEndpoint(t, replies...)
			client := newTestClient(t, endpoint, key)

			err = client.File(context.Background(), report)

			requests := endpoint.received()
			require.Len(t, requests, row.wantRequests, "requests the endpoint received")
			if row.wantErr != nil {
				assert.ErrorIs(t, err, row.wantErr)
				return
			}
			require.NoError(t, err, "filed once")
			if !notBefore.IsZero() {
				assert.False(t, requests[1].at.Before(notBefore),
					"the retry at %s is not before the Retry-After date %s", requests[1].at, notBefore)
			}
		})
	}
}
