package covesreports

import (
	"bytes"
	"context"
	stderrors "errors"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/repo"
)

// Fix round 1 (chunk 17): File's time budget, its permanent refusals and
// the over-MaxRetryWait return.

// testReport is a report by testReporterDID of the test subject.
var testReport = Report{ReporterDID: testReporterDID, SubjectURI: testSubjectURI, SubjectCID: testSubjectCID, Reason: "spam"}

// keysAnswering hands out err for every DID.
type keysAnswering struct{ err error }

func (k keysAnswering) SigningKey(context.Context, string, repo.KeyUse) (atcrypto.PrivateKey, error) {
	return nil, k.err
}

func newTestKey(t *testing.T) atcrypto.PrivateKey {
	t.Helper()
	key, err := atcrypto.GeneratePrivateKeyK256()
	require.NoError(t, err)
	return key
}

// A Retry-After above MaxRetryWait is not waited out in process: File
// returns at once with the asked wait, after one request.
func TestFileReturnsALongRetryAfterWithoutWaiting(t *testing.T) {
	endpoint := newFakeEndpoint(t, replyStatus(http.StatusTooManyRequests, "Retry-After", "60"), replyOK)
	client := newTestClientWith(t, endpoint, fixedKeys{did: testReporterDID, key: newTestKey(t)},
		func(options *Options) { options.MaxRetryWait = time.Second })
	start := time.Now()

	err := client.File(context.Background(), testReport)

	var limited *RateLimitedError
	require.ErrorAs(t, err, &limited)
	assert.Equal(t, 60*time.Second, limited.RetryAfter)
	assert.Len(t, endpoint.received(), 1, "one request")
	assert.Less(t, time.Since(start), time.Second, "no in-process wait")
}

// File never starts a wait that would cross its context's deadline: a 429
// returns its *RateLimitedError (so the event parks) and a 5xx its
// ordinary error, before the deadline and after one request.
func TestFileStaysWithinItsContextDeadline(t *testing.T) {
	rows := []struct {
		name    string
		reply   func(http.ResponseWriter)
		adjust  func(*Options)
		limited bool
	}{
		{name: "429 whose Retry-After would cross the deadline",
			reply: replyStatus(http.StatusTooManyRequests, "Retry-After", "2"), limited: true},
		{name: "503 whose backoff would cross the deadline",
			reply:  replyStatus(http.StatusServiceUnavailable, "", ""),
			adjust: func(options *Options) { options.Backoff = 2 * time.Second }},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			endpoint := newFakeEndpoint(t, row.reply, replyOK)
			client := newTestClientWith(t, endpoint, fixedKeys{did: testReporterDID, key: newTestKey(t)}, row.adjust)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			err := client.File(ctx, testReport)

			require.Error(t, err)
			assert.NoError(t, ctx.Err(), "File returned before its deadline")
			assert.Len(t, endpoint.received(), 1, "one request")
			var limited *RateLimitedError
			assert.Equal(t, row.limited, stderrors.As(err, &limited), "a *RateLimitedError: %v", err)
			assert.NotErrorIs(t, err, ErrUnfileable)
		})
	}
}

// A context ended during a 429's wait returns the pending
// *RateLimitedError, not the context's error, so the event parks.
func TestFileCancelledDuringARateLimitWaitReturnsTheRateLimit(t *testing.T) {
	endpoint := newFakeEndpoint(t, replyStatus(http.StatusTooManyRequests, "Retry-After", "5"), replyOK)
	client := newTestClientWith(t, endpoint, fixedKeys{did: testReporterDID, key: newTestKey(t)}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	timer := time.AfterFunc(200*time.Millisecond, cancel)
	defer timer.Stop()

	err := client.File(ctx, testReport)

	var limited *RateLimitedError
	require.ErrorAs(t, err, &limited)
	assert.Equal(t, 5*time.Second, limited.RetryAfter)
	assert.Len(t, endpoint.received(), 1, "one request")
}

// Coves's answers: a sustained 503 spends every attempt and ends in an
// ordinary error; a 400 is ErrRejected and any other 4xx but 429
// ErrUnfileable, each after one request, carrying Coves's XRPC error.
func TestFileClassifiesCovesAnswers(t *testing.T) {
	rows := []struct {
		name         string
		status       int
		wantRequests int
		wantErr      error
	}{
		{name: "sustained 503", status: http.StatusServiceUnavailable, wantRequests: 3},
		{name: "400", status: http.StatusBadRequest, wantRequests: 1, wantErr: ErrRejected},
		{name: "401", status: http.StatusUnauthorized, wantRequests: 1, wantErr: ErrUnfileable},
		{name: "403", status: http.StatusForbidden, wantRequests: 1, wantErr: ErrUnfileable},
		{name: "404", status: http.StatusNotFound, wantRequests: 1, wantErr: ErrUnfileable},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			endpoint := newFakeEndpoint(t, replyStatus(row.status, "", ""))
			client := newTestClientWith(t, endpoint, fixedKeys{did: testReporterDID, key: newTestKey(t)},
				func(options *Options) { options.Attempts = 3 })

			err := client.File(context.Background(), testReport)

			require.Error(t, err)
			assert.Len(t, endpoint.received(), row.wantRequests)
			var limited *RateLimitedError
			assert.False(t, stderrors.As(err, &limited), "not a rate limit: %v", err)
			if row.wantErr == nil {
				assert.NotErrorIs(t, err, ErrRejected)
				assert.NotErrorIs(t, err, ErrUnfileable)
				return
			}
			assert.ErrorIs(t, err, row.wantErr)
			var refused *RefusedError
			require.ErrorAs(t, err, &refused)
			assert.Equal(t, RefusedError{Status: row.status, Code: "Refused", Message: "scripted"}, *refused)
		})
	}
}

// A reporter whose key is tombstoned or not escrowed, or whose DID cannot
// issue a token, is ErrUnfileable with no request; a key store failure is
// an ordinary error.
func TestFileWithoutAUsableKey(t *testing.T) {
	rows := []struct {
		name       string
		keys       SigningKeys
		reporter   string
		unfileable bool
	}{
		{name: "key tombstoned", keys: keysAnswering{errors.NewTombstonedError("bridged_actor", testReporterDID)},
			reporter: testReporterDID, unfileable: true},
		{name: "key not escrowed", keys: keysAnswering{errors.NewNotFoundError("signing_key", testReporterDID)},
			reporter: testReporterDID, unfileable: true},
		{name: "reporter DID cannot issue a token", keys: fixedKeys{did: "not-a-did", key: newTestKey(t)},
			reporter: "not-a-did", unfileable: true},
		{name: "key store failure", keys: keysAnswering{stderrors.New("connection reset")},
			reporter: testReporterDID},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			endpoint := newFakeEndpoint(t)
			client := newTestClientWith(t, endpoint, row.keys, nil)
			report := testReport
			report.ReporterDID = row.reporter

			err := client.File(context.Background(), report)

			require.Error(t, err)
			assert.Equal(t, row.unfileable, stderrors.Is(err, ErrUnfileable), "ErrUnfileable: %v", err)
			assert.Empty(t, endpoint.received(), "nothing is sent")
		})
	}
}

// New refuses a labeler DID that is not a DID: every token would name a
// wrong audience.
func TestNewRefusesAnInvalidLabelerDID(t *testing.T) {
	for _, labeler := range []string{"", "coves.test", "did:web"} {
		_, err := New(Options{AppViewURL: "http://coves.test", LabelerDID: labeler, Keys: keysAnswering{}})
		assert.Error(t, err, "labeler %q", labeler)
	}
}

// Suggestion 7 (final review r5): no log line names the reporter's DID: not
// the retry Warn, not the 401/403 Error. The subject is enough to trace a
// report, and the reporter is a user.
func TestFileNeverLogsTheReporter(t *testing.T) {
	key, err := atcrypto.GeneratePrivateKeyK256()
	require.NoError(t, err)
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var logs bytes.Buffer
			endpoint := newFakeEndpoint(t, replyStatus(http.StatusInternalServerError, "", ""),
				replyStatus(status, "", ""))
			client := newTestClientWith(t, endpoint, fixedKeys{did: testReporterDID, key: key}, func(options *Options) {
				options.Logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			})

			err := client.File(context.Background(), testReport)
			require.Error(t, err)

			require.Contains(t, logs.String(), "retrying createReport", "the retry is logged")
			require.Contains(t, logs.String(), "refused the reporter's token", "the refusal is logged")
			assert.NotContains(t, logs.String(), testReporterDID, "no line names the reporter")
		})
	}
}
