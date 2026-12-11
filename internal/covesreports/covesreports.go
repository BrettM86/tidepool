// Package covesreports files reports in a Coves community's report queue
// through com.atproto.moderation.createReport on the Coves labeler,
// authenticated with a service-auth token signed as the reporter.
package covesreports

import (
	"bytes"
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/auth"
	"github.com/bluesky-social/indigo/atproto/syntax"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/repo"
)

// CreateReportMethod is the XRPC method a report is filed through, and the
// lxm of its service-auth token.
const CreateReportMethod = "com.atproto.moderation.createReport"

// MaxReasonRunes is the longest reason Coves accepts, in runes.
const MaxReasonRunes = 1000

// ErrRejected marks a report Coves refused with a 400; it is permanent.
var ErrRejected = stderrors.New("covesreports: report rejected")

// ErrUnfileable marks a report that cannot be filed as asked and will not
// become fileable by retrying: Coves refused it with a 4xx other than 400
// and 429 (an erased reporter, an audience it does not serve, no route),
// the reporter's signing key is tombstoned or not escrowed, or no token can
// be issued for the reporter.
var ErrUnfileable = stderrors.New("covesreports: report cannot be filed")

// RefusedError is a refusal Coves answered: its status and the XRPC error
// body's error and message. It unwraps to ErrRejected for a 400 and to
// ErrUnfileable otherwise.
type RefusedError struct {
	Status        int
	Code, Message string
}

func (e *RefusedError) Error() string {
	return fmt.Sprintf("covesreports: createReport answered %d (%s: %s)", e.Status, e.Code, e.Message)
}

func (e *RefusedError) Unwrap() error {
	if e.Status == http.StatusBadRequest {
		return ErrRejected
	}
	return ErrUnfileable
}

// RateLimitedError is returned when Coves's 429s outlast File's in-process
// retries, ask for a wait longer than Options.MaxRetryWait or than File's
// context leaves, or when that context ends during a 429's wait.
// RetryAfter is the wait Coves asked for (or the backoff without one).
type RateLimitedError struct {
	RetryAfter time.Duration
}

func (e *RateLimitedError) Error() string {
	return fmt.Sprintf("covesreports: rate limited, retry after %s", e.RetryAfter)
}

// Report is one report to file: the reporter's DID, the subject's strongRef
// and the reporter's raw text.
type Report struct {
	ReporterDID, SubjectURI, SubjectCID, Reason string
}

// SigningKeys resolves a reporter's repo signing key (identity.ActorKeys).
type SigningKeys interface {
	SigningKey(ctx context.Context, did string, use repo.KeyUse) (atcrypto.PrivateKey, error)
}

// Options configures New.
type Options struct {
	AppViewURL, LabelerDID string
	HTTPClient             *http.Client
	Keys                   SigningKeys
	Logger                 *slog.Logger
	// Attempts is the in-process tries per File; 0 means 3.
	Attempts int
	// Backoff is the first retry wait without a Retry-After, doubling; 0
	// means 500ms.
	Backoff time.Duration
	// MaxRetryWait is the longest in-process wait; 0 means 30s.
	MaxRetryWait time.Duration
	// RequestTimeout bounds one request; 0 means 20s. File starts no wait
	// after which less than this is left before its context's deadline.
	RequestTimeout time.Duration
}

// Client files reports on the Coves AppView.
type Client struct {
	endpoint, labelerDID string
	http                 *http.Client
	keys                 SigningKeys
	logger               *slog.Logger
	attempts             int
	backoff, maxWait     time.Duration
	requestTimeout       time.Duration
}

// New builds a Client. A nil HTTPClient means the egress-guarded client
// with private addresses refused. The labeler DID must be a DID: it is
// every token's audience.
func New(opts Options) (*Client, error) {
	if _, err := syntax.ParseDID(opts.LabelerDID); err != nil {
		return nil, fmt.Errorf("covesreports: labeler DID: %w", err)
	}
	c := &Client{
		endpoint:       strings.TrimRight(opts.AppViewURL, "/") + "/xrpc/" + CreateReportMethod,
		labelerDID:     opts.LabelerDID,
		http:           opts.HTTPClient,
		keys:           opts.Keys,
		logger:         opts.Logger,
		attempts:       opts.Attempts,
		backoff:        opts.Backoff,
		maxWait:        opts.MaxRetryWait,
		requestTimeout: opts.RequestTimeout,
	}
	if c.http == nil {
		c.http = ap.NewGuardedHTTPClient(false, 0)
	}
	if c.logger == nil {
		c.logger = slog.Default()
	}
	if c.attempts <= 0 {
		c.attempts = 3
	}
	if c.backoff <= 0 {
		c.backoff = 500 * time.Millisecond
	}
	if c.maxWait <= 0 {
		c.maxWait = 30 * time.Second
	}
	if c.requestTimeout <= 0 {
		c.requestTimeout = 20 * time.Second
	}
	return c, nil
}

// File files r. Coves's 400 is a *RefusedError unwrapping to ErrRejected,
// its other 4xx answers but 429 one unwrapping to ErrUnfileable, as are a
// tombstoned or missing signing key and a token that cannot be built: none
// is retried. 5xx answers and transport failures are retried with a
// doubling backoff and end in an ordinary error; 429s are retried after
// their Retry-After (or the backoff) and end in a *RateLimitedError. File
// never starts a wait that would leave less than one request's time before
// ctx's deadline: it returns its last error instead, and a ctx ended during
// a 429's wait returns that *RateLimitedError.
//
// A request that got no answer may have been filed: retrying it can file
// the report twice (Coves takes no idempotency key).
func (c *Client) File(ctx context.Context, r Report) error {
	key, err := c.keys.SigningKey(ctx, r.ReporterDID, repo.KeyUseWrite)
	switch {
	case errors.IsTombstoned(err), errors.IsNotFound(err):
		return fmt.Errorf("%w: reporter signing key: %w", ErrUnfileable, err)
	case err != nil:
		return fmt.Errorf("covesreports: reporter signing key: %w", err)
	}
	body, err := json.Marshal(map[string]any{
		"reasonType": ReasonTypeOther,
		"reason":     ReportReason(r.Reason),
		"subject": map[string]string{
			"$type": "com.atproto.repo.strongRef",
			"uri":   r.SubjectURI,
			"cid":   r.SubjectCID,
		},
	})
	if err != nil {
		return fmt.Errorf("covesreports: encode report: %w", err)
	}
	deadline, bounded := ctx.Deadline()
	backoff := c.backoff
	var lastErr error
	var limited *RateLimitedError
	for attempt := 1; ; attempt++ {
		token, err := ServiceAuthToken(r.ReporterDID, c.labelerDID, key)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrUnfileable, err)
		}
		answer, err := c.post(ctx, token, body)
		wait := backoff
		backoff *= 2
		switch {
		case err != nil && ctx.Err() != nil && limited != nil:
			return limited
		case err != nil:
			lastErr = fmt.Errorf("covesreports: createReport: %w", err)
		case answer.status >= 200 && answer.status < 300:
			return nil
		case answer.status == http.StatusTooManyRequests:
			if answer.retryAfter >= 0 {
				wait = answer.retryAfter
			}
			limited = &RateLimitedError{RetryAfter: wait}
			lastErr = limited
			if wait > c.maxWait {
				return lastErr
			}
		case answer.status >= 500:
			lastErr = fmt.Errorf("covesreports: createReport answered %d", answer.status)
		default:
			if answer.status == http.StatusUnauthorized || answer.status == http.StatusForbidden {
				// Likely a configuration fault (the audience) or an erased
				// reporter.
				c.logger.Error("covesreports: createReport refused the reporter's token",
					"subject", r.SubjectURI, "status", answer.status,
					"audience", c.labelerDID+"#atproto_labeler", "coves_error", answer.code)
			}
			return &RefusedError{Status: answer.status, Code: answer.code, Message: answer.message}
		}
		if attempt >= c.attempts {
			return lastErr
		}
		if bounded && time.Until(deadline) < wait+c.requestTimeout {
			return lastErr
		}
		c.logger.Warn("covesreports: retrying createReport",
			"subject", r.SubjectURI,
			"attempt", attempt, "status", answer.status, "wait", wait, "error", lastErr)
		select {
		case <-ctx.Done():
			if limited != nil {
				return limited
			}
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// ReasonTypeOther is the reason type every report is filed under.
const ReasonTypeOther = "com.atproto.moderation.defs#reasonOther"

// maxErrorField bounds the XRPC error and message kept from a refusal.
const maxErrorField = 256

// answer is one createReport response: its status, its Retry-After wait
// (-1 when absent or unparseable) and, for a refusal, its XRPC error body.
type answer struct {
	status        int
	retryAfter    time.Duration
	code, message string
}

// post sends one createReport with token, within the request timeout.
func (c *Client) post(ctx context.Context, token string, body []byte) (answer, error) {
	ctx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return answer{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := c.http.Do(req)
	if err != nil {
		return answer{}, err
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()
	result := answer{status: resp.StatusCode, retryAfter: retryAfter(resp.Header.Get("Retry-After"))}
	if resp.StatusCode >= 400 {
		var xrpcError struct {
			Error   string `json:"error"`
			Message string `json:"message"`
		}
		if json.Unmarshal(raw, &xrpcError) == nil {
			result.code = truncate(xrpcError.Error, maxErrorField)
			result.message = truncate(xrpcError.Message, maxErrorField)
		}
	}
	return result, nil
}

// truncate is s cut to at most n bytes on a rune boundary.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// retryAfter parses a Retry-After value (delta-seconds or HTTP-date); -1
// when absent or unparseable, and the longest Duration when the seconds
// overflow one (as ap's parseRetryAfter).
func retryAfter(value string) time.Duration {
	if value == "" {
		return -1
	}
	if seconds, err := strconv.ParseInt(value, 10, 64); (err == nil || stderrors.Is(err, strconv.ErrRange)) && seconds >= 0 {
		if seconds > int64(math.MaxInt64/time.Second) {
			return math.MaxInt64
		}
		return time.Duration(seconds) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		return max(time.Until(at), 0)
	}
	return -1
}

// ServiceAuthToken is a service-auth JWT signed by key as reporterDID for
// the labeler labelerDID's createReport.
func ServiceAuthToken(reporterDID, labelerDID string, key atcrypto.PrivateKey) (string, error) {
	iss, err := syntax.ParseDID(reporterDID)
	if err != nil {
		return "", fmt.Errorf("covesreports: reporter DID: %w", err)
	}
	lxm := syntax.NSID(CreateReportMethod)
	return auth.SignServiceAuth(iss, labelerDID+"#atproto_labeler", time.Minute, &lxm, key)
}

// ReportReason is text cut to MaxReasonRunes runes.
func ReportReason(text string) string {
	text = strings.ToValidUTF8(text, "\uFFFD")
	count := 0
	for i := range text {
		if count == MaxReasonRunes {
			return text[:i]
		}
		count++
	}
	return text
}
