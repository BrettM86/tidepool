// Package nodeinfo discovers the software an ActivityPub instance runs
// (originSoftware): /.well-known/nodeinfo, then the linked nodeinfo document
// (2.1 when listed, else 2.0). It yields three values, all self-reported by
// the instance:
//
//   - the software name: software.name, trimmed and lowercased. The ingest
//     and votes gates read this raw name (PyLova reports "piefed").
//   - the platform label, for display only (federatedFrom.platform and
//     originSoftware): the software name, except that a "piefed" instance
//     whose software.repository names the PyLova project is "pylova".
//   - the software version: software.version, trimmed, or "" when absent,
//     over 64 bytes or containing a control character. The listing lister
//     reads it only to tell Lemmy 1.0 from Lemmy 0.19.
package nodeinfo

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	"golang.org/x/sync/singleflight"

	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// DefaultDiscoveryDeadline bounds one Cache.Software or Cache.Platform call
// that runs a host's discovery cycle: the row reads, the well-known request
// and the linked document request together, with a share reserved for
// storing the outcome (see recordReserveDivisor).
const DefaultDiscoveryDeadline = 5 * time.Second

// recordReserveDivisor reserves 1/recordReserveDivisor of the deadline for
// storing a cycle's outcome: the reads and requests must finish by the
// deadline less that reserve, so a healthy store records the outcome before
// the waiters are released at the deadline.
const recordReserveDivisor = 5

// RefreshInterval is how long a stored discovery result, success or
// failure, stays fresh.
const RefreshInterval = 24 * time.Hour

// maxDocumentBytes caps each nodeinfo response body (well-known listing and
// linked document); a larger body is a failed discovery.
const maxDocumentBytes = 1 << 20

// maxSoftwareNameBytes is the lexicon's maxLength for originSoftware
// (atproto string maxLength counts UTF-8 bytes).
const maxSoftwareNameBytes = 64

// maxSoftwareVersionBytes caps a stored software.version; a longer one is
// unknown ("").
const maxSoftwareVersionBytes = 64

// recordTimeout bounds storing a discovery outcome. Recording runs on its
// own detached context, so an expired discovery still records its failure,
// even after the waiters have been released.
const recordTimeout = 5 * time.Second

// The well-known link relations whose documents carry software.name in the
// shape read here. 2.1 is preferred: only it defines software.repository.
// 1.0 and 1.1 are never followed.
const (
	schemaRel20 = "http://nodeinfo.diaspora.software/ns/schema/2.0"
	schemaRel21 = "http://nodeinfo.diaspora.software/ns/schema/2.1"
)

// pylovaPlatform is the label of PyLova, a PieFed fork that reports
// software.name "piefed"; its software.repository names the fork.
const pylovaPlatform = "pylova"

// Fetcher runs nodeinfo discovery against one host.
type Fetcher struct {
	client    *http.Client
	userAgent string
}

// NewFetcher builds a Fetcher. client carries the egress policy (production
// passes the guarded client) and must not be nil.
func NewFetcher(client *http.Client, userAgent string) (*Fetcher, error) {
	if client == nil {
		return nil, errors.NewValidationError("client", "must not be nil")
	}
	return &Fetcher{client: client, userAgent: userAgent}, nil
}

// Discovery is the outcome of one successful discovery cycle.
type Discovery struct {
	SoftwareName string
	Platform     string
	// SoftwareVersion is software.version trimmed, "" when unknown.
	SoftwareVersion string
}

// Discover runs one discovery cycle for host, reached over scheme ("http"
// or "https", the instance's actor ids' own scheme), and returns its
// software name, trimmed and lowercased, its platform label and its
// software version. An unusable version is "" and does not fail discovery.
// Any failure returns a zero Discovery and a non-nil error.
func (f *Fetcher) Discover(ctx context.Context, scheme, host string) (Discovery, error) {
	if scheme != "http" && scheme != "https" {
		return Discovery{}, errors.NewValidationError("scheme", "must be http or https")
	}
	if host == "" || strings.ContainsAny(host, "/?#@\\ ") {
		return Discovery{}, errors.NewValidationError("host", "must be a bare host name")
	}
	wellKnownURL := (&url.URL{Scheme: scheme, Host: host, Path: "/.well-known/nodeinfo"}).String()

	var listing struct {
		Links []struct {
			Rel  string `json:"rel"`
			Href string `json:"href"`
		} `json:"links"`
	}
	if err := f.getJSON(ctx, wellKnownURL, &listing); err != nil {
		return Discovery{}, err
	}
	var documentURL20, documentURL21 string
	for _, link := range listing.Links {
		switch {
		case link.Rel == schemaRel21 && documentURL21 == "":
			documentURL21 = link.Href
		case link.Rel == schemaRel20 && documentURL20 == "":
			documentURL20 = link.Href
		}
	}
	documentURL := documentURL21
	if documentURL == "" {
		documentURL = documentURL20
	}
	if documentURL == "" {
		return Discovery{}, fmt.Errorf("nodeinfo for %s: no 2.0 or 2.1 schema link", host)
	}
	// The link may use the instance's own scheme or https; an https
	// instance linking to http is a downgrade and is refused.
	if parsed, err := url.Parse(documentURL); err != nil ||
		(parsed.Scheme != "https" && parsed.Scheme != scheme) || parsed.Host == "" {
		return Discovery{}, fmt.Errorf("nodeinfo for %s: schema link is not an absolute %s URL", host, scheme)
	}

	var document struct {
		Software struct {
			Name       string          `json:"name"`
			Version    json.RawMessage `json:"version"`
			Repository string          `json:"repository"`
		} `json:"software"`
	}
	if err := f.getJSON(ctx, documentURL, &document); err != nil {
		return Discovery{}, err
	}
	name := strings.ToLower(strings.TrimSpace(document.Software.Name))
	switch {
	case name == "":
		return Discovery{}, fmt.Errorf("nodeinfo for %s: no software.name", host)
	case len(name) > maxSoftwareNameBytes:
		return Discovery{}, fmt.Errorf("nodeinfo for %s: software.name over %d bytes", host, maxSoftwareNameBytes)
	case strings.IndexFunc(name, unicode.IsControl) >= 0:
		return Discovery{}, fmt.Errorf("nodeinfo for %s: software.name contains control characters", host)
	}
	platform := name
	if name == "piefed" && isPyLovaRepository(document.Software.Repository) {
		platform = pylovaPlatform
	}
	return Discovery{SoftwareName: name, Platform: platform, SoftwareVersion: softwareVersion(document.Software.Version)}, nil
}

// softwareVersion decodes raw as a JSON string, trims it and returns it, or
// "" when raw is absent, null or not a string, or the version is over
// maxSoftwareVersionBytes or contains a control character.
func softwareVersion(raw json.RawMessage) string {
	var decoded string
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return ""
	}
	version := strings.TrimSpace(decoded)
	if len(version) > maxSoftwareVersionBytes || strings.IndexFunc(version, unicode.IsControl) >= 0 {
		return ""
	}
	return version
}

// isPyLovaRepository reports whether repository is a URL whose last path
// segment, less a trailing "/" and a ".git" suffix, is PyLova's. An absent
// or unparsable repository is not.
func isPyLovaRepository(repository string) bool {
	parsed, err := url.Parse(strings.TrimSpace(repository))
	if err != nil {
		return false
	}
	segmentPath := strings.TrimSuffix(strings.TrimSuffix(parsed.Path, "/"), ".git")
	segment := segmentPath[strings.LastIndex(segmentPath, "/")+1:]
	return strings.EqualFold(segment, pylovaPlatform)
}

// getJSON GETs target and decodes its body, capped at maxDocumentBytes,
// into out. A non-2xx status is a failure.
func (f *Fetcher) getJSON(ctx context.Context, target string, out any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return fmt.Errorf("nodeinfo: build request for %s: %w", target, err)
	}
	request.Header.Set("Accept", "application/json")
	if f.userAgent != "" {
		request.Header.Set("User-Agent", f.userAgent)
	}
	response, err := f.client.Do(request)
	if err != nil {
		return fmt.Errorf("nodeinfo: fetch %s: %w", target, err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return fmt.Errorf("nodeinfo: fetch %s: status %d", target, response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxDocumentBytes+1))
	if err != nil {
		return fmt.Errorf("nodeinfo: read %s: %w", target, err)
	}
	if len(body) > maxDocumentBytes {
		return fmt.Errorf("nodeinfo: %s exceeds %d bytes", target, maxDocumentBytes)
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("nodeinfo: decode %s: %w", target, err)
	}
	return nil
}

// CacheOptions configures a Cache. Fetcher and Store are required.
type CacheOptions struct {
	Fetcher *Fetcher
	Store   store.InstanceDiscovery
	// DiscoveryDeadline bounds one host's discovery cycle
	// (0 = DefaultDiscoveryDeadline).
	DiscoveryDeadline time.Duration
	Logger            *slog.Logger
}

// Cache serves stored software names and platform labels, refreshing
// missing or stale rows at most once per RefreshInterval per host.
type Cache struct {
	fetcher  *Fetcher
	store    store.InstanceDiscovery
	deadline time.Duration
	logger   *slog.Logger
	// inFlight coordinates discovery per host: concurrent callers that find
	// a host missing or stale share one cycle.
	inFlight singleflight.Group
}

// NewCache builds a Cache.
func NewCache(opts CacheOptions) (*Cache, error) {
	if opts.Fetcher == nil {
		return nil, errors.NewValidationError("fetcher", "must not be nil")
	}
	if opts.Store == nil {
		return nil, errors.NewValidationError("store", "must not be nil")
	}
	deadline := opts.DiscoveryDeadline
	if deadline <= 0 {
		deadline = DefaultDiscoveryDeadline
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Cache{fetcher: opts.Fetcher, store: opts.Store, deadline: deadline, logger: logger}, nil
}

// Software returns the stored software name for host, or "" when none is
// known. A missing or stale row first runs one coordinated discovery cycle
// over scheme, keyed on host alone; a row with no platform recorded (a
// row from before migration 081 whose software name is "piefed" or NULL,
// which includes hosts whose discovery never succeeded and rows
// RecordHostGone created alone) counts as stale. It never fails: every problem degrades to the
// stored name or "".
//
// Every call returns within the discovery deadline, whatever ctx carries:
// its own row read is bounded by it, and a caller waiting on a cycle is
// released at it with the last name it read. A cycle whose outcome is
// stored by then (a healthy store; see recordReserveDivisor) returns the
// stored outcome instead.
func (c *Cache) Software(ctx context.Context, scheme, host string) string {
	return c.lookup(ctx, scheme, host).name
}

// Platform returns host's platform label, for display only, or "" when
// none is known. It shares Software's rows, cycles, deadline and fallbacks:
// a failed cycle answers the stored label, a deadline expiry the last label
// read, and a done ctx "".
func (c *Cache) Platform(ctx context.Context, scheme, host string) string {
	return c.lookup(ctx, scheme, host).platform
}

// SoftwareVersion returns host's software name and nodeinfo
// software.version, either "" when unknown. It shares Software's rows,
// cycles, deadline and fallbacks: a failed cycle answers the stored name
// and version. A fresh row with no version recorded (a pre-082 row) is not
// rediscovered early; it answers "" for the version until its next refresh.
func (c *Cache) SoftwareVersion(ctx context.Context, scheme, host string) (name, version string) {
	row := c.lookup(ctx, scheme, host)
	return row.name, row.version
}

// lookup answers Software, Platform and SoftwareVersion for one call.
func (c *Cache) lookup(ctx context.Context, scheme, host string) storedRow {
	if host == "" {
		return storedRow{}
	}
	deadline := time.Now().Add(c.deadline)
	readCtx, cancelRead := context.WithDeadline(ctx, deadline)
	row, fresh, ok := c.stored(readCtx, host)
	cancelRead()
	if !ok {
		return storedRow{}
	}
	if fresh {
		return row
	}
	// Only the first caller's function runs, on that caller's deadline; a
	// caller joining a running cycle has a deadline no earlier than it.
	result := c.inFlight.DoChan(host, func() (any, error) {
		return c.refresh(ctx, scheme, host, deadline), nil
	})
	expired := time.NewTimer(time.Until(deadline))
	defer expired.Stop()
	select {
	case r := <-result:
		refreshed, _ := r.Val.(storedRow)
		// A cycle that could not read the row knows no name, label or
		// version; the ones this caller read are still the last known. A
		// successful discovery always has a name, so an empty name marks
		// that case for the version, which a discovery may report as "".
		if refreshed.name == "" {
			refreshed.name = row.name
			refreshed.version = row.version
		}
		if refreshed.platform == "" {
			refreshed.platform = row.platform
		}
		return refreshed
	case <-expired.C:
		return row
	case <-ctx.Done():
		return storedRow{}
	}
}

// storedRow is what a host's row or a discovery cycle answers.
type storedRow struct {
	name     string
	platform string
	version  string
}

// stored reads host's row. ok is false when the read failed (logged); fresh
// reports a row fetched within RefreshInterval that has a platform recorded
// (a pre-081 row whose software name is "piefed" or NULL, which includes
// hosts whose discovery never succeeded and rows RecordHostGone created
// alone, has none and is rediscovered).
func (c *Cache) stored(ctx context.Context, host string) (row storedRow, fresh, ok bool) {
	instance, err := c.store.Get(ctx, host)
	switch {
	case errors.IsNotFound(err):
		return storedRow{}, false, true
	case err != nil:
		c.logger.Warn("nodeinfo: read instance row failed", "host", host, "error", err)
		return storedRow{}, false, false
	}
	row.name = instance.SoftwareName
	row.version = instance.SoftwareVersion
	if instance.Platform != nil {
		row.platform = *instance.Platform
	}
	fresh = instance.Platform != nil && time.Since(instance.FetchedAt) < RefreshInterval
	return row, fresh, true
}

// refresh is the shared work of one coordinated discovery: it re-reads the
// row (a cycle that finished just before this one started leaves it
// fresh) and runs discovery, both on a context detached from any one caller
// and ending at deadline less the record reserve, then stores the outcome
// on its own detached context and returns it. A failed discovery answers
// the stored name, label and version.
func (c *Cache) refresh(ctx context.Context, scheme, host string, deadline time.Time) storedRow {
	detached := context.WithoutCancel(ctx)
	cycleCtx, cancelCycle := context.WithDeadline(detached, deadline.Add(-c.deadline/recordReserveDivisor))
	defer cancelCycle()
	row, fresh, ok := c.stored(cycleCtx, host)
	if !ok {
		return storedRow{}
	}
	if fresh {
		return row
	}

	discovered, fetchErr := c.fetcher.Discover(cycleCtx, scheme, host)
	cancelCycle()

	recordCtx, cancelRecord := context.WithTimeout(detached, recordTimeout)
	defer cancelRecord()
	if fetchErr != nil {
		c.logger.Debug("nodeinfo: discovery failed", "host", host, "error", fetchErr)
		if err := c.store.RecordFetchFailure(recordCtx, host, time.Now()); err != nil {
			c.logger.Warn("nodeinfo: record discovery failure failed", "host", host, "error", err)
		}
		return row
	}
	if err := c.store.RecordSoftware(recordCtx, host, discovered.SoftwareName, discovered.Platform, discovered.SoftwareVersion, time.Now()); err != nil {
		c.logger.Warn("nodeinfo: record discovered software failed", "host", host, "error", err)
	}
	return storedRow{name: discovered.SoftwareName, platform: discovered.Platform, version: discovered.SoftwareVersion}
}
