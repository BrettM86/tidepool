package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

const (
	// lemmyMaxPage and lemmyMaxLimit are the limits Lemmy 0.19.20 answers 400
	// past.
	lemmyMaxPage  = 100
	lemmyMaxLimit = 50
	// defaultMaxListingPages is how many pages one read takes when
	// LemmyListerOptions leaves MaxPages zero.
	defaultMaxListingPages = 100
	// maxListingBodyBytes bounds one listing response: remote input.
	maxListingBodyBytes = 8 << 20
	listingSortOld      = "Old"
	listingSortNew      = "New"
	// lemmyCommunityListPath is the community list endpoint. It has no cursor,
	// so one sort order reaches lemmyMaxPage pages of lemmyMaxLimit results.
	lemmyCommunityListPath = "/api/v3/community/list"
	// listingReachLimit is how many communities the two sort orders reach.
	listingReachLimit = 2 * lemmyMaxPage * lemmyMaxLimit
	// lemmyCommunityByIDPath is GetCommunity, read by id across a listing gap.
	lemmyCommunityByIDPath = "/api/v3/community"
	// lemmyCouldntFindCommunity is Lemmy's 400 error for an id that names no
	// community.
	lemmyCouldntFindCommunity = "couldnt_find_community"
	// defaultIDWalkSpacing is the least time between two by-id requests when
	// LemmyListerOptions leaves IDWalkSpacing zero.
	defaultIDWalkSpacing = time.Second
	// maxFoundNameBytes and maxFoundTitleBytes bound the name and title a by-id
	// walk keeps: remote input, stored until a release.
	maxFoundNameBytes  = 255
	maxFoundTitleBytes = 1024
	// maxLemmyErrorCodeBytes bounds the Lemmy error code an error carries.
	maxLemmyErrorCodeBytes = 64
	// maxOriginCount is the lexicon maximum of a community count.
	maxOriginCount = 100_000_000
)

// ListingPosition is where a read of one host's community list starts.
type ListingPosition struct {
	Sort string
	Page int
	// Boundary is the published time of the last result of a full sort=Old
	// page 100. It is set during the sort=New pass.
	Boundary time.Time
	// BoundaryID is the community id of that same last result, set with Boundary.
	BoundaryID int64
	// Cursor is the page_cursor of the next page of a cursor-paged listing.
	Cursor string
}

// firstListingPosition is where every host starts and wraps back to.
var firstListingPosition = ListingPosition{Sort: listingSortOld, Page: 1}

// CommunityListing is the result of one read. A non-nil Err means the read
// failed; a read stopped by the page cap has not failed. NSFW holds true for
// each actor id whose community.nsfw is set. Counts holds the origin counts
// of each kept actor id with a usable subscriber count.
type CommunityListing struct {
	ActorIDs []string
	NSFW     map[string]bool
	Next     ListingPosition
	Err      error
	// ReachedLimit reports a full sort=New page 100 that did not meet the sort=Old
	// end: communities between the two ends may be unreachable.
	ReachedLimit bool
	// GapStartID and GapEndID are the inclusive range of community ids strictly
	// between the two ends, set only with ReachedLimit.
	GapStartID int64
	GapEndID   int64
	Counts     map[string]store.OriginCounts
}

// FoundCommunity is a community a by-id walk kept.
type FoundCommunity struct {
	ActorID string
	Name    string
	Title   string
	NSFW    bool
}

// CommunityIDWalk is the result of one by-id walk. Next is the first id not yet
// read; Done reports that the walk passed its end.
type CommunityIDWalk struct {
	Found []FoundCommunity
	Next  int64
	Done  bool
	Err   error
}

// HostLimiter paces requests to one host.
type HostLimiter interface {
	WaitForHost(ctx context.Context, rawURL string) error
}

// CommunityLister reads the communities local to a host.
type CommunityLister interface {
	ListCommunities(ctx context.Context, host string, start ListingPosition) CommunityListing
}

// LemmyListerOptions configures NewLemmyLister, the lister of every peer API
// (Lemmy, PieFed, PyLova, Mbin). Client, Software and Limiter are required. A
// zero IDWalkSpacing takes defaultIDWalkSpacing and a nil IDWalkWait waits on
// a timer. A zero MaxPages takes defaultMaxListingPages, a zero MaxPostPages takes
// defaultMaxPostPages, and a zero PostLimit takes lemmyMaxLimit.
type LemmyListerOptions struct {
	Client    *http.Client
	Scheme    string
	UserAgent string
	MaxPages  int
	Logger    *slog.Logger
	// MaxPostPages caps one post walk.
	MaxPostPages int
	// PostLimit is the post list's page size, 1 to lemmyMaxLimit. Mbin's
	// entries page at a fixed size it does not change.
	PostLimit int
	// Software names the software and version each host runs; the lister
	// asks it on every read to choose the host's API.
	Software InstanceSoftwareLookup
	// Limiter paces every request to its host, redirect hops included.
	Limiter HostLimiter
	// IDWalkSpacing is the least time between two by-id requests.
	IDWalkSpacing time.Duration
	// IDWalkWait waits out the spacing.
	IDWalkWait func(ctx context.Context, d time.Duration) error
}

// InstanceSoftwareLookup reports the software name and version a host runs,
// as its nodeinfo states them, or "" for what it does not know.
type InstanceSoftwareLookup interface {
	SoftwareVersion(ctx context.Context, scheme, host string) (name, version string)
}

// LemmyLister is the CommunityLister and RecentPostReader for every peer API
// it knows; the name predates all but Lemmy 0.19. Each read asks the software
// lookup which API the host serves (see hostAPI): Lemmy 1.0 is read over
// /api/v4 (instance_lemmy_v4.go), PieFed and PyLova over /api/alpha
// (instance_piefed.go), Mbin over /api (instance_mbin.go), and every other host
// over Lemmy 0.19's /api/v3.
//
// On /api/v3 a host is walked with sort=Old first, because new communities
// land on later pages and do not shift earlier ones. An instance with a full
// sort=Old page 100 is then walked with sort=New back to where sort=Old ended.
type LemmyLister struct {
	client    *http.Client
	scheme    string
	userAgent string
	maxPages  int
	logger    *slog.Logger
	// maxPostPages and postLimit are the post walk's page cap and page size.
	maxPostPages int
	postLimit    int
	software     InstanceSoftwareLookup
	// limiter paces every request; idWalkSpacing and idWalkWait also space
	// out the by-id walk.
	limiter       HostLimiter
	idWalkSpacing time.Duration
	idWalkWait    func(ctx context.Context, d time.Duration) error
}

// NewLemmyLister validates the options and builds a lister.
func NewLemmyLister(opts LemmyListerOptions) (*LemmyLister, error) {
	if opts.Client == nil {
		return nil, errors.NewValidationError("client", "must not be nil")
	}
	if opts.Software == nil {
		return nil, errors.NewValidationError("software", "must not be nil")
	}
	if opts.Limiter == nil {
		return nil, errors.NewValidationError("limiter", "must not be nil")
	}
	idWalkSpacing := opts.IDWalkSpacing
	if idWalkSpacing <= 0 {
		idWalkSpacing = defaultIDWalkSpacing
	}
	idWalkWait := opts.IDWalkWait
	if idWalkWait == nil {
		idWalkWait = waitOnTimer
	}
	maxPages := opts.MaxPages
	if maxPages <= 0 {
		maxPages = defaultMaxListingPages
	}
	maxPostPages := opts.MaxPostPages
	if maxPostPages <= 0 {
		maxPostPages = defaultMaxPostPages
	}
	postLimit := opts.PostLimit
	if postLimit < 0 || postLimit > lemmyMaxLimit {
		return nil, errors.NewValidationError("post_limit", fmt.Sprintf("must be 0 to %d", lemmyMaxLimit))
	}
	if postLimit == 0 {
		postLimit = lemmyMaxLimit
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &LemmyLister{
		client:        ap.PacedRedirectClient(opts.Client, opts.Limiter),
		scheme:        opts.Scheme,
		userAgent:     opts.UserAgent,
		maxPages:      maxPages,
		logger:        logger,
		maxPostPages:  maxPostPages,
		postLimit:     postLimit,
		software:      opts.Software,
		limiter:       opts.Limiter,
		idWalkSpacing: idWalkSpacing,
		idWalkWait:    idWalkWait,
	}, nil
}

// waitOnTimer waits d, or until ctx ends.
func waitOnTimer(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ListCommunities implements CommunityLister over the API host serves. One
// read takes at most the page cap; the listing's Next is where the following
// read starts. A failed read keeps what it has. Its Next is the failed page,
// or the first position when the read's first request failed, so a page that
// always fails cannot hold a host in place. Only the /api/v3 read (Lemmy 0.19)
// can report ReachedLimit with a gap of ids: the other APIs page with no page
// limit, so their listings reach every community.
func (l *LemmyLister) ListCommunities(ctx context.Context, host string, start ListingPosition) CommunityListing {
	switch l.hostAPI(ctx, host) {
	case apiLemmyV4:
		return l.listCommunitiesV4(ctx, host, start)
	case apiPiefedAlpha:
		return l.listCommunitiesByPage(ctx, host, start, l.readCommunityPageAlpha)
	case apiMbin:
		return l.listCommunitiesByPage(ctx, host, start, l.readCommunityPageMbin)
	}
	return l.listCommunitiesV3(ctx, host, start)
}

// listCommunitiesV3 reads host's /api/v3 community list. One read stays in one
// sort. A start Cursor, left by a v4 read of a host that has since changed
// software, is dropped.
func (l *LemmyLister) listCommunitiesV3(ctx context.Context, host string, start ListingPosition) CommunityListing {
	var listing CommunityListing
	position := start
	position.Cursor = ""
	for pagesRead := range l.maxPages {
		page, err := l.readPage(ctx, host, position)
		if err != nil {
			listing.Err = fmt.Errorf("ingest: list communities of %s: %w", host, err)
			listing.Next = position
			if pagesRead == 0 {
				listing.Next = firstListingPosition
			}
			l.logger.Warn("community listing failed", "host", host,
				"sort", position.Sort, "page", position.Page, "error", err)
			return listing
		}
		l.keepHostCommunities(host, page, &listing)
		next, readEnded, reachedLimit := nextPosition(position, page)
		listing.Next = next
		listing.ReachedLimit = reachedLimit
		if reachedLimit {
			listing.GapStartID, listing.GapEndID = gapIDs(position.BoundaryID, page[len(page)-1].Community.ID)
		}
		if readEnded {
			return listing
		}
		position = next
	}
	l.logger.Info("community listing stopped at the page cap", "host", host,
		"next_sort", listing.Next.Sort, "next_page", listing.Next.Page)
	return listing
}

// listingAPI is the API a host's community list and post walk are read over.
type listingAPI int

const (
	// apiLemmyV3 is Lemmy 0.19's /api/v3, read for every host not matched to
	// another API, including one whose software is unknown.
	apiLemmyV3 listingAPI = iota
	// apiLemmyV4 is Lemmy 1.0's /api/v4 (instance_lemmy_v4.go).
	apiLemmyV4
	// apiPiefedAlpha is PieFed's /api/alpha, which PyLova serves too
	// (instance_piefed.go).
	apiPiefedAlpha
	// apiMbin is Mbin's /api (instance_mbin.go).
	apiMbin
)

// hostAPI chooses host's API from its software lookup, whose names are
// already lowercased: "piefed" (PieFed and PyLova, any version) is
// apiPiefedAlpha, "mbin" is apiMbin, and "lemmy" with a major version of 1 or
// more is apiLemmyV4. Lemmy 0.19 and 1.0 both report the name "lemmy", so only
// the version separates them, and an empty or unparsable version keeps
// apiLemmyV3, as does any other or unknown name. An unparsable non-empty
// Lemmy version is logged at Info; an empty one is not.
func (l *LemmyLister) hostAPI(ctx context.Context, host string) listingAPI {
	name, version := l.software.SoftwareVersion(ctx, l.scheme, host)
	return l.softwareAPI(host, name, version)
}

// softwareAPI is hostAPI's choice for a host reporting software name and
// version.
func (l *LemmyLister) softwareAPI(host, name, version string) listingAPI {
	switch {
	case name == "piefed":
		return apiPiefedAlpha
	case name == "mbin":
		return apiMbin
	case name != "lemmy":
		return apiLemmyV3
	}
	major := lemmyMajorVersion(version)
	if major >= 1 {
		return apiLemmyV4
	}
	if major < 0 && version != "" {
		l.logger.Info("lemmy version is not parsable, reading /api/v3", "host", host, "name", name, "version", version)
	}
	return apiLemmyV3
}

// lemmyMajorVersion is the integer before version's first ".", so
// "1.0.0-beta.3-4-gabc123" is 1, or -1 when that is not a non-negative integer.
func lemmyMajorVersion(version string) int {
	major, _, _ := strings.Cut(version, ".")
	value, err := strconv.Atoi(major)
	if err != nil || value < 0 {
		return -1
	}
	return value
}

// communityPageReader fetches page (from 1) of a page-numbered community list
// and gives its checked communities, actor ids as the walk keeps them, and the
// number of the page that follows, 0 when none does.
type communityPageReader func(ctx context.Context, host string, page int) ([]lemmyCommunityView, int, error)

// listCommunitiesByPage reads a page-numbered community list (PieFed /api/alpha,
// Mbin /api) from start's page, following each page's next page number until
// there is none. Next is the first position once the list is read, and at the
// page cap the page not yet read, kept in sort=Old. A start that is not a
// page-numbered position (a v3 sort=New pass, or a v4 cursor, left by a host
// that has since changed software) starts at page 1.
func (l *LemmyLister) listCommunitiesByPage(ctx context.Context, host string, start ListingPosition, readPage communityPageReader) CommunityListing {
	var listing CommunityListing
	position := firstListingPosition
	if start.Sort == listingSortOld && start.Cursor == "" && start.Page > 1 {
		position.Page = start.Page
	}
	for pagesRead := range l.maxPages {
		page, nextPage, err := readPage(ctx, host, position.Page)
		if err != nil {
			listing.Err = fmt.Errorf("ingest: list communities of %s: %w", host, err)
			listing.Next = position
			if pagesRead == 0 {
				listing.Next = firstListingPosition
			}
			l.logger.Warn("community listing failed", "host", host, "page", position.Page, "error", err)
			return listing
		}
		l.keepHostCommunities(host, page, &listing)
		if nextPage == 0 {
			listing.Next = firstListingPosition
			return listing
		}
		position.Page = nextPage
		listing.Next = position
	}
	l.logger.Info("community listing stopped at the page cap", "host", host, "next_page", listing.Next.Page)
	return listing
}

// gapIDs is the inclusive range of ids strictly between two listing ends.
// Lemmy assigns local community ids in creation order, so the communities
// neither sort order reaches hold those ids.
func gapIDs(oldEndID, newEndID int64) (start, end int64) {
	low, high := min(oldEndID, newEndID), max(oldEndID, newEndID)
	return low + 1, high - 1
}

// ReadCommunityIDs reads community ids from to end, at most limit of them, by
// id, and keeps the local, live, visible communities on host. Before each request it waits
// out the spacing, then the host's limiter. An id that names no community is
// passed over; any other failure stops the walk with Next at that id, so the
// next walk reads it again.
func (l *LemmyLister) ReadCommunityIDs(ctx context.Context, host string, from, end int64, limit int) CommunityIDWalk {
	walk := CommunityIDWalk{Next: from}
	for read := 0; walk.Next <= end && read < limit; read++ {
		community, found, err := l.readCommunityID(ctx, host, walk.Next)
		if err != nil {
			walk.Err = fmt.Errorf("ingest: read community id %d of %s: %w", walk.Next, host, err)
			l.logger.Warn("community id walk stopped", "host", host, "id", walk.Next, "error", err)
			return walk
		}
		if found {
			walk.Found = append(walk.Found, community)
		}
		walk.Next++
	}
	walk.Done = walk.Next > end
	return walk
}

// readCommunityID reads one id. found is false for an id that names no
// community and for a community the walk leaves out: remote, deleted, removed,
// hidden (the listing never returns one) or with an actor id off host.
func (l *LemmyLister) readCommunityID(ctx context.Context, host string, id int64) (FoundCommunity, bool, error) {
	if err := l.idWalkWait(ctx, l.idWalkSpacing); err != nil {
		return FoundCommunity{}, false, fmt.Errorf("wait out the spacing: %w", err)
	}
	query := url.Values{"id": {strconv.FormatInt(id, 10)}}
	status, body, err := l.fetch(ctx, host, lemmyCommunityByIDPath, query)
	if err != nil {
		return FoundCommunity{}, false, err
	}
	if status == http.StatusBadRequest && lemmyErrorCode(body) == lemmyCouldntFindCommunity {
		return FoundCommunity{}, false, nil
	}
	if status != http.StatusOK {
		return FoundCommunity{}, false, statusError(status, body)
	}
	var document struct {
		CommunityView *struct {
			Community struct {
				Name    string `json:"name"`
				Title   string `json:"title"`
				ActorID string `json:"actor_id"`
				Local   bool   `json:"local"`
				Deleted bool   `json:"deleted"`
				Removed bool   `json:"removed"`
				Hidden  bool   `json:"hidden"`
				NSFW    bool   `json:"nsfw"`
			} `json:"community"`
		} `json:"community_view"`
	}
	if err := json.Unmarshal(body, &document); err != nil {
		return FoundCommunity{}, false, fmt.Errorf("decode body: %w", err)
	}
	if document.CommunityView == nil {
		return FoundCommunity{}, false, fmt.Errorf("body has no community_view")
	}
	community := document.CommunityView.Community
	if !community.Local || community.Deleted || community.Removed || community.Hidden ||
		!l.onHost(host, community.ActorID, "community id walk dropped a community from another host") {
		return FoundCommunity{}, false, nil
	}
	return FoundCommunity{
		ActorID: community.ActorID,
		Name:    truncateUTF8(community.Name, maxFoundNameBytes),
		Title:   truncateUTF8(community.Title, maxFoundTitleBytes),
		NSFW:    community.NSFW,
	}, true, nil
}

// lemmyErrorCode is the error field of a Lemmy error body, or "" when the body
// has none.
func lemmyErrorCode(body []byte) string {
	var refusal struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &refusal) != nil {
		return ""
	}
	return refusal.Error
}

// hostStatusError is a host's non-200 answer to a lister request.
type hostStatusError struct {
	Status      int
	description string
}

func (e *hostStatusError) Error() string { return e.description }

// hostTransportError is a lister request that got no complete answer from
// its host: the request or the body read failed (connection refused, DNS or
// TLS error, timeout, reset).
type hostTransportError struct{ err error }

func (e *hostTransportError) Error() string { return e.err.Error() }
func (e *hostTransportError) Unwrap() error { return e.err }

// statusError describes a non-200 answer as a *hostStatusError, with Lemmy's
// error code when the body has one.
func statusError(status int, body []byte) error {
	description := fmt.Sprintf("unexpected status %d", status)
	if status == http.StatusTooManyRequests {
		description += " (too many requests)"
	}
	if code := lemmyErrorCode(body); code != "" {
		description += fmt.Sprintf(": %q", truncateUTF8(code, maxLemmyErrorCodeBytes))
	}
	return &hostStatusError{Status: status, description: description}
}

// lemmyCommunityView is the part of a listed community the walk reads. counts
// is set by each API's page reader, nil when the item has no usable
// subscriber count.
type lemmyCommunityView struct {
	Community struct {
		ID        int64     `json:"id"`
		ActorID   string    `json:"actor_id"`
		Published time.Time `json:"published"`
		NSFW      bool      `json:"nsfw"`
	} `json:"community"`
	counts *store.OriginCounts
}

// lemmyListedCounts is a Lemmy list item's counts object, as /api/v3 carries
// it under counts and /api/v4 inside community. Each count is kept raw so a
// malformed one never fails a page (see originCounts).
type lemmyListedCounts struct {
	Subscribers      json.RawMessage `json:"subscribers"`
	Posts            json.RawMessage `json:"posts"`
	Comments         json.RawMessage `json:"comments"`
	ActiveUsersMonth json.RawMessage `json:"users_active_month"`
}

func (c lemmyListedCounts) originCounts() *store.OriginCounts {
	return originCounts(c.Subscribers, c.Posts, c.Comments, c.ActiveUsersMonth)
}

// decodeListedCounts unmarshals a list item's raw counts member into counts.
// A member that is not an object is remote input that carries no counts, so it
// gives false rather than failing the page.
func decodeListedCounts(raw json.RawMessage, counts any) bool {
	return len(raw) > 0 && json.Unmarshal(raw, counts) == nil
}

// originCounts reads one listed community's raw counts with listedCount. It is
// nil when subscribers is not usable; any other count that is not is nil.
func originCounts(subscribers, posts, comments, activeUsersMonth json.RawMessage) *store.OriginCounts {
	subscriberCount := listedCount(subscribers)
	if subscriberCount == nil {
		return nil
	}
	return &store.OriginCounts{
		Subscribers:      *subscriberCount,
		Posts:            listedCount(posts),
		Comments:         listedCount(comments),
		ActiveUsersMonth: listedCount(activeUsersMonth),
	}
}

// listedCount is a raw JSON count when it is an integer literal from 0 to
// maxOriginCount, else nil: missing, null, a string, a fraction, a bool or an
// object is remote input that is not a count.
func listedCount(raw json.RawMessage) *int64 {
	count, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil || count < 0 || count > maxOriginCount {
		return nil
	}
	return &count
}

// readPage fetches one page. The body is remote input, so it is bounded, and a
// body Lemmy would not send is a failed read: read as a short page it would end
// the walk, a zero published time would end a sort=New pass, past communities
// not yet read, and an id that is not positive would set a false gap.
func (l *LemmyLister) readPage(ctx context.Context, host string, position ListingPosition) ([]lemmyCommunityView, error) {
	body, err := l.fetchBody(ctx, host, lemmyCommunityListPath, url.Values{
		"type_":     {"Local"},
		"show_nsfw": {"true"},
		"limit":     {strconv.Itoa(lemmyMaxLimit)},
		"page":      {strconv.Itoa(position.Page)},
		"sort":      {position.Sort},
	})
	if err != nil {
		return nil, err
	}
	var document struct {
		Communities []struct {
			lemmyCommunityView
			// Counts is decoded per item so one malformed member never fails the page.
			Counts json.RawMessage `json:"counts"`
		} `json:"communities"`
	}
	if err := json.Unmarshal(body, &document); err != nil {
		return nil, fmt.Errorf("decode body: %w", err)
	}
	var views []lemmyCommunityView
	if document.Communities != nil {
		views = make([]lemmyCommunityView, len(document.Communities))
		for index, item := range document.Communities {
			views[index] = item.lemmyCommunityView
			var counts lemmyListedCounts
			if decodeListedCounts(item.Counts, &counts) {
				views[index].counts = counts.originCounts()
			}
		}
	}
	page, err := checkCommunityPage(views)
	if err != nil {
		return nil, err
	}
	if slices.ContainsFunc(page, func(view lemmyCommunityView) bool {
		return view.Community.ID <= 0
	}) {
		return nil, fmt.Errorf("result has no positive id")
	}
	return page, nil
}

// checkCommunityPage fails a decoded community page the walk cannot trust: no
// communities array (page is nil), more results than lemmyMaxLimit, or a result
// with no published time.
func checkCommunityPage(page []lemmyCommunityView) ([]lemmyCommunityView, error) {
	if page == nil {
		return nil, fmt.Errorf("body has no communities array")
	}
	if len(page) > lemmyMaxLimit {
		return nil, fmt.Errorf("page holds %d results, more than the limit of %d", len(page), lemmyMaxLimit)
	}
	if slices.ContainsFunc(page, func(view lemmyCommunityView) bool {
		return view.Community.Published.IsZero()
	}) {
		return nil, fmt.Errorf("result has no published time")
	}
	return page, nil
}

// fetchBody GETs path on host with query and gives the body of a 200, bounded
// to maxListingBodyBytes because it is remote input.
func (l *LemmyLister) fetchBody(ctx context.Context, host, path string, query url.Values) ([]byte, error) {
	status, body, err := l.fetch(ctx, host, path, query)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, statusError(status, body)
	}
	return body, nil
}

// fetch waits on the host's limiter, then GETs path (escaped, so a segment
// may hold %2F) on host with query and gives the status and the body, bounded
// to maxListingBodyBytes because it is remote input. Each redirect hop waits on its own host's limiter too (see
// ap.PacedRedirectClient).
func (l *LemmyLister) fetch(ctx context.Context, host, path string, query url.Values) (int, []byte, error) {
	unescaped, err := url.PathUnescape(path)
	if err != nil {
		return 0, nil, fmt.Errorf("unescape path: %w", err)
	}
	target := url.URL{Scheme: l.scheme, Host: host, Path: unescaped, RawPath: path, RawQuery: query.Encode()}
	if err := l.limiter.WaitForHost(ctx, target.String()); err != nil {
		return 0, nil, fmt.Errorf("wait on the host limiter: %w", err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return 0, nil, fmt.Errorf("build request: %w", err)
	}
	request.Header.Set("User-Agent", l.userAgent)
	response, err := l.client.Do(request)
	if err != nil {
		return 0, nil, fmt.Errorf("fetch: %w", &hostTransportError{err: err})
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxListingBodyBytes+1))
	if err != nil {
		return 0, nil, fmt.Errorf("read body: %w", &hostTransportError{err: err})
	}
	if len(body) > maxListingBodyBytes {
		return 0, nil, fmt.Errorf("body exceeds %d bytes", maxListingBodyBytes)
	}
	return response.StatusCode, body, nil
}

// keepHostCommunities adds the page's actor ids that belong to host, with their
// NSFW flags and counts, to listing, and logs the rest.
func (l *LemmyLister) keepHostCommunities(host string, page []lemmyCommunityView, listing *CommunityListing) {
	for _, view := range page {
		if !l.onHost(host, view.Community.ActorID, "community listing dropped a result from another host") {
			continue
		}
		listing.ActorIDs = append(listing.ActorIDs, view.Community.ActorID)
		if view.Community.NSFW {
			if listing.NSFW == nil {
				listing.NSFW = make(map[string]bool)
			}
			listing.NSFW[view.Community.ActorID] = true
		}
		if view.counts != nil {
			if listing.Counts == nil {
				listing.Counts = make(map[string]store.OriginCounts)
			}
			listing.Counts[view.Community.ActorID] = *view.counts
		}
	}
}

// onHost reports whether actorID belongs to host, and logs dropMessage with
// both when it does not.
func (l *LemmyLister) onHost(host, actorID, dropMessage string) bool {
	if actorIDOnHost(actorID, l.scheme, host) {
		return true
	}
	l.logger.Warn(dropMessage, "host", host, "actor_id", actorID)
	return false
}

// actorIDOnHost reports whether actorID is a URL in scheme whose hostname is host,
// with no user info, query or fragment. The scheme is matched on the raw string:
// resolveCommunity matches it exactly, and sends anything else to WebFinger on the
// host after an @, where url.Parse would pass a mixed-case scheme.
func actorIDOnHost(actorID, scheme, host string) bool {
	if !strings.HasPrefix(actorID, scheme+"://") || strings.ContainsAny(actorID, "?#") {
		return false
	}
	parsed, err := url.Parse(actorID)
	return err == nil && parsed.User == nil && strings.EqualFold(parsed.Hostname(), host)
}

// nextPosition is where the walk goes after a page, and readEnded reports that
// this read stops there. Fullness counts every result Lemmy served, whether or
// not it was kept.
func nextPosition(position ListingPosition, page []lemmyCommunityView) (next ListingPosition, readEnded, reachedLimit bool) {
	if len(page) < lemmyMaxLimit {
		return firstListingPosition, true, false
	}
	if position.Sort == listingSortNew && slices.ContainsFunc(page, func(view lemmyCommunityView) bool {
		return !view.Community.Published.After(position.Boundary)
	}) {
		return firstListingPosition, true, false // The two ends have met.
	}
	if position.Page < lemmyMaxPage {
		position.Page++
		return position, false, false
	}
	if position.Sort == listingSortOld {
		last := page[len(page)-1].Community
		return ListingPosition{Sort: listingSortNew, Page: 1, Boundary: last.Published, BoundaryID: last.ID}, true, false
	}
	return firstListingPosition, true, true
}
