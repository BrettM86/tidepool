package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"time"
)

// Mbin 1.11.0 is read over /api/magazines and /api/entries,
// both newest first and paged by p. Each answers pagination.maxPage, and a p
// past it is an error (404 for magazines, 500 for entries), so both walks end
// at the requested p >= maxPage and never ask past it. An empty list answers
// currentPage 1 and maxPage 1: Pagerfanta's page count is at least 1
// (src/Pagination/Pagerfanta.php:39, :310-316, :336-339, serialized by
// src/Schema/PaginationSchema.php:22-37). Entries page at a fixed 25
// (ContentRepository::PER_PAGE); the handler never reads perPage.
//
// Gap mbin-entries-count-cached-forever (upstream): Mbin caches the entries
// count with no expiry while it is at most 1000
// (src/Pagination/NativeQueryAdapter.php:48-67), so maxPage can be stale and
// the post walk cannot reach entries past it.
const (
	mbinMagazinesEndpoint = "/api/magazines"
	mbinEntriesEndpoint   = "/api/entries"
	// mbinMagazinesPerPage is BaseApi::MAX_PER_PAGE.
	mbinMagazinesPerPage = 100
	// mbinEntriesPageSize is ContentRepository::PER_PAGE
	// (src/Repository/ContentRepository.php:29, :60).
	mbinEntriesPageSize = 25
)

// mbinPagination is the pagination object of every Mbin list response.
type mbinPagination struct {
	CurrentPage int `json:"currentPage"`
	MaxPage     int `json:"maxPage"`
}

// last reports that no page follows requested, the page the read asked for.
// A currentPage other than requested (missing, 0, or stuck) fails the read:
// Mbin echoes the p it served, and trusting another value could end the walk
// early or never.
func (p mbinPagination) last(requested int) (bool, error) {
	if p.CurrentPage != requested {
		return false, fmt.Errorf("pagination currentPage %d is not the requested page %d", p.CurrentPage, requested)
	}
	return requested >= p.MaxPage, nil
}

// mbinMagazineRef is the part of a magazine, listed or attached to an entry,
// that names its actor. IsAdult is MagazineResponseDto's NSFW flag
// (MagazineResponseDto.php:26), read only from the magazine listing.
type mbinMagazineRef struct {
	Name        string  `json:"name"`
	APProfileID *string `json:"apProfileId"`
	IsAdult     bool    `json:"isAdult"`
}

// actorID is the magazine's ActivityPub id: apProfileId when set, else the
// local magazine URL <scheme>://<host>/m/<name> (GroupFactory.php:113-124).
// A magazine with neither has none, and fails the read. On an http bridge
// (BRIDGE_SCHEME=http, dev/e2e only) the fallback is built with http and so is
// wrong for an https Mbin (gap http-bridge-instance-listing-https-peer).
func (m mbinMagazineRef) actorID(scheme, host string) (string, error) {
	if m.APProfileID != nil && *m.APProfileID != "" {
		return *m.APProfileID, nil
	}
	if m.Name == "" {
		return "", fmt.Errorf("magazine has no apProfileId and no name")
	}
	return (&url.URL{Scheme: scheme, Host: host, Path: "/m/" + m.Name}).String(), nil
}

// readCommunityPageMbin is the communityPageReader for /api/magazines. A body
// with no items array or no pagination fails the read: either would end the
// walk early.
func (l *LemmyLister) readCommunityPageMbin(ctx context.Context, host string, page int) ([]lemmyCommunityView, int, error) {
	body, err := l.fetchBody(ctx, host, mbinMagazinesEndpoint, url.Values{
		"federation": {"local"},
		"hide_adult": {"show"},
		"sort":       {"newest"},
		"perPage":    {strconv.Itoa(mbinMagazinesPerPage)},
		"p":          {strconv.Itoa(page)},
	})
	if err != nil {
		return nil, 0, err
	}
	var document struct {
		Items []struct {
			mbinMagazineRef
			// The counts are kept raw (see originCounts). Entries are what
			// Tidepool bridges as posts; postCount and postCommentCount count
			// microblog posts. Mbin lists no active users.
			SubscriptionsCount json.RawMessage `json:"subscriptionsCount"`
			EntryCount         json.RawMessage `json:"entryCount"`
			EntryCommentCount  json.RawMessage `json:"entryCommentCount"`
		} `json:"items"`
		Pagination *mbinPagination `json:"pagination"`
	}
	if err := json.Unmarshal(body, &document); err != nil {
		return nil, 0, fmt.Errorf("decode body: %w", err)
	}
	switch {
	case document.Items == nil:
		return nil, 0, fmt.Errorf("body has no items array")
	case document.Pagination == nil:
		return nil, 0, fmt.Errorf("body has no pagination")
	case len(document.Items) > mbinMagazinesPerPage:
		return nil, 0, fmt.Errorf("page holds %d results, more than the limit of %d", len(document.Items), mbinMagazinesPerPage)
	}
	views := make([]lemmyCommunityView, len(document.Items))
	for index, magazine := range document.Items {
		actorID, err := magazine.actorID(l.scheme, host)
		if err != nil {
			return nil, 0, err
		}
		views[index].Community.ActorID = actorID
		views[index].Community.NSFW = magazine.IsAdult
		views[index].counts = originCounts(magazine.SubscriptionsCount, magazine.EntryCount, magazine.EntryCommentCount, nil)
	}
	last, err := document.Pagination.last(page)
	if err != nil {
		return nil, 0, err
	}
	if last {
		return views, 0, nil
	}
	return views, page + 1, nil
}

// readPostPageMbin is the postPageReader for /api/entries: cursor is the page
// number, "" for page 1. An entry's mark is its createdAt and entryId. isPinned
// is a magazine pin that sort=newest does not lift, so no entry counts as
// featured. A body with no items array or no pagination fails the walk.
func (l *LemmyLister) readPostPageMbin(ctx context.Context, host, cursor string) (postPage, error) {
	page, err := pageNumberCursor(cursor)
	if err != nil {
		return postPage{}, err
	}
	body, err := l.fetchBody(ctx, host, mbinEntriesEndpoint, url.Values{
		"federation": {"local"},
		"sort":       {"newest"},
		"p":          {strconv.Itoa(page)},
	})
	if err != nil {
		return postPage{}, err
	}
	var document struct {
		Items []struct {
			EntryID   int64           `json:"entryId"`
			CreatedAt time.Time       `json:"createdAt"`
			Magazine  mbinMagazineRef `json:"magazine"`
		} `json:"items"`
		Pagination *mbinPagination `json:"pagination"`
	}
	if err := json.Unmarshal(body, &document); err != nil {
		return postPage{}, fmt.Errorf("decode body: %w", err)
	}
	if document.Pagination == nil {
		return postPage{}, fmt.Errorf("body has no pagination")
	}
	if len(document.Items) > mbinEntriesPageSize {
		return postPage{}, fmt.Errorf("page holds %d entries, more than the limit of %d", len(document.Items), mbinEntriesPageSize)
	}
	last, err := document.Pagination.last(page)
	if err != nil {
		return postPage{}, err
	}
	var posts []lemmyListedPost
	if document.Items != nil {
		posts = make([]lemmyListedPost, len(document.Items))
		for index, item := range document.Items {
			actorID, err := item.Magazine.actorID(l.scheme, host)
			if err != nil {
				return postPage{}, err
			}
			posts[index].Post.ID = item.EntryID
			posts[index].Post.Published = item.CreatedAt
			posts[index].Community.ActorID = actorID
		}
	}
	if err := checkPostItems(posts); err != nil {
		return postPage{}, err
	}
	return postPage{posts: posts, next: strconv.Itoa(page + 1), last: last}, nil
}
