package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"time"
)

// Lemmy 1.0 (source at 1.0.0-beta.3) is read over /api/v4: its
// /api/v3 community list ignores page and its /api/v3 post list never answers
// a next_page, so neither can be walked. Both v4 lists page by an opaque
// page_cursor and answer next_page on every full page, the last full one
// included; the page after that is empty and has none.
const (
	lemmyV4CommunityListPath = "/api/v4/community/list"
	lemmyV4PostListPath      = "/api/v4/post/list"
	// lemmyV4SortOld and lemmyV4SortNew are v4's snake_case sort values.
	lemmyV4SortOld = "old"
	lemmyV4SortNew = "new"
)

// listCommunitiesV4 reads host's /api/v4 community list in sort=old from
// start's Cursor ("" is the first page), following next_page until a page has
// none. At the page cap Next keeps the first position's sort and page and
// carries the cursor of the page not yet read; a finished read wraps to the
// first position. A next_page naming a cursor this read already sent, start's
// included, fails the read, so a cursor cycle cannot pass for a page-capped
// read. A v3 start's sort, page and boundary mean nothing here and are dropped.
func (l *LemmyLister) listCommunitiesV4(ctx context.Context, host string, start ListingPosition) CommunityListing {
	var listing CommunityListing
	position := firstListingPosition
	position.Cursor = start.Cursor
	sentCursors := map[string]struct{}{position.Cursor: {}}
	for pagesRead := range l.maxPages {
		page, nextCursor, err := l.readCommunityPageV4(ctx, host, position.Cursor)
		if err == nil {
			err = recordNextCursor(sentCursors, nextCursor)
		}
		if err != nil {
			listing.Err = fmt.Errorf("ingest: list communities of %s: %w", host, err)
			listing.Next = position
			if pagesRead == 0 {
				listing.Next = firstListingPosition
			}
			l.logger.Warn("community listing failed", "host", host,
				"page_cursor", position.Cursor, "error", err)
			return listing
		}
		l.keepHostCommunities(host, page, &listing)
		if nextCursor == "" {
			listing.Next = firstListingPosition
			return listing
		}
		position.Cursor = nextCursor
		listing.Next = position
	}
	l.logger.Info("community listing stopped at the page cap", "host", host,
		"next_page_cursor", listing.Next.Cursor)
	return listing
}

// recordNextCursor adds next to the cursors a read has sent, failing when it
// is one of them. An empty next ends the read and is not recorded.
func recordNextCursor(sentCursors map[string]struct{}, next string) error {
	if next == "" {
		return nil
	}
	if _, sent := sentCursors[next]; sent {
		return fmt.Errorf("next_page %q names a page this read already asked for", next)
	}
	sentCursors[next] = struct{}{}
	return nil
}

// lemmyV4CommunityListResponse is one v4 community list response.
type lemmyV4CommunityListResponse struct {
	Items []struct {
		Community struct {
			APID        string    `json:"ap_id"`
			PublishedAt time.Time `json:"published_at"`
			NSFW        bool      `json:"nsfw"`
			lemmyListedCounts
		} `json:"community"`
	} `json:"items"`
	NextPage string `json:"next_page"`
}

// readCommunityPageV4 fetches the community page at cursor and gives its
// communities in the shape the v3 walk reads, checked as checkCommunityPage
// checks a v3 page, and its next_page ("" when absent).
func (l *LemmyLister) readCommunityPageV4(ctx context.Context, host, cursor string) ([]lemmyCommunityView, string, error) {
	query := url.Values{
		"type_":     {"local"},
		"sort":      {lemmyV4SortOld},
		"show_nsfw": {"true"},
		"limit":     {strconv.Itoa(lemmyMaxLimit)},
	}
	if cursor != "" {
		query.Set("page_cursor", cursor)
	}
	body, err := l.fetchBody(ctx, host, lemmyV4CommunityListPath, query)
	if err != nil {
		return nil, "", err
	}
	var document lemmyV4CommunityListResponse
	if err := json.Unmarshal(body, &document); err != nil {
		return nil, "", fmt.Errorf("decode body: %w", err)
	}
	var views []lemmyCommunityView
	if document.Items != nil {
		views = make([]lemmyCommunityView, len(document.Items))
		for index, item := range document.Items {
			views[index].Community.ActorID = item.Community.APID
			views[index].Community.Published = item.Community.PublishedAt
			views[index].Community.NSFW = item.Community.NSFW
			views[index].counts = item.Community.originCounts()
		}
	}
	page, err := checkCommunityPage(views)
	if err != nil {
		return nil, "", err
	}
	return page, document.NextPage, nil
}

// lemmyV4PostListResponse is one v4 post list response.
type lemmyV4PostListResponse struct {
	Items []struct {
		Post struct {
			ID            int64     `json:"id"`
			PublishedAt   time.Time `json:"published_at"`
			FeaturedLocal bool      `json:"featured_local"`
		} `json:"post"`
		Community struct {
			APID string `json:"ap_id"`
		} `json:"community"`
	} `json:"items"`
	NextPage string `json:"next_page"`
}

// readPostPageV4 is the postPageReader for /api/v4: it fetches the post page
// after cursor in sort=new over all time (time_range_seconds=0 overrides a
// site's default range) and gives it in the shape the walk reads, checked as
// checkPostPage checks a v3 page.
func (l *LemmyLister) readPostPageV4(ctx context.Context, host, cursor string) (postPage, error) {
	query := url.Values{
		"type_":              {"local"},
		"sort":               {lemmyV4SortNew},
		"time_range_seconds": {"0"},
		"show_nsfw":          {"true"},
		"limit":              {strconv.Itoa(l.postLimit)},
	}
	if cursor != "" {
		query.Set("page_cursor", cursor)
	}
	body, err := l.fetchBody(ctx, host, lemmyV4PostListPath, query)
	if err != nil {
		return postPage{}, err
	}
	var document lemmyV4PostListResponse
	if err := json.Unmarshal(body, &document); err != nil {
		return postPage{}, fmt.Errorf("decode body: %w", err)
	}
	page := lemmyPostListResponse{NextPage: document.NextPage}
	if document.Items != nil {
		page.Posts = make([]lemmyListedPost, len(document.Items))
		for index, item := range document.Items {
			page.Posts[index].Post.ID = item.Post.ID
			page.Posts[index].Post.Published = item.Post.PublishedAt
			page.Posts[index].Post.FeaturedLocal = item.Post.FeaturedLocal
			page.Posts[index].Community.ActorID = item.Community.APID
		}
	}
	return l.checkPostPage(page)
}
