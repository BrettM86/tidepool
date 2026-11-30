package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"time"
)

const (
	// defaultMaxPostPages is how many pages one post walk takes when
	// LemmyListerOptions leaves MaxPostPages zero.
	defaultMaxPostPages = 20
	// lemmyPostListEndpoint is the post list path. It pages by a cursor naming
	// the last post read, so posts created during a walk shift nothing.
	lemmyPostListEndpoint = "/api/v3/post/list"
)

// PostMark is a point in a host's local posts, newest first. The zero value
// means no mark.
type PostMark struct {
	Published time.Time
	PostID    int64
}

// after reports whether m is newer than other in Lemmy's sort=New order:
// published later, or published at the same time with a higher post id.
func (m PostMark) after(other PostMark) bool {
	return m.Published.After(other.Published) ||
		(m.Published.Equal(other.Published) && m.PostID > other.PostID)
}

// PostWalk is the result of one walk of a host's recent local posts. A non-nil
// Err means the walk failed. NSFW holds true for each actor id whose post view's
// community.nsfw is set; post.nsfw does not flag the community.
type PostWalk struct {
	ActorIDs []string
	NSFW     map[string]bool
	Newest   PostMark
	Err      error
}

// RecentPostReader reads the communities of a host's local posts newer than a
// mark.
type RecentPostReader interface {
	RecentPostCommunities(ctx context.Context, host string, since PostMark) PostWalk
}

// RecentPostCommunities implements RecentPostReader over the API host serves.
// The walk reads newest first and ends after the first page holding a post
// that is not featured and is at or before since, at the API's last page
// (on Lemmy a page shorter than the limit), or at the page cap, which is not a
// failure. A page whose next cursor this walk already sent fails it, so a
// cursor cycle cannot pass for a page-capped walk. Featured posts are Lemmy
// featured_local and PieFed instance_sticky: /api/v3 (Lemmy 0.19) lists
// featured_local first whatever its age, while /api/v4 (Lemmy 1.0) and
// /api/alpha (with ignore_sticky=true) list them in date order. On every API
// a featured post never ends the walk or moves Newest, but its community is
// kept. A failed walk keeps what earlier pages gave.
func (l *LemmyLister) RecentPostCommunities(ctx context.Context, host string, since PostMark) PostWalk {
	var readPage postPageReader
	switch l.hostAPI(ctx, host) {
	case apiLemmyV4:
		readPage = l.readPostPageV4
	case apiPiefedAlpha:
		readPage = l.readPostPageAlpha
	case apiMbin:
		readPage = l.readPostPageMbin
	default:
		readPage = l.readPostPage
	}
	return l.walkPosts(ctx, host, since, readPage)
}

// postPage is one checked page of a post walk, in the shape every API's page
// is read into.
type postPage struct {
	posts []lemmyListedPost
	// next is the cursor of the following page: a Lemmy page_cursor, or a
	// page number on the page-numbered APIs.
	next string
	// last reports that no page follows this one.
	last bool
}

// postPageReader fetches the post page at cursor, or the first page when
// cursor is empty, as a checked postPage.
type postPageReader func(ctx context.Context, host, cursor string) (postPage, error)

// walkPosts is RecentPostCommunities' walk over pages readPage fetches.
func (l *LemmyLister) walkPosts(ctx context.Context, host string, since PostMark, readPage postPageReader) PostWalk {
	var walk PostWalk
	seen := make(map[string]struct{})
	cursor := ""
	sentCursors := map[string]struct{}{cursor: {}}
	for range l.maxPostPages {
		page, err := readPage(ctx, host, cursor)
		if err != nil {
			walk.Err = fmt.Errorf("ingest: walk posts of %s: %w", host, err)
			l.logger.Warn("post walk failed", "host", host, "page_cursor", cursor, "error", err)
			return walk
		}
		reachedSince := false
		for _, view := range page.posts {
			actorID := view.Community.ActorID
			if _, found := seen[actorID]; !found {
				seen[actorID] = struct{}{}
				if l.onHost(host, actorID, "post walk dropped a community from another host") {
					walk.ActorIDs = append(walk.ActorIDs, actorID)
					if view.Community.NSFW {
						if walk.NSFW == nil {
							walk.NSFW = make(map[string]bool)
						}
						walk.NSFW[actorID] = true
					}
				}
			}
			if view.Post.FeaturedLocal {
				continue
			}
			mark := PostMark{Published: view.Post.Published, PostID: view.Post.ID}
			if mark.after(walk.Newest) {
				walk.Newest = mark
			}
			if !mark.after(since) {
				reachedSince = true
			}
		}
		if reachedSince || page.last {
			return walk
		}
		if err := recordNextCursor(sentCursors, page.next); err != nil {
			walk.Err = fmt.Errorf("ingest: walk posts of %s: %w", host, err)
			l.logger.Warn("post walk failed", "host", host, "page_cursor", cursor, "error", err)
			return walk
		}
		cursor = page.next
	}
	l.logger.Info("post walk stopped at the page cap", "host", host, "max_pages", l.maxPostPages)
	return walk
}

// lemmyListedPost is the part of a listed post the walk reads.
type lemmyListedPost struct {
	Post struct {
		ID            int64     `json:"id"`
		Published     time.Time `json:"published"`
		FeaturedLocal bool      `json:"featured_local"`
	} `json:"post"`
	Community struct {
		ActorID string `json:"actor_id"`
		NSFW    bool   `json:"nsfw"`
	} `json:"community"`
}

// lemmyPostListResponse is one post list response.
type lemmyPostListResponse struct {
	Posts    []lemmyListedPost `json:"posts"`
	NextPage string            `json:"next_page"`
}

// readPostPage fetches the page after cursor, or the first page when cursor is
// empty. A body Lemmy would not send is a failed read: a post with no published
// time would read as older than any mark and end the walk early, and a full page
// with no next_page cannot be followed.
func (l *LemmyLister) readPostPage(ctx context.Context, host, cursor string) (postPage, error) {
	query := url.Values{
		"type_":     {"Local"},
		"sort":      {listingSortNew},
		"show_nsfw": {"true"},
		"limit":     {strconv.Itoa(l.postLimit)},
	}
	if cursor != "" {
		query.Set("page_cursor", cursor)
	}
	body, err := l.fetchBody(ctx, host, lemmyPostListEndpoint, query)
	if err != nil {
		return postPage{}, err
	}
	var page lemmyPostListResponse
	if err := json.Unmarshal(body, &page); err != nil {
		return postPage{}, fmt.Errorf("decode body: %w", err)
	}
	return l.checkPostPage(page)
}

// checkPostPage fails a decoded Lemmy post page the walk cannot trust: one
// checkPostItems fails, more posts than the limit, or a full page with no
// next_page. A page shorter than the limit is the last.
func (l *LemmyLister) checkPostPage(page lemmyPostListResponse) (postPage, error) {
	if err := checkPostItems(page.Posts); err != nil {
		return postPage{}, err
	}
	if len(page.Posts) > l.postLimit {
		return postPage{}, fmt.Errorf("page holds %d posts, more than the limit of %d", len(page.Posts), l.postLimit)
	}
	if len(page.Posts) == l.postLimit && page.NextPage == "" {
		return postPage{}, fmt.Errorf("full page has no next_page")
	}
	return postPage{posts: page.Posts, next: page.NextPage, last: len(page.Posts) < l.postLimit}, nil
}

// checkPostItems fails posts, as decoded from any API, that the walk cannot
// trust: no posts array (posts is nil), or a post with no id or published
// time, which would read as older than any mark and end the walk early.
func checkPostItems(posts []lemmyListedPost) error {
	if posts == nil {
		return fmt.Errorf("body has no posts array")
	}
	if slices.ContainsFunc(posts, func(view lemmyListedPost) bool { return view.Post.ID <= 0 }) {
		return fmt.Errorf("post has no id")
	}
	if slices.ContainsFunc(posts, func(view lemmyListedPost) bool { return view.Post.Published.IsZero() }) {
		return fmt.Errorf("post has no published time")
	}
	return nil
}
