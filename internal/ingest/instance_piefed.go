package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// PieFed 1.8.8 and PyLova 0.3.0 are read over
// /api/alpha. Both lists page by a page number. The community list's
// next_page is the next page number as a string, or null on the last page.
// The post list's next_page is wrong on both (PieFed post.py:563 compares
// against page + 1 * limit, PyLova :534 against (page + 1) * limit), and
// PAGE_LENGTH silently clamps limit, so a short post page is not the last
// either: the post walk ignores next_page and ends at an empty page.
const (
	alphaCommunityListEndpoint = "/api/alpha/community/list"
	alphaPostListEndpoint      = "/api/alpha/post/list"
)

// alphaListedCounts is an alpha list item's counts object. Each count is kept
// raw (see originCounts). Subscribers reads total_subscriptions_count, the
// all-instance total. subscriptions_count, which is not read, is the count
// the answering host keeps itself (local subscribers for a community it
// follows from elsewhere); for a community the host serves it can equal the
// total, as in the captured piefed-1.8.8 api_alpha_community.json, where both
// are 2 with the remote follower counted.
type alphaListedCounts struct {
	Subscribers      json.RawMessage `json:"total_subscriptions_count"`
	Posts            json.RawMessage `json:"post_count"`
	Comments         json.RawMessage `json:"post_reply_count"`
	ActiveUsersMonth json.RawMessage `json:"active_monthly"`
}

// alphaCommunityListResponse is one alpha community list response.
type alphaCommunityListResponse struct {
	Communities []struct {
		Community struct {
			ActorID   string    `json:"actor_id"`
			Published time.Time `json:"published"`
			NSFW      bool      `json:"nsfw"`
		} `json:"community"`
		// Counts is decoded per item into alphaListedCounts so one malformed
		// member never fails the page.
		Counts json.RawMessage `json:"counts"`
	} `json:"communities"`
	NextPage *string `json:"next_page"`
}

// readCommunityPageAlpha is the communityPageReader for /api/alpha. Each
// actor_id is lowercased: it is public_url(), which keeps the community name's
// case, while the community's ActivityPub id is lowercased (piefed
// app/community/routes.py:126 vs :127). A next_page that is not a later page
// number fails the read, so a body cannot hold the walk on one page.
func (l *LemmyLister) readCommunityPageAlpha(ctx context.Context, host string, page int) ([]lemmyCommunityView, int, error) {
	body, err := l.fetchBody(ctx, host, alphaCommunityListEndpoint, url.Values{
		"type_":     {"Local"},
		"sort":      {listingSortOld},
		"show_nsfw": {"true"},
		"limit":     {strconv.Itoa(lemmyMaxLimit)},
		"page":      {strconv.Itoa(page)},
	})
	if err != nil {
		return nil, 0, err
	}
	var document alphaCommunityListResponse
	if err := json.Unmarshal(body, &document); err != nil {
		return nil, 0, fmt.Errorf("decode body: %w", err)
	}
	var views []lemmyCommunityView
	if document.Communities != nil {
		views = make([]lemmyCommunityView, len(document.Communities))
		for index, item := range document.Communities {
			views[index].Community.ActorID = strings.ToLower(item.Community.ActorID)
			views[index].Community.Published = item.Community.Published
			views[index].Community.NSFW = item.Community.NSFW
			var counts alphaListedCounts
			if decodeListedCounts(item.Counts, &counts) {
				views[index].counts = originCounts(counts.Subscribers, counts.Posts,
					counts.Comments, counts.ActiveUsersMonth)
			}
		}
	}
	views, err = checkCommunityPage(views)
	if err != nil {
		return nil, 0, err
	}
	if document.NextPage == nil {
		return views, 0, nil
	}
	nextPage, err := strconv.Atoi(*document.NextPage)
	if err != nil || nextPage <= page {
		return nil, 0, fmt.Errorf("next_page %q is not a page after %d", *document.NextPage, page)
	}
	return views, nextPage, nil
}

// alphaPostListResponse is one alpha post list response; its next_page is
// not read (see the package note above).
type alphaPostListResponse struct {
	Posts []struct {
		Post struct {
			ID             int64     `json:"id"`
			Published      time.Time `json:"published"`
			InstanceSticky bool      `json:"instance_sticky"`
		} `json:"post"`
		Community struct {
			ActorID string `json:"actor_id"`
		} `json:"community"`
	} `json:"posts"`
}

// readPostPageAlpha is the postPageReader for /api/alpha: cursor is the page
// number, "" for page 1. nsfw=Include keeps nsfw posts (an absent nsfw drops
// them, post.py:438-440) and ignore_sticky=true keeps instance stickies in
// date order (:456-458). An instance_sticky post is read as featured, so it
// never ends the walk or moves Newest, though it is listed in date order, and
// each community actor_id is lowercased as the community list's is. Only an
// empty page is the last.
func (l *LemmyLister) readPostPageAlpha(ctx context.Context, host, cursor string) (postPage, error) {
	page, err := pageNumberCursor(cursor)
	if err != nil {
		return postPage{}, err
	}
	body, err := l.fetchBody(ctx, host, alphaPostListEndpoint, url.Values{
		"type_":         {"Local"},
		"sort":          {listingSortNew},
		"nsfw":          {"Include"},
		"ignore_sticky": {"true"},
		"limit":         {strconv.Itoa(l.postLimit)},
		"page":          {strconv.Itoa(page)},
	})
	if err != nil {
		return postPage{}, err
	}
	var document alphaPostListResponse
	if err := json.Unmarshal(body, &document); err != nil {
		return postPage{}, fmt.Errorf("decode body: %w", err)
	}
	var posts []lemmyListedPost
	if document.Posts != nil {
		posts = make([]lemmyListedPost, len(document.Posts))
		for index, item := range document.Posts {
			posts[index].Post.ID = item.Post.ID
			posts[index].Post.Published = item.Post.Published
			posts[index].Post.FeaturedLocal = item.Post.InstanceSticky
			posts[index].Community.ActorID = strings.ToLower(item.Community.ActorID)
		}
	}
	if err := checkPostItems(posts); err != nil {
		return postPage{}, err
	}
	if len(posts) > l.postLimit {
		return postPage{}, fmt.Errorf("page holds %d posts, more than the limit of %d", len(posts), l.postLimit)
	}
	return postPage{posts: posts, next: strconv.Itoa(page + 1), last: len(posts) == 0}, nil
}

// pageNumberCursor reads a page-numbered post walk's cursor: "" is page 1,
// anything else the page number a previous page gave.
func pageNumberCursor(cursor string) (int, error) {
	if cursor == "" {
		return 1, nil
	}
	page, err := strconv.Atoi(cursor)
	if err != nil || page < 1 {
		return 0, fmt.Errorf("page cursor %q is not a page number", cursor)
	}
	return page, nil
}
