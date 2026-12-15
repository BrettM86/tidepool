package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"tidepool/internal/store"
)

const (
	// lemmyV4CommunityPath is Lemmy 1.0's GetCommunity, the v4 equivalent of
	// lemmyCommunityByIDPath.
	lemmyV4CommunityPath = "/api/v4/community"
	// alphaCommunityPath is PieFed's and PyLova's GetCommunity.
	alphaCommunityPath = "/api/alpha/community"
	// mbinMagazineByNamePath is Mbin's magazine read by name; the name follows.
	mbinMagazineByNamePath = "/api/magazine/name/"
)

// ReadCommunity reads community's origin counts with one single-community
// request to its host, over the API the host's software serves (see hostAPI),
// through the lister's fetch path and so the host's limiter. The counts follow
// the listing's field rules (originCounts). Any failure gives zero counts and
// an error: a host whose software is known and has no single-community read
// (no request is made), a non-200 answer, a body with no community or no
// usable subscriber count, and a returned actor id that is not community's
// ActorID (host compared ignoring case, the rest exactly). A refusal by the
// host's limiter is wrapped, so errors.As still finds it.
func (l *LemmyLister) ReadCommunity(ctx context.Context, community store.StatsReadCommunity) (store.OriginCounts, error) {
	counts, err := l.readCommunity(ctx, community)
	if err != nil {
		return store.OriginCounts{}, fmt.Errorf("ingest: read community %s: %w", community.ActorID, err)
	}
	return counts, nil
}

func (l *LemmyLister) readCommunity(ctx context.Context, community store.StatsReadCommunity) (store.OriginCounts, error) {
	name, version := l.software.SoftwareVersion(ctx, l.scheme, community.Host)
	switch name {
	case "", "lemmy", "piefed", "mbin":
	default:
		return store.OriginCounts{}, fmt.Errorf("software %q has no single-community read", name)
	}
	var (
		actorID string
		counts  *store.OriginCounts
		err     error
	)
	switch l.softwareAPI(community.Host, name, version) {
	case apiLemmyV4:
		actorID, counts, err = l.readCommunityV4(ctx, community)
	case apiPiefedAlpha:
		actorID, counts, err = l.readCommunityAlpha(ctx, community)
	case apiMbin:
		actorID, counts, err = l.readCommunityMbin(ctx, community)
	default:
		actorID, counts, err = l.readCommunityV3(ctx, community)
	}
	if err != nil {
		return store.OriginCounts{}, err
	}
	if !l.sameCommunity(community, actorID) {
		return store.OriginCounts{}, fmt.Errorf("answer is community %q", truncateUTF8(actorID, maxDirectIRIBytes))
	}
	if counts == nil {
		return store.OriginCounts{}, fmt.Errorf("answer has no usable subscriber count")
	}
	return *counts, nil
}

// sameCommunity reports whether actorID, as a host answered it, is community:
// on community's host name as the listing checks it (actorIDOnHost), with the
// stored actor id's scheme, host and port (host ignoring case), the same
// path, and no userinfo, query or fragment on either id.
func (l *LemmyLister) sameCommunity(community store.StatsReadCommunity, actorID string) bool {
	stored, err := url.Parse(community.ActorID)
	if err != nil || !bareURL(stored) || !actorIDOnHost(actorID, l.scheme, stored.Hostname()) {
		return false
	}
	returned, err := url.Parse(actorID)
	return err == nil && bareURL(returned) && stored.Scheme == returned.Scheme &&
		strings.EqualFold(stored.Host, returned.Host) && stored.EscapedPath() == returned.EscapedPath()
}

// bareURL reports whether u has no userinfo, query or fragment.
func bareURL(u *url.URL) bool {
	return u.User == nil && u.RawQuery == "" && u.Fragment == ""
}

// readCommunityV3 reads Lemmy 0.19's GET /api/v3/community?name=.
func (l *LemmyLister) readCommunityV3(ctx context.Context, community store.StatsReadCommunity) (string, *store.OriginCounts, error) {
	var document struct {
		CommunityView *struct {
			Community struct {
				ActorID string `json:"actor_id"`
			} `json:"community"`
			Counts json.RawMessage `json:"counts"`
		} `json:"community_view"`
	}
	if err := l.fetchCommunityDocument(ctx, community.Host, lemmyCommunityByIDPath, url.Values{"name": {community.Name}}, &document); err != nil {
		return "", nil, err
	}
	if document.CommunityView == nil {
		return "", nil, fmt.Errorf("body has no community_view")
	}
	var counts lemmyListedCounts
	if !decodeListedCounts(document.CommunityView.Counts, &counts) {
		return document.CommunityView.Community.ActorID, nil, nil
	}
	return document.CommunityView.Community.ActorID, counts.originCounts(), nil
}

// readCommunityV4 reads Lemmy 1.0's GET /api/v4/community?name=, whose counts
// are inline in the community.
func (l *LemmyLister) readCommunityV4(ctx context.Context, community store.StatsReadCommunity) (string, *store.OriginCounts, error) {
	var document struct {
		CommunityView *struct {
			Community struct {
				APID string `json:"ap_id"`
				lemmyListedCounts
			} `json:"community"`
		} `json:"community_view"`
	}
	if err := l.fetchCommunityDocument(ctx, community.Host, lemmyV4CommunityPath, url.Values{"name": {community.Name}}, &document); err != nil {
		return "", nil, err
	}
	if document.CommunityView == nil {
		return "", nil, fmt.Errorf("body has no community_view")
	}
	return document.CommunityView.Community.APID, document.CommunityView.Community.originCounts(), nil
}

// readCommunityAlpha reads PieFed's and PyLova's GET /api/alpha/community?name=.
// The actor_id is lowercased as the alpha listing lowercases it
// (readCommunityPageAlpha).
func (l *LemmyLister) readCommunityAlpha(ctx context.Context, community store.StatsReadCommunity) (string, *store.OriginCounts, error) {
	var document struct {
		CommunityView *struct {
			Community struct {
				ActorID string `json:"actor_id"`
			} `json:"community"`
			Counts json.RawMessage `json:"counts"`
		} `json:"community_view"`
	}
	if err := l.fetchCommunityDocument(ctx, community.Host, alphaCommunityPath, url.Values{"name": {community.Name}}, &document); err != nil {
		return "", nil, err
	}
	if document.CommunityView == nil {
		return "", nil, fmt.Errorf("body has no community_view")
	}
	actorID := strings.ToLower(document.CommunityView.Community.ActorID)
	var counts alphaListedCounts
	if !decodeListedCounts(document.CommunityView.Counts, &counts) {
		return actorID, nil, nil
	}
	return actorID, originCounts(counts.Subscribers, counts.Posts, counts.Comments, counts.ActiveUsersMonth), nil
}

// readCommunityMbin reads Mbin's GET /api/magazine/name/{name}. Mbin carries
// no active users.
func (l *LemmyLister) readCommunityMbin(ctx context.Context, community store.StatsReadCommunity) (string, *store.OriginCounts, error) {
	var magazine struct {
		mbinMagazineRef
		SubscriptionsCount json.RawMessage `json:"subscriptionsCount"`
		EntryCount         json.RawMessage `json:"entryCount"`
		EntryCommentCount  json.RawMessage `json:"entryCommentCount"`
	}
	if err := l.fetchCommunityDocument(ctx, community.Host, mbinMagazineByNamePath+url.PathEscape(community.Name), nil, &magazine); err != nil {
		return "", nil, err
	}
	actorID, err := magazine.actorID(l.scheme, community.Host)
	if err != nil {
		return "", nil, err
	}
	return actorID, originCounts(magazine.SubscriptionsCount, magazine.EntryCount, magazine.EntryCommentCount, nil), nil
}

// fetchCommunityDocument GETs path on host with query and decodes the 200
// body into document.
func (l *LemmyLister) fetchCommunityDocument(ctx context.Context, host, path string, query url.Values, document any) error {
	body, err := l.fetchBody(ctx, host, path, query)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, document); err != nil {
		return fmt.Errorf("decode body: %w", err)
	}
	return nil
}
