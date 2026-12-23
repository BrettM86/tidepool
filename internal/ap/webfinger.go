package ap

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"net/url"
	"strings"

	"tidepool/internal/errors"
)

// WebFingerLink is one entry of a JRD document's links array.
type WebFingerLink struct {
	Rel        string         `json:"rel,omitempty"`
	Type       string         `json:"type,omitempty"`
	Href       string         `json:"href,omitempty"`
	Properties map[string]any `json:"properties,omitempty"`
}

// WebFingerResponse is the JRD document served at /.well-known/webfinger.
type WebFingerResponse struct {
	Subject string          `json:"subject,omitempty"`
	Aliases []string        `json:"aliases,omitempty"`
	Links   []WebFingerLink `json:"links,omitempty"`
}

// ParseHandle splits a fediverse handle into username and host. It accepts
// the forms Lemmy and Mastodon users write:
//
//	user@instance, @user@instance, !community@instance, acct:user@instance
//
// The leading ! (Lemmy community sigil) and @ are stripped: the WebFinger
// query is the same for communities and users. ResolveHandle uses the ! only
// to choose between several self links (see there).
func ParseHandle(handle string) (username, host string, err error) {
	trimmed := strings.TrimSpace(handle)
	trimmed = strings.TrimPrefix(trimmed, "acct:")
	trimmed = strings.TrimPrefix(trimmed, "!")
	trimmed = strings.TrimPrefix(trimmed, "@")

	username, host, found := strings.Cut(trimmed, "@")
	// Reject anything that would let the host smuggle a path, query, fragment,
	// or second authority into the WebFinger URL we build from it.
	if !found || username == "" || host == "" || strings.ContainsAny(host, "@/ ?#") {
		return "", "", errors.NewValidationError("handle",
			fmt.Sprintf("%q is not of the form user@instance or !community@instance", handle))
	}
	return username, host, nil
}

// ResolveHandle resolves a fediverse handle (user@instance or
// !community@instance) to the actor's canonical AP id via WebFinger,
// preferring the rel="self" link with an ActivityPub media type.
//
// A handle with the ! community sigil whose JRD lists several ActivityPub
// self links (Mbin answers acct:tech@host with both the user /u/tech and the
// magazine /m/tech) resolves to the first of them that fetches as a Group.
// A candidate that answers 401, 403, 404 or 410, or is not an actor, is skipped;
// context cancellation, a transport failure or a 5xx stops the lookup with
// that error. If no candidate is a Group (including when every candidate was
// skipped), or the handle has no !, the first one wins; a skipped
// candidate's NotFound is never returned, so a 404 on the same-name user
// cannot read as "community not found".
func (c *Client) ResolveHandle(ctx context.Context, handle string) (actorURL string, err error) {
	username, host, err := ParseHandle(handle)
	if err != nil {
		return "", err
	}

	acct := fmt.Sprintf("acct:%s@%s", username, host)
	query := url.Values{}
	query.Set("resource", acct)
	webfingerURL := fmt.Sprintf("https://%s/.well-known/webfinger?%s", host, query.Encode())

	body, err := c.getDedupedMode(ctx, webfingerURL, fetchModeWebFinger, MaxDiscoveryResponseBytes)
	if err != nil && c.guard.allowPrivate && isTransportFailure(err) {
		// Local-federation fallback: when the SSRF guard is relaxed
		// (ALLOW_PRIVATE_FETCH, dev/e2e only) the peer may be a plain-HTTP
		// instance on the compose network (debug-mode Lemmy has no TLS
		// listener at all), so an https attempt that failed at the transport
		// level (the server never answered HTTP) is retried over http.
		// Semantic answers are NOT retried: a 404 said the account doesn't
		// exist, a 401/403 must stay distinguishable (Cloudflare,
		// defederation), and a 410 is a tombstone. Never reachable in
		// production: the guard is forced on there, so allowPrivate is
		// always false.
		httpURL := fmt.Sprintf("http://%s/.well-known/webfinger?%s", host, query.Encode())
		httpBody, httpErr := c.getDedupedMode(ctx, httpURL, fetchModeWebFinger, MaxDiscoveryResponseBytes)
		switch {
		case httpErr == nil:
			body, err = httpBody, nil
		case errors.IsNotFound(httpErr):
			// The http listener answered and said the account doesn't
			// exist: adopt that as the result.
			err = httpErr
		default:
			// Surface both legs — the https transport failure alone would
			// hide why the fallback didn't save the lookup.
			err = fmt.Errorf("ap: webfinger https: %v; http fallback: %w", err, httpErr)
		}
	}
	if err != nil {
		// Only a genuine 404 means "no such account". A 401/403 (Cloudflare, a
		// defederating instance) is surfaced as-is so the caller can tell a
		// blocked lookup apart from a missing account.
		if errors.IsNotFound(err) {
			return "", errors.NewNotFoundError("webfinger account", handle)
		}
		return "", fmt.Errorf("ap: webfinger %s: %w", handle, err)
	}

	var jrd WebFingerResponse
	if err := json.Unmarshal(body, &jrd); err != nil {
		return "", fmt.Errorf("ap: webfinger %s: parse JRD: %w", handle, err)
	}

	// Host-confusion guard: a self link must resolve to the same authority we
	// queried (the interoperable WebFinger rule) — otherwise instance A could
	// claim to speak for actors on instance B — OR the JRD subject must be the
	// exact acct we asked for. Reject anything else.
	subjectMatches := strings.EqualFold(jrd.Subject, acct)

	// Prefer rel=self with an AP media type; fall back to any rel=self.
	var fallback string
	var activityLinks []string
	for _, link := range jrd.Links {
		if link.Rel != "self" || link.Href == "" || len(link.Href) > MaxIRIBytes {
			continue
		}
		if !hrefAuthorityMatches(link.Href, host) && !subjectMatches {
			continue
		}
		if isActivityJSONType(link.Type) {
			activityLinks = append(activityLinks, link.Href)
			continue
		}
		if fallback == "" {
			fallback = link.Href
		}
	}
	if len(activityLinks) > 1 && strings.HasPrefix(strings.TrimSpace(handle), "!") {
		for _, href := range activityLinks {
			candidate, fetchErr := c.FetchActor(ctx, href)
			if fetchErr != nil {
				// A gone (410), missing (401/403/404) or non-actor candidate
				// says nothing about the others: skip it. Cancellation,
				// transport failures and 5xx stop the lookup, so a flaky
				// Group fetch does not fall back to the same-name Person.
				if errors.IsNotFound(fetchErr) || errors.IsTombstoned(fetchErr) || errors.IsValidation(fetchErr) {
					continue
				}
				return "", fmt.Errorf("ap: webfinger %s: fetch self link %s: %w", handle, href, fetchErr)
			}
			if candidate.Type == TypeGroup {
				return href, nil
			}
		}
	}
	if len(activityLinks) > 0 {
		return activityLinks[0], nil
	}
	if fallback != "" {
		return fallback, nil
	}
	return "", errors.NewNotFoundError("webfinger self link", handle)
}

// isTransportFailure reports whether a fetch error means the server never
// gave a semantic HTTP answer (dial/TLS/read failure) — as opposed to a
// mapped status (404 → NotFound, 410 → Tombstoned) or a preserved HTTPError
// (401/403 in webfinger mode, 5xx, ...) or an answer over the response cap
// (ErrPayloadShape). Only transport failures may trigger
// the dev-only https→http webfinger fallback.
func isTransportFailure(err error) bool {
	var httpErr HTTPError
	return !stderrors.As(err, &httpErr) &&
		!errors.IsNotFound(err) &&
		!errors.IsTombstoned(err) &&
		!stderrors.Is(err, ErrPayloadShape)
}

// hrefAuthorityMatches reports whether an href's authority (host:port) equals
// the queried WebFinger host. The comparison is case-insensitive.
func hrefAuthorityMatches(href, host string) bool {
	u, err := url.Parse(href)
	if err != nil || u.Host == "" {
		return false
	}
	return strings.EqualFold(u.Host, host)
}

// ActorHandle derives the canonical fediverse handle for an actor document
// (the reverse of ResolveHandle): preferredUsername@host-of-actor-id, with a
// leading ! for Groups (Lemmy community convention).
func ActorHandle(actor *Object) (string, error) {
	if actor == nil {
		return "", errors.NewValidationError("actor", "must not be nil")
	}
	if actor.PreferredUsername == "" {
		return "", errors.NewValidationError("preferredUsername",
			fmt.Sprintf("actor %s has no preferredUsername", actor.ID))
	}
	host := actor.Host()
	if host == "" {
		return "", errors.NewValidationError("id",
			fmt.Sprintf("actor id %q has no usable host", actor.ID))
	}
	handle := actor.PreferredUsername + "@" + host
	if actor.Type == TypeGroup {
		return "!" + handle, nil
	}
	return handle, nil
}

// ResolveActorHandle fetches an actor and returns both its handle and the
// fetched document (so callers don't fetch twice).
func (c *Client) ResolveActorHandle(ctx context.Context, actorURL string) (string, *Object, error) {
	actor, err := c.FetchActor(ctx, actorURL)
	if err != nil {
		return "", nil, err
	}
	handle, err := ActorHandle(actor)
	if err != nil {
		return "", nil, err
	}
	return handle, actor, nil
}

func isActivityJSONType(mediaType string) bool {
	mediaType = strings.ToLower(mediaType)
	return strings.HasPrefix(mediaType, "application/activity+json") ||
		strings.HasPrefix(mediaType, "application/ld+json")
}
