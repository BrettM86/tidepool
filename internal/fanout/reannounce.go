package fanout

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"tidepool/internal/ap"
)

// groupReannounceIDVersionTag versions the preimage of the id of a Group's
// Announce of a stored inbound activity.
const groupReannounceIDVersionTag = "tidepool:group-reannounce:v1"

// GroupReannounceID is the deterministic id of the Group's Announce of the
// inbound activity innerID, under the Group actor id's origin.
func GroupReannounceID(groupActorID, innerID string) (string, error) {
	parsed, err := url.Parse(groupActorID)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("the Group actor id %q is not an absolute URL", groupActorID)
	}
	digest := sha256.Sum256([]byte(strings.Join([]string{groupReannounceIDVersionTag, groupActorID, innerID}, "\n")))
	return parsed.Scheme + "://" + parsed.Host + "/ap/activity/" + hex.EncodeToString(digest[:]), nil
}

// GroupReannouncePayload is the Group's Announce announceID of a stored
// inbound activity, embedding body (the verbatim signed request body)
// unchanged as its object, addressed to the public and the Group's
// followers. An error means body cannot be embedded.
func GroupReannouncePayload(groupActorID, announceID string, body []byte) ([]byte, error) {
	return json.Marshal(map[string]any{
		"@context": "https://www.w3.org/ns/activitystreams",
		"id":       announceID,
		"type":     ap.TypeAnnounce,
		"actor":    groupActorID,
		"to":       []string{groupActorID, ap.PublicAudience},
		"cc":       []string{groupActorID + "/followers"},
		"object":   json.RawMessage(body),
	})
}

// ReannounceInboxes returns, in order, the inboxes the Group's Announce of
// the remote activity innerActivityID goes to: every inbox whose host is not
// the host of the activity's id (hostname compared case-insensitively, port
// ignored). The author's server already holds the activity it sent, and
// Lemmy answers 400 to an Announce of a comment or post it created itself,
// which would poison the delivery and count against the follower host. An
// id with no host keeps every inbox.
func ReannounceInboxes(innerActivityID string, inboxes []string) []string {
	origin, ok := ap.HostKey(innerActivityID)
	if !ok {
		return inboxes
	}
	var kept []string
	for _, inbox := range inboxes {
		if host, ok := ap.HostKey(inbox); ok && host == origin {
			continue
		}
		kept = append(kept, inbox)
	}
	return kept
}
