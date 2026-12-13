package fanout

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A re-announce of a remote author's activity goes to every follower inbox
// except those on the host that authored it (the host of the activity's id).
func TestReannounceInboxes(t *testing.T) {
	rows := []struct {
		name            string
		innerActivityID string
		inboxes         []string
		want            []string
	}{
		{
			name:            "the origin host's inbox is dropped and the others kept in order",
			innerActivityID: "https://lemmy.test/activities/create/1",
			inboxes:         []string{"https://lemmy3.test/inbox", "https://lemmy.test/inbox", "https://lemmy2.test/inbox"},
			want:            []string{"https://lemmy3.test/inbox", "https://lemmy2.test/inbox"},
		},
		{
			name:            "hosts compare without regard to case",
			innerActivityID: "https://Lemmy.TEST/activities/like/2",
			inboxes:         []string{"https://lemmy.test/inbox", "https://LEMMY.test/u/alice/inbox", "https://lemmy2.test/inbox"},
			want:            []string{"https://lemmy2.test/inbox"},
		},
		{
			name:            "another port on the same hostname is the same host",
			innerActivityID: "https://lemmy.test:8536/activities/like/3",
			inboxes:         []string{"https://lemmy.test/inbox", "https://lemmy.test:8443/inbox", "https://lemmy2.test:8536/inbox"},
			want:            []string{"https://lemmy2.test:8536/inbox"},
		},
		{
			name:            "an activity id with no host keeps every inbox",
			innerActivityID: "not a url",
			inboxes:         []string{"https://lemmy.test/inbox", "https://lemmy2.test/inbox"},
			want:            []string{"https://lemmy.test/inbox", "https://lemmy2.test/inbox"},
		},
		{
			name:            "the origin host as the only follower leaves no inbox",
			innerActivityID: "https://lemmy.test/activities/create/4",
			inboxes:         []string{"https://lemmy.test/inbox"},
			want:            nil,
		},
		{
			name:            "no inboxes gives no inboxes",
			innerActivityID: "https://lemmy.test/activities/create/5",
			inboxes:         []string{},
			want:            nil,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			got := ReannounceInboxes(row.innerActivityID, row.inboxes)
			if len(row.want) == 0 {
				assert.Empty(t, got)
				return
			}
			assert.Equal(t, row.want, got)
		})
	}
}
