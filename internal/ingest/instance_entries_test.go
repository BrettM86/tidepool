package ingest

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseFollowList_Instances(t *testing.T) {
	for _, tc := range []struct {
		name            string
		content         string
		wantCommunities []string
		want            []InstanceEntry
	}{
		{
			name:    "host alone",
			content: "communities: []\ninstances:\n  - host: lemmy.world\n",
			want:    []InstanceEntry{{Host: "lemmy.world"}},
		},
		{
			name:    "dotless host",
			content: "communities: []\ninstances:\n  - host: lemmy\n",
			want:    []InstanceEntry{{Host: "lemmy"}},
		},
		{
			name: "exclude in handle and URL form",
			content: `
communities: []
instances:
  - host: lemmy.world
    exclude:
      - "!technology@lemmy.world"
      - "https://lemmy.world/c/gaming"
`,
			want: []InstanceEntry{{
				Host:    "lemmy.world",
				Exclude: []string{"!technology@lemmy.world", "https://lemmy.world/c/gaming"},
			}},
		},
		{
			name: "exclude belongs to the host whatever its case and port",
			content: `
communities: []
instances:
  - host: lemmy.world
    exclude:
      - "!Technology@LEMMY.World"
      - "https://Lemmy.World/c/Gaming"
      - "http://lemmy.world:8536/c/local"
`,
			want: []InstanceEntry{{
				Host: "lemmy.world",
				Exclude: []string{
					"!Technology@LEMMY.World", "https://Lemmy.World/c/Gaming", "http://lemmy.world:8536/c/local",
				},
			}},
		},
		{
			name: "several hosts next to communities",
			content: `
communities:
  - "!linux@lemmy.ml"
instances:
  - host: lemmy.world
  - host: lemmy
    exclude:
      - "!some_name@lemmy"
`,
			wantCommunities: []string{"!linux@lemmy.ml"},
			want: []InstanceEntry{
				{Host: "lemmy.world"},
				{Host: "lemmy", Exclude: []string{"!some_name@lemmy"}},
			},
		},
		{
			name:    "empty exclude",
			content: "communities: []\ninstances:\n  - host: lemmy.world\n    exclude: []\n",
			want:    []InstanceEntry{{Host: "lemmy.world"}},
		},
		{
			name:    "empty list",
			content: "communities: []\ninstances: []\n",
		},
		{
			name:    "skip_nsfw true",
			content: "communities: []\ninstances:\n  - host: lemmy.world\n    skip_nsfw: true\n",
			want:    []InstanceEntry{{Host: "lemmy.world", SkipNSFW: true}},
		},
		{
			name:    "skip_nsfw false",
			content: "communities: []\ninstances:\n  - host: lemmy.world\n    skip_nsfw: false\n",
			want:    []InstanceEntry{{Host: "lemmy.world", SkipNSFW: false}},
		},
		{
			name: "skip_nsfw on one host of two",
			content: `
communities: []
instances:
  - host: lemmy.world
  - host: lemmy.ml
    skip_nsfw: true
`,
			want: []InstanceEntry{{Host: "lemmy.world", SkipNSFW: false}, {Host: "lemmy.ml", SkipNSFW: true}},
		},
		{
			name:    "release_id_walk true",
			content: "communities: []\ninstances:\n  - host: lemmy.world\n    release_id_walk: true\n",
			want:    []InstanceEntry{{Host: "lemmy.world", ReleaseIDWalk: true}},
		},
		{
			name:    "release_id_walk false",
			content: "communities: []\ninstances:\n  - host: lemmy.world\n    release_id_walk: false\n",
			want:    []InstanceEntry{{Host: "lemmy.world", ReleaseIDWalk: false}},
		},
		{
			name: "release_id_walk on one host of two",
			content: `
communities: []
instances:
  - host: lemmy.world
    release_id_walk: true
    skip_nsfw: true
  - host: lemmy.ml
`,
			want: []InstanceEntry{{Host: "lemmy.world", SkipNSFW: true, ReleaseIDWalk: true}, {Host: "lemmy.ml"}},
		},
		{
			name:    "requests_per_second 1",
			content: "communities: []\ninstances:\n  - host: reddthat.com\n    requests_per_second: 1\n",
			want:    []InstanceEntry{{Host: "reddthat.com", RequestsPerSecond: 1}},
		},
		{
			name:    "requests_per_second 0.5",
			content: "communities: []\ninstances:\n  - host: reddthat.com\n    requests_per_second: 0.5\n",
			want:    []InstanceEntry{{Host: "reddthat.com", RequestsPerSecond: 0.5}},
		},
		{
			name:    "requests_per_second at the 0.1 floor",
			content: "communities: []\ninstances:\n  - host: reddthat.com\n    requests_per_second: 0.1\n",
			want:    []InstanceEntry{{Host: "reddthat.com", RequestsPerSecond: 0.1}},
		},
		{
			name:    "requests_per_second at the 5 rps default",
			content: "communities: []\ninstances:\n  - host: reddthat.com\n    requests_per_second: 5\n",
			want:    []InstanceEntry{{Host: "reddthat.com", RequestsPerSecond: 5}},
		},
		{
			name: "requests_per_second on one host of two, missing on the other",
			content: `
communities: []
instances:
  - host: lemmy.world
  - host: reddthat.com
    requests_per_second: 1
    skip_nsfw: true
`,
			want: []InstanceEntry{{Host: "lemmy.world"}, {Host: "reddthat.com", SkipNSFW: true, RequestsPerSecond: 1}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			list, err := ParseFollowList(writeFollowList(t, tc.content))
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.wantCommunities, list.Communities)
			require.Len(t, list.Instances, len(tc.want))
			for index, want := range tc.want {
				assert.Equal(t, want.Host, list.Instances[index].Host)
				assert.ElementsMatch(t, want.Exclude, list.Instances[index].Exclude)
				assert.Equal(t, want.SkipNSFW, list.Instances[index].SkipNSFW, "skip_nsfw of %s", want.Host)
				assert.Equal(t, want.ReleaseIDWalk, list.Instances[index].ReleaseIDWalk, "release_id_walk of %s", want.Host)
				assert.Equal(t, want.RequestsPerSecond, list.Instances[index].RequestsPerSecond, "requests_per_second of %s", want.Host)
			}
		})
	}
}

// TestParseFollowList_RejectedInstances: each form stops the parse with an
// error naming the entry, so a bad entry never reaches a listing or a mint.
func TestParseFollowList_RejectedInstances(t *testing.T) {
	host := func(value string) string {
		return "communities: []\ninstances:\n  - host: \"" + value + "\"\n"
	}
	exclude := func(value string) string {
		return "communities: []\ninstances:\n  - host: lemmy.world\n    exclude:\n      - \"" + value + "\"\n"
	}
	for _, tc := range []struct {
		name    string
		content string
		want    string
	}{
		{"uppercase host", host("Lemmy.World"), "Lemmy.World"},
		{"host with a scheme", host("https://lemmy.world"), "https://lemmy.world"},
		{"host with a port", host("lemmy.world:8536"), "lemmy.world:8536"},
		{"host with a path", host("lemmy.world/c/tech"), "lemmy.world/c/tech"},
		{"host with a trailing dot", host("lemmy.world."), "lemmy.world."},
		{"empty host", host(""), "instances entry 1"},
		{
			"empty host after a valid one",
			"communities: []\ninstances:\n  - host: lemmy.world\n  - host: \"\"\n",
			"instances entry 2",
		},
		{"entry with no host", "communities: []\ninstances:\n  - exclude: []\n", "instances entry 1"},
		{
			"duplicate host",
			"communities: []\ninstances:\n  - host: lemmy.world\n  - host: lemmy.ml\n  - host: lemmy.world\n",
			"lemmy.world",
		},
		{"exclude handle without its bang", exclude("technology@lemmy.world"), "technology@lemmy.world"},
		{"exclude handle with two ats", exclude("!a@b@lemmy.world"), "!a@b@lemmy.world"},
		{"exclude with whitespace", exclude("!tech @lemmy.world"), "!tech @lemmy.world"},
		{"exclude that is empty", exclude(""), "instances entry 1"},
		{"exclude handle on another host", exclude("!technology@lemmy.ml"), "!technology@lemmy.ml"},
		{"exclude URL on another host", exclude("https://lemmy.ml/c/technology"), "https://lemmy.ml/c/technology"},
		{"exclude handle on a host with the entry as a suffix", exclude("!tech@not-lemmy.world"), "!tech@not-lemmy.world"},
		// A truncated file must not read as "unfollow every instance community".
		{"null key", "communities: []\ninstances:\n", "null"},
		{"null item", "communities: []\ninstances:\n  -\n", "instances entry 1"},
		{"tilde item", "communities: []\ninstances:\n  - ~\n", "instances entry 1"},
		{"null after a valid item", "communities: []\ninstances:\n  - host: lemmy.world\n  -\n", "instances entry 2"},
		{
			"null exclude item",
			"communities: []\ninstances:\n  - host: lemmy.world\n    exclude:\n      -\n",
			"instances entry 1",
		},
		// A null exclude must not read as "nothing is excluded": each mint is permanent.
		{
			"null exclude",
			"communities: []\ninstances:\n  - host: lemmy.world\n    exclude:\n",
			"instances entry 1: exclude is null",
		},
		{
			"tilde exclude",
			"communities: []\ninstances:\n  - host: lemmy.world\n    exclude: ~\n",
			"instances entry 1: exclude is null",
		},
		{
			"null exclude after a valid entry",
			"communities: []\ninstances:\n  - host: lemmy.ml\n  - host: lemmy.world\n    exclude:\n",
			"instances entry 2: exclude is null",
		},
		{
			"exclude that is a string",
			"communities: []\ninstances:\n  - host: lemmy.world\n    exclude: \"!tech@lemmy.world\"\n",
			"instances entry 1",
		},
		{
			"exclude that is a mapping",
			"communities: []\ninstances:\n  - host: lemmy.world\n    exclude:\n      name: tech\n",
			"instances entry 1",
		},
		{
			"unknown key in an entry",
			"communities: []\ninstances:\n  - host: lemmy.world\n    excludes: []\n",
			"excludes",
		},
		// Only a YAML boolean turns the switch on or off: anything else is a typo
		// that would otherwise follow NSFW communities the operator meant to skip.
		{"skip_nsfw that is a string", "communities: []\ninstances:\n  - host: nsfw.example\n    skip_nsfw: \"yes\"\n", "nsfw.example"},
		{"skip_nsfw that is bare yes", "communities: []\ninstances:\n  - host: nsfw.example\n    skip_nsfw: yes\n", "nsfw.example"},
		{"skip_nsfw that is an integer", "communities: []\ninstances:\n  - host: nsfw.example\n    skip_nsfw: 1\n", "nsfw.example"},
		{"skip_nsfw that is null", "communities: []\ninstances:\n  - host: nsfw.example\n    skip_nsfw:\n", "nsfw.example"},
		{"skip_nsfw that is tilde", "communities: []\ninstances:\n  - host: nsfw.example\n    skip_nsfw: ~\n", "nsfw.example"},
		// release_id_walk subscribes held communities, so only a YAML boolean sets it.
		{"release_id_walk that is a string", "communities: []\ninstances:\n  - host: walk.example\n    release_id_walk: \"true\"\n", "walk.example"},
		{"release_id_walk that is bare yes", "communities: []\ninstances:\n  - host: walk.example\n    release_id_walk: yes\n", "walk.example"},
		{"release_id_walk that is an integer", "communities: []\ninstances:\n  - host: walk.example\n    release_id_walk: 1\n", "walk.example"},
		{"release_id_walk that is null", "communities: []\ninstances:\n  - host: walk.example\n    release_id_walk:\n", "walk.example"},
		{"release_id_walk that is a list", "communities: []\ninstances:\n  - host: walk.example\n    release_id_walk: [true]\n", "walk.example"},
		// requests_per_second only ever lowers a host below the 5 rps default, so
		// only a YAML number from 0.1 to 5 sets it.
		{"requests_per_second 0", "communities: []\ninstances:\n  - host: rate.example\n    requests_per_second: 0\n", "rate.example"},
		{"requests_per_second below the 0.1 floor", "communities: []\ninstances:\n  - host: rate.example\n    requests_per_second: 0.05\n", "rate.example"},
		{"requests_per_second negative", "communities: []\ninstances:\n  - host: rate.example\n    requests_per_second: -1\n", "rate.example"},
		{"requests_per_second above the default", "communities: []\ninstances:\n  - host: rate.example\n    requests_per_second: 5.01\n", "rate.example"},
		{"requests_per_second that is a word", "communities: []\ninstances:\n  - host: rate.example\n    requests_per_second: fast\n", "rate.example"},
		{"requests_per_second that is a quoted number", "communities: []\ninstances:\n  - host: rate.example\n    requests_per_second: \"1\"\n", "rate.example"},
		{"requests_per_second that is NaN", "communities: []\ninstances:\n  - host: rate.example\n    requests_per_second: .nan\n", "rate.example"},
		{"requests_per_second that is null", "communities: []\ninstances:\n  - host: rate.example\n    requests_per_second:\n", "rate.example"},
		{"requests_per_second that is a list", "communities: []\ninstances:\n  - host: rate.example\n    requests_per_second: [1]\n", "rate.example"},
		// A string is not an entry. yaml cuts the value in its message, so the line
		// is what locates it.
		{"string item", "communities: []\ninstances:\n  - \"lemmy.world\"\n", "line 3"},
		{
			"instances does not stand in for the communities key",
			"instances:\n  - host: lemmy.world\n",
			"communities",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeFollowList(t, tc.content)
			list, err := ParseFollowList(path)
			assertFollowListRejected(t, path, list, err, tc.want)
		})
	}
}

// TestFollowListDesires: the offline check. A row's stored name is what the
// communities table can really hold: a handle label such as c-technology, or the
// raw name from an embedded Group document. An empty name is a listing result,
// which has no row yet.
func TestFollowListDesires(t *testing.T) {
	const (
		technologyID = "https://lemmy.world/c/technology"
		world        = "lemmy.world"
	)
	listed := func(exclude ...string) []InstanceEntry {
		return []InstanceEntry{{Host: world, Exclude: exclude}}
	}
	for _, tc := range []struct {
		name              string
		communities       []string
		instances         []InstanceEntry
		groupID           string
		instance          string
		preferredUsername string
		sensitive         bool
		want              bool
	}{
		// Explicit handle entries compare the id's last path segment.
		{
			name:        "handle, stored as the handle label",
			communities: []string{"!technology@lemmy.world"},
			groupID:     technologyID, instance: world, preferredUsername: "c-technology", want: true,
		},
		{
			name:        "handle, stored as the raw name",
			communities: []string{"!technology@lemmy.world"},
			groupID:     technologyID, instance: world, preferredUsername: "technology", want: true,
		},
		{
			name:        "handle with an underscore, stored with a dash",
			communities: []string{"!some_community@lemmy.world"},
			groupID:     "https://lemmy.world/c/some_community", instance: world, preferredUsername: "c-some-community", want: true,
		},
		{
			name:        "handle in another case",
			communities: []string{"!TECHNOLOGY@Lemmy.World"},
			groupID:     "https://lemmy.world/c/Technology", instance: world, preferredUsername: "c-technology", want: true,
		},
		{
			name:        "handle is not matched by a stored name when the id has a segment",
			communities: []string{"!technology@lemmy.world"},
			groupID:     "https://lemmy.world/c/gaming", instance: world, preferredUsername: "technology", want: false,
		},
		{
			name:        "handle does not reach another instance's community of the same name",
			communities: []string{"!technology@lemmy.world"},
			groupID:     "https://lemmy.ml/c/technology", instance: "lemmy.ml", preferredUsername: "technology", want: false,
		},
		{
			name:        "id with no path falls back to the stored name",
			communities: []string{"!solo@solo.example"},
			groupID:     "https://solo.example", instance: "solo.example", preferredUsername: "solo", want: true,
		},
		{
			name:        "id with a bare slash falls back to the stored name",
			communities: []string{"!solo@solo.example"},
			groupID:     "https://solo.example/", instance: "solo.example", preferredUsername: "Solo", want: true,
		},
		{
			name:        "id with no path and another stored name",
			communities: []string{"!solo@solo.example"},
			groupID:     "https://solo.example", instance: "solo.example", preferredUsername: "c-solo", want: false,
		},

		// Explicit URL entries compare the id.
		{
			name:        "URL",
			communities: []string{technologyID},
			groupID:     technologyID, instance: world, preferredUsername: "c-technology", want: true,
		},
		{
			name:        "URL in another case",
			communities: []string{"https://Lemmy.World/c/TECHNOLOGY"},
			groupID:     technologyID, instance: world, preferredUsername: "c-technology", want: true,
		},
		{
			name:        "URL of another community",
			communities: []string{"https://lemmy.world/c/gaming"},
			groupID:     technologyID, instance: world, preferredUsername: "c-technology", want: false,
		},

		// Listed hosts.
		{
			name:      "community on a listed host",
			instances: listed(),
			groupID:   technologyID, instance: world, preferredUsername: "c-technology", want: true,
		},
		{
			name:      "instance stored in another case",
			instances: listed(),
			groupID:   technologyID, instance: "Lemmy.World", preferredUsername: "c-technology", want: true,
		},
		{
			name:      "community on a host that is not listed",
			instances: listed(),
			groupID:   "https://lemmy.ml/c/technology", instance: "lemmy.ml", preferredUsername: "c-technology", want: false,
		},
		{
			name:      "listing result on a listed host",
			instances: listed(),
			groupID:   technologyID, instance: world, want: true,
		},

		// Exclude entries, in both forms.
		{
			name:      "exclude by URL",
			instances: listed(technologyID),
			groupID:   technologyID, instance: world, preferredUsername: "c-technology", want: false,
		},
		{
			name:      "exclude by URL in another case",
			instances: listed("https://LEMMY.world/c/Technology"),
			groupID:   technologyID, instance: world, preferredUsername: "c-technology", want: false,
		},
		{
			name:      "exclude by handle, stored as the handle label",
			instances: listed("!technology@lemmy.world"),
			groupID:   technologyID, instance: world, preferredUsername: "c-technology", want: false,
		},
		{
			name:      "exclude by handle in another case",
			instances: listed("!Technology@LEMMY.world"),
			groupID:   technologyID, instance: world, preferredUsername: "technology", want: false,
		},
		{
			name:      "exclude by handle with an underscore",
			instances: listed("!some_community@lemmy.world"),
			groupID:   "https://lemmy.world/c/some_community", instance: world, preferredUsername: "c-some-community", want: false,
		},
		{
			name:      "exclude by handle stops a listing result",
			instances: listed("!technology@lemmy.world"),
			groupID:   technologyID, instance: world, want: false,
		},
		{
			name:      "exclude by URL stops a listing result",
			instances: listed(technologyID),
			groupID:   technologyID, instance: world, want: false,
		},
		{
			name:      "exclude of another community leaves this one",
			instances: listed("!gaming@lemmy.world", "https://lemmy.world/c/linux"),
			groupID:   technologyID, instance: world, preferredUsername: "c-technology", want: true,
		},
		{
			name:      "exclude by handle with an id that has no path",
			instances: []InstanceEntry{{Host: "solo.example", Exclude: []string{"!solo@solo.example"}}},
			groupID:   "https://solo.example", instance: "solo.example", preferredUsername: "solo", want: false,
		},

		// An explicit entry wins over an exclude.
		{
			name:        "in communities by URL and in exclude by URL",
			communities: []string{technologyID},
			instances:   listed(technologyID),
			groupID:     technologyID, instance: world, preferredUsername: "c-technology", want: true,
		},
		{
			name:        "in communities by handle and in exclude by handle",
			communities: []string{"!technology@lemmy.world"},
			instances:   listed("!technology@lemmy.world"),
			groupID:     technologyID, instance: world, preferredUsername: "c-technology", want: true,
		},
		{
			name:        "in communities by handle and in exclude by URL",
			communities: []string{"!technology@lemmy.world"},
			instances:   listed(technologyID),
			groupID:     technologyID, instance: world, preferredUsername: "c-technology", want: true,
		},

		// A second listed host does not reach across hosts.
		{
			name: "exclude applies only to its own host",
			instances: []InstanceEntry{
				{Host: world, Exclude: []string{"!technology@lemmy.world"}},
				{Host: "lemmy.ml"},
			},
			groupID: "https://lemmy.ml/c/technology", instance: "lemmy.ml", preferredUsername: "c-technology", want: true,
		},

		{
			name:    "nothing listed",
			groupID: technologyID, instance: world, preferredUsername: "c-technology", want: false,
		},

		// The stored NSFW flag matters only to an instance-only match on a
		// skip_nsfw host.
		{
			name:      "flagged community on a skip_nsfw host",
			instances: []InstanceEntry{{Host: world, SkipNSFW: true}},
			groupID:   technologyID, instance: world, preferredUsername: "c-technology", sensitive: true, want: false,
		},
		{
			name:      "unflagged community on a skip_nsfw host",
			instances: []InstanceEntry{{Host: world, SkipNSFW: true}},
			groupID:   technologyID, instance: world, preferredUsername: "c-technology", sensitive: false, want: true,
		},
		{
			name:        "flagged community on a skip_nsfw host, also in communities",
			communities: []string{"!technology@lemmy.world"},
			instances:   []InstanceEntry{{Host: world, SkipNSFW: true}},
			groupID:     technologyID, instance: world, preferredUsername: "c-technology", sensitive: true, want: true,
		},
		{
			name:        "unflagged community on a skip_nsfw host, also in communities",
			communities: []string{"!technology@lemmy.world"},
			instances:   []InstanceEntry{{Host: world, SkipNSFW: true}},
			groupID:     technologyID, instance: world, preferredUsername: "c-technology", sensitive: false, want: true,
		},
		{
			name:      "flagged community on a host without skip_nsfw",
			instances: listed(),
			groupID:   technologyID, instance: world, preferredUsername: "c-technology", sensitive: true, want: true,
		},
		{
			name:      "unflagged community on a host without skip_nsfw",
			instances: listed(),
			groupID:   technologyID, instance: world, preferredUsername: "c-technology", sensitive: false, want: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			list := &FollowList{Communities: tc.communities, Instances: tc.instances}
			assert.Equal(t, tc.want, list.Desires(tc.groupID, tc.instance, tc.preferredUsername, tc.sensitive))
		})
	}
}
