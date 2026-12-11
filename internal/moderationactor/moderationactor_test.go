package moderationactor

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Chunk 14: the inner actor of a community removal or restore comes from the
// removal record alone. Only a removal create naming a roster member with a
// persona who has not opted out of federation is acted by that persona; every
// other removal and every restore is acted by the service Person.

const (
	testCommunityDID   = "did:plc:hostedcommunity000000001"
	testServiceActorID = "https://coves.social/ap/actor/did:plc:moderationservice0000001"

	rosterModeratorDID     = "did:plc:rostermoderator000000001"
	rosterModeratorActorID = "https://coves.social/ap/actor/did:plc:rostermoderator000000001"
	adminDID               = "did:plc:instanceadmin00000000001"
	optedOutModeratorDID   = "did:plc:optedoutmoderator0000001"
	personalessMemberDID   = "did:plc:personalessmember0000001"
)

// fakeLookup answers from a fixed table keyed by (community, moderator); a
// DID it does not know is not on the roster.
type fakeLookup map[[2]string]Standing

func (f fakeLookup) Standing(_ context.Context, communityDID, moderatorDID string) (Standing, error) {
	return f[[2]string{communityDID, moderatorDID}], nil
}

// recordingTransport fails and records every request made through it.
type recordingTransport struct {
	mu       sync.Mutex
	requests []string
}

func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = append(r.requests, req.Method+" "+req.URL.String())
	return nil, errors.New("moderationactor test: no outbound HTTP request may be made")
}

func (r *recordingTransport) Requests() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.requests...)
}

// forbidOutboundHTTP replaces the default transports for the test's
// duration and returns the recorder.
func forbidOutboundHTTP(t *testing.T) *recordingTransport {
	t.Helper()
	recorder := &recordingTransport{}
	previousTransport := http.DefaultTransport
	previousClientTransport := http.DefaultClient.Transport
	http.DefaultTransport = recorder
	http.DefaultClient.Transport = recorder
	t.Cleanup(func() {
		http.DefaultTransport = previousTransport
		http.DefaultClient.Transport = previousClientTransport
	})
	return recorder
}

func TestResolve_ModerationActor(t *testing.T) {
	recorder := forbidOutboundHTTP(t)
	lookup := fakeLookup{
		{testCommunityDID, rosterModeratorDID}: {OnRoster: true, ListedToPeers: true, ActorID: rosterModeratorActorID},
		{testCommunityDID, optedOutModeratorDID}: {OnRoster: true, ListedToPeers: true,
			ActorID: "https://coves.social/ap/actor/did:plc:optedoutmoderator0000001", OptedOut: true},
		{testCommunityDID, personalessMemberDID}: {OnRoster: true},
		// An instance admin has a persona but is not on this community's roster.
		{testCommunityDID, adminDID}: {ActorID: "https://coves.social/ap/actor/did:plc:instanceadmin00000000001"},
	}
	servicePerson := Actor{ActorID: "https://coves.social/ap/actor/did:plc:moderationservice0000001", AuthorDID: ""}

	rows := []struct {
		name         string
		operation    string
		moderatorDID string
		want         Actor
	}{
		{
			name:         "removal create by a roster member with a persona is the member's persona",
			operation:    "create",
			moderatorDID: rosterModeratorDID,
			want: Actor{
				ActorID:   "https://coves.social/ap/actor/did:plc:rostermoderator000000001",
				AuthorDID: "did:plc:rostermoderator000000001",
			},
		},
		{
			name:         "removal create by an admin not on the roster is the service Person",
			operation:    "create",
			moderatorDID: adminDID,
			want:         servicePerson,
		},
		{
			name:         "removal create by an opted-out roster member is the service Person",
			operation:    "create",
			moderatorDID: optedOutModeratorDID,
			want:         servicePerson,
		},
		{
			name:         "removal create by a roster member with no persona is the service Person",
			operation:    "create",
			moderatorDID: personalessMemberDID,
			want:         servicePerson,
		},
		{
			name:         "removal create with no moderator is the service Person",
			operation:    "create",
			moderatorDID: "",
			want:         servicePerson,
		},
		{
			name:         "removal delete (restore) is the service Person even naming a roster member",
			operation:    "delete",
			moderatorDID: rosterModeratorDID,
			want:         servicePerson,
		},
		{
			name:         "removal delete (restore) with no moderator is the service Person",
			operation:    "delete",
			moderatorDID: "",
			want:         servicePerson,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			got, err := Resolve(t.Context(), lookup, testCommunityDID, row.operation, row.moderatorDID, testServiceActorID, nil)
			require.NoError(t, err)
			assert.Equal(t, row.want, got)
		})
	}

	assert.Empty(t, recorder.Requests(), "actor resolution makes no outbound HTTP request")
}

// Chunk 20 B2: a moderator in the operator's disabled-actors set
// (OUTBOUND_DISABLED_ACTORS) acts no moderation activity: their removal,
// ban or roster change resolves to the service Person. A moderator not in
// the set who can act still resolves to their own persona.
func TestResolve_DisabledActorsActAsTheServicePerson(t *testing.T) {
	const (
		disabledModeratorDID     = "did:plc:disabledmoderator0000001"
		disabledModeratorActorID = "https://coves.social/ap/actor/did:plc:disabledmoderator0000001"
	)
	lookup := fakeLookup{
		{testCommunityDID, rosterModeratorDID}:   {OnRoster: true, ListedToPeers: true, ActorID: rosterModeratorActorID},
		{testCommunityDID, disabledModeratorDID}: {OnRoster: true, ListedToPeers: true, ActorID: disabledModeratorActorID},
	}
	disabled := map[string]struct{}{"did:plc:disabledmoderator0000001": {}}

	rows := []struct {
		name         string
		moderatorDID string
		want         Actor
	}{
		{
			name:         "a roster moderator in the disabled set is the service Person",
			moderatorDID: disabledModeratorDID,
			want:         Actor{ActorID: "https://coves.social/ap/actor/did:plc:moderationservice0000001"},
		},
		{
			name:         "a roster moderator not in the disabled set is the moderator's persona",
			moderatorDID: rosterModeratorDID,
			want: Actor{
				ActorID:   "https://coves.social/ap/actor/did:plc:rostermoderator000000001",
				AuthorDID: "did:plc:rostermoderator000000001",
			},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			got, err := Resolve(t.Context(), lookup, testCommunityDID, "create", row.moderatorDID, testServiceActorID, disabled)
			require.NoError(t, err)
			assert.Equal(t, row.want, got)
		})
	}
}
