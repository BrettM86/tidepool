package materialize

import (
	"context"
	stderrors "errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
)

// pinnedActorFetcher fails every authority-pinned actor fetch with pinnedErr
// and answers every permissive FetchActor with a valid actor, counting both.
type pinnedActorFetcher struct {
	pinnedErr          error
	fetchActorCalls    int
	sameAuthorityCalls int
}

func (f *pinnedActorFetcher) FetchObject(context.Context, string) (*ap.Object, error) {
	return nil, stderrors.New("FetchObject is not part of this test")
}

func (f *pinnedActorFetcher) FetchActor(_ context.Context, iri string) (*ap.Object, error) {
	f.fetchActorCalls++
	return &ap.Object{ID: iri, Type: ap.TypePerson, PreferredUsername: "x"}, nil
}

func (f *pinnedActorFetcher) FetchActorSameAuthorityReportingHostGone(context.Context, string) (*ap.Object, error) {
	f.sameAuthorityCalls++
	return nil, f.pinnedErr
}

func (f *pinnedActorFetcher) FetchMedia(context.Context, string, int64) ([]byte, string, error) {
	return nil, "", stderrors.New("FetchMedia is not part of this test")
}

func (f *pinnedActorFetcher) FetchCollectionSameAuthority(context.Context, string, func(*ap.Object) error) error {
	return stderrors.New("FetchCollectionSameAuthority is not part of this test")
}

// TestActorDocFetchesWithPinnedAuthority: the actor document the materializer
// stores is fetched with the redirect authority pinned to the actor IRI, and
// the permissive FetchActor is never consulted. A redirect off the actor's
// authority (a parked domain, or an open redirect to an attacker host) is a
// skip of the actor, the same as an actor document serving a cross-authority
// id; any other validation failure still fails the materialization.
func TestActorDocFetchesWithPinnedAuthority(t *testing.T) {
	const actorIRI = "https://origin.example/u/x"
	tests := []struct {
		name      string
		pinnedErr error
		wantSkip  bool
	}{
		{
			name: "a redirect off the authority is a skip",
			pinnedErr: fmt.Errorf("ap: GET %s: %w", actorIRI, errors.NewValidationError("redirect",
				`redirect from "https://origin.example/u/x" to "https://attacker.example/u/x" leaves the authority of "https://origin.example/u/x"`)),
			wantSkip: true,
		},
		{
			name:      "another validation failure is not a skip",
			pinnedErr: errors.NewValidationError("body", "actor document exceeds the shape caps"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fetcher := &pinnedActorFetcher{pinnedErr: tt.pinnedErr}
			materializer := &Materializer{fetcher: fetcher}

			doc, err := materializer.actorDoc(context.Background(), &ap.Object{ID: actorIRI}, false)

			require.Error(t, err, "a refused actor fetch must not yield a document")
			assert.Nil(t, doc)
			assert.Equal(t, tt.wantSkip, IsSkip(err), "IsSkip(%v)", err)
			if tt.wantSkip {
				var skipped *SkipError
				require.True(t, stderrors.As(err, &skipped), "want a SkipError, got %v", err)
				assert.Equal(t, actorIRI, skipped.APID)
				assert.Equal(t, "actor fetch redirected off its authority", skipped.Reason)
			} else {
				assert.True(t, errors.IsValidation(err), "the validation failure propagates, got %v", err)
			}
			assert.Equal(t, 0, fetcher.fetchActorCalls, "the permissive FetchActor must not be called")
			assert.Equal(t, 1, fetcher.sameAuthorityCalls, "pinned actor fetch calls")
		})
	}
}
