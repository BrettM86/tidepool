package main

import (
	"database/sql"
	"reflect"
	"testing"

	"tidepool/internal/config"
	"tidepool/internal/groupcache"
	"tidepool/internal/outbound"
	"tidepool/internal/personas"
)

// TestHostedFanoutOptions_SetsEveryOption: the process builds three hosted
// Group fan-out Services (the consumer's, the hosted-Group label applier's
// and the resume replay's) from hostedFanoutOptions. It fills every field of
// fanout.Options, so none of the three can drop one (a nil GroupCache serves
// stale Group state; a missing DisabledActors lets a disabled moderator act),
// and a field added to fanout.Options fails here until the builder sets it.
func TestHostedFanoutOptions_SetsEveryOption(t *testing.T) {
	cfg := &config.Config{
		NativeCommunityFederationEnabled: true,
		CovesMediaBaseURL:                "https://media.coves.example",
		AllowPrivateAddresses:            true,
		OutboundDisabledActors:           map[string]struct{}{"did:plc:disabledmoderator": {}},
	}
	opts := hostedFanoutOptions(cfg, &sql.DB{}, "https://coves.example", &outbound.Enqueuer{},
		startResolver{}, &personas.Service{}, startResolver{}, groupcache.New(groupcache.Options{}), testLogger())

	value := reflect.ValueOf(opts)
	for i := range value.NumField() {
		if value.Field(i).IsZero() {
			t.Errorf("hostedFanoutOptions leaves fanout.Options.%s unset", value.Type().Field(i).Name)
		}
	}
}
