package materialize

import (
	"context"
	"database/sql"
	stderrors "errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/handlemigration"
	"tidepool/internal/identity"
	"tidepool/internal/store"
)

type displaceCall struct{ DID, ExpectedHandle string }

// storeDisplacer moves a person to the u- handle named in targets through the
// real store, as the handle migration runner would after PLC accepts.
type storeDisplacer struct {
	actors  store.BridgedActors
	targets map[string]string
	err     error
	mutex   sync.Mutex
	calls   []displaceCall
}

func (d *storeDisplacer) DisplacePerson(ctx context.Context, did, expectedHandle string) error {
	d.mutex.Lock()
	d.calls = append(d.calls, displaceCall{DID: did, ExpectedHandle: expectedHandle})
	d.mutex.Unlock()
	if d.err != nil {
		return d.err
	}
	target := d.targets[did]
	if err := d.actors.SetPendingHandle(ctx, did, target); err != nil {
		return err
	}
	_, err := d.actors.FinalizeHandleRename(ctx, did, target, nil, nil)
	return err
}

func (d *storeDisplacer) seen() []displaceCall {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return append([]displaceCall(nil), d.calls...)
}

// groupInsertRace runs race once, just before the first group row insert.
type groupInsertRace struct {
	store.BridgedActors
	race  func(context.Context) error
	raced bool
}

func (a *groupInsertRace) UpsertActorOnInsert(ctx context.Context, actor store.BridgedActor,
	onInsert func(ctx context.Context, tx *sql.Tx, stored *store.BridgedActor) error) (*store.BridgedActor, error) {
	if actor.ActorType == store.ActorTypeGroup && !a.raced {
		a.raced = true
		if err := a.race(ctx); err != nil {
			return nil, err
		}
	}
	return a.BridgedActors.UpsertActorOnInsert(ctx, actor, onInsert)
}

const (
	displacedPersonDID = "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
	racingPersonDID    = "did:plc:44ybard66vv44zksje25o7dz"
)

func seedPersonHoldingFoo(t *testing.T, h *harness, apID, did string) {
	t.Helper()
	_, err := h.actors.UpsertActor(t.Context(), store.BridgedActor{
		APActorID: apID, ActorType: store.ActorTypePerson, DID: did,
		Handle: "foo.lemmy.world.ap.tidepool.test", PreferredUsername: "foo",
		SigningKeyEncrypted: []byte("person-key"), ConsentState: store.ConsentStateOK,
	})
	require.NoError(t, err)
}

func TestPersonDisplacer_NewGroupTakesBareLabelFromPerson(t *testing.T) {
	for _, tc := range []struct {
		name string
		// race claims foo for another person after the first displacement.
		race        bool
		targets     map[string]string
		wantCalls   []displaceCall
		wantPersons map[string]string
	}{
		{
			name:      "person displaced first",
			targets:   map[string]string{displacedPersonDID: "u-foo.lemmy.world.ap.tidepool.test"},
			wantCalls: []displaceCall{{displacedPersonDID, "foo.lemmy.world.ap.tidepool.test"}},
			wantPersons: map[string]string{
				displacedPersonDID: "u-foo.lemmy.world.ap.tidepool.test",
			},
		},
		{
			name: "another person claims the label before the group insert",
			race: true,
			targets: map[string]string{
				displacedPersonDID: "u-foo.lemmy.world.ap.tidepool.test",
				racingPersonDID:    "u-foo-2.lemmy.world.ap.tidepool.test",
			},
			wantCalls: []displaceCall{
				{displacedPersonDID, "foo.lemmy.world.ap.tidepool.test"},
				{racingPersonDID, "foo.lemmy.world.ap.tidepool.test"},
			},
			wantPersons: map[string]string{
				displacedPersonDID: "u-foo.lemmy.world.ap.tidepool.test",
				racingPersonDID:    "u-foo-2.lemmy.world.ap.tidepool.test",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			displacer := &storeDisplacer{targets: tc.targets}
			var raw store.BridgedActors
			h, _ := newRealMinterHarnessCountingPLCRequests(t, func(o *Options) {
				raw = o.Actors
				displacer.actors = raw
				o.PersonDisplacer = displacer
				if tc.race {
					o.Actors = &groupInsertRace{BridgedActors: raw, race: func(ctx context.Context) error {
						_, err := raw.UpsertActor(ctx, store.BridgedActor{
							APActorID: "https://lemmy.world/u/FOO", ActorType: store.ActorTypePerson, DID: racingPersonDID,
							Handle: "foo.lemmy.world.ap.tidepool.test", PreferredUsername: "FOO",
							SigningKeyEncrypted: []byte("racing-key"), ConsentState: store.ConsentStateOK,
						})
						return err
					}}
				}
			})
			seedPersonHoldingFoo(t, h, "https://lemmy.world/u/foo", displacedPersonDID)
			h.serveObject("/c/foo", group("https://lemmy.world/c/foo", "foo", nil))

			bridged, inserted, err := h.m.mintAndUpsert(t.Context(), &ap.Object{
				ID: "https://lemmy.world/c/foo", PreferredUsername: "foo",
			}, store.ActorTypeGroup, "lemmy.world")

			require.NoError(t, err)
			require.True(t, inserted)
			require.Equal(t, "foo.lemmy.world.ap.tidepool.test", bridged.Handle)
			require.Equal(t, tc.wantCalls, displacer.seen())
			for did, want := range tc.wantPersons {
				person, err := h.actors.GetByDID(t.Context(), did)
				require.NoError(t, err)
				require.Equal(t, want, person.Handle, did)
			}
			stored, err := h.actors.GetByAPActorID(t.Context(), "https://lemmy.world/c/foo")
			require.NoError(t, err)
			require.Equal(t, "foo.lemmy.world.ap.tidepool.test", stored.Handle)
		})
	}
}

func TestPersonDisplacer_FailureMintsNoGroup(t *testing.T) {
	refused := stderrors.New("displacement refused")
	displacer := &storeDisplacer{err: refused}
	h, plcRequests := newRealMinterHarnessCountingPLCRequests(t, func(o *Options) {
		displacer.actors = o.Actors
		o.PersonDisplacer = displacer
	})
	seedPersonHoldingFoo(t, h, "https://lemmy.world/u/foo", displacedPersonDID)
	h.serveObject("/c/foo", group("https://lemmy.world/c/foo", "foo", nil))

	_, _, err := h.m.mintAndUpsert(t.Context(), &ap.Object{
		ID: "https://lemmy.world/c/foo", PreferredUsername: "foo",
	}, store.ActorTypeGroup, "lemmy.world")

	require.ErrorIs(t, err, refused)
	require.Equal(t, []displaceCall{{displacedPersonDID, "foo.lemmy.world.ap.tidepool.test"}}, displacer.seen())
	_, err = h.actors.GetByAPActorID(t.Context(), "https://lemmy.world/c/foo")
	require.True(t, errors.IsNotFound(err), "no group row may exist, got %v", err)
	require.Zero(t, plcRequests.Load(), "no genesis may be submitted")
	person, err := h.actors.GetByDID(t.Context(), displacedPersonDID)
	require.NoError(t, err)
	require.Equal(t, "foo.lemmy.world.ap.tidepool.test", person.Handle)
}

// instantClock is a budget clock whose waits advance it at once, so a
// waiting implementation shows as a PLC request rather than a hang.
type instantClock struct {
	mutex sync.Mutex
	now   time.Time
}

func (c *instantClock) Now() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.now
}

func (c *instantClock) Wait(ctx context.Context, delay time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mutex.Lock()
	c.now = c.now.Add(delay)
	c.mutex.Unlock()
	return nil
}

// holdingPLC records every PLC request. Requests for holdDID block until
// release is closed (entered is closed when the first one arrives); every
// other request is answered 500.
type holdingPLC struct {
	holdDID     string
	entered     chan struct{}
	release     chan struct{}
	enteredOnce sync.Once
	releaseOnce sync.Once
	mutex       sync.Mutex
	paths       []string
}

func (p *holdingPLC) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mutex.Lock()
	p.paths = append(p.paths, r.Method+" "+r.URL.Path)
	p.mutex.Unlock()
	if p.holdDID != "" && strings.HasPrefix(r.URL.Path, "/"+p.holdDID) {
		p.enteredOnce.Do(func() { close(p.entered) })
		<-p.release
	}
	http.Error(w, "unexpected PLC request", http.StatusInternalServerError)
}

func (p *holdingPLC) unblock() { p.releaseOnce.Do(func() { close(p.release) }) }

// requestsExcept returns the recorded requests not for did.
func (p *holdingPLC) requestsExcept(did string) []string {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	var others []string
	for _, path := range p.paths {
		if did == "" || !strings.Contains(path, "/"+did) {
			others = append(others, path)
		}
	}
	return others
}

type unusedActorFetcher struct{}

func (unusedActorFetcher) FetchActorSameAuthority(context.Context, string) (*ap.Object, error) {
	return nil, stderrors.New("actor fetch not expected")
}

const (
	busyGroupDID  = "did:plc:mbsqlfzvxl3dgvkxmv2tsr4p"
	busyPersonDID = "did:plc:tqgdfgg2iqznq7obvl6ljbhb"
)

// A group mint never waits on a person displacement: with no PLC update
// token free right now, PLC writes paused, or another displacement running,
// the real handle migration runner refuses at once with
// identity.ErrPLCWritesPaused (the ingest queue parks the activity), sends
// no PLC request and mints nothing.
func TestPersonDisplacer_MintPathDisplacementNeverWaits(t *testing.T) {
	for _, tc := range []struct {
		name string
		// prepare sets the update budget up; busy starts a displacement that
		// holds the runner in PLC.
		prepare func(budget *identity.PLCWriteBudget)
		busy    bool
	}{
		{name: "no update token free", prepare: func(budget *identity.PLCWriteBudget) {
			require.True(t, budget.Allow())
		}},
		{name: "PLC writes paused", prepare: func(budget *identity.PLCWriteBudget) {
			budget.RateLimited("3600")
		}},
		{name: "another displacement running", busy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			plc := &holdingPLC{entered: make(chan struct{}), release: make(chan struct{})}
			if tc.busy {
				plc.holdDID = busyPersonDID
			}
			server := httptest.NewServer(plc)
			t.Cleanup(server.Close)
			t.Cleanup(plc.unblock)
			clock := &instantClock{now: time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)}
			writesPerMinute := 1
			if tc.busy {
				writesPerMinute = 600000
			}
			updateBudget, err := identity.NewPLCWriteBudget(identity.PLCWriteBudgetOptions{
				WritesPerMinute: writesPerMinute, Now: clock.Now, Wait: clock.Wait,
			})
			require.NoError(t, err)
			mintBudget, err := identity.NewPLCWriteBudget(identity.PLCWriteBudgetOptions{
				WritesPerMinute: 600000, Now: clock.Now, Wait: clock.Wait,
			})
			require.NoError(t, err)
			rotationKey, err := atcrypto.GeneratePrivateKeyK256()
			require.NoError(t, err)
			custodian, err := identity.NewCustodian(testKEK)
			require.NoError(t, err)
			minter, err := identity.NewMinter(identity.MinterOptions{
				BridgeHostname: "tidepool.test", HandleZoneRoot: "ap.tidepool.test",
				PLCDirectoryURL: server.URL, HTTPClient: ap.NewGuardedHTTPClient(true, 10*time.Second),
				Actors: h.actors, RotationKey: rotationKey, Custodian: custodian,
				Budget: mintBudget, UpdateBudget: updateBudget,
				PLCRetryWait: func(ctx context.Context, _ time.Duration) error { return ctx.Err() },
			})
			require.NoError(t, err)
			runner, err := handlemigration.NewRunner(handlemigration.Options{
				Actors: h.actors, Identity: minter, ActorFetcher: unusedActorFetcher{},
				BridgeHostname: "tidepool.test", HandleZoneRoot: "ap.tidepool.test", Budget: updateBudget,
			})
			require.NoError(t, err)
			h.m.minter = minter
			h.m.personDisplacer = runner
			seedPersonHoldingFoo(t, h, "https://lemmy.world/u/foo", displacedPersonDID)
			h.serveObject("/c/foo", group("https://lemmy.world/c/foo", "foo", nil))
			if tc.prepare != nil {
				tc.prepare(updateBudget)
			}

			adminDone := make(chan error, 1)
			if tc.busy {
				// A community-bare run displacing another person is inside PLC.
				_, err := h.actors.UpsertActor(t.Context(), store.BridgedActor{
					APActorID: "https://lemmy.world/c/bar", ActorType: store.ActorTypeGroup, DID: busyGroupDID,
					Handle: "c-bar.lemmy.world.ap.tidepool.test", PreferredUsername: "bar",
					SigningKeyEncrypted: []byte("group-key"), ConsentState: store.ConsentStateOK,
				})
				require.NoError(t, err)
				_, err = h.actors.UpsertActor(t.Context(), store.BridgedActor{
					APActorID: "https://lemmy.world/u/bar", ActorType: store.ActorTypePerson, DID: busyPersonDID,
					Handle: "bar.lemmy.world.ap.tidepool.test", PreferredUsername: "bar",
					SigningKeyEncrypted: []byte("bar-key"), ConsentState: store.ConsentStateOK,
				})
				require.NoError(t, err)
				go func() { adminDone <- runner.CommunityBare(context.Background(), []string{busyGroupDID}) }()
				select {
				case <-plc.entered:
				case <-time.After(5 * time.Second):
					t.Fatal("the community-bare run never reached PLC")
				}
			}

			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			type mintResult struct {
				err error
			}
			done := make(chan mintResult, 1)
			go func() {
				_, _, err := h.m.mintAndUpsert(ctx, &ap.Object{
					ID: "https://lemmy.world/c/foo", PreferredUsername: "foo",
				}, store.ActorTypeGroup, "lemmy.world")
				done <- mintResult{err: err}
			}()
			var result mintResult
			select {
			case result = <-done:
			case <-time.After(5 * time.Second):
				plc.unblock()
				t.Fatal("the group mint blocked on the person displacement")
			}
			require.ErrorIs(t, result.err, identity.ErrPLCWritesPaused)
			require.NoError(t, ctx.Err(), "the mint must return before its deadline")
			require.Empty(t, plc.requestsExcept(plc.holdDID), "no PLC request for the mint")
			person, err := h.actors.GetByDID(t.Context(), displacedPersonDID)
			require.NoError(t, err)
			require.Equal(t, "foo.lemmy.world.ap.tidepool.test", person.Handle)
			_, err = h.actors.GetByAPActorID(t.Context(), "https://lemmy.world/c/foo")
			require.True(t, errors.IsNotFound(err), "no group row may exist, got %v", err)

			if tc.busy {
				plc.unblock()
				select {
				case err := <-adminDone:
					require.NoError(t, err)
				case <-time.After(5 * time.Second):
					t.Fatal("the community-bare run did not finish")
				}
			}
		})
	}
}
