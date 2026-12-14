package main

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/config"
	"tidepool/internal/hostgate"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

const gateWorkerActorDID = "did:plc:gateworkeractor00000000000"

// oneSigner signs every DID with one generated key.
type oneSigner struct{ signer *ap.Signer }

func (s oneSigner) SignerFor(context.Context, string) (*ap.Signer, error) { return s.signer, nil }

// oneInbox resolves every community to one inbox.
type oneInbox struct{ inbox string }

func (r oneInbox) ResolveInbox(context.Context, string) (string, error) { return r.inbox, nil }

// TestOutboundWorkerSharesTheProcessGate is task 04 DoD 3: the worker main
// builds (newOutboundWorker) and apClient take their turns from one gate. A
// legacy delivery answered 429 Retry-After 120 sets the host's delivery
// hold through the worker's turn; apClient.SendActivity to that host is then
// refused by the hold, and the host gets no second POST.
func TestOutboundWorkerSharesTheProcessGate(t *testing.T) {
	cfg := &config.Config{UserAgent: "tidepool-test/0", AllowPrivateAddresses: true}
	clients, _ := bootFetchClients(t, cfg)
	database := testutil.DB(t)
	testutil.Truncate(t, database,
		"outbound_deliveries", "outbound_activities", "outbound_objects",
		"outbound_votes", "ap_actors", "federation_prefs")

	var posts atomic.Int64
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		posts.Add(1)
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	t.Cleanup(peer.Close)
	inbox := peer.URL + "/inbox"

	ctx := context.Background()
	const actorID = "https://coves.social/ap/actor/" + gateWorkerActorDID
	_, err := store.NewAPActors(database).Create(ctx, store.APActor{
		DID:              gateWorkerActorDID,
		Kind:             store.ActorTypePerson,
		ActorID:          actorID,
		NormalizedOrigin: "coves.social",
		LocalPart:        "gateworker",
		RSAKeySealed:     []byte("sealed"),
		RSAKeyVersion:    1,
		PublicKeyPEM:     "pem",
	})
	require.NoError(t, err)
	const activityID = "https://coves.social/ap/activity/gate-worker-429"
	inserted, err := store.NewOutboundActivities(database).Insert(ctx, store.OutboundActivity{
		ActivityID: activityID,
		ActorDID:   gateWorkerActorDID,
		Kind:       "Create",
		Payload: []byte(`{"@context":"https://www.w3.org/ns/activitystreams","id":"` + activityID +
			`","type":"Create","actor":"` + actorID + `","object":{"type":"Note","content":"hi"}}`),
	})
	require.NoError(t, err)
	require.True(t, inserted)
	_, err = store.NewOutboundDeliveries(database).Enqueue(ctx, store.OutboundDelivery{
		ActivityID: activityID, TargetInbox: inbox, OrderingKey: inbox,
	})
	require.NoError(t, err)

	key, err := ap.GenerateRSAKey()
	require.NoError(t, err)
	worker, err := newOutboundWorker(database, clients, outbound.WorkerOptions{
		DB:               database,
		Actors:           store.NewAPActors(database),
		Signers:          oneSigner{signer: ap.NewSigner(actorID+"#main-key", key)},
		Inboxes:          oneInbox{inbox: inbox},
		Lease:            time.Minute,
		MaxAttempts:      3,
		BackoffBase:      30 * time.Second,
		CausalWaitBudget: time.Hour,
		Gate:             clients.Gate,
	})
	require.NoError(t, err)
	require.NotNil(t, worker, "newOutboundWorker builds the worker")

	worked, err := worker.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked, "the worker claims the delivery")
	require.Equal(t, int64(1), posts.Load(), "the delivery's one POST is answered 429")

	sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err = clients.API.SendActivity(sendCtx, inbox, map[string]any{
		"type": ap.TypeFollow, "id": "https://bridge.test/activities/follow/gate-worker",
	})
	var retryAt *hostgate.RetryAtError
	require.ErrorAs(t, err, &retryAt, "apClient is refused by the hold the worker's 429 set")
	assert.Equal(t, hostgate.ReasonRateLimited, retryAt.Reason)
	assert.Equal(t, int64(1), posts.Load(), "the held host gets no POST from apClient")
}

// TestOutboundWorkerOptionsLiteralsSetGate is task 04 DoD 3's source check:
// every outbound.WorkerOptions literal in a non-test Go file under cmd/ sets
// Gate, so no worker main builds falls back to a private gate.
func TestOutboundWorkerOptionsLiteralsSetGate(t *testing.T) {
	fset := token.NewFileSet()
	literals := 0
	err := filepath.WalkDir(filepath.Join(".."), func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		source, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		file, err := parser.ParseFile(fset, path, source, 0)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(node ast.Node) bool {
			literal, ok := node.(*ast.CompositeLit)
			if !ok || !isOutboundWorkerOptions(literal.Type) {
				return true
			}
			literals++
			if !setsField(literal, "Gate") {
				t.Errorf("%s: outbound.WorkerOptions literal without Gate", fset.Position(literal.Pos()))
			}
			return true
		})
		return nil
	})
	require.NoError(t, err)
	require.Positive(t, literals, "the scan found main's outbound.WorkerOptions literals")
}

// isOutboundWorkerOptions reports whether expr names outbound.WorkerOptions.
func isOutboundWorkerOptions(expr ast.Expr) bool {
	selector, ok := expr.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "WorkerOptions" {
		return false
	}
	packageName, ok := selector.X.(*ast.Ident)
	return ok && packageName.Name == "outbound"
}
