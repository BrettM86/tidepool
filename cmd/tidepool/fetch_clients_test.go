package main

import (
	"context"
	"fmt"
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
	"tidepool/internal/ingest"
	"tidepool/internal/testutil"
)

// bootProcessGate builds main's process gate through newProcessGate on a
// test database with no stored holds.
func bootProcessGate(t *testing.T, cfg *config.Config) *hostgate.Gate {
	t.Helper()
	database := testutil.DB(t)
	testutil.Truncate(t, database, "instances")
	gate, err := newProcessGate(context.Background(), cfg, database)
	require.NoError(t, err)
	return gate
}

// bootFetchClients builds main's fetch clients over main's process gate.
func bootFetchClients(t *testing.T, cfg *config.Config) (*fetchClients, *hostgate.Gate) {
	t.Helper()
	gate := bootProcessGate(t, cfg)
	key, err := ap.GenerateRSAKey()
	require.NoError(t, err)
	logger, _ := capturingLogger()
	clients, err := newFetchClients(cfg, gate, ap.NewSigner("https://bridge.test/actor#main-key", key), logger)
	require.NoError(t, err)
	require.NotNil(t, clients)
	require.NotNil(t, clients.API)
	require.NotNil(t, clients.Origin)
	return clients, gate
}

// TestFetchClientsShareOneGate is DoD 03 item 34: apClient and originClient
// draw on the one gate, so the fetch bucket and the holds are shared.
func TestFetchClientsShareOneGate(t *testing.T) {
	t.Run("the fetch bucket is shared", func(t *testing.T) {
		clients, _ := bootFetchClients(t, &config.Config{UserAgent: "tidepool-test/0", AllowPrivateAddresses: true})
		const target = "https://shared.example/api/v3/post/list"
		for i := range 10 {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			err := clients.API.WaitForHost(ctx, target)
			cancel()
			require.NoError(t, err, "turn %d of the burst of 10 is free", i+1)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		err := clients.Origin.WaitForHost(ctx, target)
		assert.ErrorIs(t, err, ap.ErrRateLimitWait,
			"the 11th turn, through the other client, waits for the shared bucket's next token (200ms away)")
	})

	t.Run("a hold set through one client refuses the other", func(t *testing.T) {
		clients, _ := bootFetchClients(t, &config.Config{UserAgent: "tidepool-test/0", AllowPrivateAddresses: true})
		var requests atomic.Int64
		peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		t.Cleanup(peer.Close)

		apiCtx, apiCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer apiCancel()
		_, err := clients.API.FetchObject(apiCtx, peer.URL+"/post/1")
		require.Error(t, err)
		require.Positive(t, requests.Load(), "the peer answered the API client's fetch")
		before := requests.Load()

		originCtx, originCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer originCancel()
		_, err = clients.Origin.FetchObject(originCtx, peer.URL+"/post/2")
		var retryAt *hostgate.RetryAtError
		assert.ErrorAs(t, err, &retryAt, "the origin client is refused by the hold the API client's 429 set")
		assert.Equal(t, before, requests.Load(), "the held host gets no request from the origin client")
	})
}

// TestProcessGateAppliesOutboundHostLimits is DoD 03 item 34's options
// check: newProcessGate paces deliveries at OUTBOUND_HOST_RATE and caps them
// at OUTBOUND_HOST_CONCURRENCY. The values differ from the defaults (10, 2)
// and from each other, so a dropped or swapped option fails.
func TestProcessGateAppliesOutboundHostLimits(t *testing.T) {
	const (
		rate        = 4.0 // one delivery per 250ms
		concurrency = 3
	)
	gate := bootProcessGate(t, &config.Config{OutboundHostRate: rate, OutboundHostConcurrency: concurrency})
	const host = "deliver.example"
	start := time.Now()

	t.Run("deliveries are paced at OUTBOUND_HOST_RATE", func(t *testing.T) {
		first, decision := gate.Acquire(host, hostgate.Delivery, "pace-1", start)
		require.True(t, decision.Go, "the first delivery goes")
		require.NoError(t, first.Done(context.Background(), hostgate.Success))

		_, decision = gate.Acquire(host, hostgate.Delivery, "pace-2", start)
		require.False(t, decision.Go, "a second delivery at once is paced: no delivery burst")
		assert.Equal(t, hostgate.ReasonPaced, decision.Reason)
		assert.Equal(t, 250*time.Millisecond, decision.RetryAt.Sub(start),
			"the next delivery slot is one interval at %v a second away", rate)
	})

	t.Run("open deliveries are capped at OUTBOUND_HOST_CONCURRENCY", func(t *testing.T) {
		// A second apart, pacing never refuses; only the cap can.
		base := start.Add(10 * time.Second)
		for i := range concurrency {
			turn, decision := gate.Acquire(host, hostgate.Delivery, fmt.Sprintf("cap-%d", i), base.Add(time.Duration(i)*time.Second))
			require.True(t, decision.Go, "open delivery %d of %d goes", i+1, concurrency)
			t.Cleanup(func() { _ = turn.Done(context.Background(), hostgate.Success) })
		}
		_, decision := gate.Acquire(host, hostgate.Delivery, "cap-over", base.Add(time.Duration(concurrency)*time.Second))
		assert.False(t, decision.Go, "delivery %d is refused while %d are open", concurrency+1, concurrency)
		assert.Equal(t, hostgate.ReasonPaced, decision.Reason)
	})
}

// TestClientOptionsLiteralsSetGate is DoD 03 item 34's source check: every
// ap.ClientOptions literal in a non-test Go file under cmd/ sets Gate, so no
// client main builds falls back to a private gate.
func TestClientOptionsLiteralsSetGate(t *testing.T) {
	cmdRoot := filepath.Join("..")
	fset := token.NewFileSet()
	literals := 0
	err := filepath.WalkDir(cmdRoot, func(path string, entry fs.DirEntry, err error) error {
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
			if !ok || !isAPClientOptions(literal.Type) {
				return true
			}
			literals++
			if !setsField(literal, "Gate") {
				t.Errorf("%s: ap.ClientOptions literal without Gate", fset.Position(literal.Pos()))
			}
			return true
		})
		return nil
	})
	require.NoError(t, err)
	require.Positive(t, literals, "the scan found main's ap.ClientOptions literals")
}

// isAPClientOptions reports whether expr names ap.ClientOptions.
func isAPClientOptions(expr ast.Expr) bool {
	selector, ok := expr.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "ClientOptions" {
		return false
	}
	packageName, ok := selector.X.(*ast.Ident)
	return ok && packageName.Name == "ap"
}

// setsField reports whether literal has a keyed element named field.
func setsField(literal *ast.CompositeLit, field string) bool {
	for _, element := range literal.Elts {
		keyValue, ok := element.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if key, ok := keyValue.Key.(*ast.Ident); ok && key.Name == field {
			return true
		}
	}
	return false
}

// TestFetchClientsApplyFollowListOverrides is DoD 03 item 35: the follow
// list's requests_per_second reaches the gate at boot, and a reconciler push
// to the gate replaces and removes it.
func TestFetchClientsApplyFollowListOverrides(t *testing.T) {
	path := filepath.Join(t.TempDir(), "communities.yaml")
	require.NoError(t, os.WriteFile(path,
		[]byte("communities: []\ninstances:\n  - host: h.example\n    requests_per_second: 0.5\n"), 0o644))
	_, gate := bootFetchClients(t, &config.Config{UserAgent: "tidepool-test/0", FollowListPath: path})

	got, ok := gate.OverrideRate("h.example")
	assert.True(t, ok, "boot applies the follow list's override to the gate")
	assert.Equal(t, 0.5, got)

	var setter ingest.HostRateSetter = gate
	setter.SetOverrides(map[string]float64{"h.example": 0.25})
	got, ok = gate.OverrideRate("h.example")
	assert.True(t, ok, "a reconciler push reaches the gate")
	assert.Equal(t, 0.25, got)

	setter.SetOverrides(map[string]float64{})
	got, ok = gate.OverrideRate("h.example")
	assert.False(t, ok, "a push without the entry removes the override, got %v", got)
}
