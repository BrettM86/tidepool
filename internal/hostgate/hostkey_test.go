package hostgate

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// DoD 1
func TestGate_HostKey_CaseAndTrailingDotShareState(t *testing.T) {
	store := newRecordingStore()
	clock := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: clock.Now, Store: store})

	upper := mustGo(t, g, "Lemmy.World.", Delivery, "a", base, MayCreateRow())
	_, d := g.Acquire("lemmy.world", Delivery, "b", base, MayCreateRow())
	assertRetryAt(t, d, base.Add(100*time.Millisecond), ReasonPaced)

	lower := mustGo(t, g, "lemmy.world", Background, "c", base, MayCreateRow())

	mustDone(t, upper, RateLimited(30*time.Second))
	mustDone(t, lower, RateLimited(30*time.Second))

	holds := store.holdSaves()
	if len(holds) != 2 {
		t.Fatalf("want 2 hold saves, got %d: %+v", len(holds), holds)
	}
	want := []saveCall{
		{Kind: "hold", Host: "lemmy.world", Direction: DirectionDelivery, Until: base.Add(30 * time.Second), MayCreate: true},
		{Kind: "hold", Host: "lemmy.world", Direction: DirectionFetch, Until: base.Add(30 * time.Second), MayCreate: true},
	}
	for i, w := range want {
		got := holds[i]
		if got.Host != w.Host || got.Direction != w.Direction || !got.Until.Equal(w.Until) || got.MayCreate != w.MayCreate {
			t.Errorf("hold save %d: want %+v, got %+v", i, w, got)
		}
	}
	for _, c := range store.allCalls() {
		if c.Host != "lemmy.world" {
			t.Errorf("store saw key %q, want lemmy.world", c.Host)
		}
	}
}

// DoD 2
func TestGate_HostKey_PortSeparatesPacingNotStoredKey(t *testing.T) {
	store := newRecordingStore()
	clock := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: clock.Now, Store: store})

	first := mustGo(t, g, "127.0.0.1:8536", Delivery, "a", base)
	_, d := g.Acquire("127.0.0.1:8536", Delivery, "b", base)
	assertRetryAt(t, d, base.Add(100*time.Millisecond), ReasonPaced)

	other := mustGo(t, g, "127.0.0.1:8537", Delivery, "c", base)

	mustDone(t, first, RateLimited(30*time.Second))
	mustDone(t, other, RateLimited(30*time.Second))

	holds := store.holdSaves()
	if len(holds) != 2 {
		t.Fatalf("want 2 hold saves, got %d: %+v", len(holds), holds)
	}
	for i, h := range holds {
		if h.Host != "127.0.0.1" {
			t.Errorf("hold save %d: key %q, want 127.0.0.1", i, h.Host)
		}
	}
}

// DoD 3 (guard: passes as long as the package keeps the leaf-package rule)
func TestGate_Package_NoInternalAPImports(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	fset := token.NewFileSet()
	checked := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		f, err := parser.ParseFile(fset, name, src, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		checked++
		for _, imp := range f.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("unquote %s: %v", imp.Path.Value, err)
			}
			if strings.HasPrefix(path, "tidepool/internal/ap") {
				t.Errorf("%s imports %q", name, path)
			}
		}
	}
	if checked == 0 {
		t.Fatalf("no non-test .go files found")
	}
}
