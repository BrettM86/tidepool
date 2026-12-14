package hostgate

import (
	"testing"
	"time"
)

// Strict priority on a 1/s override: for 120s a higher-class caller holds a
// claim on every slot (it goes, closes at once and asks again, so it is due
// at the next slot), and Background asks first at every slot. Background is
// never Go. Once the higher class stops asking, Background is Go at the next
// slot.
func TestGate_StrictPriority_BackgroundWaitsWhileHigherClassAsks(t *testing.T) {
	for _, higher := range []Class{Delivery, InboundFetch, Verification} {
		t.Run(higher.String(), func(t *testing.T) {
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
			const host = "lemmy.world"
			g.SetOverrides(map[string]float64{host: 1})
			at := func(s int) time.Time { return base.Add(time.Duration(s) * time.Second) }

			for s := 0; s < 120; s++ {
				if s > 0 {
					if turn, d := g.Acquire(host, Background, "bg", at(s)); d.Go {
						mustDone(t, turn, Success)
						t.Fatalf("Background asking first at t=%ds: Go, want refused while %s is due", s, higher)
					}
				}
				mustDone(t, mustGo(t, g, host, higher, "higher", at(s)), Success)
				if s < 119 {
					if d := r4Refused(t, g, host, higher, "higher", at(s)); !d.RetryAt.Equal(at(s + 1)) {
						t.Fatalf("%s asking again at t=%ds: RetryAt t=%v, want t=%ds", higher, s, r4Rel(d.RetryAt), s+1)
					}
				}
				if turn, d := g.Acquire(host, Background, "bg", at(s)); d.Go {
					mustDone(t, turn, Success)
					t.Fatalf("Background asking after %s at t=%ds: Go, want refused", higher, s)
				}
			}

			turn, d := g.Acquire(host, Background, "bg", at(120))
			if !d.Go {
				t.Fatalf("Background at t=120s, %s no longer asking: refused to t=%v (%s), want Go", higher, r4Rel(d.RetryAt), d.Reason)
			}
			mustDone(t, turn, Success)
		})
	}
}
