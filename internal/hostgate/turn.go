package hostgate

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// TurnOption adjusts one turn.
type TurnOption func(*turnOptions)

type turnOptions struct {
	mayCreate bool
}

// MayCreateRow lets the turn create the host's stored row. Without it a hold
// or streak from the turn is stored only when the row already exists.
func MayCreateRow() TurnOption {
	return func(o *turnOptions) { o.mayCreate = true }
}

// Turn is one granted request, in flight until Done.
type Turn struct {
	gate      *Gate
	pacing    *pacingState
	host      string // pacing key
	stored    string
	class     Class
	start     time.Time // hold clock at Acquire
	mayCreate bool
	done      bool // guarded by gate.mu
}

// errTurnDone is Done's error for a turn already closed.
var errTurnDone = errors.New("hostgate: turn already done")

type outcomeKind int

const (
	outcomeInvalid outcomeKind = iota
	outcomeSuccess
	outcomeAnswered
	outcomeUnreachable
	outcomeLocal
	outcomeRateLimited
)

// Outcome is how a request ended.
type Outcome struct {
	kind       outcomeKind
	retryAfter time.Duration
}

// Outcomes.
var (
	// Success: the peer answered with success.
	Success = Outcome{kind: outcomeSuccess}
	// Answered: any other HTTP answer (410 and 5xx included) except 429.
	Answered = Outcome{kind: outcomeAnswered}
	// Unreachable: connection refused or reset, DNS failure, TLS failure,
	// timeout. It frees the slot and moves nothing.
	Unreachable = Outcome{kind: outcomeUnreachable}
	// Local: the request failed here (egress refusal, cancelled context,
	// signing or encoding). It frees the slot and moves nothing.
	Local = Outcome{kind: outcomeLocal}
)

// RateLimited is a 429 answer. retryAfter is the hold length the peer gave
// (capped at 1 hour); 0 means none was given and the gate uses its own: for a
// fetch class 1 minute doubling per consecutive fetch 429 up to 1 hour, for
// Delivery the flat delivery hold base.
func RateLimited(retryAfter time.Duration) Outcome {
	return Outcome{kind: outcomeRateLimited, retryAfter: max(retryAfter, 0)}
}

// holdState is a stored key's 429 holds and fetch streak.
type holdState struct {
	fetchUntil    time.Time // hold clock
	deliveryUntil time.Time // hold clock
	streak        int       // consecutive fetch 429s
}

// overlapsFetchHold reports whether a fetch turn that started at start
// overlapped the current fetch hold. No fetch turn can start while the hold
// is live, so one that started before the hold ended was already open when
// it was set: it cannot reset the streak or advance it again.
func (hs *holdState) overlapsFetchHold(start time.Time) bool {
	return start.Before(hs.fetchUntil)
}

func (hs *holdState) idle(holdNow time.Time) bool {
	return hs.streak == 0 && !hs.fetchUntil.After(holdNow) && !hs.deliveryUntil.After(holdNow)
}

func (g *Gate) holdsFor(stored string) *holdState {
	hs := g.holds[stored]
	if hs == nil {
		hs = &holdState{}
		g.holds[stored] = hs
	}
	return hs
}

// heldUntil reports until when a 429 hold covers class at stored. Caller
// holds mu.
func (g *Gate) heldUntil(stored string, class Class, holdNow time.Time) (time.Time, bool) {
	hs := g.holds[stored]
	if hs == nil {
		return time.Time{}, false
	}
	until := hs.fetchUntil
	if class == Delivery {
		until = hs.deliveryUntil
	}
	return until, until.After(holdNow)
}

// fetchHoldFor is the fetch hold length without Retry-After at streak n.
func fetchHoldFor(streak int) time.Duration {
	hold := firstFetchHold
	for i := 1; i < streak && hold < maxHold; i++ {
		hold *= 2
	}
	return min(hold, maxHold)
}

// pendingSave is one store write Done owes. until and streak are refreshed
// from the newest state just before the write.
type pendingSave struct {
	hold      bool
	direction Direction
	until     time.Time
	streak    int
}

// Done reports how the request ended: it frees the turn's in-flight slot and
// applies the outcome to the host's holds and fetch streak, saving any change
// to the state store. A store error is returned; the change still applies in
// memory. The saves ignore ctx's cancellation (they keep its values), so a
// deferred Done after the request's context ended still persists a hold.
//
// Done on a nil Turn, or with an Outcome that is not one of the package's,
// returns an error and changes nothing: the turn stays open.
func (t *Turn) Done(ctx context.Context, outcome Outcome) error {
	_, err := t.finish(ctx, outcome)
	return err
}

// DoneRateLimited is Done(ctx, RateLimited(retryAfter)) that also returns the
// hold covering the turn's class once the 429 applied, as it stood under the
// gate's lock: the hold end does not depend on how long the save took, and
// it is returned even when it has lapsed by the time Done returns. The hold
// is nil only when Done changed nothing (a nil or already closed turn).
func (t *Turn) DoneRateLimited(ctx context.Context, retryAfter time.Duration) (*RetryAtError, error) {
	until, err := t.finish(ctx, RateLimited(retryAfter))
	if until.IsZero() {
		return nil, err
	}
	return &RetryAtError{Host: t.host, At: until, Reason: ReasonRateLimited}, err
}

// finish is Done. For a 429 it also returns the hold end covering the turn's
// class just after the outcome applied; otherwise the zero time.
func (t *Turn) finish(ctx context.Context, outcome Outcome) (time.Time, error) {
	if t == nil {
		return time.Time{}, errors.New("hostgate: Done on a nil Turn")
	}
	if outcome.kind < outcomeSuccess || outcome.kind > outcomeRateLimited {
		return time.Time{}, fmt.Errorf("hostgate: Done with an unknown outcome (kind %d)", outcome.kind)
	}
	g := t.gate
	g.mu.Lock()
	if t.done {
		g.mu.Unlock()
		return time.Time{}, errTurnDone
	}
	t.done = true
	t.pacing.release(t.class)
	saves := g.apply(t, outcome)
	var heldUntil time.Time
	if outcome.kind == outcomeRateLimited {
		heldUntil, _ = g.heldUntil(t.stored, t.class, g.holdNow())
	}
	g.mu.Unlock()
	if g.observe != nil {
		defer g.observe(TurnEvent{Host: t.host, Class: t.class, MayCreateRow: t.mayCreate, Done: true, Outcome: outcome})
	}
	if len(saves) == 0 {
		return heldUntil, nil
	}

	// Never wait on storeMu while holding mu: a slow save would stall every
	// host. Under storeMu, take the newest state so the last save to run
	// writes it.
	g.storeMu.Lock()
	defer g.storeMu.Unlock()
	g.mu.Lock()
	hs := g.holds[t.stored]
	if hs == nil {
		hs = &holdState{} // swept as idle: holds lapsed, streak 0
	}
	for i := range saves {
		switch {
		case !saves[i].hold:
			saves[i].streak = hs.streak
		case saves[i].direction == DirectionDelivery:
			saves[i].until = hs.deliveryUntil
		default:
			saves[i].until = hs.fetchUntil
		}
	}
	g.mu.Unlock()

	ctx = context.WithoutCancel(ctx)
	var errs []error
	for _, s := range saves {
		var err error
		if s.hold && s.until.IsZero() {
			// The hold lapsed and was swept as idle before this save:
			// there is no hold left to store.
			continue
		}
		if s.hold {
			_, err = g.store.SaveHold(ctx, t.stored, s.direction, s.until, t.mayCreate)
		} else {
			_, err = g.store.SaveFetchStreak(ctx, t.stored, s.streak, t.mayCreate)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("hostgate: save state for %s: %w", t.stored, err))
		}
	}
	return heldUntil, errors.Join(errs...)
}

// apply moves t's host state for outcome, a known kind, and returns the
// saves owed. Caller holds mu.
func (g *Gate) apply(t *Turn, outcome Outcome) []pendingSave {
	switch outcome.kind {
	case outcomeSuccess, outcomeAnswered:
		hs := g.holds[t.stored]
		if !t.class.fetch() || hs == nil || hs.streak == 0 || hs.overlapsFetchHold(t.start) {
			return nil
		}
		hs.streak = 0
		return []pendingSave{{streak: 0}}
	case outcomeRateLimited:
		return g.applyRateLimited(t, outcome.retryAfter)
	}
	return nil // outcomeUnreachable, outcomeLocal
}

// applyRateLimited sets the hold a 429 calls for. A turn that overlapped the
// current fetch hold does not advance the streak again; any hold only ever
// moves later. A row-creating turn always saves the effective hold (and,
// for a fetch, the streak), so a row is created for state set by an
// overlapping turn that could not create it. Caller holds mu.
func (g *Gate) applyRateLimited(t *Turn, retryAfter time.Duration) []pendingSave {
	holdNow := g.holdNow()
	hs := g.holdsFor(t.stored)
	var saves []pendingSave
	if t.class == Delivery {
		length := min(retryAfter, maxHold)
		if length == 0 {
			length = min(g.deliveryHoldBase, maxHold)
		}
		until := holdNow.Add(length)
		moved := !until.Before(hs.deliveryUntil)
		if moved {
			hs.deliveryUntil = until
		}
		if moved || t.mayCreate {
			saves = append(saves, pendingSave{hold: true, direction: DirectionDelivery, until: hs.deliveryUntil})
		}
		return saves
	}

	advance := !hs.overlapsFetchHold(t.start)
	if advance {
		hs.streak++
	}
	length := min(retryAfter, maxHold)
	if length == 0 {
		length = fetchHoldFor(max(hs.streak, 1))
	}
	until := holdNow.Add(length)
	moved := !until.Before(hs.fetchUntil)
	if moved {
		hs.fetchUntil = until
	}
	// A row-creating turn saves the effective hold and streak even when its
	// own answer moved neither: an overlapping turn that may not create the
	// row may have set them on a host with no row yet.
	if moved || t.mayCreate {
		saves = append(saves, pendingSave{hold: true, direction: DirectionFetch, until: hs.fetchUntil})
	}
	if advance || t.mayCreate {
		saves = append(saves, pendingSave{streak: hs.streak})
	}
	return saves
}
