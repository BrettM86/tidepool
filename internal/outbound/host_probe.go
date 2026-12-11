package outbound

import (
	"context"
	stderrors "errors"
	"expvar"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"tidepool/internal/errors"
	"tidepool/internal/nodeinfo"
	"tidepool/internal/store"
)

// hostProbeConcurrency bounds the probes one pass runs at once, so a few
// hosts that hang until the fetch timeout do not stall the pass.
const hostProbeConcurrency = 4

// NodeinfoDiscoverer is the nodeinfo discovery the probe uses.
// *nodeinfo.Fetcher satisfies it.
type NodeinfoDiscoverer interface {
	Discover(ctx context.Context, scheme, host string) (nodeinfo.Discovery, error)
}

// HostProbeOptions configures a HostProbe.
type HostProbeOptions struct {
	Contacts   store.HostContacts
	Instances  store.Instances
	Discoverer NodeinfoDiscoverer
	// Scheme is the scheme nodeinfo is fetched over: "https", or "http" on
	// a local stack (BRIDGE_SCHEME).
	Scheme string
	// Now is the probe's clock. Nil uses time.Now.
	Now func() time.Time
	// Logger receives probe failures. Nil uses slog.Default().
	Logger *slog.Logger
	// Disabled is the OUTBOUND_DISABLED emergency stop: while set, RunOnce
	// probes, restores, holds and expires nothing.
	Disabled bool
}

// HostProbe is the dead-host sweep (docs/PROTOCOL.md "Dead-follower shedding"), run every probe tick: it
// holds the pending Group deliveries of dropped hosts, probes the nodeinfo
// of each dead host with held deliveries when due on
// its schedule (store.HostProbeOffset: 72h, 1 week, 2 weeks, then monthly
// after the drop), restoring one that answers (the answer restores
// eligibility only: the host's outage clock goes on from its first failure,
// and each row's hold clock from its first hold), cancels the held
// deliveries past the hold window whose host a later failure confirms still
// dead, and refreshes the state machine's gauges. A probe sends no POST.
type HostProbe struct {
	contacts   store.HostContacts
	instances  store.Instances
	discoverer NodeinfoDiscoverer
	scheme     string
	now        func() time.Time
	logger     *slog.Logger
	disabled   bool
}

// NewHostProbe builds a HostProbe.
func NewHostProbe(opts HostProbeOptions) (*HostProbe, error) {
	switch {
	case opts.Contacts == nil:
		return nil, errors.NewValidationError("contacts", "must not be nil")
	case opts.Instances == nil:
		return nil, errors.NewValidationError("instances", "must not be nil")
	case opts.Discoverer == nil:
		return nil, errors.NewValidationError("discoverer", "must not be nil")
	case opts.Scheme == "":
		return nil, errors.NewValidationError("scheme", "must not be empty")
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &HostProbe{
		contacts:   opts.Contacts,
		instances:  opts.Instances,
		discoverer: opts.Discoverer,
		scheme:     opts.Scheme,
		now:        now,
		logger:     logger,
		disabled:   opts.Disabled,
	}, nil
}

// RunOnce runs one sweep: it holds the pending Group deliveries of dropped
// hosts, probes each dead host due a probe, a few at a time, then cancels
// the held deliveries past HostDropHoldWindow whose host is confirmed still
// dead, and refreshes the gauges. A host whose nodeinfo answers is
// restored, and none of its deliveries is cancelled in the same pass; one
// whose nodeinfo fails records the failed probe. A failed step does not
// stop the others. Only store failures are
// returned, after every due host was tried. Under the OUTBOUND_DISABLED
// emergency stop it does nothing at all.
func (p *HostProbe) RunOnce(ctx context.Context) error {
	if p.disabled {
		return nil
	}
	now := p.now()
	var (
		mu       sync.Mutex
		errs     []error
		restored []string
		wg       sync.WaitGroup
	)
	if held, err := p.contacts.HoldPendingOnDroppedHosts(ctx, now); err != nil {
		errs = append(errs, err)
	} else if held > 0 {
		p.logger.Info("held pending Group deliveries to dropped follower hosts", "count", held)
	}
	hosts, err := p.contacts.DueForProbe(ctx, now)
	if err != nil {
		errs = append(errs, err)
	}
	slots := make(chan struct{}, hostProbeConcurrency)
	for _, host := range hosts {
		if ctx.Err() != nil {
			break
		}
		slots <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() {
				<-slots
				wg.Done()
			}()
			answered, err := p.probe(ctx, host)
			mu.Lock()
			if err != nil {
				errs = append(errs, err)
			}
			if answered {
				// Even when the restore failed: a host that answered is
				// not confirmed dead in this pass.
				restored = append(restored, host)
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return stderrors.Join(append(errs, err)...)
	}
	cancelled, err := p.contacts.CancelExpiredHeld(ctx, p.now(), restored...)
	if err != nil {
		errs = append(errs, err)
	} else if cancelled > 0 {
		metricCancelled.Add(cancelled)
		MetricGroupHostDroppedStale.Add(cancelled)
		p.logger.Info("cancelled held deliveries to dropped follower hosts past the hold window",
			"count", cancelled, "reason", store.CancelClassHostDroppedStale)
	}
	if health, err := p.contacts.DeliveryHealth(ctx); err != nil {
		errs = append(errs, err)
	} else {
		metricHostsInOutage.Set(health.HostsInOutage)
		metricHostsDead.Set(health.HostsDead)
		metricHostsGone.Set(health.HostsGone)
		metricHeldByReason.Init()
		for reason, n := range health.HeldByReason {
			held := new(expvar.Int)
			held.Set(n)
			metricHeldByReason.Set(reason, held)
		}
	}
	return stderrors.Join(errs...)
}

// probe probes host's nodeinfo and reports whether it answered. Its
// signals are stamped when the answer arrives (p.now after the fetch), so an
// answer is never recorded earlier than a delivery failure recorded while
// the pass ran.
func (p *HostProbe) probe(ctx context.Context, host string) (answered bool, err error) {
	discovered, discoverErr := p.discoverer.Discover(ctx, p.scheme, host)
	now := p.now()
	if ctx.Err() != nil {
		// Cut off by shutdown: not a probe, so the host stays due.
		return false, nil
	}
	if discoverErr != nil {
		p.logger.Info("follower host nodeinfo probe failed", "host", host, "error", discoverErr)
		return false, p.contacts.RecordProbe(ctx, host, now, false)
	}
	if err := p.instances.RecordSoftware(ctx, host, discovered.SoftwareName, discovered.Platform,
		discovered.SoftwareVersion, now); err != nil {
		return true, fmt.Errorf("record probe response of %q: %w", host, err)
	}
	restored, err := p.contacts.Restore(ctx, host, now)
	if err != nil {
		return true, err
	}
	if restored {
		p.logger.Info("dead follower host answered its probe; fan-out to it resumes", "host", host)
	}
	// Recorded only once the answer is applied: a failed RecordSoftware or
	// Restore leaves the host due, so the next pass tries again.
	return true, p.contacts.RecordProbe(ctx, host, now, true)
}

// Run probes every interval until ctx ends, starting at once. A failed pass
// is logged and the loop continues.
func (p *HostProbe) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := p.RunOnce(ctx); err != nil && ctx.Err() == nil {
			p.logger.Error("follower host probe pass failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
