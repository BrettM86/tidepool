package ingest

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"tidepool/internal/store"
)

// inboundContactInterval is how often one host's verified inbound
// deliveries are checked against its dead drop: often enough that a dead
// host is restored within a minute of speaking, rarely enough that a busy
// peer costs no query per delivery.
const inboundContactInterval = time.Minute

// inboundContactHosts bounds the hosts remembered between recordings.
const inboundContactHosts = 4096

// inboundRestoreTimeout bounds one restore a verified delivery starts.
const inboundRestoreTimeout = 2 * time.Minute

// inboundContacts checks each verified inbound delivery's host for a dead
// drop (store.HostContacts.RecordVerifiedInbound), at most once per
// inboundContactInterval per host, and restores a dead host off the
// request. Inbound activity moves no delivery clock.
type inboundContacts struct {
	contacts store.HostContacts
	logger   *slog.Logger
	mu       sync.Mutex
	recorded map[string]time.Time
	// restoring holds the hosts whose restore is running, so a delivery
	// never starts a second one beside it.
	restoring map[string]bool
}

func newInboundContacts(contacts store.HostContacts, logger *slog.Logger) *inboundContacts {
	if contacts == nil {
		return nil
	}
	return &inboundContacts{contacts: contacts, logger: logger, recorded: map[string]time.Time{}, restoring: map[string]bool{}}
}

// record checks host's verified inbound delivery at now unless one was
// checked within inboundContactInterval: one statement on ctx, taking no
// lock. When host is dropped dead, its restore (which releases every held
// delivery to it) runs in the background on a context detached from ctx, so
// a large backlog never holds the peer's request open or is cut off by it.
// Nil checks nothing.
func (c *inboundContacts) record(ctx context.Context, host string, now time.Time) error {
	if c == nil || host == "" {
		return nil
	}
	c.mu.Lock()
	if last, ok := c.recorded[host]; ok && now.Sub(last) < inboundContactInterval {
		c.mu.Unlock()
		return nil
	}
	if len(c.recorded) >= inboundContactHosts {
		clear(c.recorded)
	}
	c.recorded[host] = now
	c.mu.Unlock()
	dropped, err := c.contacts.RecordVerifiedInbound(ctx, host, now)
	if err != nil {
		c.forget(host, now)
		return err
	}
	if dropped && c.startRestore(host) {
		restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), inboundRestoreTimeout)
		go func() {
			defer cancel()
			defer c.endRestore(host)
			restored, err := c.contacts.Restore(restoreCtx, host, now)
			switch {
			case err != nil:
				// The recording stays: the host's first verified delivery
				// after inboundContactInterval finds it dropped and tries
				// again, so a failing restore runs at most once a minute.
				c.logger.Warn("could not restore a dropped follower host after its verified delivery",
					"host", host, "error", err)
			case restored:
				c.logger.Info("dropped follower host sent a verified delivery; fan-out to it resumes", "host", host)
			}
		}()
	}
	return nil
}

// startRestore marks host's restore running and reports whether it was
// not already.
func (c *inboundContacts) startRestore(host string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.restoring[host] {
		return false
	}
	c.restoring[host] = true
	return true
}

// endRestore marks host's restore finished.
func (c *inboundContacts) endRestore(host string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.restoring, host)
}

// forget drops host's recording at now, unless a later one replaced it.
func (c *inboundContacts) forget(host string, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if last, ok := c.recorded[host]; ok && last.Equal(now) {
		delete(c.recorded, host)
	}
}
