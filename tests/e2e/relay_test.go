//go:build e2e

package e2e

// Task 09: relay-specific assertions. Every OTHER scenario already
// exercises the relay implicitly — Jetstream consumes the relay's firehose,
// so no event reaches any listener without surviving the relay's DID
// resolution (against the local PLC), per-commit validation, rev ordering,
// and indexing. The relay is production's (indigo cmd/relay at the pin
// docker-compose.prod.yml builds) with the e2e-only host-check patch
// (e2e/relay/e2e-host-checks.patch). The tests here assert the relay-side
// STATE that implicit transit doesn't: the bridge present in the
// crawled-PDS registry (the bridge-originated requestCrawl, task 09's
// definition of done) and repos listed/served by the relay's own sync
// surface.
//
// Posture notes (verified against the relay source, indigo cmd/relay/):
//   - Handle verification: cmd/relay skips it (SkipHandleVerification in
//     main.go), so bridged handles are not checked by the relay at all.
//   - Repo status: cmd/relay lists only active accounts in listRepos and
//     serves getRepoStatus; TestDeleteActor_ScrubsAndTombstones asserts both
//     after the bridge's #account frame.

import (
	"testing"
	"time"
)

// TestRelay_BridgeCrawledBySelfAnnouncement proves the bridge-originated
// requestCrawl: the bridge's startup RequestCrawlAll (RELAY_HOSTS +
// ALLOW_DEV_REQUEST_CRAWL, the REAL production code path) is the only
// requestCrawl sender for the bridge host in the stack — pds-bootstrap
// announces only the reference PDS — so the bridge hostname appearing in the relay's PDS registry as registered,
// with a live subscribeRepos connection, is the announcement observed
// end-to-end rather than eyeballed in logs.
func TestRelay_BridgeCrawledBySelfAnnouncement(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newStackHarness(t)

	deadline := time.Now().Add(crawlTimeout)
	var last []relayPDS
	var lastErr error
	for {
		// Transient admin-API errors must not kill the poll — log and keep
		// waiting; only the deadline is fatal (with the last error shown).
		pdsList, err := h.relayPDSList()
		if err != nil {
			lastErr = err
			t.Logf("relay pds/list poll: %v (retrying)", err)
		} else {
			last = pdsList
			for _, pds := range last {
				if pds.Host != bridgeHostname() {
					continue
				}
				if !pds.Registered {
					break // present but unregistered: keep polling
				}
				if !pds.HasActiveConnection {
					break // crawl accepted, subscription still dialing
				}
				t.Logf("relay crawled the bridge: host=%s registered=%v active=%v repos=%d",
					pds.Host, pds.Registered, pds.HasActiveConnection, pds.RepoCount)
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("bridge host %q never became a registered+connected PDS on the relay within %s (registry: %+v, last poll error: %v)",
				bridgeHostname(), crawlTimeout, last, lastErr)
		}
		time.Sleep(2 * time.Second)
	}
}

// TestRelay_RepoCrawledAndServed drives one community through the full
// pipeline and then asserts the RELAY's own view of the resulting repo:
// it appears in the relay's listRepos with a head, and the relay serves
// getLatestCommit for it — i.e. the relay didn't just forward frames, it
// built (and can serve) validated repo state from the bridge's commits.
func TestRelay_RepoCrawledAndServed(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)

	cursor := cursorNow()
	l := h.newListener(t, cursor, colCommunityProfile)

	_, sub := setupSubscribedCommunity(t, h, "rly")

	// The event arriving at Jetstream proves the relay accepted and
	// re-emitted the commit (Jetstream's upstream IS the relay).
	ev := l.await("community.profile through the relay", func(e *jsEvent) bool {
		return e.Did == sub.DID && e.Commit.Collection == colCommunityProfile &&
			e.Commit.Operation == opCreate
	})

	// The relay indexes asynchronously; poll its sync surface for the repo.
	// Transient listRepos errors are logged and waited out — only the
	// deadline is fatal.
	deadline := time.Now().Add(eventTimeout)
	var lastErr error
	for {
		repos, err := h.relayListRepos()
		if err != nil {
			lastErr = err
			t.Logf("relay listRepos poll: %v (retrying)", err)
		} else if head, ok := repos[sub.DID]; ok {
			if head == "" {
				t.Fatalf("relay listRepos shows %s with an empty head", sub.DID)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("repo %s never appeared in the relay's listRepos within %s (last poll error: %v)", sub.DID, eventTimeout, lastErr)
		}
		time.Sleep(time.Second)
	}

	// getLatestCommit must serve the repo, and — since the profile commit
	// has demonstrably been processed (it reached Jetstream) — at a rev no
	// older than that event's.
	cid, rev, err := h.relayGetLatestCommit(sub.DID)
	if err != nil {
		t.Fatalf("relay getLatestCommit(%s): %v", sub.DID, err)
	}
	if cid == "" || rev == "" {
		t.Fatalf("relay getLatestCommit(%s) returned empty cid/rev (%q/%q)", sub.DID, cid, rev)
	}
	if rev < ev.Commit.Rev {
		t.Errorf("relay head rev %q is OLDER than the profile event's rev %q — relay state lagging its own emissions", rev, ev.Commit.Rev)
	}
}
