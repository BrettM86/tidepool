//go:build e2e

package e2e

import (
	"sync"
	"testing"
)

// Scenario 14: vote concurrency hammer — many real Lemmy voters on one
// post, cast in parallel bursts. What this proves is END-TO-END BURST
// EXACTNESS — a pile of near-simultaneous votes, then concurrent flips
// (announced opposite vote, no Undo) and clears (Undo with a RECONSTRUCTED
// inner Like) all landing with an exactly-correct final aggregate. It does
// NOT exercise same-row lock contention in the aggregator: one post means
// one community ordering key, so the bridge's queue fully serializes these
// deliveries (and Lemmy's per-instance federation worker delivers
// sequentially anyway) — row-lock contention coverage stays unit-level
// (FOLLOWUPS.md, vote hammer item). The final aggregate must be EXACTLY
// right after each burst:
//
//   - burst 1: 7 upvotes + 3 downvotes land concurrently → (7, 3);
//   - burst 2: the 7 upvoters flip to downvotes (Lemmy federates an
//     announced opposite vote, no Undo) while the 3 downvoters clear (Undo with a
//     RECONSTRUCTED inner Like — the task-07 wire quirk) → (0, 7).
//
// The post author's auto-upvote never federates (FOLLOWUPS "Author
// auto-upvotes do not federate"), so it is absent from every expectation.
// An unfiltered listener runs throughout: vetEvent fails the suite on any
// unexpected collection, and the final drain fails on any vote record for
// this post (no voter here has a repo, so none may get one — decision 21).
func TestVoteHammer_ConcurrentVotersExactAggregates(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	community, sub := setupSubscribedCommunity(t, h, "vh")

	author := h.registerUser(t, h.uniqueName(t, "vera"))

	cursor := cursorNow()
	l := h.newListener(t, cursor) // unfiltered: watch EVERYTHING while votes fly

	title := "Hammer me " + h.suffix
	post := author.createPost(t, community.ID, title, "vote target")
	postEv := l.await("hammer post create", func(e *jsEvent) bool {
		got, _ := fieldOf(e.Commit.Record, "title")
		return e.Commit.Collection == colPostV2 &&
			e.Commit.Operation == opCreate && got == title
	})
	postURI := postEv.atURI()

	// Registration is sequential (it shares the harness name counter);
	// only the VOTES are concurrent — that is the contended path.
	const upVoters, downVoters = 7, 3
	voters := make([]*lemmyClient, 0, upVoters+downVoters)
	for i := range upVoters + downVoters {
		prefix := "vup"
		if i >= upVoters {
			prefix = "vdn"
		}
		voters = append(voters, h.registerUser(t, h.uniqueName(t, prefix)))
	}

	// burst fires one vote per voter concurrently and fails on any API
	// error (t.Fatalf must stay on the test goroutine).
	burst := func(desc string, score func(i int) int) {
		t.Helper()
		var wg sync.WaitGroup
		errs := make(chan error, len(voters))
		for i, v := range voters {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := v.likePostErr(post.ID, score(i)); err != nil {
					errs <- err
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("%s: vote failed: %v", desc, err)
		}
	}

	burst("burst 1", func(i int) int {
		if i < upVoters {
			return 1
		}
		return -1
	})
	awaitAggregates(t, h, postURI, upVoters, downVoters)

	burst("burst 2 (flips + clears)", func(i int) int {
		if i < upVoters {
			return -1 // flip: announced Dislike (Announce{Dislike}) on the wire, no Undo
		}
		return 0 // clear: Undo with a reconstructed inner vote
	})
	awaitAggregates(t, h, postURI, 0, upVoters)

	// The stats sweep folds the settled counts onto the POST record (author
	// repo), which moves its CID — so the community's acceptance must be
	// re-pinned to the version that now exists. This is the bridgedStats
	// exception to the acceptance flow (Tidepool is the engine for its own
	// communities, so a stats stamp repins synchronously rather than
	// re-running admission), and it is the one cross-repo write a vote sweep
	// performs. Left unpinned, every sweep would drop the post out of its
	// community until somebody edited it.
	statsEv := l.await("bridgedStats stamp on the hammered post", func(e *jsEvent) bool {
		return e.Commit != nil && e.Did == postEv.Did && e.Commit.Collection == colPostV2 &&
			e.Commit.RKey == postEv.Commit.RKey && isBridgedStatsUpdate(e)
	})
	l.await("acceptance repin following the stats stamp", func(e *jsEvent) bool {
		cid, _ := fieldOf(e.Commit.Record, "subject", "cid")
		return e.Commit.Collection == colAcceptance && e.Did == sub.DID &&
			e.Commit.RKey == subjectRKey(postURI) && cid == statsEv.Commit.CID
	})
	h.awaitAcceptanceConverged(t, sub.DID, postEv.Did, postEv.Commit.RKey)

	// Belt on decisions 7 and 21: everything consumed during the hammer was
	// already vetted (vetEvent Fatalfs on any unexpected collection inside
	// await AND drain). The drain also returns the pending buffer, so no
	// vote record on this post can hide there; none of these voters has a
	// repo, so any such record is a bug.
	for _, ev := range l.drain(negativeWindow) {
		if isVoteRecordOn(ev, postURI) {
			t.Errorf("vote record for a voter with no repo: %s", ev)
		}
	}
}
