package sync

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/repo"
)

// TestSubscribeRepos_LargestAcceptedCommitIsDelivered: a commit whose CAR is
// exactly the 2097152 bytes the manager accepts reaches a subscriber, and the
// commit after it does too.
func TestSubscribeRepos_LargestAcceptedCommitIsDelivered(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	commit := func(did string, lastTextBytes int) *repo.CommitResult {
		var ops []repo.RecordOp
		for i, textBytes := range []int{700000, 690000, lastTextBytes} {
			ops = append(ops, repo.RecordOp{Action: repo.OpActionCreate, Collection: testCollection,
				RKey: "r" + strconv.Itoa(i), Record: testRecord(strings.Repeat("a", textBytes))})
		}
		res, err := h.manager.ApplyOps(ctx, did, ops)
		require.NoError(t, err)
		return res
	}
	// A DID of testDID's length, so both commits have the same overhead.
	measured := commit("did:plc:44ybard66vv44zksje25o7dz", 600000)
	stored, err := h.manager.ListEvents(ctx, measured.Seq-1, 1)
	require.NoError(t, err)
	require.Len(t, stored, 1)
	largest := commit(testDID, 600000+2097152-len(stored[0].CAR))
	next := putRecord(t, h, "after", "a small commit")

	conn := h.dial(t, strconv.FormatInt(measured.Seq, 10))
	frame := readFrame(t, conn, 5*time.Second)
	require.NotNil(t, frame.RepoCommit)
	assert.Equal(t, largest.Seq, frame.RepoCommit.Seq)
	assert.Len(t, []byte(frame.RepoCommit.Blocks), 2097152)
	frame = readFrame(t, conn, 5*time.Second)
	require.NotNil(t, frame.RepoCommit)
	assert.Equal(t, next.Seq, frame.RepoCommit.Seq)
}
