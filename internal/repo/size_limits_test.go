package repo

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atdata"
	blockformat "github.com/ipfs/go-block-format"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
)

// repoSnapshot is everything a refused write must leave alone.
type repoSnapshot struct {
	head, rev      string
	events, blocks int
}

func snapshotRepo(t *testing.T, manager *Manager, database *sql.DB) repoSnapshot {
	t.Helper()
	head, rev, err := manager.Head(t.Context(), testDID)
	require.NoError(t, err)
	return repoSnapshot{head, rev, eventCount(t, manager, testDID), countBlocks(t, database, testDID)}
}

func requireTooLarge(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err, "an oversized write must be refused")
	assert.True(t, errors.IsTooLarge(err), "want a too-large error, got %v", err)
	assert.True(t, errors.IsValidation(err), "want a validation error, got %v", err)
}

// recordOfSize is a record that encodes to exactly size bytes of CBOR. Every
// text over 65535 bytes has the same length header, so padding is linear.
func recordOfSize(t *testing.T, size int) map[string]any {
	t.Helper()
	const measured = 70000
	encoded, err := atdata.MarshalCBOR(testRecord(strings.Repeat("a", measured)))
	require.NoError(t, err)
	record := testRecord(strings.Repeat("a", measured+size-len(encoded)))
	encoded, err = atdata.MarshalCBOR(record)
	require.NoError(t, err)
	require.Len(t, encoded, size)
	return record
}

func TestOversizedRecordIsRefused(t *testing.T) {
	writes := map[string]func(t *testing.T, manager *Manager, record map[string]any) error{
		"PutRecord": func(t *testing.T, manager *Manager, record map[string]any) error {
			_, err := manager.PutRecord(t.Context(), testDID, testCollection, testRKey(2), record)
			return err
		},
		"one op of ApplyOps": func(t *testing.T, manager *Manager, record map[string]any) error {
			_, err := manager.ApplyOps(t.Context(), testDID, []RecordOp{
				{Action: OpActionCreate, Collection: testCollection, RKey: testRKey(3), Record: testRecord("small")},
				{Action: OpActionCreate, Collection: testCollection, RKey: testRKey(2), Record: record},
			})
			return err
		},
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			manager, database, _ := testManager(t)
			_, err := manager.PutRecord(t.Context(), testDID, testCollection, testRKey(1), testRecord("seed"))
			require.NoError(t, err)
			before := snapshotRepo(t, manager, database)

			requireTooLarge(t, write(t, manager, recordOfSize(t, 1048577)))
			assert.Equal(t, before, snapshotRepo(t, manager, database), "a refused write changes nothing")

			require.NoError(t, write(t, manager, recordOfSize(t, 1048576)), "a record of exactly 1 MiB is accepted")
		})
	}
}

// TestOversizedCommitIsRefused: records legal on their own whose commit CAR is
// one byte over the 2097152 a subscribeRepos frame may carry. Acceptance of
// exactly 2097152 is TestSubscribeRepos_LargestAcceptedCommitIsDelivered in
// internal/sync.
func TestOversizedCommitIsRefused(t *testing.T) {
	manager, database, _ := testManager(t)
	applyOpsTxMarker(t, database)
	ctx := t.Context()
	batch := func(lastTextBytes int) []RecordOp {
		var ops []RecordOp
		for i, textBytes := range []int{700000, 690000, lastTextBytes} {
			ops = append(ops, RecordOp{Action: OpActionCreate, Collection: testCollection,
				RKey: testRKey(10 + i), Record: testRecord(strings.Repeat("a", textBytes))})
		}
		return ops
	}
	for _, did := range []string{testDID, testOtherDID} {
		for i := range 2 {
			_, err := manager.PutRecord(ctx, did, testCollection, testRKey(i), testRecord("seed"))
			require.NoError(t, err)
		}
	}
	// The other repo has the same keys and a DID of the same length, so its
	// commit has the same overhead around the records.
	measured, err := manager.ApplyOps(ctx, testOtherDID, batch(600000))
	require.NoError(t, err)
	measuredCAR := len(eventsSince(t, manager, testOtherDID, measured.Seq-1)[0].CAR)
	before := snapshotRepo(t, manager, database)

	_, err = manager.ApplyOpsTx(ctx, testDID, batch(600000+2097153-measuredCAR), writeMarker(ctx, "oversized", nil))
	requireTooLarge(t, err)
	assert.Equal(t, before, snapshotRepo(t, manager, database), "a refused commit changes nothing")
	assert.Zero(t, markerCount(t, database), "the side effect's write does not survive the refusal")

	// Later commits must not carry the refused ops out of the cached tree.
	_, err = manager.PutRecord(ctx, testDID, testCollection, testRKey(2), testRecord("after"))
	require.NoError(t, err)
	_, err = manager.DeleteRecord(ctx, testDID, testCollection, testRKey(0))
	require.NoError(t, err)
	verifyRepoIntact(t, manager, testDID, []int{1, 2})
	for _, absent := range []int{0, 10, 11, 12} {
		_, _, err := manager.GetRecord(ctx, testDID, testCollection, testRKey(absent))
		assert.True(t, errors.IsNotFound(err), "record %d must be absent, got %v", absent, err)
	}
}

func TestFirehoseEventOverTheOpCapIsRefused(t *testing.T) {
	_, database, _ := testManager(t)
	commitCID := mustCID(t, "commit")
	block, err := blockformat.NewBlockWithCid([]byte("commit"), commitCID)
	require.NoError(t, err)
	event := func(opCount int) firehoseEvent {
		ops := make([]Op, opCount)
		for i := range ops {
			ops[i] = Op{Action: OpActionDelete, Path: testCollection + "/" + testRKey(1)}
		}
		return firehoseEvent{did: testDID, commitCID: commitCID, rev: testRKey(1), ops: ops, blocks: []blockformat.Block{block}}
	}
	tx, err := database.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = appendFirehoseEvent(t.Context(), tx, event(8192))
	require.NoError(t, err, "8192 ops are accepted")

	require.NotPanics(t, func() { _, err = appendFirehoseEvent(t.Context(), nil, event(8193)) },
		"8193 ops must be refused before the transaction is used")
	requireTooLarge(t, err)
}
