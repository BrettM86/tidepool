package repo

import (
	"context"
	"database/sql"
	stderrors "errors"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/blobwithhold"
	"tidepool/internal/errors"
	"tidepool/internal/testutil"
)

// A COMMUNITY-REMOVAL WITHHOLD COVERS (OWNER, CID) ONLY WHILE NO OTHER LIVE,
// NON-REMOVED RECORD OF THE OWNER REFERENCES THE CID.
//
// The removed record is A (rkey 1) of owner U (testDID). Another record of U
// that references the same CID X keeps X served and storable under U while it
// is live and not itself removed. Label rows (subject, owner, community
// scope) and operator rows stay strict: they refuse X whatever else
// references it. References are maintained by the commit APIs (PutRecord,
// ApplyOps, DeleteRecord, ApplyOpsTx), never seeded directly.

const (
	referenceRemovalCode   = "spam"
	referenceCommunityDID  = "did:plc:referencecommunity7xq3"
	referenceBlobMimeType  = "image/png"
	referenceRemovedRKeyID = 1
	referenceOtherRKeyID   = 2
)

// referenceWorld is one test's repo Manager over a clean database, the blob
// X (bytes and ref), and the removed record A of owner U.
type referenceWorld struct {
	t        *testing.T
	ctx      context.Context
	manager  *Manager
	database *sql.DB
	data     []byte
	ref      atdata.Blob
	cid      string
}

func newReferenceWorld(t *testing.T) *referenceWorld {
	t.Helper()
	manager, database, _ := testManager(t)
	testutil.Truncate(t, database, "blobs", "blob_withholds")
	testutil.TruncateIfExists(t, database, "record_blob_refs")
	data := []byte("shared-thumbnail-bytes")
	blobCID, err := rawBlobPrefix.Sum(data)
	require.NoError(t, err)
	return &referenceWorld{
		t:        t,
		ctx:      context.Background(),
		manager:  manager,
		database: database,
		data:     data,
		ref: atdata.Blob{
			Ref:      atdata.CIDLink(blobCID),
			MimeType: referenceBlobMimeType,
			Size:     int64(len(data)),
		},
		cid: blobCID.String(),
	}
}

// imageRecord is a post record whose embed holds X's blob ref.
func (w *referenceWorld) imageRecord(text string) map[string]any {
	record := testRecord(text)
	record["embed"] = map[string]any{"image": w.ref}
	return record
}

func referenceURI(did string, rkeyID int) string {
	return "at://" + did + "/" + testCollection + "/" + testRKey(rkeyID)
}

// commitImageRecord commits a record of did at rkeyID referencing X.
func (w *referenceWorld) commitImageRecord(did string, rkeyID int) {
	w.t.Helper()
	_, err := w.manager.PutRecord(w.ctx, did, testCollection, testRKey(rkeyID), w.imageRecord("references the image"))
	require.NoError(w.t, err)
}

// storeBytes stores X's bytes under U while nothing withholds them.
func (w *referenceWorld) storeBytes() {
	w.t.Helper()
	_, err := w.manager.PutBlob(w.ctx, testDID, referenceBlobMimeType, w.data)
	require.NoError(w.t, err)
}

// removeRecord writes the community-removal row of U's record at rkeyID for X.
func (w *referenceWorld) removeRecord(rkeyID int) {
	w.t.Helper()
	require.NoError(w.t, blobwithhold.AddSubjectRemovalWithholds(w.ctx, w.database,
		testDID, referenceURI(testDID, rkeyID), referenceRemovalCode, []string{w.cid}))
}

func (w *referenceWorld) bytesStored() bool {
	w.t.Helper()
	var stored bool
	require.NoError(w.t, w.database.QueryRow(
		`SELECT EXISTS (SELECT 1 FROM blobs WHERE did = $1 AND cid = $2)`, testDID, w.cid).Scan(&stored))
	return stored
}

func (w *referenceWorld) assertServed(message string) {
	w.t.Helper()
	data, mimeType, err := w.manager.GetBlob(w.ctx, testDID, w.cid)
	require.NoError(w.t, err, message)
	assert.Equal(w.t, []byte("shared-thumbnail-bytes"), data, message)
	assert.Equal(w.t, "image/png", mimeType, message)
}

func (w *referenceWorld) assertNotFound(message string) {
	w.t.Helper()
	_, _, err := w.manager.GetBlob(w.ctx, testDID, w.cid)
	assert.True(w.t, errors.IsNotFound(err), "%s: got %v", message, err)
}

// TestCommunityRemovalWithholdServeFollowsLiveReferences.
//
// GIVEN U's records A and maybe B reference X, X's bytes are stored under U,
// and A has a community-removal row for X; WHEN getBlob reads (U, X) THEN it
// serves the bytes only while another live, non-removed record of U
// references X and no label or operator row covers X. The bytes stay stored
// in every row, so a refusal is the withhold, not missing bytes.
func TestCommunityRemovalWithholdServeFollowsLiveReferences(t *testing.T) {
	cases := []struct {
		name string
		// arrange runs after A is committed, X's bytes stored, and A's
		// removal row written.
		arrange    func(w *referenceWorld)
		wantServed bool
	}{
		{
			name:       "another live record of the owner references the image",
			arrange:    func(w *referenceWorld) { w.commitImageRecord(testDID, referenceOtherRKeyID) },
			wantServed: true,
		},
		{
			name: "the other record is deleted",
			arrange: func(w *referenceWorld) {
				w.commitImageRecord(testDID, referenceOtherRKeyID)
				w.assertServed("served while B references the image")
				_, err := w.manager.DeleteRecord(w.ctx, testDID, testCollection, testRKey(referenceOtherRKeyID))
				require.NoError(w.t, err)
			},
		},
		{
			name: "the other record is edited to drop the image",
			arrange: func(w *referenceWorld) {
				w.commitImageRecord(testDID, referenceOtherRKeyID)
				w.assertServed("served while B references the image")
				_, err := w.manager.PutRecord(w.ctx, testDID, testCollection, testRKey(referenceOtherRKeyID), testRecord("no image now"))
				require.NoError(w.t, err)
			},
		},
		{
			name: "the other record is deleted in an ApplyOps batch",
			arrange: func(w *referenceWorld) {
				w.commitImageRecord(testDID, referenceOtherRKeyID)
				w.assertServed("served while B references the image")
				_, err := w.manager.ApplyOps(w.ctx, testDID, []RecordOp{
					{Action: OpActionDelete, Collection: testCollection, RKey: testRKey(referenceOtherRKeyID)},
					{Action: OpActionCreate, Collection: testOtherCollection, RKey: testRKey(3), Record: testRecord("unrelated")},
				})
				require.NoError(w.t, err)
			},
		},
		{
			name: "the other record is removed too",
			arrange: func(w *referenceWorld) {
				w.commitImageRecord(testDID, referenceOtherRKeyID)
				w.removeRecord(referenceOtherRKeyID)
			},
		},
		{
			name: "a subject label row on the removed record",
			arrange: func(w *referenceWorld) {
				w.commitImageRecord(testDID, referenceOtherRKeyID)
				require.NoError(w.t, blobwithhold.AddSubjectLabelWithholds(w.ctx, w.database,
					testDID, referenceURI(testDID, referenceRemovedRKeyID), []string{w.cid}))
			},
		},
		{
			name: "an owner-scope label row of the owner",
			arrange: func(w *referenceWorld) {
				w.commitImageRecord(testDID, referenceOtherRKeyID)
				require.NoError(w.t, blobwithhold.AddOwnerLabelWithhold(w.ctx, w.database, testDID))
			},
		},
		{
			name: "a community-scope label row for the owner and image",
			arrange: func(w *referenceWorld) {
				w.commitImageRecord(testDID, referenceOtherRKeyID)
				require.NoError(w.t, blobwithhold.AddCommunityLabelWithholds(w.ctx, w.database,
					referenceCommunityDID, testDID, []string{w.cid}))
			},
		},
		{
			name: "an operator withhold of the image",
			arrange: func(w *referenceWorld) {
				w.commitImageRecord(testDID, referenceOtherRKeyID)
				operatorWithhold(w.t, w.database, w.cid)
			},
		},
		{
			name:    "only the removed record references the image",
			arrange: func(w *referenceWorld) {},
		},
		{
			name: "the other record's commit rolled back with its side effect",
			arrange: func(w *referenceWorld) {
				sideEffectFailed := stderrors.New("side effect refused")
				_, err := w.manager.ApplyOpsTx(w.ctx, testDID, []RecordOp{
					{Action: OpActionCreate, Collection: testCollection, RKey: testRKey(referenceOtherRKeyID), Record: w.imageRecord("rolled back")},
				}, func(context.Context, *sql.Tx, *CommitResult) error { return sideEffectFailed })
				require.ErrorIs(w.t, err, sideEffectFailed)
			},
		},
		{
			name:    "a record of another owner references the image",
			arrange: func(w *referenceWorld) { w.commitImageRecord(testOtherDID, referenceOtherRKeyID) },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newReferenceWorld(t)
			w.commitImageRecord(testDID, referenceRemovedRKeyID)
			w.storeBytes()
			w.removeRecord(referenceRemovedRKeyID)
			require.True(t, w.bytesStored(), "X's bytes are stored under U before the row's change")

			tc.arrange(w)

			if tc.wantServed {
				w.assertServed("getBlob serves the image another live record of the owner references")
			} else {
				w.assertNotFound("getBlob refuses the image")
			}
			assert.True(t, w.bytesStored(), "X's bytes stay stored under U")
		})
	}
}

// TestCommunityRemovalWithholdStoreFollowsLiveReferences.
//
// GIVEN U's record A references X and has a community-removal row for X, and
// no bytes of X are stored under U; WHEN a store of X under U runs THEN it
// stores the bytes only when the record about to be committed is not removed
// or another live, non-removed record of U already references X, and no
// label or operator row covers X. A refused store returns X's ref with an
// error satisfying errors.IsBlobWithheld.
func TestCommunityRemovalWithholdStoreFollowsLiveReferences(t *testing.T) {
	recordBlob := func(subjectRKeyID int) func(w *referenceWorld) (*atdata.Blob, error) {
		return func(w *referenceWorld) (*atdata.Blob, error) {
			return w.manager.PutRecordBlob(w.ctx, testDID, referenceURI(testDID, subjectRKeyID), referenceBlobMimeType, w.data)
		}
	}
	plainBlob := func(w *referenceWorld) (*atdata.Blob, error) {
		return w.manager.PutBlob(w.ctx, testDID, referenceBlobMimeType, w.data)
	}
	cases := []struct {
		name string
		// arrange runs after A is committed and A's removal row written.
		arrange    func(w *referenceWorld)
		store      func(w *referenceWorld) (*atdata.Blob, error)
		wantStored bool
		// commitAfterStore commits the pending record B after the store, so
		// the served check has a live reference to serve for.
		commitAfterStore bool
	}{
		{
			name:             "the record being committed is not removed",
			arrange:          func(w *referenceWorld) {},
			store:            recordBlob(referenceOtherRKeyID),
			wantStored:       true,
			commitAfterStore: true,
		},
		{
			name:    "the record being committed is the removed record",
			arrange: func(w *referenceWorld) {},
			store:   recordBlob(referenceRemovedRKeyID),
		},
		{
			name:    "a store for no record with no other reference",
			arrange: func(w *referenceWorld) {},
			store:   plainBlob,
		},
		{
			name:       "a store for no record while another live record references the image",
			arrange:    func(w *referenceWorld) { w.commitImageRecord(testDID, referenceOtherRKeyID) },
			store:      plainBlob,
			wantStored: true,
		},
		{
			name:       "a store for the removed record while another live record references the image",
			arrange:    func(w *referenceWorld) { w.commitImageRecord(testDID, referenceOtherRKeyID) },
			store:      recordBlob(referenceRemovedRKeyID),
			wantStored: true,
		},
		{
			name: "a subject label row on the removed record",
			arrange: func(w *referenceWorld) {
				require.NoError(w.t, blobwithhold.AddSubjectLabelWithholds(w.ctx, w.database,
					testDID, referenceURI(testDID, referenceRemovedRKeyID), []string{w.cid}))
			},
			store: recordBlob(referenceOtherRKeyID),
		},
		{
			name:    "an operator withhold of the image",
			arrange: func(w *referenceWorld) { operatorWithhold(w.t, w.database, w.cid) },
			store:   recordBlob(referenceOtherRKeyID),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newReferenceWorld(t)
			w.commitImageRecord(testDID, referenceRemovedRKeyID)
			w.removeRecord(referenceRemovedRKeyID)
			tc.arrange(w)
			require.False(t, w.bytesStored(), "no bytes of X are stored under U before the store")

			ref, err := tc.store(w)

			if tc.wantStored {
				require.NoError(t, err)
				assert.True(t, w.bytesStored(), "X's bytes are stored under U")
				if tc.commitAfterStore {
					w.commitImageRecord(testDID, referenceOtherRKeyID)
				}
				w.assertServed("getBlob serves the stored image")
			} else {
				assert.True(t, errors.IsBlobWithheld(err), "the store is refused as withheld: got %v", err)
				assert.False(t, w.bytesStored(), "no bytes of X are stored under U")
			}
			require.NotNil(t, ref, "the store returns X's ref")
			assert.Equal(t, w.cid, ref.Ref.String())
		})
	}
}

// TestIndexBlobRefsRebuildsTheReferenceIndex.
//
// GIVEN U's removed record A and live record B both reference X, X's bytes
// are stored, and U's reference index is emptied (records committed before
// the index existed); WHEN getBlob reads (U, X) THEN it refuses, and after
// IndexBlobRefs(U) it serves.
func TestIndexBlobRefsRebuildsTheReferenceIndex(t *testing.T) {
	w := newReferenceWorld(t)
	w.commitImageRecord(testDID, referenceRemovedRKeyID)
	w.commitImageRecord(testDID, referenceOtherRKeyID)
	w.storeBytes()
	w.removeRecord(referenceRemovedRKeyID)
	_, err := w.database.Exec(`DELETE FROM record_blob_refs WHERE did = $1`, testDID)
	require.NoError(t, err)

	w.assertNotFound("getBlob refuses while B's reference is not indexed")

	require.NoError(t, w.manager.IndexBlobRefs(w.ctx, testDID))

	w.assertServed("getBlob serves once B's reference is indexed")
	assert.True(t, w.bytesStored(), "X's bytes stay stored under U")
}

// TestIndexBlobRefsOfADIDWithNoRepo: indexing a DID that has no repo is a
// no-op success.
func TestIndexBlobRefsOfADIDWithNoRepo(t *testing.T) {
	w := newReferenceWorld(t)
	assert.NoError(t, w.manager.IndexBlobRefs(w.ctx, "did:plc:norepoindexed4kq2vz7xw"))
}
