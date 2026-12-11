package hostedcommunities_test

import (
	"bytes"
	"context"
	"fmt"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	atrepo "github.com/bluesky-social/indigo/atproto/repo"
	"github.com/bluesky-social/indigo/atproto/repo/mst"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/ipfs/go-cid"
	"github.com/ipld/go-car"
	carutil "github.com/ipld/go-car/util"
	"github.com/multiformats/go-multihash"
)

// proofFault corrupts the proof CAR the fake PDS answers to
// com.atproto.sync.getRecord.
type proofFault int

const (
	proofIntact proofFault = iota
	// proofTampered answers a repo that holds the profile with the path of
	// a tree that does not: the forged root node's bytes travel under the
	// real root's CID (the commit's data), so that block does not hash to
	// the CID that names it.
	proofTampered
	// proofMissingNode leaves out the last MST node on the path to the key,
	// so the proof cannot show where the key would be.
	proofMissingNode
	// proofOtherDID signs the commit for another repo's DID.
	proofOtherDID
	// proofRepeatedChild answers a hash-valid CAR of proofRepeatedLayers
	// MST nodes, each pointing its left and right subtrees at the node
	// below it: a loader that expands every child reference does 2^layers
	// work on a few KB.
	proofRepeatedChild
)

// proofRepeatedLayers is how many nodes the proofRepeatedChild CAR chains.
const proofRepeatedLayers = 40

// proofFillerRecords is how many other records the fake repo holds beside
// the profile, so its MST has more than one level.
const proofFillerRecords = 64

// profileProofCAR builds a com.atproto.sync.getRecord answer the way the
// reference PDS does (packages/repo/src/sync/provider.ts getRecords): a
// CARv1 rooted at a signed commit of did's repo, holding the commit, the MST
// nodes on the path toward the profile self record's key and, when the repo
// holds the record (hasProfile), the record block. The repo also holds
// proofFillerRecords moderator records. Without the record the path is a
// proof of its absence.
func profileProofCAR(key *atcrypto.PrivateKeyK256, did string, hasProfile bool, fault proofFault) ([]byte, error) {
	recordBytes, err := atdata.MarshalCBOR(map[string]any{"$type": collectionProfile, "name": "proof"})
	if err != nil {
		return nil, err
	}
	recordCID, err := cid.NewPrefixV1(cid.DagCBOR, multihash.SHA2_256).Sum(recordBytes)
	if err != nil {
		return nil, err
	}
	root, path, err := proofPath(recordCID, hasProfile)
	if err != nil {
		return nil, err
	}
	switch fault {
	case proofRepeatedChild:
		root, path, err = repeatedChildPath(recordCID)
		if err != nil {
			return nil, err
		}
	case proofMissingNode:
		path = path[:len(path)-1]
	case proofTampered:
		_, path, err = proofPath(recordCID, !hasProfile)
		if err != nil {
			return nil, err
		}
		path[0].cid = root
	}

	commitDID := did
	if fault == proofOtherDID {
		commitDID = "did:plc:someoneelsesrepo"
	}
	commit := atrepo.Commit{
		DID:     commitDID,
		Version: atrepo.ATPROTO_REPO_VERSION,
		Data:    root,
		Rev:     syntax.NewTIDNow(0).String(),
	}
	if err := commit.Sign(key); err != nil {
		return nil, err
	}
	var commitBytes bytes.Buffer
	if err := commit.MarshalCBOR(&commitBytes); err != nil {
		return nil, err
	}
	commitCID, err := cid.NewPrefixV1(cid.DagCBOR, multihash.SHA2_256).Sum(commitBytes.Bytes())
	if err != nil {
		return nil, err
	}

	var out bytes.Buffer
	if err := car.WriteHeader(&car.CarHeader{Roots: []cid.Cid{commitCID}, Version: 1}, &out); err != nil {
		return nil, err
	}
	blocks := append([]proofBlock{{cid: commitCID, data: commitBytes.Bytes()}}, path...)
	if hasProfile && fault != proofTampered {
		blocks = append(blocks, proofBlock{cid: recordCID, data: recordBytes})
	}
	for _, b := range blocks {
		if err := carutil.LdWrite(&out, b.cid.Bytes(), b.data); err != nil {
			return nil, err
		}
	}
	return out.Bytes(), nil
}

// proofBlock is one block of a proof CAR.
type proofBlock struct {
	cid  cid.Cid
	data []byte
}

// proofPath builds the fake repo's MST (proofFillerRecords moderator
// records, and the profile self record when hasProfile, every value
// recordCID) and returns its root CID and the node blocks on the path from
// the root toward the profile key.
func proofPath(recordCID cid.Cid, hasProfile bool) (cid.Cid, []proofBlock, error) {
	tree := mst.NewEmptyTree()
	for i := range proofFillerRecords {
		if _, err := tree.Insert([]byte(fmt.Sprintf("social.coves.community.moderator/m%03d", i)), recordCID); err != nil {
			return cid.Undef, nil, err
		}
	}
	profileKey := []byte(collectionProfile + "/self")
	if hasProfile {
		if _, err := tree.Insert(profileKey, recordCID); err != nil {
			return cid.Undef, nil, err
		}
	}
	// No blockstore: this only computes every node's CID.
	root, err := tree.WriteDiffBlocks(context.Background(), nil)
	if err != nil {
		return cid.Undef, nil, err
	}
	var path []proofBlock
	for node := tree.Root; node != nil; node = childToward(node, profileKey) {
		nodeData := node.NodeData()
		data, nodeCID, err := nodeData.Bytes()
		if err != nil {
			return cid.Undef, nil, err
		}
		path = append(path, proofBlock{cid: *nodeCID, data: data})
	}
	return *root, path, nil
}

// repeatedChildPath builds proofRepeatedLayers MST node blocks, the first
// (the root) on top, each of whose left and right subtrees is the next.
func repeatedChildPath(recordCID cid.Cid) (cid.Cid, []proofBlock, error) {
	var path []proofBlock
	var below *cid.Cid
	for i := range proofRepeatedLayers {
		node := mst.NodeData{
			Left: below,
			Entries: []mst.EntryData{{
				KeySuffix: []byte(fmt.Sprintf("social.coves.community.moderator/r%03d", i)),
				Value:     recordCID,
				Right:     below,
			}},
		}
		data, nodeCID, err := node.Bytes()
		if err != nil {
			return cid.Undef, nil, err
		}
		path = append([]proofBlock{{cid: *nodeCID, data: data}}, path...)
		below = nodeCID
	}
	return *below, path, nil
}

// childToward is the child of node whose subtree would hold key, or nil
// when key sits at node's height or no child covers it (cidsForPath in the
// reference PDS's MST).
func childToward(node *mst.Node, key []byte) *mst.Node {
	if mst.HeightForKey(key) >= node.Height {
		return nil
	}
	var previous *mst.NodeEntry
	for i := range node.Entries {
		entry := &node.Entries[i]
		if entry.IsValue() && bytes.Compare(entry.Key, key) > 0 {
			break
		}
		previous = entry
	}
	if previous == nil || !previous.IsChild() {
		return nil
	}
	return previous.Child
}
