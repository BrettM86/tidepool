package hostedcommunities

import (
	"bytes"
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	atrepo "github.com/bluesky-social/indigo/atproto/repo"
	"github.com/bluesky-social/indigo/atproto/repo/mst"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/ipld/go-car"
)

// errDeletionNotConfirmed is confirmDeletionAtPDS's answer when the PDS
// answered, but not that the community is deleted.
var errDeletionNotConfirmed = stderrors.New("hostedcommunities: the PDS does not confirm the community's deletion")

// xrpcRepoNotFound is the XRPC error name a PDS answers to
// com.atproto.sync.getRepoStatus and sync.getRecord for a repo it does not
// hold.
const xrpcRepoNotFound = "RepoNotFound"

// repoStatusDeleted is getRepoStatus's status of a deleted account's repo.
const repoStatusDeleted = "deleted"

// confirmDeletionAtPDS asks did's own PDS whether its community is deleted,
// returning nil only when the repo says so:
//
//   - com.atproto.sync.getRepoStatus answers 400 RepoNotFound (the account
//     and its repo are gone), or 200 for did with active false and status
//     deleted; or
//   - getRepoStatus answers did active, and com.atproto.sync.getRecord of the
//     profile self record answers a proof CAR that verifies (every block
//     hashes to its CID, the root is a commit of did's repo, the MST path is
//     well formed) and shows the record's key absent from the commit's tree.
//
// The proof, not com.atproto.repo.getRecord, decides, because the reference
// PDS answers repo.getRecord RecordNotFound for a record taken down
// (com.atproto.admin.updateSubjectStatus on its strongRef) that is still in
// the repo, while sync.getRecord proves the repo's content whatever the
// record's takedown. A takedown is moderation, not a deletion. The commit's
// signature is not checked: the verdict trusts the PDS the DID document
// names, which can answer RepoNotFound anyway.
//
// Any other answer is an error, retried: getRepoStatus taken down,
// suspended or deactivated (the reference PDS never answers suspended or
// deleted, which relays report), a proof that includes the record or does
// not verify, any non-200 other than getRepoStatus's RepoNotFound, a
// timeout, an unresolvable DID, no resolver, or a redirect to another host
// or scheme. A confirmed deletion is logged with the answer that confirmed
// it.
func (r *Reconciler) confirmDeletionAtPDS(ctx context.Context, did string) error {
	if r.pds == nil {
		return fmt.Errorf("hostedcommunities: no PDS resolver to confirm the deletion of %s", did)
	}
	base, err := r.pdsBase(ctx, did)
	if err != nil {
		return err
	}
	client := pdsVerdictClient(r.httpClient, base)
	confirmed, err := r.repoDeletionAtPDS(ctx, client, base, did)
	if err != nil {
		return err
	}
	r.logger.Info("hosted community deletion confirmed by its PDS",
		"community_did", did, "pds", base, "confirmed_by", confirmed)
	return nil
}

// repoDeletionAtPDS is confirmDeletionAtPDS's reads at base through client.
// confirmed names the answer that confirmed the deletion.
func (r *Reconciler) repoDeletionAtPDS(ctx context.Context, client *http.Client, base, did string) (confirmed string, err error) {
	body, err := r.fetchXRPC(ctx, client, base, "com.atproto.sync.getRepoStatus", url.Values{"did": {did}}, "application/json")
	var repoStatusErr *statusError
	switch {
	case stderrors.As(err, &repoStatusErr) && repoStatusErr.status == http.StatusBadRequest && repoStatusErr.errorName == xrpcRepoNotFound:
		return "repo_not_found", nil
	case err != nil:
		return "", fmt.Errorf("read the repo status of %s: %w", did, err)
	}
	var repo struct {
		DID    string `json:"did"`
		Active *bool  `json:"active"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(body, &repo); err != nil {
		return "", fmt.Errorf("read the repo status of %s: %w", did, err)
	}
	switch {
	case repo.DID != did || repo.Active == nil:
		return "", fmt.Errorf("read the repo status of %s: the answer names did %q, active set %t", did, repo.DID, repo.Active != nil)
	case !*repo.Active && repo.Status == repoStatusDeleted:
		return "repo_status_deleted", nil
	case !*repo.Active:
		return "", fmt.Errorf("%w: the repo of %s is inactive with status %q", errDeletionNotConfirmed, did, repo.Status)
	}

	proof, err := r.fetchXRPC(ctx, client, base, "com.atproto.sync.getRecord",
		url.Values{"did": {did}, "collection": {profileCollection}, "rkey": {profileRecordKey}}, "application/vnd.ipld.car")
	if err != nil {
		return "", fmt.Errorf("read the profile record proof of %s: %w", did, err)
	}
	held, err := proofHoldsKey(ctx, proof, did, profileCollection+"/"+profileRecordKey)
	if err != nil {
		return "", fmt.Errorf("verify the profile record proof of %s: %w", did, err)
	}
	if held {
		return "", fmt.Errorf("%w: the repo of %s still holds its profile record", errDeletionNotConfirmed, did)
	}
	return "profile_absent_from_repo", nil
}

// proofHoldsKey verifies a com.atproto.sync.getRecord proof CAR of did's
// repo and reports whether the commit's MST holds key. Every block must hash
// to its CID, the root must be a well-formed commit of did, and the MST
// nodes on the path to key must be present and well formed; a proof that
// cannot show key's presence or absence is an error.
func proofHoldsKey(ctx context.Context, proof []byte, did, key string) (bool, error) {
	reader, err := car.NewCarReader(bytes.NewReader(proof))
	if err != nil {
		return false, fmt.Errorf("read CAR: %w", err)
	}
	if reader.Header.Version != 1 || len(reader.Header.Roots) != 1 {
		return false, fmt.Errorf("CAR is version %d with %d roots, not version 1 with one", reader.Header.Version, len(reader.Header.Roots))
	}
	proofBlocks := atrepo.NewTinyBlockstore()
	for {
		block, err := reader.Next()
		if stderrors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			// The reader refuses a block that does not hash to its CID.
			return false, fmt.Errorf("read CAR block: %w", err)
		}
		if err := proofBlocks.Put(ctx, block); err != nil {
			return false, err
		}
	}
	commitBlock, err := proofBlocks.Get(ctx, reader.Header.Roots[0])
	if err != nil {
		return false, fmt.Errorf("the CAR holds no commit block: %w", err)
	}
	var commit atrepo.Commit
	if err := commit.UnmarshalCBOR(bytes.NewReader(commitBlock.RawData())); err != nil {
		return false, fmt.Errorf("decode commit: %w", err)
	}
	if err := commit.VerifyStructure(); err != nil {
		return false, fmt.Errorf("commit: %w", err)
	}
	if commit.DID != did {
		return false, fmt.Errorf("the commit is of repo %s, not %s", commit.DID, did)
	}
	tree, err := mst.LoadTreeFromStore(ctx, &onceBlockSource{blocks: proofBlocks, loaded: map[string]bool{}}, commit.Data)
	if err != nil {
		return false, fmt.Errorf("load MST: %w", err)
	}
	value, err := tree.Get([]byte(key))
	if err != nil {
		return false, fmt.Errorf("look up %s in the MST: %w", key, err)
	}
	return value != nil, nil
}

// onceBlockSource hands each proof block to the MST loader at most once. The
// loader (indigo's loadNodeFromStore) follows every child reference with no
// visited set, so a few KB of nodes that repeat a child CID would expand
// exponentially. A well-formed MST never references a node twice, so a
// second load of a block is an error (not a not-found, which the loader
// takes for a partial tree), as is a cancelled ctx. Loads of blocks the CAR
// lacks stay not-found: a proof holds only the path's nodes.
type onceBlockSource struct {
	blocks *atrepo.TinyBlockstore
	loaded map[string]bool
}

func (s *onceBlockSource) Get(ctx context.Context, c cid.Cid) (blocks.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	block, err := s.blocks.Get(ctx, c)
	if err != nil {
		return nil, err
	}
	if s.loaded[c.KeyString()] {
		return nil, fmt.Errorf("the proof references MST node %s more than once", c)
	}
	s.loaded[c.KeyString()] = true
	return block, nil
}

// pdsVerdictClient is a copy of client that follows a redirect only on
// base's host and scheme: a deletion verdict may come only from the PDS the
// DID document names (as consume's readRepoStatus refuses for account
// status).
func pdsVerdictClient(client *http.Client, base string) *http.Client {
	verdict := *client
	origin, err := url.Parse(base)
	verdict.CheckRedirect = func(hop *http.Request, via []*http.Request) error {
		if err != nil || hop.URL.Scheme != origin.Scheme || !strings.EqualFold(hop.URL.Host, origin.Host) {
			return fmt.Errorf("refusing redirect to %s: a deletion verdict may come only from the PDS the DID document names, over the same scheme",
				hop.URL.Redacted())
		}
		if client.CheckRedirect != nil {
			return client.CheckRedirect(hop, via)
		}
		if len(via) >= 10 {
			return stderrors.New("stopped after 10 redirects")
		}
		return nil
	}
	return &verdict
}
