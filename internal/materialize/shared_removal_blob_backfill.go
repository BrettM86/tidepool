package materialize

import (
	"context"
	"fmt"

	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// SharedRemovalBlobBackfillReport is what one shared-removal blob back-fill
// run did (or, in a dry run, would do).
type SharedRemovalBlobBackfillReport struct {
	DryRun bool `json:"dry_run"`
	// IndexedRepos counts the hosted repos whose blob reference index the run
	// rebuilt (a dry run rebuilds it too).
	IndexedRepos int `json:"indexed_repos"`
	// IndexFailed counts the hosted repos whose index the run could not
	// rebuild; each is logged and the run goes on.
	IndexFailed int `json:"index_failed"`
	// Affected counts the live posts that reference at least one blob with
	// no stored bytes that only other subjects' community-removal withholds
	// refuse.
	Affected int `json:"affected"`
	// Recovered counts affected posts whose missing bytes are all stored
	// after the run re-fetched their media.
	Recovered int `json:"recovered"`
	// Unrecovered counts affected posts with a missing blob the re-fetch did
	// not store (the image origin failed, or the image changed); they stay
	// candidates for a later run.
	Unrecovered int `json:"unrecovered"`
	// Gone counts affected posts whose object the origin answers deleted or
	// unavailable.
	Gone int `json:"gone"`
	// Failed counts affected posts the run could not process (including a
	// fetched object refused for its authority); each is logged and the run
	// goes on.
	Failed int `json:"failed"`
}

// sharedRemovalBlobPost is one affected post: its mapping and the CIDs its
// record references with no stored bytes.
type sharedRemovalBlobPost struct {
	mapping *store.APObjectMapping
	missing []string
}

// BackfillSharedRemovalBlobs stores the bytes of live posts' blobs that a
// community-removal withhold of another subject by the same author refused
// at fetch time, before such withholds followed live references. Run
// POST /admin/moderation/backfill-removal-withholds first, so every standing
// removal has its rows.
//
// It first rebuilds the blob reference index of every hosted repo
// (bookkeeping only: no record, blob or withhold changes, so a dry run does
// it too; each repo is rebuilt under its commit lock, so run it in a quiet
// window), then selects the live fediverse posts whose record references a
// CID with no stored bytes under its owner, covered by no withhold except
// other subjects' community-removal withholds, while the post itself is not
// removed. Not in a dry run, it re-fetches each affected post's object,
// refusing an answer whose id is not the post's or whose attributedTo is on
// another authority (requireSameAuthorityAuthor, as MaterializePost does),
// and rebuilds its media through the normal embed path, storing only the
// post's missing CIDs, for no pending record (the post's own committed
// references are already indexed); it never commits a record. A post counts as recovered when every missing CID then has stored
// bytes, and otherwise as unrecovered (it stays a candidate), so a follow-up
// dry run reports 0 or only posts reported unrecovered, gone or failed.
//
// Counted, logged and gone past: a repo whose index cannot be rebuilt
// (IndexFailed), a post that fails (Failed), is gone (Gone) or is not
// recovered (Unrecovered). The run stops and returns an error on a cancelled
// ctx, a failed repo listing, gap read or mapping read, or a byte-store
// outage.
func (m *Materializer) BackfillSharedRemovalBlobs(ctx context.Context, dryRun bool) (*SharedRemovalBlobBackfillReport, error) {
	report := &SharedRemovalBlobBackfillReport{DryRun: dryRun}
	dids, err := m.repos.ListDIDs(ctx)
	if err != nil {
		return nil, fmt.Errorf("materialize: shared removal blob back-fill: list repos: %w", err)
	}
	for _, did := range dids {
		if err := m.repos.IndexBlobRefs(ctx, did); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			m.logger.ErrorContext(ctx, "shared removal blob back-fill: index blob refs failed",
				"did", did, "error", err)
			report.IndexFailed++
			continue
		}
		report.IndexedRepos++
	}
	posts, err := m.sharedRemovalBlobPosts(ctx)
	if err != nil {
		return nil, err
	}
	report.Affected = len(posts)
	if dryRun {
		return report, nil
	}
	for _, post := range posts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		recovered, gone, err := m.backfillSharedRemovalBlobPost(ctx, post)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if errors.IsBlobStoreUnavailable(err) {
			return nil, fmt.Errorf("materialize: shared removal blob back-fill: %w", err)
		}
		switch {
		case err != nil:
			m.logger.ErrorContext(ctx, "shared removal blob back-fill: post failed",
				"at_uri", post.mapping.ATURI, "ap_id", post.mapping.APID, "error", err)
			report.Failed++
		case gone:
			report.Gone++
		case recovered:
			report.Recovered++
		default:
			m.logger.WarnContext(ctx, "shared removal blob back-fill: post unrecovered",
				"at_uri", post.mapping.ATURI, "ap_id", post.mapping.APID, "missing", post.missing)
			report.Unrecovered++
		}
	}
	return report, nil
}

// sharedRemovalBlobPosts groups the reference gaps by record and keeps the
// records that are live fediverse posts.
func (m *Materializer) sharedRemovalBlobPosts(ctx context.Context) ([]sharedRemovalBlobPost, error) {
	gaps, err := m.repos.SharedRemovalBlobGaps(ctx)
	if err != nil {
		return nil, fmt.Errorf("materialize: shared removal blob back-fill: %w", err)
	}
	var posts []sharedRemovalBlobPost
	index := map[string]int{}
	skipped := map[string]bool{}
	for _, gap := range gaps {
		atURI := "at://" + gap.DID + "/" + gap.Path
		if skipped[atURI] {
			continue
		}
		if i, ok := index[atURI]; ok {
			posts[i].missing = append(posts[i].missing, gap.CID)
			continue
		}
		mapping, err := m.objects.GetByATURI(ctx, atURI)
		if errors.IsNotFound(err) {
			skipped[atURI] = true
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("materialize: shared removal blob back-fill: mapping of %s: %w", atURI, err)
		}
		if !isSharedRemovalBlobPost(mapping) {
			skipped[atURI] = true
			continue
		}
		index[atURI] = len(posts)
		posts = append(posts, sharedRemovalBlobPost{mapping: mapping, missing: []string{gap.CID}})
	}
	return posts, nil
}

// isSharedRemovalBlobPost reports whether mapping is a live fediverse post.
func isSharedRemovalBlobPost(mapping *store.APObjectMapping) bool {
	return !mapping.IsDeleted() && mapping.Origin == store.OriginFediverse &&
		(mapping.Collection == CollectionPost || mapping.Collection == CollectionPostV2)
}

// backfillSharedRemovalBlobPost re-fetches post's object and rebuilds its
// media into the record's repo, storing only the post's missing CIDs, without
// committing a record. gone reports an object the origin answers deleted or
// unavailable; recovered, that every missing CID now has stored bytes. A
// byte-store outage returns an error satisfying
// errors.IsBlobStoreUnavailable.
func (m *Materializer) backfillSharedRemovalBlobPost(ctx context.Context, post sharedRemovalBlobPost) (recovered, gone bool, err error) {
	mapping := post.mapping
	page, err := m.fetcher.FetchObject(ctx, mapping.APID)
	if errors.IsTombstoned(err) || errors.IsNotFound(err) {
		return false, true, nil
	}
	if err != nil {
		return false, false, fmt.Errorf("materialize: fetch %s: %w", mapping.APID, err)
	}
	if page.ID != mapping.APID {
		return false, false, fmt.Errorf("materialize: fetch %s answered object %s", mapping.APID, page.ID)
	}
	authorRef := page.AttributedTo.First()
	if authorRef == nil || authorRef.ID == "" {
		return false, false, fmt.Errorf("materialize: fetch %s answered an object with no attributedTo author", mapping.APID)
	}
	if err := requireSameAuthorityAuthor(page, authorRef); err != nil {
		return false, false, err
	}
	onlyCIDs := make(map[string]struct{}, len(post.missing))
	for _, c := range post.missing {
		onlyCIDs[c] = struct{}{}
	}
	if _, _, _, err := m.buildPostEmbed(ctx, page, mediaTarget{did: mapping.DID, onlyCIDs: onlyCIDs}, heldGallery{}, nil); err != nil {
		return false, false, fmt.Errorf("materialize: rebuild media of %s: %w", mapping.ATURI, err)
	}
	recovered, err = m.blobsStored(ctx, mapping.DID, post.missing)
	return recovered, false, err
}

// blobsStored reports whether every one of cids has stored bytes under did.
func (m *Materializer) blobsStored(ctx context.Context, did string, cids []string) (bool, error) {
	for _, c := range cids {
		stored, err := m.repos.BlobStored(ctx, did, c)
		if err != nil || !stored {
			return false, err
		}
	}
	return true, nil
}
