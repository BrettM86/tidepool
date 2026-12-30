package materialize

import (
	"context"
	"database/sql"
	"fmt"
	"slices"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/ipfs/go-cid"

	"tidepool/internal/ap"
	"tidepool/internal/blobwithhold"
	"tidepool/internal/errors"
	"tidepool/internal/labels"
	"tidepool/internal/repo"
	"tidepool/internal/store"
)

// HandleUpdate re-materializes the object carried by an AP Update activity.
// Deterministic rkeys make this a re-put under the same record key: posts
// and comments flow through the same paths as creation (an Update for a
// never-seen object simply materializes it), and actor/community updates
// force a profile refresh regardless of the TTL.
//
// communityIRI is the AP Group that delivered the update. It binds a Page,
// Article or Note exactly as MaterializePost and MaterializeComment do (empty
// is a validation error there), and is ignored for a Person or Group profile
// refresh, which is not community content.
func (m *Materializer) HandleUpdate(ctx context.Context, obj *ap.Object, communityIRI string) (*Result, error) {
	if obj == nil || obj.ID == "" {
		return nil, errors.NewValidationError("object", "must carry an AP object id")
	}
	switch obj.Type {
	case ap.TypePerson, ap.TypeService:
		if _, err := m.RefreshActor(ctx, obj); err != nil {
			return nil, err
		}
		return m.resultForMapping(ctx, obj.ID)
	case ap.TypeGroup:
		if _, err := m.RefreshCommunity(ctx, obj); err != nil {
			return nil, err
		}
		return m.resultForMapping(ctx, obj.ID)
	case ap.TypePage, ap.TypeArticle:
		return m.MaterializePost(ctx, obj, communityIRI)
	case ap.TypeNote:
		return m.MaterializeComment(ctx, obj, communityIRI)
	default:
		return nil, skip(obj.ID, "unsupported Update object type "+obj.Type)
	}
}

// HandleDelete processes an AP Delete (or Tombstone) whose target has NOT
// been classified yet: a known actor id triggers the full Delete(Actor)
// scrub, everything else routes to HandleDeleteRecord. The actor lookup is a
// fresh read, so a caller that already decided the target is content must
// call HandleDeleteRecord directly rather than come through here — see the
// TOCTOU that entry point closes.
func (m *Materializer) HandleDelete(ctx context.Context, apID string) error {
	if apID == "" {
		return errors.NewValidationError("ap_id", "must not be empty")
	}

	// Actor deletion first: actors also have a profile mapping row, and a
	// Delete(Actor) must scrub everything, not just the profile record.
	if _, err := m.actors.GetByAPActorID(ctx, apID); err == nil {
		return m.DeleteActor(ctx, apID)
	} else if !errors.IsNotFound(err) {
		return fmt.Errorf("materialize: look up actor for delete %s: %w", apID, err)
	}
	return m.HandleDeleteRecord(ctx, apID)
}

// HandleDeleteRecord is the CONTENT-only delete: one record removed, its
// mapping soft-deleted, and never — under any interleaving — the terminal
// Delete(Actor) scrub. That is the point of it existing separately.
// Authorization decides actor-vs-content against the state it can see
// (ingest.authorizeDelete: an announced delete may only ever reach content),
// and an actor mid-mint has NEITHER a bridged_actors row nor a mapping at
// that moment but an actor row moments later; re-deriving the branch here
// from a fresh read would hand that window's actor a terminal scrub off an
// unrelated community's announced delete. Actor/community PROFILE mappings
// are refused for the same reason — a profile record belongs to the actor
// paths. Unknown ids are a logged no-op; idempotent throughout.
func (m *Materializer) HandleDeleteRecord(ctx context.Context, apID string) error {
	if apID == "" {
		return errors.NewValidationError("ap_id", "must not be empty")
	}
	mapping, err := m.objects.GetByAPID(ctx, apID)
	if errors.IsNotFound(err) {
		// Nothing bridged under this id. Usually a delete for content we
		// never materialized (skipped/opted-out); but it can also be a Delete
		// racing the crash window between PutRecord and PutMapping (the record
		// is on the firehose with no mapping yet). Warn, not Debug, so that
		// rarer case is observable — re-delivery of the original Create heals
		// the mapping and a subsequent Delete then finds it.
		m.logger.Warn("delete for unmapped object; nothing to delete", "ap_id", apID)
		return nil
	}
	if err != nil {
		return fmt.Errorf("materialize: look up mapping for delete %s: %w", apID, err)
	}
	if mapping.Collection == CollectionActorProfile || mapping.Collection == CollectionCommunityProfile {
		m.logger.Warn("content delete targets an actor profile; refused",
			"ap_id", apID, "at_uri", mapping.ATURI)
		return nil
	}
	return m.deleteMapping(ctx, mapping)
}

// HandleAuthorDeleteRecord is HandleDeleteRecord for a delete the caller has
// classified as the author's own (ingest's deleteIsByAuthor on a summary-less
// announced Delete). For a postv2 or a comment the record delete's own commit
// also deletes the bytes of every blob the subject used that no other record
// in the same repo still references (see deleteAuthorRecord). No bytes are
// kept for a later restore; an author's undelete re-materializes the record
// from the origin. While a community removal of the subject stands, however,
// the delete keeps every byte and every community-removal row, so an uploader
// cannot wipe a removed image before an operator withholds it. Absent a standing
// removal, a standing Coves
// `!takedown` label keeps them the same way, and marks the subject's label
// rows author-deleted so a later negation keeps them while the record is gone;
// an undelete's commit clears the marks (see label_withholds.go).
// Every other delete keeps the bytes.
func (m *Materializer) HandleAuthorDeleteRecord(ctx context.Context, apID string) error {
	if apID == "" {
		return errors.NewValidationError("ap_id", "must not be empty")
	}
	mapping, err := m.objects.GetByAPID(ctx, apID)
	if errors.IsNotFound(err) {
		return m.HandleDeleteRecord(ctx, apID)
	}
	if err != nil {
		return fmt.Errorf("materialize: look up mapping for delete %s: %w", apID, err)
	}
	if mapping.Collection != CollectionPostV2 && mapping.Collection != CollectionComment {
		return m.HandleDeleteRecord(ctx, apID)
	}
	return m.deleteMappingWith(ctx, mapping, func(ctx context.Context) error {
		return m.deleteAuthorRecord(ctx, mapping, nil)
	})
}

// deleteAuthorRecord deletes the subject's record and, as the side effect of
// that same commit, the bytes of the blobs the subject used that no record
// left in its repo references: every CID the deleted record referenced. A CID
// another record references, or an operator withhold holds, keeps its bytes,
// and so does a CID an active subject- or community-scope row of the owner
// still claims (blobwithhold.KeepsOwnerBytesTx): for example the kept label
// row of another record of the author that shared the image and was deleted
// under a `!takedown` first.
//
// A removed or labeled subject keeps everything: when
// its community's removal record stands, or a Coves `!takedown` label stands
// for its at-uri, read in the commit's transaction, the commit deletes no
// bytes and lifts no withhold row, so an uploader cannot wipe the bridge's
// copy of a moderated image before an operator withholds it. Under a label
// with no standing removal (a standing removal returns before the label is
// read) the commit adds any label row the deleted record's CIDs lack and
// gives every active label row of the subject the
// label-takedown-author-deleted code; a later negation lifts every label row
// of the absent subject except those, so they keep the bytes refused until an
// operator's delete-bytes action removes them or the author's undelete
// re-materializes the record, whose commit lifts the marked rows when no label
// stands and gives them the label-takedown code while one stands (see
// label_withholds.go). A
// record with no blob left (an edit dropped its image while the label stood)
// still has its earlier label rows marked. Under a removal the rows,
// written with the removal, keep the CIDs refused for the owner while no
// other live record of the owner that is not itself removed references them
// (blobwithhold.Covers), add-only as removal_withholds.go documents; the
// commit adds any row the deleted record's CIDs lack (a removal written
// before removals withheld blobs), since the back-fill cannot once the record
// is gone. A later moderator restore finds no subject record to re-accept
// (the origin answers a tombstone), so the removal record and its rows stay
// and getBlob keeps refusing; the bytes stay stored until an operator's
// delete-bytes action removes them. A subject whose community cannot be determined (CommunityDIDOf
// answers "") has no removal to find, and its bytes go unless a label stands.
// A standing `!takedown` on the record's community keeps the bytes too (see
// keepCommunityLabelWithholdsOnAuthorDelete): its community rows of the owner
// for the CIDs no remaining record of the owner references, including CIDs
// only an earlier version of the record referenced, are marked author-deleted,
// so the community's negation keeps them refused while the record is gone.
// This runs first, whether or not a removal or a record label also stands:
// those sources keep only the deleted version's CIDs, so without it the
// negation would serve an earlier version's image.
//
// The references are read inside the commit, under the global commit lock,
// against the tree after the delete, so a record committed to the repo before
// this commit keeps the bytes it references. A failure anywhere rolls the
// record and the bytes back together, and a retry converges: while the
// mapping is live it runs again, and once the record is gone its delete is
// inert and names no CID. The
// record is read before the commit and pinned with ExpectPrevCID, so an edit
// landing in between fails the commit (retryable) rather than leaving the
// edit's CIDs unconsidered.
//
// The removal check runs only when the record references a blob, and the
// repo walk only when the subject is neither removed nor labeled, or when its
// community's label stands, so a delete of a record with no blobs reads the
// author's tree only under a community label, and at most once per delete;
// both label checks run on every delete, for the rows an earlier version of
// the record left.
//
// Not closed: every store of a subject CID that finishes before this
// commit loses its bytes, whether it inserted them or found them already
// stored (DeleteBlobTx takes the blob store lock that PutBlob holds through
// its withhold check and insert, so a store in flight finishes first). That
// is harmless for the deleted subject. For another record of the same author
// that references the CID and commits after this one, for example a Lemmy
// cross-post of the same image, the bytes are gone: nothing logs it, and
// getBlob answers not-found for that record until it is materialized again.
//
// then, when not nil, runs first in the commit's transaction; its error rolls
// the delete back.
func (m *Materializer) deleteAuthorRecord(ctx context.Context, mapping *store.APObjectMapping, then repo.TxSideEffect) error {
	record, recordCID, err := m.repos.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
	if err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("materialize: read record %s before delete: %w", mapping.ATURI, err)
	}
	communityDID, err := CommunityDIDOf(ctx, m.repos, mapping)
	if err != nil {
		return fmt.Errorf("materialize: community of %s before delete: %w", mapping.ATURI, err)
	}
	var subjectCIDs []string
	for _, blob := range atdata.ExtractBlobs(record) {
		if blobCID := cid.Cid(blob.Ref).String(); !slices.Contains(subjectCIDs, blobCID) {
			subjectCIDs = append(subjectCIDs, blobCID)
		}
	}
	_, err = m.repos.ApplyOpsTx(ctx, mapping.DID, []repo.RecordOp{{
		Action:        repo.OpActionDelete,
		Collection:    mapping.Collection,
		RKey:          mapping.RKey,
		ExpectPrevCID: &recordCID,
	}}, func(ctx context.Context, tx *sql.Tx, res *repo.CommitResult) error {
		if then != nil {
			if err := then(ctx, tx, res); err != nil {
				return err
			}
		}
		communityLabeled, err := m.keepCommunityLabelWithholdsOnAuthorDelete(ctx, tx, mapping.DID, communityDID, subjectCIDs)
		if err != nil {
			return err
		}
		if len(subjectCIDs) == 0 {
			_, err := keepLabelWithholdsOnAuthorDelete(ctx, tx, mapping, nil)
			return err
		}
		code, removed, err := m.standingRemovalCode(ctx, tx, mapping.Collection, mapping.ATURI, communityDID)
		if err != nil {
			return err
		}
		if removed {
			// A removal written before removals withheld blobs has no rows,
			// and the back-fill cannot write them once the record is gone.
			if err := blobwithhold.AddSubjectRemovalWithholds(ctx, tx, mapping.DID, mapping.ATURI, code, subjectCIDs); err != nil {
				return fmt.Errorf("materialize: withhold removed %s on delete: %w", mapping.ATURI, err)
			}
			return nil
		}
		labeled, err := keepLabelWithholdsOnAuthorDelete(ctx, tx, mapping, subjectCIDs)
		if err != nil || labeled || communityLabeled {
			return err
		}
		references, err := m.blobReferencesTx(ctx, tx, mapping.DID)
		if err != nil {
			return err
		}
		for _, blobCID := range subjectCIDs {
			if len(references.byBlob[blobCID]) > 0 {
				continue
			}
			kept, err := blobwithhold.KeepsOwnerBytesTx(ctx, tx, mapping.DID, blobCID)
			if err != nil {
				return fmt.Errorf("materialize: withholds of blob %s under %s on delete: %w", blobCID, mapping.DID, err)
			}
			if kept {
				continue
			}
			if _, err := m.repos.DeleteBlobTx(ctx, tx, mapping.DID, blobCID); err != nil {
				return fmt.Errorf("materialize: delete blob %s under %s: %w", blobCID, mapping.DID, err)
			}
		}
		return nil
	})
	return err
}

// keepLabelWithholdsOnAuthorDelete is the label half of deleteAuthorRecord's
// commit: while a `!takedown` stands for the subject, read in tx, it adds a
// label row for each of subjectCIDs that has none and gives every active
// label row of the subject the author-deleted code, so a later negation keeps
// them while the record is gone. labeled reports whether the label stands.
func keepLabelWithholdsOnAuthorDelete(ctx context.Context, tx *sql.Tx, mapping *store.APObjectMapping, subjectCIDs []string) (labeled bool, err error) {
	labeled, err = labels.StandingTx(ctx, tx, mapping.ATURI, LabelTakedown)
	if err != nil {
		return false, fmt.Errorf("materialize: label state of %s on delete: %w", mapping.ATURI, err)
	}
	if !labeled {
		return false, nil
	}
	if err := blobwithhold.AddSubjectLabelWithholds(ctx, tx, mapping.DID, mapping.ATURI, subjectCIDs); err != nil {
		return false, fmt.Errorf("materialize: withhold labeled %s on delete: %w", mapping.ATURI, err)
	}
	if err := blobwithhold.MarkSubjectLabelWithholdsAuthorDeleted(ctx, tx, mapping.ATURI); err != nil {
		return false, fmt.Errorf("materialize: keep label withholds of %s on delete: %w", mapping.ATURI, err)
	}
	return true, nil
}

// keepCommunityLabelWithholdsOnAuthorDelete is the community label half of
// deleteAuthorRecord's commit: while a `!takedown` stands for communityDID,
// the community of the deleted record (empty for none), read in tx, the
// delete keeps every byte of subjectCIDs (a community `!takedown` is a Coves
// takedown). It adds the community row of each CID for ownerDID that has none
// and marks author-deleted every active community row of the owner whose CID
// no remaining record of the owner references (read in tx, after the delete),
// whether or not the deleted record still referenced it: an edit committed
// while the label stood can have dropped or replaced an image the label's
// scan withheld, and its bytes stay stored. So the community's negation keeps
// refusing the kept bytes while serving the CIDs a live record still uses.
// labeled reports whether the community's label stands.
func (m *Materializer) keepCommunityLabelWithholdsOnAuthorDelete(ctx context.Context, tx *sql.Tx, ownerDID, communityDID string, subjectCIDs []string) (labeled bool, err error) {
	if communityDID == "" {
		return false, nil
	}
	labeled, err = labels.StandingTx(ctx, tx, communityDID, LabelTakedown)
	if err != nil {
		return false, fmt.Errorf("materialize: label state of community %s on delete: %w", communityDID, err)
	}
	if !labeled {
		return false, nil
	}
	if err := blobwithhold.AddCommunityLabelWithholds(ctx, tx, communityDID, ownerDID, subjectCIDs); err != nil {
		return false, fmt.Errorf("materialize: withhold deleted record of %s in labeled community %s: %w", ownerDID, communityDID, err)
	}
	references, err := m.blobReferencesTx(ctx, tx, ownerDID)
	if err != nil {
		return false, err
	}
	referenced := make([]string, 0, len(references.byBlob))
	for blobCID := range references.byBlob {
		referenced = append(referenced, blobCID)
	}
	if err := blobwithhold.MarkUnreferencedCommunityLabelWithholdsAuthorDeleted(ctx, tx, communityDID, ownerDID, referenced); err != nil {
		return false, fmt.Errorf("materialize: keep community label withholds of %s in %s on delete: %w", ownerDID, communityDID, err)
	}
	return true, nil
}

// blobReferencesTx walks did's current records, read in tx. A repo that does
// not exist references nothing.
func (m *Materializer) blobReferencesTx(ctx context.Context, tx *sql.Tx, did string) (*blobReferences, error) {
	entries, err := m.repos.ListRecordsTx(ctx, tx, did)
	if err != nil && !errors.IsNotFound(err) {
		return nil, fmt.Errorf("materialize: list records of %s: %w", did, err)
	}
	return blobReferencesOf(entries), nil
}

// SuppressActor stops bridging an actor that opted out (#nobridge/#nobot)
// after previously being bridged: it scrubs every record they authored
// (and the blobs those records referenced, plus their vote_events rows),
// then records ConsentStateNoBridge. Unlike DeleteActor this is reversible
// — if the marker later disappears upstream, EnsureActor restores bridging
// (re-materialization re-fetches media, so scrubbed blobs come back too).
// Task 06 calls this when it discovers a consent-marker transition out of
// band.
func (m *Materializer) SuppressActor(ctx context.Context, apActorID string) error {
	actor, err := m.actors.GetByAPActorID(ctx, apActorID)
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("materialize: look up actor %s: %w", apActorID, err)
	}
	n, err := m.scrubActorRecords(ctx, actor)
	if err != nil {
		return err
	}
	if err := m.scrubActorVotes(ctx, apActorID); err != nil {
		return err
	}
	if err := m.actors.SetConsentState(ctx, apActorID, store.ConsentStateNoBridge); err != nil {
		return fmt.Errorf("materialize: record nobridge for %s: %w", apActorID, err)
	}
	m.followsEnded(ctx, apActorID)
	// Again after the flip: a vote that became a record between the first
	// scrub and the flip would otherwise survive it, as would the record of
	// a direct Create that read the old state, which commits before the flip
	// (the flip takes the account lock it holds).
	if _, err := m.scrubActorRecords(ctx, actor); err != nil {
		return err
	}
	if err := m.scrubActorVotes(ctx, apActorID); err != nil {
		return err
	}
	if err := m.optedOut(ctx, apActorID); err != nil {
		return err
	}
	m.logger.Info("actor opted out; bridged records scrubbed and bridging suspended",
		"ap_actor_id", apActorID, "did", actor.DID, "records", n)
	return nil
}

// scrubActorRecords tombstones every record an actor authored — records in
// their own repo (postv2 posts, comments, profile) and, for the LEGACY post
// era only, posts written into community repos (author_did) — and deletes the
// blobs those records referenced (read out of each record BEFORE its delete
// commit; a legacy post's images live under the COMMUNITY's DID, which nothing
// else would ever clean up, while a postv2's live under the author's). A
// postv2's community-side acceptance goes with it via deleteMapping.
// Idempotent:
// already-deleted mappings are no-ops, and blob deletes tolerate missing
// rows. Shared by DeleteActor (terminal) and the nobridge suppression paths
// (reversible), so the consent decision is separate from the scrub
// mechanism. A Group's bridgedStats record has no mapping and goes last,
// once the profile mapping is no longer live (scrubCommunityStats).
func (m *Materializer) scrubActorRecords(ctx context.Context, actor *store.BridgedActor) (int, error) {
	mappings, err := m.listActorRecords(ctx, actor.DID)
	if err != nil {
		return 0, err
	}
	n, err := m.scrubListedRecords(ctx, mappings)
	if err != nil {
		return 0, err
	}
	if err := m.scrubCommunityStats(ctx, actor); err != nil {
		return 0, err
	}
	return n, nil
}

// scrubCommunityStats deletes a Group's bridgedStats record and clears its
// written_* columns (deleteCommunityStats); any other actor has none.
func (m *Materializer) scrubCommunityStats(ctx context.Context, actor *store.BridgedActor) error {
	if actor.ActorType != store.ActorTypeGroup {
		return nil
	}
	return m.deleteCommunityStats(ctx, actor.DID)
}

// listActorRecords lists the live mappings scrubActorRecords scrubs.
func (m *Materializer) listActorRecords(ctx context.Context, actorDID string) ([]*store.APObjectMapping, error) {
	mappings, err := m.objects.ListByActorDID(ctx, actorDID)
	if err != nil {
		return nil, fmt.Errorf("materialize: list records for %s: %w", actorDID, err)
	}
	return mappings, nil
}

// scrubListedRecords scrubs mappings as scrubActorRecords does.
func (m *Materializer) scrubListedRecords(ctx context.Context, mappings []*store.APObjectMapping) (int, error) {
	for _, mapping := range mappings {
		// Delete the referenced blobs BEFORE soft-deleting the mapping, and
		// fail the whole scrub (a retryable error — NOT a skip) if any blob
		// delete fails. A swallowed failure orphans a blob that getBlob would
		// serve forever: a legacy post's images live under the COMMUNITY's DID,
		// which nothing else cleans up. The ordering keeps the retry able to heal:
		// while the mapping is still live, ListByActorDID re-lists it and the
		// record is still readable, so the retry re-collects the same blob
		// refs and re-deletes them (DeleteBlob tolerates already-missing
		// rows). Soft-deleting the mapping first would drop it out of
		// ListByActorDID (deleted_at IS NULL) and strand the orphan.
		for _, blobCID := range m.recordBlobRefs(ctx, mapping) {
			if err := m.deleteBlob(ctx, mapping.DID, blobCID); err != nil {
				return 0, fmt.Errorf("materialize: scrub blob %s under %s: %w", blobCID, mapping.DID, err)
			}
		}
		if err := m.deleteMapping(ctx, mapping); err != nil {
			return 0, err
		}
	}
	return len(mappings), nil
}

// recordBlobRefs reads a mapping's current record and extracts every blob
// CID it references. Best-effort by design: a record already missing from
// the repo (crash window on a previous scrub run) just means no blobs to
// collect.
func (m *Materializer) recordBlobRefs(ctx context.Context, mapping *store.APObjectMapping) []string {
	if mapping.IsDeleted() {
		return nil
	}
	record, _, err := m.repos.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
	if err != nil {
		if !errors.IsNotFound(err) {
			m.logger.Warn("blob scrub: read record failed; skipping its blobs",
				"at_uri", mapping.ATURI, "error", err)
		}
		return nil
	}
	blobs := atdata.ExtractBlobs(record)
	refs := make([]string, 0, len(blobs))
	for _, blob := range blobs {
		refs = append(refs, cid.Cid(blob.Ref).String())
	}
	return refs
}

// scrubActorVotes erases the actor's vote_events rows via the configured
// VoteScrubber (nil = not wired, skip).
func (m *Materializer) scrubActorVotes(ctx context.Context, apActorID string) error {
	if m.votes == nil {
		return nil
	}
	if err := m.votes.ScrubVoter(ctx, apActorID); err != nil {
		return fmt.Errorf("materialize: scrub votes for %s: %w", apActorID, err)
	}
	return nil
}

// DeleteActor handles Delete(Actor): every record the actor authored is
// tombstoned FIRST (delete commits — the repo layer releases signing keys
// for deletes even after a consent flip), their votes are scrubbed, then
// the consent state is marked deleted (terminal), freezing the repo, the
// votes are scrubbed again — and an #account{active:false, status:"deleted"} event is
// appended to the firehose so subscribers (relays above all) purge the repo
// instead of inferring its death from the delete commits. A crash before the
// consent flip re-runs cleanly: deletes and vote scrubs are idempotent and
// re-tombstoning is a no-op success. After the flip a re-run stops at the
// already-deleted guard, so a crash there loses the account event; the vote
// record sweep scrubs any vote rows left.
func (m *Materializer) DeleteActor(ctx context.Context, apActorID string) error {
	actor, err := m.actors.GetByAPActorID(ctx, apActorID)
	if errors.IsNotFound(err) {
		m.logger.Debug("delete for unbridged actor; nothing to do", "ap_actor_id", apActorID)
		return nil
	}
	if err != nil {
		return fmt.Errorf("materialize: look up actor %s: %w", apActorID, err)
	}

	// Terminal fixpoint: a second Delete carrying a distinct activity id (so
	// inbox dedup did not absorb it) must not re-scrub and, above all, must
	// not append a SECOND #account frame. ConsentStateDeleted is terminal —
	// the repo is already tombstoned and its scrub already emitted — so stop
	// here.
	if actor.ConsentState == store.ConsentStateDeleted {
		m.logger.Debug("delete for already-deleted actor; terminal, nothing to do",
			"ap_actor_id", apActorID, "did", actor.DID)
		return nil
	}

	// Everything they authored: records in their own repo (postv2 posts,
	// comments, profile) plus — legacy era only — posts written into community
	// repos (author_did), and the blobs those records referenced
	// (scrubActorRecords).
	n, err := m.scrubActorRecords(ctx, actor)
	if err != nil {
		return err
	}
	if err := m.scrubActorVotes(ctx, apActorID); err != nil {
		return err
	}
	// The actor's own repo is now terminally frozen (getBlob refuses
	// deactivated repos and nothing re-materializes into it): drop every
	// remaining blob under their DID, including superseded profile media no
	// live record referenced anymore.
	if _, err := m.repos.DeleteBlobsForDID(ctx, actor.DID); err != nil {
		return fmt.Errorf("materialize: scrub blobs for %s: %w", actor.DID, err)
	}

	if err := m.actors.SetConsentState(ctx, apActorID, store.ConsentStateDeleted); err != nil {
		return fmt.Errorf("materialize: tombstone actor %s: %w", apActorID, err)
	}
	// The flip ended the actor's follows of hosted Groups: their
	// subscription records go before the #account frame (best-effort; the
	// subscription sweep retries).
	m.followsEnded(ctx, apActorID)
	// Again after the flip (a vote can become a record between the first
	// scrub and the flip), and before the #account frame. Best-effort: once
	// the consent flip has committed, a retry stops at the already-deleted
	// guard above, so returning here would mean the #account frame is never
	// sent. Continuing is safe because the pre-flip scrub already erased the
	// actor's vote rows, and the vote record sweeper deletes any vote record
	// left behind for a voter who is no longer eligible.
	if err := m.scrubActorVotes(ctx, apActorID); err != nil {
		m.logger.Warn("post-tombstone vote scrub failed; continuing to account event",
			"ap_actor_id", apActorID, "error", err)
	}
	// AFTER the scrub commits and the consent flip, so the frame is the
	// last thing a per-repo-ordered consumer sees. Emitted even when the
	// actor authored nothing (an #account frame for a bare repo is still
	// correct), and re-emitted on idempotent re-runs (harmless).
	if _, err := m.repos.AppendAccountEvent(ctx, actor.DID, false, repo.AccountStatusDeleted); err != nil {
		return fmt.Errorf("materialize: append account event for %s: %w", actor.DID, err)
	}
	m.logger.Info("actor deleted upstream; bridged records scrubbed and repo tombstoned",
		"ap_actor_id", apActorID, "did", actor.DID, "records", n)
	return nil
}

// deleteMapping deletes one record and soft-deletes its mapping,
// idempotently: an already-deleted mapping is a no-op, a record missing
// from the repo (crash between delete and soft-delete on a previous run)
// is tolerated. A postv2 or comment's community-removal withholds stay
// active (see HandleAuthorDeleteRecord for the author's delete).
func (m *Materializer) deleteMapping(ctx context.Context, mapping *store.APObjectMapping) error {
	return m.deleteMappingWith(ctx, mapping, func(ctx context.Context) error {
		_, err := m.repos.DeleteRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
		return err
	})
}

// deleteMappingWith is deleteMapping with the record delete supplied by the
// caller (HandleAuthorDeleteRecord's carries the byte delete in its commit).
// A NotFound from deleteRecord is tolerated as deleteMapping documents.
func (m *Materializer) deleteMappingWith(ctx context.Context, mapping *store.APObjectMapping, deleteRecord func(ctx context.Context) error) error {
	if mapping.IsDeleted() {
		return nil
	}
	// A postv2's acceptance is the community's attestation ABOUT this record,
	// so it goes with it — and it goes FIRST. A crash after the acceptance is
	// deleted leaves a post that is merely invisible in the community; the
	// reverse order leaves the community attesting to a record that no longer
	// exists, which is the state a consumer cannot make sense of. Every scrub
	// path (consent revocation, Delete{Actor}, the delete sweep) inherits this
	// by coming through here. No REMOVAL is written: an author deleting their
	// own post, or a scrub, is not a moderation action.
	if mapping.Collection == CollectionPostV2 {
		if err := m.deleteAcceptance(ctx, mapping); err != nil {
			return err
		}
	}
	// A mapping written before migration 016 has no community_did, and its
	// community is derived from the very record about to be deleted. Persist
	// the derived binding first, or a later restore bound to the content's
	// own community could no longer prove it is that community's. An
	// underivable one is deleted as before and stays unbound — and so is one
	// whose records cannot be read, or whose binding cannot be written, right
	// now: the binding only keeps a later restore possible, and must not block
	// the delete, nor with it a scrub.
	if mapping.CommunityDID == "" {
		communityDID, err := CommunityDIDOf(ctx, m.repos, mapping)
		if err != nil {
			m.logger.Warn("community of deleted content could not be derived; deleting without keeping a binding",
				"ap_id", mapping.APID, "error", err)
		} else if communityDID != "" {
			if err := m.objects.SetCommunityDIDIfUnset(ctx, mapping.APID, communityDID); err != nil {
				m.logger.Warn("community binding could not be kept; deleting without keeping a binding",
					"ap_id", mapping.APID, "error", err)
			}
		}
	}
	// A comment mapped before migration 076 has no parent edge, and readers
	// fall back to the record's reply.parent — the record about to be deleted.
	// Persist the edge first, or a walk up the thread from the comment's live
	// replies (the comment-lock walk, a withReplies subtree) stops here for
	// good. Kept the same tolerant way as the binding above: it only keeps a
	// later walk possible, and must not block the delete.
	if mapping.Collection == CollectionComment && mapping.ParentATURI == "" {
		m.keepParentEdge(ctx, mapping)
	}
	// A removed postv2 or comment's community-removal withholds are NOT
	// lifted here: a removed subject's bytes stay stored, even after the
	// author's own delete (HandleAuthorDeleteRecord), so
	// lifting would serve the removed image through getBlob. Only a restore
	// lifts them. After any delete the CID stays refused for the owner only
	// while no other live record of the owner that is not itself removed
	// references it (blobwithhold.Covers): such a record keeps it served.
	if err := deleteRecord(ctx); err != nil && !errors.IsNotFound(err) {
		// NotFound (no bridged actor or signing key, as for a native author
		// behind a bridge-origin mapping) means no bridge-hosted record or
		// blobs exist to delete: soft-delete the mapping as before.
		return fmt.Errorf("materialize: delete record %s: %w", mapping.ATURI, err)
	}
	if err := m.objects.SoftDelete(ctx, mapping.APID); err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("materialize: soft-delete mapping %s: %w", mapping.APID, err)
	}
	m.logger.Info("bridged record deleted", "ap_id", mapping.APID, "at_uri", mapping.ATURI)
	return nil
}

// keepParentEdge records a comment mapping's parent edge from its record's
// reply.parent before the record is deleted. A record that cannot be read or
// names no parent, and an edge that cannot be written, are logged and the
// delete goes on without one.
func (m *Materializer) keepParentEdge(ctx context.Context, mapping *store.APObjectMapping) {
	record, err := readRecord(ctx, m.repos, mapping.DID, mapping.Collection, mapping.RKey)
	if err != nil {
		m.logger.Warn("parent of deleted comment could not be read; deleting without keeping its edge",
			"ap_id", mapping.APID, "error", err)
		return
	}
	parentATURI := ReplyParentATURI(record)
	if parentATURI == "" {
		return
	}
	if err := m.objects.SetParentATURIIfUnset(ctx, mapping.APID, parentATURI); err != nil {
		m.logger.Warn("parent edge of deleted comment could not be kept; deleting without it",
			"ap_id", mapping.APID, "error", err)
	}
}

// resultForMapping loads the current mapping for an AP id into a Result
// (profile refresh paths return the profile record's coordinates).
func (m *Materializer) resultForMapping(ctx context.Context, apID string) (*Result, error) {
	mapping, err := m.objects.GetByAPID(ctx, apID)
	if err != nil {
		return nil, fmt.Errorf("materialize: load mapping for %s: %w", apID, err)
	}
	return &Result{DID: mapping.DID, ATURI: mapping.ATURI, CID: mapping.CID}, nil
}
