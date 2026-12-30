package materialize

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/ipfs/go-cid"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/identity"
	"tidepool/internal/repo"
	"tidepool/internal/store"
)

// nobridgeMarkers are the consent opt-out hashtags (PLAN.md locked decision
// 6, same convention bridgy-fed honors). An actor carrying either in its
// summary or tags is never materialized.
var nobridgeMarkers = []string{"#nobridge", "#nobot"}

// EnsureActor makes sure the AP person behind actorRef is bridged: DID
// minted, bridged_actors row upserted, actor.profile record (rkey "self")
// committed, profile fresher than the refresh TTL. It returns the stored
// row for the caller to place content with.
//
// Consent is enforced here, fail-closed: nobridge and deleted actors return
// a SkipError — their content is dropped by every caller with the reason
// logged.
func (m *Materializer) EnsureActor(ctx context.Context, actorRef *ap.Object) (*store.BridgedActor, error) {
	return m.ensureActor(ctx, actorRef, false)
}

// RefreshActor re-materializes the actor's profile regardless of TTL —
// the Update{Person} path.
func (m *Materializer) RefreshActor(ctx context.Context, actorRef *ap.Object) (*store.BridgedActor, error) {
	return m.ensureActor(ctx, actorRef, true)
}

func (m *Materializer) ensureActor(ctx context.Context, actorRef *ap.Object, force bool) (*store.BridgedActor, error) {
	if actorRef == nil || actorRef.ID == "" {
		return nil, errors.NewValidationError("actor", "must carry an AP actor id")
	}
	apID := actorRef.ID

	stored, err := m.actors.GetByAPActorID(ctx, apID)
	switch {
	case err == nil:
		actor, document, err := m.ensureKnownActor(ctx, stored, actorRef, force)
		if err != nil {
			return nil, err
		}
		if err := m.recordActorPathPostingPolicy(ctx, actor, document); err != nil {
			return nil, err
		}
		return actor, nil
	case errors.IsNotFound(err):
		actor, document, err := m.bridgeNewActor(ctx, actorRef, store.ActorTypePerson, force, force)
		if err != nil {
			return nil, err
		}
		if err := m.recordActorPathPostingPolicy(ctx, actor, document); err != nil {
			return nil, err
		}
		return actor, nil
	default:
		return nil, fmt.Errorf("materialize: look up actor %s: %w", apID, err)
	}
}

// recordActorPathPostingPolicy records the posting policy of a Group that
// ensureActor materialized from document (one reached as an attributedTo
// reference, or refreshed through RefreshActor), when its communities row
// exists. Without a row there is nothing to record: ensureCommunity fetches
// the Group again when it inserts the row. document is nil when no document
// was read.
func (m *Materializer) recordActorPathPostingPolicy(ctx context.Context, actor *store.BridgedActor, document *ap.Object) error {
	if document == nil || actor.ActorType != store.ActorTypeGroup {
		return nil
	}
	community, err := m.communities.GetByAPGroupID(ctx, actor.APActorID)
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		err = fmt.Errorf("materialize: look up community %s: %w", actor.APActorID, err)
		return m.markProfileStaleAfter(ctx, actor.APActorID, err)
	}
	return m.recordPostingPolicy(ctx, community, document)
}

// ensureKnownActor applies consent and freshness policy to an actor we have
// bridged (or refused) before.
//
// A row whose id ap_objects maps as content is stranded, and healed first,
// whatever its consent state: a tombstoned or opted-out row on a post's id
// still reads that id as a bridged actor. It is healed before any fetch, too
// (the origin may serve the post itself, which names the same id). The check
// is skipped only for a synced OK row: an OK row is stamped only after its
// profile committed (rematerializeProfile), and a committed profile mapping
// means the id is not content. A non-OK row is checked even when stamped,
// since the nobridge re-check stamps without committing a profile; such rows
// are rare, so the fresh OK path still costs no extra read. This relies on
// every OK-path MarkProfileSynced following a profile commit: a call site that
// stamps an OK row without one would reopen stranded rows.
//
// The returned document is the one the profile was rematerialized from, nil
// when none was read (a TTL-fresh hit) or on error, so ensureCommunity can
// record a Group's posting policy and sensitive flag without fetching it a
// second time.
func (m *Materializer) ensureKnownActor(ctx context.Context, stored *store.BridgedActor, actorRef *ap.Object, force bool) (*store.BridgedActor, *ap.Object, error) {
	return m.ensureKnownActorDoc(ctx, stored, actorRef, force, force)
}

// ensureKnownActorDoc is ensureKnownActor with allowEmbedded apart from force:
// allowEmbedded says actorRef may stand in for the fetched document.
func (m *Materializer) ensureKnownActorDoc(ctx context.Context, stored *store.BridgedActor, actorRef *ap.Object, force, allowEmbedded bool) (*store.BridgedActor, *ap.Object, error) {
	if stored.ProfileSyncedAt == nil || stored.ConsentState != store.ConsentStateOK {
		if existing, err := m.objects.GetByAPID(ctx, stored.APActorID); err == nil {
			if !isProfileCollection(existing.Collection) {
				return nil, nil, m.healStrandedActorRow(ctx, stored, existing.Collection)
			}
		} else if !errors.IsNotFound(err) {
			return nil, nil, fmt.Errorf("materialize: check mapping for actor %s: %w", stored.APActorID, err)
		}
	}
	switch stored.ConsentState {
	case store.ConsentStateDeleted:
		// Terminal: the repo is tombstoned, nothing is ever materialized.
		return nil, nil, skip(stored.APActorID, "actor is deleted (tombstoned repo)")
	case store.ConsentStateNoBridge:
		// Re-check on the profile TTL: removing the marker upstream restores
		// bridging, so nobridge is sticky only until the next stale check.
		// An opt-out is stamped only once its post-flip scrub and the
		// opted-out hook succeeded, so a fresh row needs neither again.
		if !force && m.profileFresh(stored) {
			return nil, nil, skipOptedOut(stored.APActorID)
		}
		// Stale: consent is read again first, since stored may predate a
		// concurrent restore whose records the scrub must not take.
		current, err := m.actors.GetByAPActorID(ctx, stored.APActorID)
		if err != nil {
			return nil, nil, fmt.Errorf("materialize: re-read consent of %s: %w", stored.APActorID, err)
		}
		if current.ConsentState != store.ConsentStateNoBridge {
			return m.ensureKnownActorDoc(ctx, current, actorRef, force, allowEmbedded)
		}
		// Scrub again (idempotent; with nothing live it is one listing and
		// one vote delete) and run the opted-out hook: an opt-out whose
		// post-flip scrub or hook failed after the flip committed is retried
		// here, so a record from a direct Create that read the old state does
		// not survive it.
		//
		// Consent is checked again under the account lock after the listing
		// (final review r9 S2): a restore that committed since the re-read
		// above, and the records written after it, stop the scrub. A record
		// listed while consent still reads NoBridge predates any restore, or
		// belongs to a later opt-out, and is scrubbed.
		mappings, err := m.listActorRecords(ctx, stored.DID)
		if err != nil {
			return nil, nil, err
		}
		consent, err := m.actors.ConsentStateUnderAccountLock(ctx, stored.APActorID)
		if err != nil {
			return nil, nil, fmt.Errorf("materialize: re-check consent of %s: %w", stored.APActorID, err)
		}
		if consent != store.ConsentStateNoBridge {
			current, err := m.actors.GetByAPActorID(ctx, stored.APActorID)
			if err != nil {
				return nil, nil, fmt.Errorf("materialize: re-read consent of %s: %w", stored.APActorID, err)
			}
			return m.ensureKnownActorDoc(ctx, current, actorRef, force, allowEmbedded)
		}
		if _, err := m.scrubListedRecords(ctx, mappings); err != nil {
			return nil, nil, err
		}
		if err := m.scrubCommunityStats(ctx, stored); err != nil {
			return nil, nil, err
		}
		if err := m.scrubActorVotes(ctx, stored.APActorID); err != nil {
			return nil, nil, err
		}
		if err := m.optedOut(ctx, stored.APActorID); err != nil {
			return nil, nil, err
		}
		// A signed Update proves authorship, not ordering. Only the current
		// document at the origin can reverse an outstanding opt-out.
		doc, err := m.knownActorDoc(ctx, current, actorRef, false)
		if err != nil {
			return nil, nil, err
		}
		if hasNobridgeMarker(doc) {
			// Stamps without a profile commit; ensureKnownActor still checks
			// this non-OK row for a stranded id.
			if err := m.actors.MarkProfileSynced(ctx, stored.APActorID, m.now(), storablePreferredUsername(doc)); err != nil {
				return nil, nil, fmt.Errorf("materialize: mark nobridge re-check for %s: %w", stored.APActorID, err)
			}
			return nil, nil, skipOptedOut(stored.APActorID)
		}
		return m.rematerializeProfileWithDocument(ctx, current, doc)
	case store.ConsentStateOK:
		if !force && m.profileFresh(stored) {
			return stored, nil, nil
		}
		doc, err := m.knownActorDoc(ctx, stored, actorRef, allowEmbedded)
		if err != nil {
			return nil, nil, err
		}
		if hasNobridgeMarker(doc) {
			// A previously-bridged actor opted out: scrub the content already
			// mirrored (posts, comments, profile) and their votes (rows and
			// any feed.vote records) before recording the consent flip, so
			// nothing of theirs keeps being served — same ordering discipline
			// as DeleteActor and SuppressActor, but reversible (NoBridge, not
			// the terminal Deleted). The row is marked stale first and
			// stamped only once the post-flip scrub and the opted-out hook
			// succeeded: one that fails is retried by the NoBridge branch at
			// the actor's next activity, forced or not.
			if err := m.actors.MarkProfileSynced(ctx, stored.APActorID, time.Time{}, ""); err != nil {
				return nil, nil, fmt.Errorf("materialize: mark opt-out of %s unfinished: %w", stored.APActorID, err)
			}
			if _, err := m.scrubActorRecords(ctx, stored); err != nil {
				return nil, nil, err
			}
			if err := m.scrubActorVotes(ctx, stored.APActorID); err != nil {
				return nil, nil, err
			}
			if err := m.actors.SetConsentState(ctx, stored.APActorID, store.ConsentStateNoBridge); err != nil {
				return nil, nil, fmt.Errorf("materialize: record nobridge for %s: %w", stored.APActorID, err)
			}
			m.followsEnded(ctx, stored.APActorID)
			// Again after the flip: a vote may have become a record
			// meanwhile, and a direct Create that read the old state commits
			// before the flip (which takes the account lock it holds).
			if _, err := m.scrubActorRecords(ctx, stored); err != nil {
				return nil, nil, err
			}
			if err := m.scrubActorVotes(ctx, stored.APActorID); err != nil {
				return nil, nil, err
			}
			if err := m.optedOut(ctx, stored.APActorID); err != nil {
				return nil, nil, err
			}
			// Stamps without a profile commit, as the NoBridge re-check does.
			if err := m.actors.MarkProfileSynced(ctx, stored.APActorID, m.now(), storablePreferredUsername(doc)); err != nil {
				return nil, nil, fmt.Errorf("materialize: mark opt-out of %s done: %w", stored.APActorID, err)
			}
			m.logger.Info("actor added nobridge marker; existing content scrubbed and new materialization stopped",
				"ap_actor_id", stored.APActorID)
			return nil, nil, skipOptedOut(stored.APActorID)
		}
		return m.rematerializeProfileWithDocument(ctx, stored, doc)
	default:
		return nil, nil, fmt.Errorf("materialize: actor %s has invalid consent state %q",
			stored.APActorID, stored.ConsentState)
	}
}

// bridgeNewActor mints an identity for an unseen actor and materializes its
// profile. actorType selects person vs group handling (groups come through
// EnsureCommunity, which also maintains the communities row). allowEmbedded
// says actorRef may stand in for the document on this path; force is the
// caller's own refresh flag, the one that goes to ensureKnownActor when the
// actor turns out to have a row. They differ for a group, whose caller passes a
// document it fetched itself: usable to mint from, but read before any wait.
// Like ensureKnownActor it returns the document the profile was materialized
// from, nil when none was.
func (m *Materializer) bridgeNewActor(ctx context.Context, actorRef *ap.Object, actorType store.ActorType, allowEmbedded, force bool) (*store.BridgedActor, *ap.Object, error) {
	doc, err := m.actorDoc(ctx, actorRef, allowEmbedded)
	if err != nil {
		return nil, nil, err
	}
	if doc.Type == ap.TypeGroup {
		// A Group can reach this path through attributedTo references too;
		// its bridged row must say group so profile refreshes build
		// community.profile records.
		actorType = store.ActorTypeGroup
	}
	if hasNobridgeMarker(doc) {
		// Never mint for an opted-out actor: no DID, no row, content dropped.
		m.logger.Info("actor opted out (#nobridge/#nobot); not bridging",
			"ap_actor_id", doc.ID, "actor_type", string(actorType))
		return nil, nil, skipOptedOut(doc.ID)
	}
	if err := doc.AdmissionError(); err != nil {
		return nil, nil, skipRefusedDocument(doc.ID, "actor document is over a size cap", err)
	}
	if len(doc.PreferredUsername) > ap.MaxPreferredUsernameBytes {
		// Only a document built in memory: a parsed one has it cleared.
		return nil, nil, skipRefusedDocument(doc.ID, "actor preferredUsername is over its size cap", ap.ErrFieldTooLarge)
	}
	if doc.PreferredUsername == "" {
		return nil, nil, skip(doc.ID, "actor has no preferredUsername (cannot derive a handle)")
	}
	if strings.ContainsRune(doc.PreferredUsername, 0) {
		// Refused before minting: the name is stored exactly as received and
		// Postgres TEXT cannot hold NUL, so the upsert would fail after the PLC
		// operation and every retry would orphan another DID.
		return nil, nil, skip(doc.ID, "actor preferredUsername contains a NUL byte")
	}
	instance := doc.Host()
	if instance == "" {
		return nil, nil, skip(doc.ID, "actor id has no parseable host")
	}
	// The fetched document names its own id, bound only to the fetch
	// authority, so an origin can answer with a Person whose id is one of its
	// posts'. The profile commit would refuse that id, but too late: the DID is
	// minted and the bridged_actors row keyed on it by then, and PLC DIDs are
	// permanent. Live or deleted, a content id is never an actor's.
	profileCollection := CollectionActorProfile
	if actorType == store.ActorTypeGroup {
		profileCollection = CollectionCommunityProfile
	}
	if existing, err := m.objects.GetByAPID(ctx, doc.ID); err == nil {
		if existing.Collection != profileCollection {
			// A retry of an alias naming a content id lands here, never in
			// ensureKnownActor, so a row stranded on that id is healed here.
			if !isProfileCollection(existing.Collection) {
				if row, err := m.actors.GetByAPActorID(ctx, doc.ID); err == nil {
					return nil, nil, m.healStrandedActorRow(ctx, row, existing.Collection)
				} else if !errors.IsNotFound(err) {
					return nil, nil, fmt.Errorf("materialize: look up actor %s: %w", doc.ID, err)
				}
			}
			return nil, nil, skip(doc.ID, fmt.Sprintf(
				"id already maps a %s record; refusing to bridge it as an actor", existing.Collection))
		}
	} else if !errors.IsNotFound(err) {
		return nil, nil, fmt.Errorf("materialize: check mapping for actor %s: %w", doc.ID, err)
	}
	// The same binding lets an unseen alias IRI answer with an already-bridged
	// actor's id. That id has its row, so minting would only orphan a DID, and
	// reusing the row would rewrite that actor's profile from the alias's
	// document. A same-id row is a concurrent bridge, left to mintAndUpsert.
	// Refusing is deliberately fail-closed: content attributed to the alias IRI
	// is dropped rather than attributed to the canonical actor, since nothing
	// but the alias's own document binds the two.
	if doc.ID != actorRef.ID {
		if _, err := m.actors.GetByAPActorID(ctx, doc.ID); err == nil {
			return nil, nil, skip(actorRef.ID, fmt.Sprintf(
				"actor document names already-bridged actor %s; refusing to bridge an alias over it", doc.ID))
		} else if !errors.IsNotFound(err) {
			return nil, nil, fmt.Errorf("materialize: look up actor %s: %w", doc.ID, err)
		}
	}

	stored, inserted, err := m.mintAndUpsert(ctx, doc, actorType, instance)
	if err != nil {
		return nil, nil, err
	}
	if !inserted && doc.ID != actorRef.ID {
		// The alias check above lost a race: doc.ID's row landed after it. The
		// winner is that actor, not a concurrent bridge of this one, and
		// reusing it would rewrite its profile from the alias's document.
		return nil, nil, skip(actorRef.ID, fmt.Sprintf(
			"actor document names already-bridged actor %s; refusing to bridge an alias over it", doc.ID))
	}
	if !inserted {
		// Another worker bridged this actor. doc predates that row and may
		// predate a budget wait, so the row gets the known-actor policy: its
		// consent state and freshness decide, not doc.
		return m.ensureKnownActor(ctx, stored, actorRef, force)
	}
	profiled, err := m.rematerializeProfile(ctx, stored, doc)
	if errors.IsCollectionImmutable(err) {
		// The mapping check above lost a race: another worker mapped doc.ID
		// as content after it, and the profile commit refused. The row this
		// call inserted would leave a content id reading as a bridged actor
		// for good, so it goes; the DID cannot. Detached from processing
		// cancellation, so a cancelled delivery does not leave the row.
		// A row already gone (healed concurrently) is the same outcome.
		if delErr := m.removeActorRow(ctx, stored.APActorID, stored.DID); delErr != nil && !errors.IsNotFound(delErr) {
			return nil, nil, fmt.Errorf("materialize: remove bridged actor %s after refused profile commit: %w", stored.APActorID, delErr)
		}
		m.logger.Error("profile commit refused because the id is mapped as content; removed the just-inserted bridged actor row (freshly minted DID is orphaned on the PLC directory)",
			"ap_actor_id", stored.APActorID, "orphaned_did", stored.DID)
	}
	if err != nil {
		return nil, nil, err
	}
	return profiled, doc, nil
}

// errActorBridgedDuringMint aborts a mint whose actor gained a row after the
// initial check, before anything reached the PLC directory. mintAndUpsert
// returns that row, and bridgeNewActor puts it through ensureKnownActor.
var errActorBridgedDuringMint = stderrors.New("materialize: actor was bridged while the mint waited")

// maxPersonDisplacements bounds how often one group mint moves a person
// off its bare handle.
const maxPersonDisplacements = 3

// mintAndUpsert mints a DID and registers the bridged_actors row, handling
// the races minting can lose:
//   - another worker bridged the same AP actor while this mint waited for its
//     budget token → the look right before the PLC POST finds the row and
//     returns it, with nothing sent and no DID orphaned;
//   - the actor opted out or went away while this mint waited, leaving no row
//     → the look reads the document again, only if the mint waited, and a
//     marker, 404 or 410 is a skip with nothing sent. A failed read aborts the
//     mint too, so the caller retries rather than mint unchecked;
//   - another process bridged the same AP actor concurrently → return the
//     winner's row (our freshly minted DID is orphaned; logged loudly);
//   - another actor claimed the same handle between the availability check
//     and the insert → retry the mint once (the suffixer now sees the
//     claim). Never re-mints in a loop beyond that.
//
// The bool is true only when the returned row carries the DID this call
// minted, i.e. this call inserted it; a returned winner is false.
//
// A group whose bare handle a person holds has the PersonDisplacer move the
// person to u- first, then mints again (at most maxPersonDisplacements
// times); a displacement error mints nothing.
func (m *Materializer) mintAndUpsert(ctx context.Context, doc *ap.Object, actorType store.ActorType, instance string) (*store.BridgedActor, bool, error) {
	// Displacements are counted apart from the single handle-collision
	// retry: a person can take the bare handle again between a displacement
	// and the group insert.
	displacements := 0
	conflictRetried := false
	for {
		var bridged *store.BridgedActor
		minted, err := m.minter.MintActor(ctx, identity.MintRequest{
			ActorType:         actorType,
			PreferredUsername: doc.PreferredUsername,
			Instance:          instance,
			Recheck: func(ctx context.Context, waited bool) error {
				row, err := m.actors.GetByAPActorID(ctx, doc.ID)
				switch {
				case err == nil:
					bridged = row
					return errActorBridgedDuringMint
				case !errors.IsNotFound(err):
					return fmt.Errorf("materialize: look up actor %s: %w", doc.ID, err)
				case !waited:
					return nil
				}
				// Opting out with no row leaves no trace here, so only the
				// document can say. PLC DIDs are permanent.
				fresh, err := m.actorDoc(ctx, &ap.Object{ID: doc.ID}, false)
				if err != nil {
					return err
				}
				if hasNobridgeMarker(fresh) {
					return skipOptedOut(doc.ID)
				}
				return nil
			},
		})
		if stderrors.Is(err, errActorBridgedDuringMint) {
			return bridged, false, nil
		}
		var held *identity.HandleHeldByPersonError
		if stderrors.As(err, &held) && m.personDisplacer != nil && displacements < maxPersonDisplacements {
			displacements++
			if err := m.personDisplacer.DisplacePerson(ctx, held.PersonDID, held.Handle); err != nil {
				return nil, false, fmt.Errorf("materialize: move person %s off the bare handle of group %s: %w", held.PersonDID, doc.ID, err)
			}
			continue
		}
		if err != nil {
			return nil, false, fmt.Errorf("materialize: mint identity for %s: %w", doc.ID, err)
		}
		stored, err := m.actors.UpsertActorOnInsert(ctx, store.BridgedActor{
			APActorID:           doc.ID,
			ActorType:           actorType,
			DID:                 minted.DID,
			Handle:              minted.Handle,
			PreferredUsername:   doc.PreferredUsername,
			SigningKeyEncrypted: minted.SigningKeyEncrypted,
			ConsentState:        store.ConsentStateOK,
		}, func(ctx context.Context, tx *sql.Tx, stored *store.BridgedActor) error {
			// A person minted under a standing account `!takedown` is
			// withheld in its own mint, before the identity event.
			if err := accountLabelWithholdTx(ctx, tx, stored.DID); err != nil {
				return err
			}
			_, err := repo.AppendIdentityEventTx(ctx, tx, stored.DID, stored.Handle)
			return err
		})
		if err == nil {
			return stored, stored.DID == minted.DID, nil
		}
		if !errors.IsAlreadyExists(err) {
			return nil, false, fmt.Errorf("materialize: register bridged actor %s: %w", doc.ID, err)
		}
		// Same AP actor already bridged by a concurrent worker? Reuse theirs.
		if winner, getErr := m.actors.GetByAPActorID(ctx, doc.ID); getErr == nil {
			m.logger.Error("lost bridging race for actor; reusing winner's identity (freshly minted DID is orphaned on the PLC directory)",
				"ap_actor_id", doc.ID, "orphaned_did", minted.DID, "winning_did", winner.DID)
			return winner, false, nil
		}
		// Otherwise the collision is on the handle (including a raw claim).
		// Retry once so the suffixer can pick a free handle; the first
		// mint's DID is orphaned (DID reuse via updateHandle is deferred).
		if !conflictRetried {
			conflictRetried = true
			m.logger.Error("handle collision while registering bridged actor; re-minting once (previous DID is orphaned on the PLC directory)",
				"ap_actor_id", doc.ID, "orphaned_did", minted.DID, "handle", minted.Handle)
			continue
		}
		return nil, false, fmt.Errorf("materialize: register bridged actor %s after handle-collision retry: %w", doc.ID, err)
	}
}

// rematerializeProfileWithDocument is rematerializeProfile handing doc back
// with the row, for ensureKnownActor's callers; doc is nil on error.
func (m *Materializer) rematerializeProfileWithDocument(ctx context.Context, stored *store.BridgedActor, doc *ap.Object) (*store.BridgedActor, *ap.Object, error) {
	profiled, err := m.rematerializeProfile(ctx, stored, doc)
	if err != nil {
		return nil, nil, err
	}
	return profiled, doc, nil
}

// rematerializeProfile writes the actor's profile record (rkey "self"),
// refreshes the mapping, and stamps profile_synced_at. Idempotent: an
// unchanged profile is a repo-layer no-op.
//
// Media carry-forward (task 11): a refresh whose avatar/banner fetch FAILS
// while the actor still advertises the image keeps the previously stored
// blob instead of dropping it — a transient 5xx or timeout at the origin
// must not strip profiles bare until the next refresh. An actor that
// REMOVED its image (no icon/image in the doc) still loses the blob, as it
// should. A byte-store failure is not carried forward: the refresh fails
// before committing and the existing profile record stays as it is.
func (m *Materializer) rematerializeProfile(ctx context.Context, stored *store.BridgedActor, doc *ap.Object) (*store.BridgedActor, error) {
	collection := CollectionActorProfile
	if stored.ActorType == store.ActorTypeGroup {
		collection = CollectionCommunityProfile
	}

	avatar, err := m.fetchBlobWithCarryForward(ctx, stored.DID, collection, imageURL(doc.Icon), slotAvatar, "avatar")
	if err != nil {
		return nil, err
	}
	banner, err := m.fetchBlobWithCarryForward(ctx, stored.DID, collection, imageURL(doc.Image), slotBanner, "banner")
	if err != nil {
		return nil, err
	}

	var record map[string]any
	switch stored.ActorType {
	case store.ActorTypeGroup:
		record = m.buildCommunityProfile(doc, stored.CreatedAt, avatar, banner)
	default:
		record = m.buildActorProfile(doc, stored.CreatedAt, avatar, banner)
	}
	// originSoftware is the origin host's nodeinfo platform label (the
	// software name, "pylova" for PyLova), display only; omitted when none
	// is known. Discovery never fails the profile write.
	if scheme, host := originSchemeAndHost(doc); host != "" && (scheme == "http" || scheme == "https") {
		if platform := m.software.Platform(ctx, scheme, host); platform != "" {
			record["originSoftware"] = platform
		}
	}
	var restore *store.BridgedActor
	if stored.ConsentState == store.ConsentStateNoBridge {
		restore = stored
	}
	if _, err := m.commitRecord(ctx, stored.DID, collection, ProfileRKey, record, doc, stored.DID, "", nil, restore); err != nil {
		return nil, err
	}
	if restore != nil {
		stored.ConsentState = store.ConsentStateOK
		m.logger.Info("actor removed nobridge marker; bridging restored", "ap_actor_id", stored.APActorID)
	}
	// Before the stamp, so a failed flag write leaves the profile stale and
	// the next touch refreshes again.
	if stored.ActorType == store.ActorTypeGroup {
		if err := m.syncCommunitySensitive(ctx, stored.APActorID, doc); err != nil {
			return nil, err
		}
	}
	// Stamped only after the commit: ensureKnownActor skips the stranded-row
	// check for a synced OK row on that basis.
	if err := m.actors.MarkProfileSynced(ctx, stored.APActorID, m.now(), storablePreferredUsername(doc)); err != nil {
		return nil, fmt.Errorf("materialize: mark profile synced for %s: %w", stored.APActorID, err)
	}
	return stored, nil
}

// syncCommunitySensitive stores doc's sensitive flag on the Group's
// communities row, when one exists and its flag differs. Every refresh of a
// Group runs it, the author path (EnsureActor) included: that refresh makes
// the profile fresh, so the next ensureCommunity reads no document and would
// keep the old flag. A Group known only as an author has no row and gains
// none.
func (m *Materializer) syncCommunitySensitive(ctx context.Context, apGroupID string, doc *ap.Object) error {
	community, err := m.communities.GetByAPGroupID(ctx, apGroupID)
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("materialize: look up community %s for sensitive flag: %w", apGroupID, err)
	}
	sensitive := doc.Sensitive != nil && *doc.Sensitive
	if community.Sensitive == sensitive {
		return nil
	}
	if err := m.communities.SetSensitive(ctx, apGroupID, sensitive); err != nil {
		return fmt.Errorf("materialize: store sensitive flag for community %s: %w", apGroupID, err)
	}
	return nil
}

// storablePreferredUsername is the name MarkProfileSynced records: the
// document's value exactly as received, or "" (keep the stored value) when it
// contains a NUL byte, which Postgres TEXT cannot hold, or is over its size
// cap. The sync is still stamped so the actor is not refetched on every touch.
func storablePreferredUsername(doc *ap.Object) string {
	if strings.ContainsRune(doc.PreferredUsername, 0) || len(doc.PreferredUsername) > ap.MaxPreferredUsernameBytes {
		return ""
	}
	return doc.PreferredUsername
}

// usernameRefused reports whether doc's preferredUsername is over its size
// cap: cleared by the parse, or still there in an object built in memory.
func usernameRefused(doc *ap.Object) bool {
	return doc.PreferredUsernameRefused() || len(doc.PreferredUsername) > ap.MaxPreferredUsernameBytes
}

// actorRowRemovalTimeout bounds the detached delete of a bridged_actors row
// that must not outlive the refusal that found it.
const actorRowRemovalTimeout = 10 * time.Second

// removeActorRow deletes apActorID's row while it still carries did, on a
// context detached from processing cancellation: the refusal that calls it
// has already happened, and a cancelled delivery must not leave the row.
// The delete commits with a deleted #account for did, so the #identity the
// mint published is not left as a live DID->handle binding once the row and
// its handle claim are gone. The commit lock is taken before the row is
// deleted, the order a direct Create and SetConsentState keep with it.
func (m *Materializer) removeActorRow(ctx context.Context, apActorID, did string) error {
	removeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), actorRowRemovalTimeout)
	defer cancel()
	return m.actors.DeleteActorRow(removeCtx, apActorID, did, repo.LockCommitsTx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := repo.AppendAccountEventTx(ctx, tx, did, false, repo.AccountStatusDeleted)
		return err
	})
}

// healStrandedActorRow removes row, a bridged_actors row keyed on an id that
// ap_objects maps as content (in collection): the leftover of a first bridge
// that lost the race to that mapping, or whose compensation failed. Content
// ids are never actors', so the row goes (the DID stays orphaned) and the id
// is a skip.
func (m *Materializer) healStrandedActorRow(ctx context.Context, row *store.BridgedActor, collection string) error {
	err := m.removeActorRow(ctx, row.APActorID, row.DID)
	switch {
	case err == nil:
		m.logger.Error("removed a bridged actor row keyed on an id mapped as content (its DID is orphaned on the PLC directory)",
			"ap_actor_id", row.APActorID, "did", row.DID)
	case !errors.IsNotFound(err):
		return fmt.Errorf("materialize: remove stranded bridged actor %s: %w", row.APActorID, err)
	}
	return skip(row.APActorID, fmt.Sprintf("id already maps a %s record; it is not an actor", collection))
}

// isProfileCollection reports whether collection holds actor or community
// profiles, the only records an actor's id may map.
func isProfileCollection(collection string) bool {
	return collection == CollectionActorProfile || collection == CollectionCommunityProfile
}

// fetchBlobWithCarryForward fetches profile media like fetchBlob, but when a
// TRANSIENT fetch failure hits AND the actor still advertises an image URL,
// it falls back to the blob already stored in the existing profile record
// under field (avatar/banner) — a temporary 5xx/timeout/dial error must not
// strip the profile bare until the next refresh. A PERMANENT removal
// (IsNotFound 404 / IsTombstoned 410: the image was deleted at origin while
// its URL lingers in a stale doc) is NOT carried forward — the blob is
// dropped, because serving media the origin removed forever is wrong. A
// first-ever materialization has no existing record, so the fallback is
// naturally empty there. A byte-store failure (errors.IsBlobStoreUnavailable)
// is returned, never carried forward: the profile write fails and is retried.
func (m *Materializer) fetchBlobWithCarryForward(ctx context.Context, did, collection, url string, slot blobSlot, field string) (*atdata.Blob, error) {
	if url == "" {
		return nil, nil
	}
	blob, fetchErr := m.fetchRecordBlobClassified(ctx, did, "at://"+did+"/"+collection+"/"+ProfileRKey, url, slot)
	if errors.IsBlobStoreUnavailable(fetchErr) {
		return nil, fetchErr
	}
	if blob != nil {
		return blob, nil
	}
	if errors.IsNotFound(fetchErr) || errors.IsTombstoned(fetchErr) {
		// Image gone at origin: drop it rather than carrying the stale blob
		// forward forever.
		m.logger.Info("media removed at origin; dropping previously stored blob",
			"did", did, "field", field, "url", url)
		return nil, nil
	}
	existing, _, err := m.repos.GetRecord(ctx, did, collection, ProfileRKey)
	if err != nil {
		if !errors.IsNotFound(err) {
			m.logger.Warn("media carry-forward: read existing profile failed",
				"did", did, "field", field, "error", err)
		}
		return nil, nil
	}
	prev, ok := existing[field].(atdata.Blob)
	if !ok {
		return nil, nil
	}
	m.logger.Info("media fetch failed; carrying forward previously stored blob",
		"did", did, "field", field, "url", url, "cid", cid.Cid(prev.Ref).String())
	return &prev, nil
}

// EnsureCommunity makes sure the AP group behind groupRef is bridged:
// community DID minted, bridged_actors row (which holds the signing key the
// repo layer needs) and communities row upserted, community.profile record
// committed. Returns the communities row.
func (m *Materializer) EnsureCommunity(ctx context.Context, groupRef *ap.Object) (*store.Community, error) {
	return m.ensureCommunity(ctx, groupRef, false, nil)
}

// RefreshCommunity re-materializes the community profile regardless of TTL
// — the Update{Group} path.
func (m *Materializer) RefreshCommunity(ctx context.Context, groupRef *ap.Object) (*store.Community, error) {
	return m.ensureCommunity(ctx, groupRef, true, nil)
}

// EnsureCommunityWithDocument is EnsureCommunity with a Group document the
// caller fetched itself by groupIRI. The document stands in for
// EnsureCommunity's own fetch on a new or stale profile; on a fresh profile
// only its sensitive flag is stored. A document naming another id is refused
// as a SkipError before anything is written.
func (m *Materializer) EnsureCommunityWithDocument(ctx context.Context, groupIRI string, group *ap.Object) (*store.Community, error) {
	if groupIRI == "" {
		return nil, errors.NewValidationError("group", "must carry an AP group id")
	}
	if group == nil {
		return nil, errors.NewValidationError("group", "must carry a Group document")
	}
	if group.ID != groupIRI {
		return nil, skip(groupIRI, fmt.Sprintf(
			"group document names a different id %s; refusing to bridge an alias", group.ID))
	}
	if group.Type != ap.TypeGroup {
		return nil, errors.NewValidationError("group",
			fmt.Sprintf("object %s has type %q, want Group", groupIRI, group.Type))
	}
	return m.ensureCommunity(ctx, group, false, group)
}

// ensureCommunity materializes groupRef's community. supplied, when set, is a
// Group document for groupRef's id that the caller fetched itself; it is used
// in place of a fetch.
func (m *Materializer) ensureCommunity(ctx context.Context, groupRef *ap.Object, force bool, supplied *ap.Object) (*store.Community, error) {
	if groupRef == nil || groupRef.ID == "" {
		return nil, errors.NewValidationError("group", "must carry an AP group id")
	}
	apID := groupRef.ID
	// doc is the Group document in hand, if any: the one this call
	// materialized the profile from, or supplied. Only a document in hand
	// updates the stored posting policy and sensitive flag.
	var doc *ap.Object

	// The bridged_actors row is the source of truth for consent, keys, and
	// profile freshness — the communities row adds follow/backfill state.
	actor, err := m.actors.GetByAPActorID(ctx, apID)
	switch {
	case err == nil:
		// Fail closed on type confusion: a known Person reached here means an
		// attacker-influenced `audience`/`to` named a user IRI as the post's
		// community. Writing into a Person's repo would produce a post whose
		// community DID has no community.profile — permanently unindexable.
		if actor.ActorType != store.ActorTypeGroup {
			return nil, skip(apID,
				fmt.Sprintf("actor is bridged as %s, not a community Group", actor.ActorType))
		}
		// A Group bridged only as an author (or an earlier call that failed
		// before the upsert) has no communities row yet. The row about to be
		// inserted takes its posting policy and sensitive flag from a
		// document, so a fresh profile is refreshed rather than inserting
		// none. The refresh fetches by id: an untrusted embedded object is
		// not used.
		refresh := force
		if !refresh && supplied == nil {
			if _, err := m.communities.GetByAPGroupID(ctx, apID); errors.IsNotFound(err) {
				refresh = true
			} else if err != nil {
				return nil, fmt.Errorf("materialize: look up community %s: %w", apID, err)
			}
		}
		if _, doc, err = m.ensureKnownActorDoc(ctx, actor, groupRef, refresh, force || supplied != nil); err != nil {
			return nil, err
		}
		if doc == nil {
			doc = supplied
		}
	case errors.IsNotFound(err):
		doc = supplied
		if doc == nil {
			if doc, err = m.actorDoc(ctx, groupRef, force); err != nil {
				return nil, err
			}
		}
		if doc.Type != ap.TypeGroup {
			return nil, errors.NewValidationError("group",
				fmt.Sprintf("object %s has type %q, want Group", apID, doc.Type))
		}
		// bridgeNewActor gets doc as its reference, so its alias check cannot
		// see apID. A Group naming another id is refused here instead: that id
		// may be a bridged community's, and the communities row would be keyed
		// on apID while the bridged_actors row is keyed on doc.ID.
		if doc.ID != apID {
			return nil, skip(apID, fmt.Sprintf(
				"group document names a different id %s; refusing to bridge an alias", doc.ID))
		}
		if actor, _, err = m.bridgeNewActor(ctx, doc, store.ActorTypeGroup, true, force); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("materialize: look up community actor %s: %w", apID, err)
	}

	preferredUsername := preferredUsernameFor(groupRef, actor)
	if strings.ContainsRune(groupRef.PreferredUsername, 0) || usernameRefused(groupRef) {
		// Postgres text cannot hold NUL and an oversized name was refused, so
		// the document's name is unusable. A known community keeps its stored
		// name rather than taking the handle-derived fallback.
		stored, err := m.communities.GetByAPGroupID(ctx, apID)
		switch {
		case err == nil:
			preferredUsername = stored.PreferredUsername
		case !errors.IsNotFound(err):
			err = fmt.Errorf("materialize: look up community %s: %w", apID, err)
			if doc != nil {
				// As on the upsert failure below: the profile may have been
				// stamped fresh, so it is made stale for the retry.
				return nil, m.markProfileStaleAfter(ctx, apID, err)
			}
			return nil, err
		}
	}
	sensitive := doc != nil && doc.Sensitive != nil && *doc.Sensitive
	community, err := m.communities.UpsertCommunity(ctx, store.Community{
		APGroupID:         apID,
		DID:               actor.DID,
		PreferredUsername: preferredUsername,
		Instance:          groupRef.Host(),
		Sensitive:         sensitive,
	})
	if err != nil {
		err = fmt.Errorf("materialize: upsert community %s: %w", apID, err)
		if doc != nil {
			// With a document in hand the profile may have been stamped
			// fresh by this call; made stale, the retry refetches the
			// Group and records its policy.
			return nil, m.markProfileStaleAfter(ctx, apID, err)
		}
		return nil, err
	}
	if doc != nil {
		if err := m.recordPostingPolicy(ctx, community, doc); err != nil {
			return nil, err
		}
	}
	// The upsert writes the flag on insert only, so a known row whose stored
	// flag differs from the document in hand is updated here. With no
	// document (a fresh profile) the stored flag stands.
	if doc != nil && community.Sensitive != sensitive {
		if err := m.communities.SetSensitive(ctx, apID, sensitive); err != nil {
			return nil, fmt.Errorf("materialize: store sensitive flag for community %s: %w", apID, err)
		}
		community.Sensitive = sensitive
	}
	return community, nil
}

// recordPostingPolicy stores the posting policy group states, and its
// manuallyApprovesFollowers flag, on community's row and on community. The
// profile was stamped fresh before this runs, so on failure it is made stale
// again: the next call then refetches the Group instead of taking a
// TTL-fresh hit that records nothing.
func (m *Materializer) recordPostingPolicy(ctx context.Context, community *store.Community, group *ap.Object) error {
	restricted, moderators, err := m.postingPolicy(ctx, group, community)
	if err == nil {
		err = m.communities.SetPostingPolicy(ctx, community.APGroupID, restricted, moderators)
	}
	if err != nil {
		err = fmt.Errorf("materialize: record posting policy for community %s: %w", community.APGroupID, err)
		return m.markProfileStaleAfter(ctx, community.APGroupID, err)
	}
	community.PostingRestrictedToMods = restricted
	community.PostingModerators = moderators
	manuallyApproves := group.ManuallyApprovesFollowers != nil && *group.ManuallyApprovesFollowers
	if err := m.communities.SetManuallyApprovesFollowers(ctx, community.APGroupID, manuallyApproves); err != nil {
		err = fmt.Errorf("materialize: record manuallyApprovesFollowers for community %s: %w", community.APGroupID, err)
		return m.markProfileStaleAfter(ctx, community.APGroupID, err)
	}
	community.ManuallyApprovesFollowers = &manuallyApproves
	return nil
}

// profileStaleTimeout bounds the detached write that makes a profile stale
// after a failed communities upsert or posting-policy write.
const profileStaleTimeout = 10 * time.Second

// markProfileStaleAfter sets apActorID's profile_synced_at to the zero time,
// which profileFresh reads as stale, and returns cause joined with any error
// from that write. It runs detached from processing cancellation, since a
// cancelled delivery is one of the failures it covers. The empty
// preferredUsername keeps the stored value.
func (m *Materializer) markProfileStaleAfter(ctx context.Context, apActorID string, cause error) error {
	staleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), profileStaleTimeout)
	defer cancel()
	if err := m.actors.MarkProfileSynced(staleCtx, apActorID, time.Time{}, ""); err != nil {
		return stderrors.Join(cause, fmt.Errorf("materialize: mark profile of %s stale: %w", apActorID, err))
	}
	return cause
}

// postingPolicy reads a Group document's posting policy: whether new posts
// are restricted to its moderators, and their actor IRIs. PieFed and PyLova
// advertise the flag and name the moderators collection in `moderators` and
// `attributedTo` (piefed app/activitypub/routes.py:508-511, pylova
// routes.py:496-499); Mbin and Lemmy name it in `attributedTo` only (mbin
// src/Factory/ActivityPub/GroupFactory.php:70-76). An unrestricted Group
// needs no list, so nothing is fetched.
//
// A restricted Group whose list cannot be read keeps the moderators stored
// for it (stored is its communities row) until the next Group fetch. With
// none stored it is stored restricted with no moderators: accept then
// refuses every new post into it, a real moderator's included. That is the
// conservative side: a refused post is recorded as a rejected admission and
// its author sees it as not accepted, while a post sent anyway would be
// dropped by the peer. The Group itself still materializes. A read that
// failed because ctx ended returns the error instead, so the caller fails.
func (m *Materializer) postingPolicy(ctx context.Context, group *ap.Object, stored *store.Community) (bool, []string, error) {
	if group.PostingRestrictedToMods == nil || !*group.PostingRestrictedToMods {
		return false, nil, nil
	}
	moderators, err := m.fetchModerators(ctx, group)
	if err == nil {
		return true, moderators, nil
	}
	if ctx.Err() != nil {
		return false, nil, err
	}
	if stored.PostingRestrictedToMods && len(stored.PostingModerators) > 0 {
		m.logger.Warn("moderators collection of a posting-restricted community is unreadable; keeping the stored moderators until the next Group fetch",
			"ap_group_id", group.ID, "error", err)
		return true, stored.PostingModerators, nil
	}
	m.logger.Warn("moderators collection of a posting-restricted community is unreadable; refusing every new post into it until the next Group fetch",
		"ap_group_id", group.ID, "error", err)
	return true, nil, nil
}

// CommunityModerators fetches the Group at groupIRI fresh and returns the
// actor IRIs of its moderators collection, whatever the Group's posting
// policy. Nothing is cached and the stored communities row is not read: each
// call fetches the Group and the collection it names again. A Group that names
// no collection, a document there that is not a collection, or any failed
// read returns an error and no list.
//
// The Group must be the community at groupIRI: a redirect off groupIRI's host
// fails the fetch, and a document whose id is not groupIRI is refused. A
// host-gone failure on groupIRI's host (or on the collection's) is returned
// wrapped, so errors.IsHostGone reports it.
func (m *Materializer) CommunityModerators(ctx context.Context, groupIRI string) ([]string, error) {
	group, err := m.fetcher.FetchActorSameAuthorityReportingHostGone(ctx, groupIRI)
	if err != nil {
		return nil, fmt.Errorf("materialize: fetch Group %s for its moderators: %w", groupIRI, err)
	}
	if group.ID != groupIRI {
		return nil, errors.NewValidationError("moderators",
			fmt.Sprintf("Group document at %s names another id %s", groupIRI, group.ID))
	}
	if group.Type != ap.TypeGroup {
		return nil, errors.NewValidationError("moderators",
			fmt.Sprintf("%s is a %q, not a Group", groupIRI, group.Type))
	}
	return m.fetchModerators(ctx, group)
}

// fetchModerators reads the actor IRIs of a Group's moderators collection.
// The collection IRI must be on the Group's host, and every read of it (the
// collection, its first and next pages) is bound to that IRI's authority, with
// the collection document naming it as its id. Its members are not bound,
// since a moderator may be a user of another instance, a Coves persona
// included (mbin src/Factory/ActivityPub/CollectionFactory.php:100-112 lists
// each moderator's own profile id). Any failure, a later page's included,
// returns an error and no partial list.
func (m *Materializer) fetchModerators(ctx context.Context, group *ap.Object) ([]string, error) {
	collectionID := group.Moderators
	if collectionID == "" && len(group.AttributedTo) == 1 {
		collectionID = group.AttributedTo[0].ID
	}
	if collectionID == "" {
		return nil, errors.NewValidationError("moderators", "Group names no moderators collection")
	}
	if !ap.SameAuthority(collectionID, group.ID) {
		return nil, errors.NewValidationError("moderators",
			fmt.Sprintf("moderators collection %s is not on the Group's host", collectionID))
	}
	moderators := []string{}
	err := m.fetcher.FetchCollectionSameAuthority(ctx, collectionID, func(item *ap.Object) error {
		if item.ID == "" {
			return errors.NewValidationError("moderators", "collection item has no actor id")
		}
		if strings.ContainsRune(item.ID, 0) {
			// Postgres TEXT[] cannot hold NUL, so the list could not be stored.
			return errors.NewValidationError("moderators", "collection item actor id contains a NUL byte")
		}
		moderators = append(moderators, item.ID)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("materialize: read moderators collection %s: %w", collectionID, err)
	}
	return moderators, nil
}

// preferredUsernameFor picks the community's preferredUsername from the
// freshest source available: the AP document when it carries a usable one,
// else the local part of the stored bridged handle. A name containing NUL
// (Postgres text cannot store it) or over its size cap is treated as absent.
func preferredUsernameFor(groupRef *ap.Object, actor *store.BridgedActor) string {
	if name := storablePreferredUsername(groupRef); name != "" {
		return name
	}
	if idx := strings.IndexByte(actor.Handle, '.'); idx > 0 {
		return actor.Handle[:idx]
	}
	return actor.Handle
}

// actorDoc returns a full actor document for a reference. An embedded actor
// object is trusted ONLY when allowEmbedded is set — the signature-verified
// Update path (task 06 verifies signer == actor before calling Refresh*).
// On every content path (attributedTo/audience) it MUST be false: those
// objects are attacker-influenced, and an inline `attributedTo` claiming a
// victim's id would otherwise mint/materialize a forged profile keyed to
// that id. Bare/untrusted refs are always fetched fresh by IRI with
// FetchActorSameAuthorityReportingHostGone, which refuses redirects off the
// IRI's authority; the returned id is then bound to the fetch authority.
//
// A trusted embedded actor whose username was refused for its size is used
// too, so its #nobridge text is read. The returned document may carry an
// AdmissionError. A fetched document over a size or shape cap is a skip.
func (m *Materializer) actorDoc(ctx context.Context, actorRef *ap.Object, allowEmbedded bool) (*ap.Object, error) {
	if allowEmbedded && actorRef.IsActor() && (actorRef.PreferredUsername != "" || usernameRefused(actorRef)) {
		return actorRef, nil
	}
	doc, err := m.fetcher.FetchActorSameAuthorityReportingHostGone(ctx, actorRef.ID)
	if err != nil {
		if errors.IsTombstoned(err) {
			return nil, skip(actorRef.ID, "actor is tombstoned upstream")
		}
		if errors.IsNotFound(err) {
			return nil, skip(actorRef.ID, "actor document is unavailable upstream")
		}
		if stderrors.Is(err, ap.ErrPayloadShape) {
			return nil, skipRefusedDocument(actorRef.ID, "actor document is over a size or shape cap", err)
		}
		// A redirect off the actor's authority (a parked domain, or an open
		// redirect) is refused by the fetch and is permanent: skip the actor
		// as for a cross-authority id below.
		var validation errors.ValidationError
		if stderrors.As(err, &validation) && validation.Field == "redirect" {
			return nil, skip(actorRef.ID, "actor fetch redirected off its authority")
		}
		return nil, fmt.Errorf("materialize: fetch actor %s: %w", actorRef.ID, err)
	}
	// Bind the fetched actor's self-asserted id to the fetch authority (the
	// id becomes the bridged_actors / ap_objects key); reject a cross-host
	// claim. Empty id inherits the requested IRI.
	if doc.ID == "" {
		doc.ID = actorRef.ID
	} else if !ap.SameAuthority(doc.ID, actorRef.ID) {
		return nil, skip(actorRef.ID,
			fmt.Sprintf("actor document served a cross-authority id %s", doc.ID))
	}
	return doc, nil
}

// knownActorDoc is actorDoc for an actor already bridged: the refreshed
// document must still name stored's id. One naming another id (another bridged
// actor's, or a post's) is refused before anything is written, or its profile
// commit would repoint that id's mapping at stored's repo. Its only caller,
// ensureKnownActor, has already healed a row stranded on a content id. A
// document whose username was refused for its size gets stored's username. A
// refresh refused for a size or shape cap is logged at WARN: a new #nobridge in
// that document goes unread.
func (m *Materializer) knownActorDoc(ctx context.Context, stored *store.BridgedActor, actorRef *ap.Object, allowEmbedded bool) (*ap.Object, error) {
	doc, err := m.actorDoc(ctx, actorRef, allowEmbedded)
	if err != nil {
		if stderrors.Is(err, ap.ErrPayloadShape) {
			m.logger.Warn("refresh of a bridged actor refused; its consent and profile stay as stored",
				"ap_actor_id", stored.APActorID, "error", err)
		}
		return nil, err
	}
	if doc.ID != stored.APActorID {
		return nil, skip(stored.APActorID,
			fmt.Sprintf("refreshed document names a different actor %s", doc.ID))
	}
	if usernameRefused(doc) {
		named := *doc
		named.PreferredUsername = stored.PreferredUsername
		doc = &named
	}
	return doc, nil
}

// profileFresh reports whether the actor's materialized profile is within
// the refresh TTL.
func (m *Materializer) profileFresh(actor *store.BridgedActor) bool {
	return actor.ProfileSyncedAt != nil && m.now().Sub(*actor.ProfileSyncedAt) < m.profileTTL
}

// HasNobridgeMarker reports whether the actor document withholds bridging
// consent (#nobridge/#nobot), by the same reading the materializer applies
// before it mints.
func HasNobridgeMarker(doc *ap.Object) bool {
	return doc != nil && hasNobridgeMarker(doc)
}

// hasNobridgeMarker reports whether the actor opted out of bridging via
// #nobridge/#nobot in its summary (Lemmy bios are HTML; match the raw text),
// text dropped for its size included, or its hashtag tags.
func hasNobridgeMarker(doc *ap.Object) bool {
	summary := strings.ToLower(doc.Summary)
	if doc.Source != nil {
		summary += " " + strings.ToLower(doc.Source.Content)
	}
	if dropped := doc.OptOutText(); dropped != "" {
		summary += " " + strings.ToLower(dropped)
	}
	for _, marker := range nobridgeMarkers {
		if containsHashtag(summary, marker) {
			return true
		}
	}
	for _, tag := range doc.Tag {
		name := strings.ToLower(tag.Name)
		for _, marker := range nobridgeMarkers {
			if name == marker || name == strings.TrimPrefix(marker, "#") {
				return true
			}
		}
	}
	return false
}

// containsHashtag reports whether haystack contains marker as a whole
// hashtag token — not a prefix of a longer tag (so "#nobot" does not match
// "#nobotany"). marker is expected lowercase; haystack must already be
// lowercased.
func containsHashtag(haystack, marker string) bool {
	from := 0
	for {
		i := strings.Index(haystack[from:], marker)
		if i < 0 {
			return false
		}
		end := from + i + len(marker)
		if end >= len(haystack) || !isTagChar(haystack[end]) {
			return true
		}
		from += i + len(marker)
	}
}

// isTagChar reports whether a byte can continue a hashtag word.
func isTagChar(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
}

// buildActorProfile translates an AP Person document into a
// social.coves.actor.profile record. The bio always ends with the
// provenance line (PLAN.md locked decision 6): the original bio is
// truncated so line and bio together fit the 256-grapheme lexicon cap.
func (m *Materializer) buildActorProfile(doc *ap.Object, fallbackCreatedAt time.Time, avatar, banner *atdata.Blob) map[string]any {
	record := map[string]any{
		"$type":     CollectionActorProfile,
		"createdAt": recordDatetime(actorCreatedAt(doc, fallbackCreatedAt)),
	}
	if doc.Type == ap.TypeService {
		record["originBot"] = true
	}
	displayName := doc.Name
	if displayName == "" {
		displayName = doc.PreferredUsername
	}
	if displayName != "" {
		record["displayName"] = truncateText(displayName, 64, 640)
	}
	record["description"] = bioWithProvenance(markdownFromSummary(doc),
		provenanceLine("@", doc.PreferredUsername, doc.Host()), 256, 2560)
	// origin and originUsername form the user's home address
	// (Alice_B@lemmy.world). The username is never truncated: a cut
	// username names a different account, so an oversized one drops the
	// whole pair rather than assert a wrong address.
	if doc.PreferredUsername != "" && len(doc.PreferredUsername) <= maxOriginUsernameBytes {
		if originInstance := originHost(doc); originInstance != "" {
			record["origin"] = originInstance
		}
		record["originUsername"] = doc.PreferredUsername
	}
	if link := originURL(doc); link != "" {
		record["originUrl"] = link
	}
	if avatar != nil {
		record["avatar"] = *avatar
	}
	if banner != nil {
		record["banner"] = *banner
	}
	return record
}

// buildCommunityProfile translates an AP Group document into a
// social.coves.community.profile record. createdBy and hostedBy are the
// bridge's service DID (the bridge hosts and administers the mirror).
func (m *Materializer) buildCommunityProfile(doc *ap.Object, fallbackCreatedAt time.Time, avatar, banner *atdata.Blob) map[string]any {
	record := map[string]any{
		"$type": CollectionCommunityProfile,
		// name is a DNS label (the local part of the community's handle), and
		// the lexicon caps it at 63 — the DNS label limit — not 64. Nothing
		// here validates against the lexicon, so the cap must hold at build
		// time or a 64-byte name ships and the appview refuses it.
		"name":      truncateText(doc.PreferredUsername, 63, 63),
		"createdBy": m.serviceDID,
		"hostedBy":  m.serviceDID,
		"createdAt": recordDatetime(actorCreatedAt(doc, fallbackCreatedAt)),
		// Explicit even though the lexicon defaults it: emitting the default
		// costs nothing and avoids breaking consumers that map a missing
		// visibility field to the empty string.
		"visibility": "public",
	}
	if doc.Name != "" {
		record["displayName"] = truncateText(doc.Name, 128, 1280)
	}
	// origin is the instance the community REALLY lives on ("lemmy.world"),
	// so clients can render !technology@lemmy.world instead of the flattened
	// DNS handle technology.lemmy-world.tdpl.io — the handle can carry the
	// Lemmy host only lossily (dots become hyphens), and the mapping is not
	// reversible on the client side.
	//
	// The value is SELF-ASSERTED: nothing in the record proves it. The Coves
	// AppView honours it only when the writing repo's PDS is in its
	// TRUSTED_BRIDGE_PDS_HOSTS or the origin is provable from the repo's
	// DNS-verified handle (see admitCommunityOrigin in the Coves repo; that
	// side lives on the coves feat/community-origin-resolve stack). A
	// bridged community's handle proves tdpl.io, never lemmy.world, so this
	// field renders on Coves ONLY because the bridge PDS is in that trust
	// list — an appview that does not trust us drops it with a warning and
	// indexes the community without an origin (the record is never refused
	// over it). It is the bare lowercase hostname: the only form the appview
	// accepts — a scheme, port, IP literal or trailing dot is dropped at
	// index time, so originHost omits the field rather than assert one that
	// would be thrown away or, worse, name the wrong instance.
	//
	// Not to be confused with store.Origin (models.go), which records which
	// SIDE of the bridge authored an object (fediverse vs bridge) for echo
	// suppression; store.OriginInstance is the field with this meaning.
	if originInstance := originHost(doc); originInstance != "" {
		record["origin"] = originInstance
	}
	if link := originURL(doc); link != "" {
		record["originUrl"] = link
	}
	// Lemmy 1.0 sends a short `description` beside the sidebar in
	// summary/source; the short one is the profile description, the sidebar
	// its fallback. The consent check (hasNobridgeMarker) does not read it.
	description := stripActiveHTML(strings.TrimSpace(doc.Description))
	if description == "" {
		description = markdownFromSummary(doc)
	}
	record["description"] = bioWithProvenance(description,
		provenanceLine("!", doc.PreferredUsername, doc.Host()), 1000, 10000)
	if doc.Sensitive != nil && *doc.Sensitive {
		record["contentWarnings"] = []any{"nsfw"}
	}
	if avatar != nil {
		record["avatar"] = *avatar
	}
	if banner != nil {
		record["banner"] = *banner
	}
	return record
}

// actorCreatedAt prefers the AP published time; absent that, the stable
// bridged_actors creation time (never time.Now(), which would produce a new
// record CID on every refresh and defeat idempotent re-puts).
func actorCreatedAt(doc *ap.Object, fallback time.Time) time.Time {
	if doc.Published.OK() {
		return doc.Published.Time
	}
	if !fallback.IsZero() {
		return fallback
	}
	return time.Unix(0, 0)
}

// markdownFromSummary renders the actor's summary/bio as markdown,
// preferring the AP source markdown like body content does.
func markdownFromSummary(doc *ap.Object) string {
	if doc.Source != nil && strings.TrimSpace(doc.Source.Content) != "" {
		mt := doc.Source.MediaType
		if mt == "" || strings.HasPrefix(mt, "text/markdown") || strings.HasPrefix(mt, "text/plain") {
			return stripActiveHTML(strings.TrimSpace(doc.Source.Content))
		}
	}
	// No platform: a bio is stored as markdown, never parsed for spoilers.
	description, err := htmlToMarkdown(doc.Summary, "")
	if err != nil {
		// A bio over the HTML limits is omitted: it must not keep the actor
		// from being bridged.
		return ""
	}
	return description
}

// provenanceLine renders the visible bridging label: sigil is "@" for
// persons, "!" for communities (the fediverse conventions).
func provenanceLine(sigil, username, instance string) string {
	return fmt.Sprintf("🌉 bridged from %s%s@%s by Tidepool", sigil, username, instance)
}

// bioWithProvenance appends the provenance line to a bio, truncating the
// original bio so the whole value fits both the grapheme and byte lexicon
// caps. The provenance line is always preserved intact.
func bioWithProvenance(bio, provenance string, maxGraphemes, maxBytes int) string {
	if bio == "" {
		return truncateText(provenance, maxGraphemes, maxBytes)
	}
	// Two graphemes for the blank line between bio and provenance.
	budget := maxGraphemes - graphemeCount(provenance) - 2
	byteBudget := maxBytes - len(provenance) - 2
	if budget <= 0 || byteBudget <= 0 {
		return truncateText(provenance, maxGraphemes, maxBytes)
	}
	return truncateText(bio, budget, byteBudget) + "\n\n" + provenance
}

// maxOriginHostLen is the lexicon's maxLength for community.profile.origin
// (the DNS name limit).
const maxOriginHostLen = 253

// originHost derives the community.profile origin from the Group's canonical
// id: the lowercase hostname, or "" when the id carries nothing the appview
// would accept as one. A non-default port is a different instance than the
// bare host (lemmy.example:8536 is not lemmy.example), so rather than assert
// a wrong origin the field is omitted and the community keeps rendering by
// its flattened handle. IP literals and over-long names are omitted for the
// same reason: the appview refuses them, and an omitted field degrades to
// today's behaviour while a refused record would not.
func originHost(doc *ap.Object) string {
	_, host := originSchemeAndHost(doc)
	return host
}

// originSchemeAndHost is originHost plus the id's scheme from the same parse
// (url.Parse lowercases it). Nodeinfo discovery uses the id's own scheme, so
// a plain-http instance (the local e2e Lemmy) is reached as it serves.
func originSchemeAndHost(doc *ap.Object) (scheme, host string) {
	if doc.ID == "" {
		return "", ""
	}
	u, err := url.Parse(doc.ID)
	if err != nil || u.Port() != "" {
		return "", ""
	}
	host = strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host == "" || len(host) > maxOriginHostLen || net.ParseIP(host) != nil {
		return "", ""
	}
	return u.Scheme, host
}

// maxOriginUsernameBytes is the lexicon's maxLength for
// actor.profile.originUsername; atproto string maxLength counts UTF-8 bytes.
const maxOriginUsernameBytes = 256

// originURL derives the profile's originUrl: the actor's own `url` when it
// is a single absolute https link on the actor id's host (the human-facing
// profile page, e.g. https://example.social/@alice), otherwise the actor id.
// A url on another host is self-asserted and could point anywhere, so it is
// not trusted. Each candidate must also pass the lexicon's `uri` format
// (syntax.ParseURI) and be http(s); a failing url falls back to the id, and
// a failing id omits the field, like originHost. Returns "" when the id is
// not an absolute URL either.
func originURL(doc *ap.Object) string {
	id, err := url.Parse(doc.ID)
	if err != nil || id.Scheme == "" || id.Host == "" {
		return ""
	}
	if len(doc.URL) == 1 && doc.URL[0].Href != "" {
		link, err := url.Parse(doc.URL[0].Href)
		if err == nil && link.Scheme == "https" && strings.EqualFold(link.Host, id.Host) && isValidOriginURL(doc.URL[0].Href) {
			return doc.URL[0].Href
		}
	}
	if !isValidOriginURL(doc.ID) {
		return ""
	}
	return doc.ID
}

// isValidOriginURL reports whether candidate is an http(s) link the
// lexicon's `uri` format accepts (lowercase scheme, printable ASCII, at most
// 8192 bytes).
func isValidOriginURL(candidate string) bool {
	if _, err := syntax.ParseURI(candidate); err != nil {
		return false
	}
	return isSafeLinkScheme(candidate)
}
