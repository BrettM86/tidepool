// Package store is Tidepool's persistence spine: one repository per table,
// behind interfaces, using raw parameterized SQL over database/sql. Later
// tasks (identity, materializer, ingestion) consume these interfaces.
//
// Conventions shared by all repositories:
//   - Writes are idempotent upserts (ON CONFLICT) keyed on the AP id.
//   - Misses return errors satisfying errors.IsNotFound.
//   - Deletes are soft (deleted_at) where the schema supports them.
package store

import (
	"context"
	"database/sql"
	"time"
)

// ObjectModeration is the moderation state the BRIDGE owns for one bridged
// object: a community's thread LOCK, and its removal of a native COMMENT —
// decisions with no home in either repo (see migration 025).
//
// It is its OWN interface, held only by the two places that moderate: the
// announced-moderation dispatch and the native comment consumer. It was briefly
// embedded in APObjects, which every strongRef resolution holds — the echo
// classifier, the vote aggregator, the stats refresher, the materializer, the
// outbound enqueuer — and that put SetLock/SetRemoval/ClearRemoval within reach
// of five callers that have no business moderating anything. The TABLE is
// separate from ap_objects for its own reason (putMapping rewrites a whole
// mapping row, so a re-pin would clear a lock); this separation is the other
// one, and they are not the same argument.
type ObjectModeration interface {
	// SetLock records a community's lock on an object, or its Undo. Locking an
	// already-locked object preserves the ORIGINAL locked_at — a re-announced
	// Lock is the same decision, not a new one. Both stamp the object's lock
	// decision time (CommentLockAmong): an Undo writes an explicit unlocked
	// row even for an object that was never locked itself, because it opens
	// that object's subtree under a locked ancestor. Unlocking is scoped to
	// the community that holds the row: it is a no-op for anyone else.
	SetLock(ctx context.Context, object ModeratedObject, locked bool) error

	// LockedAmong returns the first of the given at-uris that currently carries
	// a lock, or "" when none does. It takes a SET because the question is
	// always asked of a thread — a comment is refused by a lock on its parent
	// OR on its thread root — and one statement keeps that one round trip
	// however many ancestors it names. Empty at-uris are ignored; an object no
	// community has ever moderated simply has no row, which is the answer
	// "open" rather than an error.
	LockedAmong(ctx context.Context, atURIs ...string) (string, error)

	// CommentLockAmong answers whether a comment chain is locked, chain being
	// a comment's parent and its comment ancestors, nearest first. A comment
	// lock and its Undo each overwrite the lock state of a comment's whole
	// subtree on both peers, so the chain's effective state is the most
	// recently decided one among its objects: it returns that object's at-uri
	// when the decision is a lock, and "" when it is an unlock or nothing in
	// the chain was ever decided. Empty at-uris are ignored.
	CommentLockAmong(ctx context.Context, chain ...string) (string, error)

	// SetRemoval records a community's removal of a COMMENT: when it happened,
	// under which code, and with the moderator's own reason. Re-recording an
	// existing removal keeps the ORIGINAL removed_at — a re-delivered Delete is
	// the same decision arriving twice.
	//
	// removedAt is the removal's stored time after the write — the original
	// one on a re-recording — which is the createdAt of the removal record the
	// caller publishes into the community repo, so a redelivery rebuilds
	// byte-identical record bytes.
	//
	// COMMENTS ONLY, deliberately. A post's removal is a record in the
	// community's own repo, written atomically with the withdrawal of the
	// acceptance it replaces; a second copy here would be a second source of
	// truth for one decision, and the two would disagree the first time the
	// commit succeeded and this write did not.
	SetRemoval(ctx context.Context, object ModeratedObject, code, reason string) (removedAt time.Time, err error)

	// RemovedAmong returns the first of the given at-uris that currently carries
	// a standing removal, or "" when none does. It is LockedAmong's twin, read
	// by the native comment consumer so a reply to a removed comment — and an
	// edit of one — is not federated. Empty at-uris are ignored.
	RemovedAmong(ctx context.Context, atURIs ...string) (string, error)

	// ClearRemoval lifts a removal (Undo{Delete}), scoped to the community that
	// made it: clearing is a no-op for anyone else, and a no-op success for an
	// object nobody removed. The row survives — a lock on the same object is a
	// separate decision and is not lifted with it.
	//
	// cleared reports whether a removal was actually standing, so a caller can
	// count and log what HAPPENED rather than what was attempted: a re-delivered
	// Undo, or one for a comment this community never removed, is a no-op and
	// must not read in the metrics as another moderator reversal.
	ClearRemoval(ctx context.Context, atURI, communityDID string) (cleared bool, err error)

	// CommunityHoldsAnyLock reports whether a community currently holds a lock
	// on anything at all. It answers the ONE question left when a comment's
	// thread cannot be determined: a community holding no lock cannot have
	// locked the thread we failed to name, so there is provably nothing to miss.
	// It is never the refusal rule itself — a lock is per-object, and a
	// community holding one says nothing about its other threads.
	CommunityHoldsAnyLock(ctx context.Context, communityDID string) (bool, error)

	// HoldsCommentLockInThread reports whether a community currently holds a
	// lock on a COMMENT in the thread rooted at threadRootATURI. It answers
	// the question left when a comment's walk up its parent chain stops short
	// of the top: the thread root's own lock is asked directly, so the only
	// lock such a walk can miss is one on a comment of the same thread. A
	// bridged comment names its thread on its mapping (thread_root_at_uri), a
	// native one in its outbound snapshot (rootAtUri); a locked comment whose
	// thread is recorded in neither might be in this one and counts as held.
	HoldsCommentLockInThread(ctx context.Context, communityDID, threadRootATURI string) (bool, error)
}

// APObjects maps AP object ids to the atproto records they materialized
// as, and back. Every materialization writes a mapping; every strongRef
// resolution reads one.
type APObjects interface {
	// PutMapping idempotently upserts a mapping keyed on APID. It validates
	// DID, Collection, RKey, and CID, derives ATURI from the first three,
	// and returns the stored row. An empty Origin defaults to
	// OriginFediverse (bridge-emitted writes must say OriginBridge
	// explicitly). Re-putting an existing APID updates APType, Origin, DID,
	// Collection, RKey, ATURI, CID, and PublishedAt, refreshes IndexedAt,
	// and clears any soft delete (re-materialization revives the mapping).
	PutMapping(ctx context.Context, mapping APObjectMapping) (*APObjectMapping, error)

	// PutMappingTx is PutMapping executed on an existing transaction — the
	// seam repo.TxSideEffect uses so a record commit and its mapping land
	// atomically (task 11 closed the PutRecord→PutMapping crash window).
	PutMappingTx(ctx context.Context, tx *sql.Tx, mapping APObjectMapping) (*APObjectMapping, error)

	// GetByAPID returns the mapping for an AP object id, including
	// soft-deleted rows (callers can check IsDeleted to detect tombstones).
	GetByAPID(ctx context.Context, apID string) (*APObjectMapping, error)

	// DeletedInTx reports whether the mapping for apID is currently
	// soft-deleted, read ON THE GIVEN TRANSACTION so a commit's side effect
	// can re-check consent state atomically with its write — the guard that
	// stops the vote-stats refresher from resurrecting a soft-deleted mapping
	// (PutMappingTx unconditionally clears deleted_at). A missing mapping is an
	// error satisfying errors.IsNotFound.
	DeletedInTx(ctx context.Context, tx *sql.Tx, apID string) (bool, error)

	// ATURIInTx returns the at-uri the mapping for apID currently names
	// (soft-deleted rows included), read ON THE GIVEN TRANSACTION so a
	// commit's side effect sees a mapping a concurrent commit stored after
	// its own pre-commit read. A missing mapping is an error satisfying
	// errors.IsNotFound.
	ATURIInTx(ctx context.Context, tx *sql.Tx, apID string) (string, error)

	// GetByATURI returns the mapping for an at-uri, including soft-deleted
	// rows.
	GetByATURI(ctx context.Context, atURI string) (*APObjectMapping, error)

	// ResolveStrongRef resolves an AP object id to the (at-uri, cid) pair a
	// strongRef needs. The two failure modes are deliberately distinct so
	// the materializer can branch on them:
	//   - a missing object returns an error satisfying errors.IsNotFound —
	//     the trigger to fetch and materialize the ancestor chain;
	//   - a soft-deleted object returns an error satisfying
	//     errors.IsTombstoned (and NOT IsNotFound) — the subtree must be
	//     dropped, never re-fetched.
	ResolveStrongRef(ctx context.Context, apID string) (atURI string, cid string, err error)

	// ListByActorDID returns all live (not soft-deleted) mappings whose
	// record either lives in the actor's repo (did) or was authored by the
	// actor into another repo (author_did). The second case is the LEGACY
	// post era only: those posts were written into the community's repo. A
	// postv2 and every comment live in the author's own repo, so did answers
	// for them. Task 05's Delete(Actor) scrub enumerates these.
	ListByActorDID(ctx context.Context, did string) ([]*APObjectMapping, error)

	// ListLiveFediverseAfter returns up to limit live (not soft-deleted)
	// fediverse-origin mappings in any of collections whose id is greater than
	// afterID, ordered by id: one keyset page of a walk over bridged content.
	ListLiveFediverseAfter(ctx context.Context, collections []string, afterID int64, limit int) ([]*APObjectMapping, error)

	// ListCommentChildren returns every mapping, soft-deleted ones included,
	// whose recorded parent edge (parent_at_uri, migration 076) is one of
	// parentATURIs: one level of a walk down a comment subtree. Deleted rows
	// are returned because a subtree is reached THROUGH a deleted comment.
	ListCommentChildren(ctx context.Context, parentATURIs []string) ([]*APObjectMapping, error)

	// ListThreadCommentsWithoutParent returns the mappings in the thread
	// rooted at threadRootATURI that carry no recorded parent edge: comments
	// mapped before migration 076, whose parent only their record names.
	// Soft-deleted rows are returned too, as ListCommentChildren returns them,
	// so a walk can pass through them or report that it cannot.
	ListThreadCommentsWithoutParent(ctx context.Context, threadRootATURI string) ([]*APObjectMapping, error)

	// SoftDelete marks the mapping for an AP object id as deleted, in one
	// atomic statement. Deleting an already-deleted mapping is a no-op that
	// preserves the original tombstone time; a missing mapping is an error
	// satisfying errors.IsNotFound.
	SoftDelete(ctx context.Context, apID string) error

	// Restore clears a soft delete (Undo{Delete}/restore): the explicit
	// counterpart task 05 required so an un-deleted object can be
	// re-materialized (commitRecord refuses to resurrect a mapping whose
	// deleted_at is set). Restoring a live mapping is a no-op success; a
	// missing mapping is an error satisfying errors.IsNotFound.
	Restore(ctx context.Context, apID string) error

	// MarkCommunityAnnounced records that a followed community vouched for the
	// object: its own Announce carried the object, or an Mbin magazine relayed
	// a comment in a thread rooted on the magazine's own entry (the mark goes
	// on that root). Deferred backfill sets the same marker directly when an
	// inbox-sourced item lands (DeferredBackfillItems.DeleteLandedItem and
	// MarkInboxContentAnnounced). The mark is one-way: nothing clears it, and
	// PutMapping upserts leave it alone. A missing mapping is an error
	// satisfying errors.IsNotFound.
	MarkCommunityAnnounced(ctx context.Context, apID string) error

	// SetCommunityDIDIfUnset records communityDID as the mapping's community
	// binding only when it has none: a binding already made is never
	// overwritten. It is how a binding derived from a record is kept before
	// that record is deleted. Setting an already-bound or missing mapping is
	// a no-op success.
	SetCommunityDIDIfUnset(ctx context.Context, apID, communityDID string) error

	// SetParentATURIIfUnset records parentATURI as the mapping's parent edge
	// (migration 076) only when it has none: an edge already recorded is never
	// overwritten. It is how an edge read from a record is kept before that
	// record is deleted. Setting an already-set or missing mapping is a no-op
	// success.
	SetParentATURIIfUnset(ctx context.Context, apID, parentATURI string) error
}

// BridgedActors registers fediverse actors bridged into atproto and their
// escrowed signing keys and consent state.
type BridgedActors interface {
	// UpsertActor idempotently upserts an actor keyed on APActorID and
	// returns the stored row. ConsentState must be stated explicitly (the
	// zero value is rejected; there is no fail-open default). On conflict:
	//   - Handle, SigningKeyEncrypted, and PreferredUsername are sticky:
	//     an empty handle or username, or nil key on the incoming actor,
	//     preserves the stored value; non-empty values overwrite it.
	//   - DID, ActorType, ConsentState, and CreatedAt never change.
	//     Identity is immutable once minted: an upsert whose DID or
	//     ActorType diverges from the stored row returns an error
	//     satisfying errors.IsAlreadyExists.
	//   - Tombstoned actors are frozen: upserting an actor whose stored
	//     ConsentState is ConsentStateDeleted modifies nothing and returns
	//     the stored row as-is (consent stays deleted).
	// A new non-empty handle is claimed in the same transaction as its actor
	// row; changing a handle transfers its claim and releases the old one.
	// Same-handle, empty-handle and tombstoned upserts leave claims unchanged
	// (including legacy handles with no claim). A claim or legacy handle held
	// by another actor returns a handle conflict without changing either row.
	UpsertActor(ctx context.Context, actor BridgedActor) (*BridgedActor, error)
	// UpsertActorOnInsert shares UpsertActor's transaction and invokes onInsert
	// after a newly inserted row and its handle claim are written. A callback
	// error rolls back both writes; refreshes never invoke the callback.
	UpsertActorOnInsert(ctx context.Context, actor BridgedActor, onInsert func(ctx context.Context, tx *sql.Tx, stored *BridgedActor) error) (*BridgedActor, error)

	// GetByAPActorID returns the actor for an AP actor id.
	GetByAPActorID(ctx context.Context, apActorID string) (*BridgedActor, error)

	// GetByDID returns the actor for a bridged DID.
	GetByDID(ctx context.Context, did string) (*BridgedActor, error)

	// GetByHandle returns the actor for a bridged handle. Task 03 uses it
	// for handle-collision suffixing during minting and for
	// com.atproto.identity.resolveHandle.
	GetByHandle(ctx context.Context, handle string) (*BridgedActor, error)
	// GetByHandleOrPending resolves either assigned or reserved handles.
	GetByHandleOrPending(ctx context.Context, handle string) (*BridgedActor, error)

	// SetPreferredUsernameByDID saves the raw fetched actor username (or the
	// rename job's label-confirmed actor-URL name) without
	// marking the profile synced or changing any other actor fields. It
	// saves only to a live, non-tombstoned row and returns NotFound when no
	// such row exists.
	SetPreferredUsernameByDID(ctx context.Context, did, preferredUsername string) error

	// HandleTaken reports whether a handle has a claim or is held by a
	// bridged_actors row that predates claims.
	HandleTaken(ctx context.Context, handle string) (bool, error)

	// HandleHolder returns the actor holding handle, through a handle claim
	// or bridged_actors.handle; nil, nil when the handle is free.
	HandleHolder(ctx context.Context, handle string) (*HandleHolder, error)

	// SetPendingHandle claims handle for the actor and stores it as
	// pending_handle in one transaction. Success starts a new attempt and
	// clears any recorded handle migration error. Re-reserving the actor's
	// current pending handle is idempotent; reserving a different one while
	// a pending handle is set returns a conflict error and claims nothing.
	SetPendingHandle(ctx context.Context, did, handle string) error

	// RecordHandleMigrationError records the last definitive failure of the
	// current rename attempt without changing the reserved handle or its
	// claim. SetPendingHandle and FinalizeHandleRename clear it.
	RecordHandleMigrationError(ctx context.Context, did string, code HandleMigrationErrorCode, message string) error

	// FinalizeHandleRename swaps pending_handle into handle in one
	// transaction and runs onFinalize last. It refuses a tombstoned actor
	// (errors.IsTombstoned) and, when pending_handle is not expectedPending,
	// returns an error satisfying errors.IsAlreadyExists without a change.
	// lockCommits, when not nil, runs first, before the actor row is locked:
	// a caller whose onFinalize appends a repo event passes
	// repo.LockCommitsTx, so the global commit lock is taken before the
	// row (the lock order: commit lock, account lock, bridged_actors row).
	FinalizeHandleRename(ctx context.Context, did, expectedPending string, lockCommits func(ctx context.Context, tx *sql.Tx) error, onFinalize func(ctx context.Context, tx *sql.Tx, renamed *BridgedActor) error) (*BridgedActor, error)

	// IsForwardRenameCandidate reports whether the actor still needs a
	// forward rename.
	IsForwardRenameCandidate(ctx context.Context, did, bridgeHostname, handleZoneRoot string) (bool, error)
	// ListForwardRenameCandidates lists live old-format actors in insertion order.
	ListForwardRenameCandidates(ctx context.Context, bridgeHostname, handleZoneRoot string) ([]string, error)
	ListRollbackCandidates(ctx context.Context, bridgeHostname, handleZoneRoot string, dids []string) ([]string, error)
	// ListCommunityBareCandidates lists one community-bare candidate set in
	// insertion order, limited to dids when dids is not nil.
	ListCommunityBareCandidates(ctx context.Context, set CommunityBareSet, bridgeHostname, handleZoneRoot string, dids []string) ([]string, error)
	// ListLivePersonAPActorIDs lists the AP actor ids of every bridged
	// person that is not tombstoned (nobridge actors included), in
	// insertion order: the user refresh-profile walk's work list.
	ListLivePersonAPActorIDs(ctx context.Context) ([]string, error)
	// MarkPendingRevertSubmitted records, before the POST, that a rollback
	// is about to submit a PLC update back to the current handle while
	// expectedPending is pending. It fails (errors.IsAlreadyExists) unless a
	// live actor still has expectedPending pending, so no POST follows.
	MarkPendingRevertSubmitted(ctx context.Context, did, expectedPending string) error
	// AbandonPendingHandle clears pending_handle and releases its claim,
	// keeping handle. It refuses a tombstoned actor (errors.IsTombstoned) and
	// a pending_handle other than expectedPending (errors.IsAlreadyExists).
	// onPLCReverted runs last in the transaction, and only when
	// MarkPendingRevertSubmitted was recorded during this pending handle,
	// that is when a PLC update back to the handle may have landed.
	// lockCommits runs first, as in FinalizeHandleRename.
	AbandonPendingHandle(ctx context.Context, did, expectedPending string, lockCommits func(ctx context.Context, tx *sql.Tx) error, onPLCReverted func(ctx context.Context, tx *sql.Tx, actor *BridgedActor) error) (*BridgedActor, error)

	// SetConsentState transitions the actor's consent state. Deleted is
	// terminal: transitioning away from ConsentStateDeleted returns an
	// error satisfying errors.IsValidation (re-tombstoning an already
	// deleted actor stays a no-op success). Withdrawing consent (ok to
	// nobridge) or deleting the actor also ends its follows of hosted Groups
	// (GroupFollowers.Delete semantics).
	SetConsentState(ctx context.Context, apActorID string, state ConsentState) error
	// ConsentStateUnderAccountLock reads the actor's consent state under its
	// account lock (the lock SetConsentState and a direct Create take), so
	// the read orders after any consent flip in flight.
	ConsentStateUnderAccountLock(ctx context.Context, apActorID string) (ConsentState, error)

	// MarkProfileSynced records when the actor's profile record was last
	// (re)materialized, and the fetched document's exact preferredUsername in
	// the same write. An empty preferredUsername leaves the stored name intact.
	MarkProfileSynced(ctx context.Context, apActorID string, syncedAt time.Time, preferredUsername string) error

	// DeleteActorRow removes the row for apActorID only while it still
	// carries did: the compensation for a first bridge whose profile commit
	// was refused right after it inserted the row. It is not how an actor is
	// deleted (that is a ConsentStateDeleted tombstone, which keeps the row).
	// A missing row, or one carrying another DID, is an error satisfying
	// errors.IsNotFound. lockCommits, when non-nil, runs first, before the
	// row is deleted, as in FinalizeHandleRename. onDelete, when non-nil,
	// runs only after a row was deleted, in the delete's transaction; its
	// error rolls the delete back.
	DeleteActorRow(ctx context.Context, apActorID, did string, lockCommits, onDelete func(ctx context.Context, tx *sql.Tx) error) error

	// ListInstanceLabels returns distinct second-label instances under zoneRoot,
	// including labels whose actors are all deleted (HasLiveActor=false).
	ListInstanceLabels(ctx context.Context, zoneRoot string) ([]InstanceLabel, error)

	ListLabelContributions(ctx context.Context, zoneRoot, label string, cutoff time.Time, after ContributionCursor, limit int) ([]Contribution, error)

	ListOutrightQualifiedLabels(ctx context.Context, zoneRoot string, labels []string, grandfatherCutoff time.Time) ([]OutrightQualification, error)
}

// APActors persists the ActivityPub identities Coves users get on the user
// origin (task 13): one Person actor per DID, its sealed RSA key, and the
// webfinger lookup key (normalized_origin, kind, local_part).
//
// The local part is FROZEN at creation: a handle change updates the profile
// cache only, never the local part, so a minted @alice@coves.social keeps
// resolving after the user renames.
type APActors interface {
	// Create inserts a new actor and returns the stored row. A created
	// actor is always enabled and unpaused (default-on federation,
	// decision 11): the lifecycle fields on the argument are ignored, and
	// disabling goes through SetEnabled. Uniqueness violations — did,
	// actor_id, or (normalized_origin, kind, local_part) — return an error
	// satisfying errors.IsAlreadyExists, mapped from the constraint name
	// rather than pre-checked (a pre-check races).
	Create(ctx context.Context, actor APActor) (*APActor, error)

	// GetByDID returns the actor for a Coves DID. A miss is an error
	// satisfying errors.IsNotFound.
	GetByDID(ctx context.Context, did string) (*APActor, error)

	// GetByOriginLocalPart returns the Person actor for a (normalized
	// origin, local part) pair, scoped to the routed Host so vanity origins
	// hosting the same local part stay distinct. A Group of the same name is
	// not returned. A miss is an error satisfying errors.IsNotFound.
	GetByOriginLocalPart(ctx context.Context, normalizedOrigin, localPart string) (*APActor, error)

	// ListByOriginLocalPart returns every actor of any kind holding a
	// (normalized origin, local part) pair — the webfinger lookup — Person
	// first, then Group. A miss is an empty slice, not an error.
	ListByOriginLocalPart(ctx context.Context, normalizedOrigin, localPart string) ([]APActor, error)

	// SetEnabled toggles federation for an actor: disabling stamps
	// disabled_at, re-enabling clears it and re-stamps enabled_at. A
	// missing actor is an error satisfying errors.IsNotFound.
	//
	// A TOMBSTONED actor is never re-enabled: the destructive tier is terminal,
	// and the refusal lives in the statement so no caller can undo a withdrawal
	// by writing a preference. Disabling one is still honoured (it is already
	// disabled, and the write is idempotent).
	SetEnabled(ctx context.Context, did string, enabled bool) error

	// SetEnabledTx is SetEnabled on an existing transaction — the seam the
	// opt-out uses so the flag and the cancellation of the actor's queued work
	// land together. Half of that state is a silent wrong answer in either
	// direction: an actor disabled with live deliveries keeps publishing for
	// someone who opted out, and cancelled deliveries under an enabled actor
	// lose work while the bridge believes it still federates for them. A nil tx
	// is an error satisfying errors.IsValidation.
	SetEnabledTx(ctx context.Context, tx *sql.Tx, did string, enabled bool) error

	// SetPaused adds or removes the actor's account-status pause source;
	// delivery_paused is derived from the pause source set, so an account
	// label's pause stays. A missing actor is an error satisfying
	// errors.IsNotFound.
	SetPaused(ctx context.Context, did string, paused bool) error

	// Tombstone withdraws the identity (task 17d's destructive tier): the actor
	// document answers 410 Gone from then on, and the actor is disabled in the
	// same statement so it cannot stay discoverable after being withdrawn.
	//
	// TERMINAL. Nothing clears it, and nothing here promises resurrection:
	// peers that honoured the Delete this accompanies cannot restore what they
	// dropped. Re-tombstoning preserves the original time. A missing actor is an
	// error satisfying errors.IsNotFound.
	Tombstone(ctx context.Context, did string) error

	// TombstoneTx is Tombstone on an existing transaction — the seam the
	// destructive tier uses so the withdrawal and the activities that announce
	// it commit together. An actor tombstoned without the Delete being enqueued
	// is an identity that vanished while its content stayed. A nil tx is an
	// error satisfying errors.IsValidation.
	TombstoneTx(ctx context.Context, tx *sql.Tx, did string) error

	// UpdateProfile refreshes the cached display name, summary, and avatar
	// and bumps updated_at. The local part is frozen.
	// A missing actor is an error satisfying errors.IsNotFound.
	UpdateProfile(ctx context.Context, did string, profile APActorProfile) error
	// SetFallbackName fills an empty name without claiming the profile has been read.
	SetFallbackName(ctx context.Context, did, handle string) error
	// SetAggregator caches a confirmed declaration or absence for an active actor.
	SetAggregator(ctx context.Context, did string, aggregator bool) error
	// BackfillAvatar never overwrites a profile event, including a removal.
	BackfillAvatar(ctx context.Context, did, avatarURL string) error
}

// CommunityBans is one community's exclusion of one native author (migration
// 027) — the durable half of an announced Block.
//
// It is its OWN interface, held only by the two places that need it: the
// announced-moderation dispatch that writes bans, and the admission gate that
// reads them. It is not part of Communities, which half the bridge holds to
// resolve follow state and AP group ids.
type CommunityBans interface {
	// Ban records the exclusion AND cancels that author's PENDING deliveries to
	// that community, in ONE transaction, returning how many were cancelled.
	//
	// The two are one decision and cannot be separated: the row stops the
	// author's NEXT post, the cancellation stops the ones already queued, and a
	// row that committed without the cancellation would leave the queue pushing
	// a banned author's posts at a community that rejects them until each
	// poisons — with nothing to retry, because Lemmy sends the Block once.
	//
	// One exception survives the cancel: the Undo of a vote whose Like/Dislike
	// was already delivered to that inbox, so a vote the peer holds is not left
	// standing. Post and comment Deletes, other Undos, and an Undo whose vote
	// this same ban cancels are cancelled with the rest.
	//
	// Re-banning resets banned_at to now (it is when the ban now in force was
	// recorded, which Lift's unban-moment rule compares against) and takes the
	// expiry, reason and removeData from the new activity, which are the parts
	// a moderator can genuinely re-issue. A re-delivered Block resets it too:
	// the row cannot tell it from a re-ban, and the reset fails closed.
	//
	// A ban whose expiry has ALREADY PASSED is still RECORDED — it is a faithful
	// account of what the moderator sent, and a redelivery must find the same row
	// — but it cancels nothing, because it is not in force and a cancelled
	// delivery is never re-queued.
	//
	// AND IT NEVER WEAKENS A BAN THAT IS IN FORCE. An old Block redriven from the
	// dead-letter queue or replayed from a backfill arrives under a new activity
	// id that inbox dedup cannot recognize; written last-writer-wins over the
	// permanent ban the moderators escalated to, its past expiry reads as
	// unbanned forever after, and no activity exists that could correct it. So a
	// write that is already expired on arrival is dropped when a standing ban
	// would lose by it — expiry, reason and removeData together. refused reports
	// that drop: nothing was written and the standing ban is unchanged.
	Ban(ctx context.Context, ban CommunityBan) (cancelled int64, refused bool, err error)

	// Lift removes the ban (Undo{Block}). lifted says a ban was removed;
	// retained, when non-nil, is the ban that was there and was DELIBERATELY
	// LEFT, with the clock it was judged at — the two are different answers and
	// lifted is false with retained nil only when there was nothing at all.
	//
	// It lifts ONLY the exclusion: content removed under removeData stays
	// removed, because Lemmy models restoration as a separate restore_data flag.
	//
	// undoneExpiry is the expiry the UNDONE Block named (nil when it named none),
	// and it is the replay guard: an Undo can be redriven under a new activity id
	// after the ban it reversed has been replaced, and an unconditional delete
	// then lifts the newer ban forever. An Undo of a ban ending at T therefore
	// cannot remove a ban in force that outlives T, unless T is a PieFed/PyLova
	// unban moment: not after now and not before the standing ban's banned_at.
	// An Undo naming NO expiry still lifts unconditionally — nothing in the row
	// can distinguish it from its own replay.
	Lift(ctx context.Context, communityDID, subjectDID string, undoneExpiry *time.Time) (lifted bool, retained *RetainedBan, err error)

	// Standing reports whether the author is CURRENTLY banned from the
	// community — expiry included, because a lapsed ban must read exactly like
	// no ban: Lemmy sends no Undo when a timed ban runs out, so the clock is the
	// only thing that ever lifts it.
	Standing(ctx context.Context, communityDID, subjectDID string) (bool, error)

	// StandingTx is Standing on an existing transaction — the seam the
	// acceptance commit uses to re-ask the question INSIDE the transaction that
	// writes the acceptance and enqueues the delivery. A ban read before that
	// transaction opens is a decision made about state that can change before it
	// is acted on: the ban's own transaction cancels every pending delivery, so
	// a post admitted after it lands is one the cancellation could never catch.
	// A nil tx is an error satisfying errors.IsValidation.
	StandingTx(ctx context.Context, tx *sql.Tx, communityDID, subjectDID string) (bool, error)

	// ListInForce returns every ban in force now (permanent, or expiring after
	// now by the database clock), ordered by community and subject, with its
	// reason, expiry and BannedAt (when the ban now in force was recorded).
	ListInForce(ctx context.Context) ([]CommunityBan, error)
}

// Communities tracks the AP groups the bridge subscribes to and their
// backfill progress.
type Communities interface {
	// UpsertCommunity idempotently upserts a community keyed on APGroupID
	// and returns the stored row. Sensitive is written on insert only. On
	// conflict it updates PreferredUsername only; follow state, Sensitive and
	// timestamps are preserved, and DID and Instance are immutable: an
	// upsert whose DID or Instance diverges from the stored row returns an
	// error satisfying errors.IsAlreadyExists.
	UpsertCommunity(ctx context.Context, community Community) (*Community, error)

	// SetSensitive records the Group's sensitive (NSFW) flag as last seen in
	// its document. A missing row returns errors.IsNotFound.
	SetSensitive(ctx context.Context, apGroupID string, sensitive bool) error

	// GetByAPGroupID returns the community for an AP group id.
	GetByAPGroupID(ctx context.Context, apGroupID string) (*Community, error)

	// GetByDID returns the community for a bridged repo DID.
	GetByDID(ctx context.Context, did string) (*Community, error)

	// SetFollowState transitions the Follow subscription state. Arbitrary
	// transitions are legal — the states are driven by external AP
	// activities (Accept, Reject, Undo) that arrive in whatever order the
	// remote instance sends them. FollowedAt stamps only on the transition
	// INTO accepted (a redelivered Accept does not re-stamp it) and clears
	// on none, rejected and gave_up.
	SetFollowState(ctx context.Context, apGroupID string, state FollowState) error

	// SetPostingPolicy records the community's posting policy: whether new
	// posts are restricted to moderators, and the moderator actor IRIs.
	SetPostingPolicy(ctx context.Context, apGroupID string, restricted bool, moderators []string) error

	// SetManuallyApprovesFollowers records the Group document's
	// manuallyApprovesFollowers flag. It returns NotFound when no community
	// row exists for apGroupID.
	SetManuallyApprovesFollowers(ctx context.Context, apGroupID string, manuallyApproves bool) error

	// RevertPendingFollow is SetFollowState(none) applied only while the
	// community is pending on followActivityID (non-empty). It reports whether
	// the row changed; a missing community, or one in another state or waiting
	// on another Follow or none, is false with a nil error. Subscribe uses it to
	// revert its pending write after a failed first send without clobbering an
	// Accept that landed during the send, or a removal's negation that
	// restored the row with its Follow owed (RestoreFollowTx clears the id).
	RevertPendingFollow(ctx context.Context, apGroupID, followActivityID string) (bool, error)

	// SetFollowPendingIf moves the community to pending only while it is in
	// state from, stamping follow_requested_at, restarting follow_attempts at
	// 1 (the send the caller is about to make) and recording
	// followActivityID as the Follow the subscription now waits on (empty
	// records none outstanding). Recording both in one write lets an Accept
	// that arrives during the Follow POST match it. It records provenance
	// when from is none, rejected or gave_up, or none was recorded; a
	// pending row keeps its own. It reports whether the row changed, and
	// returns ErrCommunityRemoved, changing nothing, when the community is
	// removed.
	SetFollowPendingIf(ctx context.Context, apGroupID string, from FollowState, followActivityID string, provenance FollowProvenance) (bool, error)

	// SetPendingFollowActivity records followActivityID (empty: none) as the
	// Follow a pending subscription waits on. It applies only while the row
	// is pending, leaves follow_attempts and follow_requested_at alone, and
	// reports whether the row changed. A re-subscribe sets it before sending
	// its Follow. The retrier uses SetClaimedFollowActivity instead.
	SetPendingFollowActivity(ctx context.Context, apGroupID, followActivityID string) (bool, error)

	// SetClaimedFollowActivity is SetPendingFollowActivity for a follow
	// retrier claim (a row ClaimStalePendingFollows returned): it applies only
	// while the row still carries the claim's follow_attempts and
	// follow_requested_at, so it reports false for a claim that a later
	// pending write (a re-subscribe, or another claim) superseded, and the
	// retrier sends nothing for it. On success it records on claim what it
	// wrote and the id it replaced, for RefundClaimedFollowAttempt.
	SetClaimedFollowActivity(ctx context.Context, claim *Community, followActivityID string) (bool, error)

	// RefundClaimedFollowAttempt gives a follow retrier claim's attempt back
	// (follow_attempts minus one, follow_requested_at kept) when the claim
	// ended before any of its Follow or Undo was sent. When the claim's
	// SetClaimedFollowActivity changed follow_activity_id (an Undo claim
	// cleared it, a Follow claim replaced it), it restores the id that write
	// replaced, but only while the row still carries what the claim wrote:
	// a later SetPendingFollowActivity keeps its id. It is fenced as
	// SetClaimedFollowActivity is: it applies only while the row is pending
	// and still carries the claim's follow_attempts and follow_requested_at,
	// and reports whether the row changed.
	RefundClaimedFollowAttempt(ctx context.Context, claim *Community) (bool, error)

	// AcceptFollow moves a pending subscription to accepted when
	// followActivityID is the Follow it waits on, stamping FollowedAt. An
	// empty followActivityID (an Accept naming no inner Follow id) matches
	// any pending row. A gave_up subscription is accepted only by a
	// non-empty followActivityID equal to its recorded final Follow (a late
	// Accept). A pending or gave_up row carrying UnrecordedFollowActivityID
	// (migration 074's mark on a pre-074 row that sent a Follow) is accepted
	// by any followActivityID. It reports whether the row changed: false for a row neither
	// pending nor gave_up, waiting on another Follow or none, with its
	// Follow owed and not yet sent (no follow_requested_at), or removed. A
	// removal that committed after the caller read the community pending
	// leaves it unfollowed.
	AcceptFollow(ctx context.Context, apGroupID, followActivityID string) (bool, error)

	// AcceptFollowByAnnounce moves a pending or gave_up subscription to
	// accepted on an Announce the Group itself signed: a Lemmy 1.0 Unlisted
	// community accepts a Follow without sending an Accept. receivedAt is
	// when the Announce was received; the Follow must have been sent
	// (follow_requested_at) strictly before it. It reports whether the row
	// changed: false for a row in any other state, with no recorded Follow,
	// with its Follow owed and not yet sent or sent at or after receivedAt,
	// whose Group manually approves followers (an explicit Accept is
	// required there), or removed.
	AcceptFollowByAnnounce(ctx context.Context, apGroupID string, receivedAt time.Time) (bool, error)

	// RejectFollow moves a pending, accepted or gave_up subscription to
	// rejected when followActivityID is the Follow it waits on (empty matches
	// any), clearing FollowedAt and keeping the follow bookkeeping. An
	// accepted row carrying UnrecordedFollowActivityID matches any
	// followActivityID. It reports whether the row changed: false for a row
	// in none or rejected,
	// or waiting on another Follow or none.
	RejectFollow(ctx context.Context, apGroupID, followActivityID string) (bool, error)

	// SetLastBackfill records when an outbox backfill last completed.
	SetLastBackfill(ctx context.Context, apGroupID string, backfilledAt time.Time) error

	// ListByFollowState returns all communities in the given follow state,
	// ordered by creation time.
	ListByFollowState(ctx context.Context, state FollowState) ([]*Community, error)

	// ClaimStalePendingFollows atomically claims communities stuck in pending
	// whose last Follow went out before requestedBefore (rows with a NULL
	// follow_requested_at — legacy pending rows — are included) and that have
	// consumed fewer than maxAttempts Follow sends. Claiming is a single
	// UPDATE ... RETURNING that increments follow_attempts and re-stamps
	// follow_requested_at on exactly the matched rows, row-locked, so
	// overlapping sweeps never double-claim and an Accept that flipped a row
	// to accepted between sweeps is never clobbered back to pending (the
	// WHERE only matches follow_state='pending'). The returned rows carry the
	// post-increment follow_attempts and are the ones the retrier must send a
	// fresh Follow to. A removed community (see CommunityRemovals) is never
	// claimed. The follow retrier's work query (Lemmy first-contact Accept
	// race).
	ClaimStalePendingFollows(ctx context.Context, requestedBefore time.Time, maxAttempts int) ([]*Community, error)

	// GiveUpStalePendingFollows moves to gave_up every pending community whose
	// final Follow (follow_attempts >= maxAttempts) went out before
	// requestedBefore, or that has no follow_requested_at, and returns those
	// rows. It does not exclude a removed community.
	GiveUpStalePendingFollows(ctx context.Context, requestedBefore time.Time, maxAttempts int) ([]*Community, error)

	// LockSubscription serializes one community's subscription lifecycle:
	// the admin subscribe and unsubscribe and the follow retrier's
	// record-then-send each hold it, so one's Undo{Follow} can never reach
	// the peer after another's Follow was Accepted. It is a postgres
	// advisory transaction lock, so it holds across processes, and it pins
	// one pooled connection until release. Waiting for it honours ctx; once
	// granted, a cancel of ctx does not release it. release ends the hold
	// and is safe to call more than once. The Accept inbox path does not
	// take it (AcceptFollow is a compare-and-set).
	LockSubscription(ctx context.Context, apGroupID string) (release func() error, err error)
}

// ServiceKeys persists the bridge's own long-lived keys (today: the service
// actor's AP-side RSA private key). Keys are create-once: there is no update
// or delete, so a stored key can never be silently rotated out from under
// signatures already in flight.
//
// The KEK re-seal drill (identity.Reseal) is the one writer that updates a
// stored row, with its own SQL rather than a method here, and it is not an
// exception to that rule: it re-WRAPS the same key material under a new KEK,
// and its UPDATE is guarded on the exact old bytes, so the key any signature
// was made with is never replaced — only the envelope around it.
type ServiceKeys interface {
	// Create inserts a new named key and returns the stored row. An existing
	// name returns an error satisfying errors.IsAlreadyExists — callers that
	// lose a bootstrap race must Get the winner's key instead. keyMaterial's
	// encoding is the caller's contract (see ServiceKey.KeyMaterial).
	Create(ctx context.Context, name string, keyMaterial []byte) (*ServiceKey, error)

	// Get returns the key for a purpose name. A missing key is an error
	// satisfying errors.IsNotFound.
	Get(ctx context.Context, name string) (*ServiceKey, error)
}

// InboxEvents deduplicates inbound AP activities and doubles as the durable
// postgres work queue the ingestion worker pool consumes (task 06). Rows are
// never deleted: a processed row IS the dedupe record for re-deliveries.
type InboxEvents interface {
	// RecordEvent inserts the activity if it has not been seen before.
	// It returns isNew=false (and no error) when the activity id was
	// already recorded — the caller should drop the duplicate delivery.
	RecordEvent(ctx context.Context, activityID, activityType string) (isNew bool, err error)

	// Enqueue inserts a full queue item (ActivityID, Type, Payload, ActorID,
	// OrderingKey are honored; the rest is defaulted). Like RecordEvent it
	// returns isNew=false when the activity id was already recorded, so a
	// duplicate delivery never re-enqueues work.
	Enqueue(ctx context.Context, event InboxEvent) (isNew bool, err error)

	// ClaimNext atomically claims the oldest processable event and
	// increments its attempt counter. An event is processable when it is
	// unprocessed, not poisoned, past its next_attempt_at, unleased (or the
	// lease expired), and — the per-community ordering guarantee — no older
	// unprocessed, unpoisoned event shares its ordering key. An empty queue
	// returns an error satisfying errors.IsNotFound.
	//
	// An event whose claim lapsed unsettled with maxAttempts (must be
	// positive) already counted is poisoned instead of claimed, once a short
	// grace has passed for its worker to finish writing an outcome. It is
	// returned with FailedAt set, no ClaimedUntil and its attempts unchanged;
	// the caller must not process it.
	//
	// A claimed event's ClaimedUntil is the fencing/claim token for this
	// claim: MarkProcessed/Release/ReleaseParked/MarkPoisoned require it so a
	// worker whose lease expired and was re-claimed by another cannot overwrite
	// the newer attempt's outcome.
	ClaimNext(ctx context.Context, lease time.Duration, maxAttempts int) (*InboxEvent, error)

	// MarkProcessed stamps the event as successfully processed and clears any
	// recorded error. claimToken must equal the ClaimedUntil returned by the
	// ClaimNext that produced this attempt. It returns applied=true when the
	// outcome was written; applied=false (no error) means the claim was stale
	// — the lease expired and another worker re-claimed the event, or the row
	// is already in a terminal state — so this outcome was discarded. A
	// missing event is an error satisfying errors.IsNotFound.
	MarkProcessed(ctx context.Context, activityID string, claimToken time.Time) (applied bool, err error)

	// Release records a processing failure and schedules the retry: error
	// message stored, lease cleared, next_attempt_at set. claimToken must
	// equal the claim's ClaimedUntil. It returns applied=true when the retry
	// was scheduled; applied=false (no error) means the claim was stale or
	// the event already completed, so the release was discarded. A missing
	// event is an error satisfying errors.IsNotFound.
	Release(ctx context.Context, activityID, message string, nextAttempt time.Time, claimToken time.Time) (applied bool, err error)

	// ReleaseParked is Release for an event that was throttled, not failed: the
	// same reschedule, except that it hands back the attempt its own claim took,
	// so a wait costs the event none of its retry budget. Same fence as Release,
	// which is what stops a stale park from un-counting a newer claim's attempt.
	// claimToken must equal the claim's ClaimedUntil. It returns applied=true
	// when the park was written; applied=false (no error) means the claim was
	// stale or the event already completed, so the park was discarded. A missing
	// event is an error satisfying errors.IsNotFound.
	ReleaseParked(ctx context.Context, activityID, message string, nextAttempt time.Time, claimToken time.Time) (applied bool, err error)

	// MarkPoisoned permanently fails the event: failed_at stamped, error
	// recorded, lease cleared. Poisoned events are skipped by ClaimNext and
	// stop blocking their ordering key. claimToken must equal the claim's
	// ClaimedUntil. It returns applied=true when the event was poisoned;
	// applied=false (no error) means the claim was stale or the event already
	// completed, so the poison was discarded. A missing event is an error
	// satisfying errors.IsNotFound.
	MarkPoisoned(ctx context.Context, activityID, message string, claimToken time.Time) (applied bool, err error)

	// MarkFailed records a processing error on an unprocessed event,
	// leaving it unprocessed so it can be retried or inspected. The message
	// must be non-empty. Failing an already-processed event is a no-op
	// success (a late failure report must not un-process a successful
	// retry); a missing event is an error satisfying errors.IsNotFound.
	MarkFailed(ctx context.Context, activityID string, message string) error

	// GetEvent returns the event for an activity id.
	GetEvent(ctx context.Context, activityID string) (*InboxEvent, error)

	// ListRecordedBans returns every FINISHED event that may carry a ban —
	// processed, or poisoned (failed and never processed) — that is a directly
	// delivered Block or an Announce whose payload names a Block, in id order,
	// with payload, verified actor and received_at intact. The match
	// on Announce payloads is deliberately loose (the bytes contain "Block"):
	// the caller parses each payload and decides, so a malformed legacy row
	// cannot fail the listing.
	ListRecordedBans(ctx context.Context) ([]*InboxEvent, error)

	// ListBanEventsAfter is ListRecordedBans over every status — pending
	// events included — restricted to ids above afterID, in id order. The
	// ban-record back-fill reads its history with afterID 0, then re-reads
	// above the highest id it saw to find events that arrived since.
	ListBanEventsAfter(ctx context.Context, afterID int64) ([]*InboxEvent, error)
}

// OutboundObjects persists the state every outbound Delete and Update is
// rebuilt from (task 14, decision 14). A Jetstream delete commit carries the
// DID, collection and rkey and nothing else — no record body, no CID — so a
// Delete{Note} can only be built from what was written here at create time.
//
// Rows are TOMBSTONED, never removed: the row is what a late replay of the
// create is rejected against.
type OutboundObjects interface {
	// Upsert idempotently writes the outbound state keyed on ATURI and
	// returns the stored row. A new row starts at LastActivitySeq 0; every
	// later upsert of the same at-uri bumps it, so each applied operation
	// gets its own stable activity id. CreatedAt is preserved.
	//
	// The bump is safe ONLY because the rev gate runs first: a replayed
	// commit never reaches this method, so the seq (and therefore the
	// activity id) is stable under replay.
	Upsert(ctx context.Context, object OutboundObject) (*OutboundObject, error)

	// UpsertTx is Upsert on an existing transaction — the seam that lets the
	// rev-gate claim and the outbound state land in ONE commit. A nil tx is
	// an error satisfying errors.IsValidation.
	UpsertTx(ctx context.Context, tx *sql.Tx, object OutboundObject) (*OutboundObject, error)

	// GetByATURI returns the outbound state for an at-uri, tombstoned rows
	// included (callers check IsTombstoned). A miss is an error satisfying
	// errors.IsNotFound.
	GetByATURI(ctx context.Context, atURI string) (*OutboundObject, error)

	// Tombstone stamps tombstoned_at, bumps LastActivitySeq and returns the
	// full stored row — the state the Delete activity is built from, handed
	// back in the same statement that tombstones it so no read/write window
	// exists. Tombstoning an already-tombstoned row is a no-op success that
	// preserves the original tombstoned_at AND the seq (a redelivered delete
	// must reuse the id the first one sent). A missing row is an error
	// satisfying errors.IsNotFound.
	Tombstone(ctx context.Context, atURI string) (*OutboundObject, error)

	// TombstoneTx is Tombstone on an existing transaction. A nil tx is an
	// error satisfying errors.IsValidation.
	TombstoneTx(ctx context.Context, tx *sql.Tx, atURI string) (*OutboundObject, error)

	// UntombstoneTx clears tombstoned_at on an existing transaction: the
	// object is live outward again because a caller re-published it. It is
	// the ONLY way the flag comes off — Upsert deliberately preserves it —
	// so re-publishing and un-tombstoning commit together or not at all.
	// LastActivitySeq is untouched (the upsert on the same transaction owns
	// the activity-id counter). Clearing an already-live row is a no-op
	// success; a missing row is an error satisfying errors.IsNotFound, and a
	// nil tx one satisfying errors.IsValidation.
	UntombstoneTx(ctx context.Context, tx *sql.Tx, atURI string) (*OutboundObject, error)

	// SetAccepted stamps accepted_at — the causal-gating marker (task 15,
	// decision 15). Delivery SUCCESS sets it; a NULL accepted_at means the
	// object has not yet been delivered to its community, which is what keeps a
	// BRIDGE-origin child (a reply) ineligible until its parent lands.
	// Stamping an already-accepted row preserves the original time (a
	// redelivery must not move the causal boundary). A missing row is an error
	// satisfying errors.IsNotFound.
	SetAccepted(ctx context.Context, atURI string) error

	// SetAcceptedTx is SetAccepted in tx, so a takedown's settlement commits
	// the stamp and the Delete it owes together.
	SetAcceptedTx(ctx context.Context, tx *sql.Tx, atURI string) error

	// LockByATURITx reads the object in tx and holds its row lock until tx
	// ends, so a takedown and the object's settlement serialize. NotFound when
	// the object has no outbound row.
	LockByATURITx(ctx context.Context, tx *sql.Tx, atURI string) (*OutboundObject, error)
}

// OutboundVotes persists the state an outbound Undo is rebuilt from (decision
// 16). A vote delete commit names the vote record and nothing else, so the
// direction and the activity id the Like/Dislike went out under have to be
// readable back from here.
type OutboundVotes interface {
	// Upsert idempotently writes the vote intent keyed on VoteATURI and
	// returns the stored row. An empty DeliveredState defaults to
	// DeliveredStatePending — the consumer records intent only; delivery is
	// task 15's to claim. A new row starts at ActivitySeq 0; re-upserting the
	// same vote at-uri bumps it. Writing a DIFFERENT vote at-uri for an
	// (ActorDID, SubjectATURI) pair that already has one returns an error
	// satisfying errors.IsAlreadyExists: one actor holds at most one live
	// vote per subject, and silently clobbering the old row would strand its
	// Undo.
	//
	// ONE STATE TRANSITION IS REFUSED: `pending` over a stored `delivered`
	// keeps `delivered`. A re-cast replaces a vote the peer still holds rather
	// than withdrawing it, and the caller states `pending` on every write
	// because it records intent and cannot know what the wire said — so
	// letting it land would erase the only record that a delivery happened.
	// Every other column still updates and ActivitySeq still bumps, and the
	// RETURNED row reflects the KEPT state: callers build their outgoing
	// intent from what comes back, so the struct and the stored row cannot
	// disagree. No other transition is defended — `undone` (the purge's
	// retraction) and `delivered` both write straight through.
	Upsert(ctx context.Context, vote OutboundVote) (*OutboundVote, error)

	// UpsertTx is Upsert on an existing transaction. A nil tx is an error
	// satisfying errors.IsValidation.
	UpsertTx(ctx context.Context, tx *sql.Tx, vote OutboundVote) (*OutboundVote, error)

	// GetByATURI returns the vote for a vote record's at-uri — the DELETE
	// path's lookup key, because a delete commit carries nothing else. A miss
	// is an error satisfying errors.IsNotFound.
	GetByATURI(ctx context.Context, voteATURI string) (*OutboundVote, error)

	// GetByActorSubject returns the actor's live vote on a subject — the
	// CREATE path's lookup, which asks "did this actor already vote here?".
	// A miss is an error satisfying errors.IsNotFound.
	GetByActorSubject(ctx context.Context, actorDID, subjectATURI string) (*OutboundVote, error)

	// GetByActivityID returns the vote whose CurrentActivityID equals
	// activityID — the DELIVERY callback's lookup (task 15). A Like/Dislike is
	// delivered under CurrentActivityID; an Undo embeds that same id as its
	// inner object, so both delivery-success callbacks resolve the vote row
	// from the one activity id. A miss is an error satisfying errors.IsNotFound.
	GetByActivityID(ctx context.Context, activityID string) (*OutboundVote, error)

	// ListStandingForActor returns the votes a PEER STILL HOLDS for this actor:
	// those already settled as delivered, AND those whose delivery is held for
	// settlement — accepted on the wire, with only our bookkeeping outstanding.
	//
	// The second half is what makes it correct as the destructive tier's input.
	// A held vote reads 'pending' until the worker returns, and that return
	// happens AFTER the withdrawal — so an enumeration of 'delivered' alone
	// leaves a real vote standing on a real instance, attributed to an actor the
	// bridge has told the world is gone, with nothing left that will notice.
	//
	// A vote already flipped `undone` is NEVER standing, even while its Like
	// delivery still sits held: `undone` records a retraction already on the
	// books, and re-enumerating it hands a replayed purge a fresh seq — a
	// duplicate Undo under a new id, refused by the peer into poison.
	ListStandingForActor(ctx context.Context, actorDID string) ([]OutboundVote, error)

	// SetDeliveredState transitions the delivery state. An unknown state is
	// an error satisfying errors.IsValidation; a missing vote is an error
	// satisfying errors.IsNotFound. `undone` is TERMINAL here: any other
	// write over an undone row is refused and reports SUCCESS (a decided
	// no-op — failing it would leave a settlement retrying a write that can
	// never apply), and re-setting `undone` stays allowed so the write is
	// idempotent. This is the settlement writer's guard against late facts
	// about old messages; the intent-writer's one refused transition lives
	// on Upsert, deliberately different (see its doc).
	SetDeliveredState(ctx context.Context, voteATURI string, state DeliveredState) error

	// Delete removes the vote state once its Undo is delivered. Deleting a
	// missing vote is a no-op success.
	Delete(ctx context.Context, voteATURI string) error
}

// FederationPrefs stores Coves users' federation preferences (decision 11).
//
// Federation is DEFAULT-ON and social.coves.bridge.federation is an OPT-OUT
// record, so an ABSENT row means enabled. Get therefore returns NotFound for
// a user who never said anything — it never invents an enabled row, because a
// caller that cannot tell "opted in" from "never spoke" cannot tell a
// re-enable from a first sighting either.
type FederationPrefs interface {
	// Upsert writes the preference keyed on DID and returns the stored row.
	// Every field is overwritten, so re-enabling (Enabled true) also clears a
	// previously requested DeleteRemote. Source must be stated explicitly:
	// the zero value is an error satisfying errors.IsValidation.
	Upsert(ctx context.Context, pref FederationPref) (*FederationPref, error)

	// UpsertTx is Upsert on an existing transaction — the seam the consumer's
	// opt-out handler uses so the preference, the delivery cancellation and the
	// rev-gate advance commit as ONE unit. A nil tx is an error satisfying
	// errors.IsValidation.
	//
	// NOT for a caller that then reaches a seam opening its own transaction
	// against this row: it cannot release what it holds without committing, and
	// the two block each other (see consume/rev_gate.go's DEADLOCK NOTE).
	UpsertTx(ctx context.Context, tx *sql.Tx, pref FederationPref) (*FederationPref, error)

	// RecordAccountDeletionRequest atomically records the account tier's
	// deletion request (enabled=false, delete_remote=true, source=account),
	// leaving a standing non-account opt-out (source<>account, enabled=false)
	// untouched.
	RecordAccountDeletionRequest(ctx context.Context, did string) error

	// Get returns the preference for a DID. A miss is an error satisfying
	// errors.IsNotFound and MEANS default-on, not "unknown".
	Get(ctx context.Context, did string) (*FederationPref, error)

	// Delete removes the preference — the record-delete path, which restores
	// the default-on state. Deleting a missing preference is a no-op success,
	// and so is deleting one whose purge COMMITTED: absence means default-on,
	// and a user whose content peers were already told to delete has nothing to
	// come back to. Callers that report an outcome read the row back.
	Delete(ctx context.Context, did string) error

	// DeleteTx is Delete on an existing transaction — the re-enable half of the
	// consumer's opt-out door, so the clearing rides the rev-gate advance and a
	// failed event cannot leave federation silently restored for a user who
	// asked us to stop. A nil tx is an error satisfying errors.IsValidation.
	//
	// It reports whether a row was actually removed, which is how a caller tells
	// the ordinary re-enable from the one case this refuses: a COMMITTED PURGE
	// is not deletable. A false with no error means either "there was nothing to
	// clear" or "the identity was withdrawn and cannot come back", and since
	// nothing was written, the caller may read the row back on any connection to
	// tell which.
	DeleteTx(ctx context.Context, tx *sql.Tx, did string) (deleted bool, err error)

	// MarkPurged records that the destructive tier actually asked peers to
	// delete this user's content — the fact that makes the preference terminal.
	// The FIRST commit wins; a retry never moves the date. A missing preference
	// is an error satisfying errors.IsNotFound, because a purge that committed
	// with no preference to mark is a hole in the ordering, not a no-op.
	MarkPurged(ctx context.Context, did string) error

	// MarkPurgedTx is MarkPurged on an existing transaction — the seam the
	// purge itself uses so the marker lands atomically with the withdrawal it
	// records. A nil tx is an error satisfying errors.IsValidation.
	MarkPurgedTx(ctx context.Context, tx *sql.Tx, did string) error

	// ClearRequestedPurge withdraws a preference this tier wrote for a deletion
	// that never happened — an account reported deleted, the purge failed, and
	// the account is confirmed live again. It reports whether one was cleared.
	//
	// It clears ONLY (source=account AND purged_at IS NULL): a user's own
	// opt-out is theirs to keep, and a committed purge is not undoable. Both
	// terms live in the statement so a caller cannot reach past either.
	ClearRequestedPurge(ctx context.Context, did string) (cleared bool, err error)
}

// Tombstones remembers AP object ids whose Delete arrived before (or
// without) a materialization — the create-after-delete gap: a Create
// delivered after its Delete must not resurrect content the origin removed.
// Undo{Delete} removes the marker.
//
// Markers are SCOPED to the authority that laid them (migration 015): the
// announcing community's AP group id, or "" for an origin-authorized marker
// (a bare same-authority Delete, the admin sweep's verified 410) which is
// global. Announced deletes are accepted for ids the bridge has no mapping
// for — that allowance is what closes the delete-before-create race — so an
// UNSCOPED marker would let any one followed community pre-suppress arbitrary
// ids belonging to OTHER communities for the whole retention window. Scoping
// keeps a community's reach inside its own content.
type Tombstones interface {
	// Record idempotently marks an AP id as deleted upstream, scoped to
	// announcer (the announcing community's AP group id; "" for an
	// origin-authorized, global marker).
	Record(ctx context.Context, apID, announcer string) error

	// ExistsFor reports whether the AP id carries a marker VISIBLE in
	// communityIRI's context: a global marker, or one laid by that same
	// community. A caller with no community context passes "" and sees only
	// global markers.
	ExistsFor(ctx context.Context, apID, communityIRI string) (bool, error)

	// Remove clears markers (Undo{Delete}/restore). A community clears its
	// OWN marker only — never the global one, which is origin-authorized and
	// outranks it; "" is that origin authority and clears every marker for the
	// id (see the implementation for why the read and write sides are
	// deliberately asymmetric). Removing a missing marker is a no-op success.
	Remove(ctx context.Context, apID, communityIRI string) error

	// Prune deletes markers recorded before the cutoff, in batches, and
	// returns how many were deleted. Retention trade-off, accepted: a
	// pruned marker re-opens the create-after-delete window for THAT id,
	// but out-of-order re-deliveries happen minutes apart, not months —
	// TOMBSTONE_RETENTION's default (30 days) is orders of magnitude above
	// any observed redelivery horizon.
	Prune(ctx context.Context, cutoff time.Time) (int64, error)
}

// OutboundActivities persists the canonical, immutable wire payloads outbound
// deliveries fan out from (task 15, decision 15). One activity id maps to one
// payload byte-string that GET /ap/activity/{hash} serves and a redelivery
// re-sends verbatim; a peer dedupes on the stable id. The payload never
// changes once written — an edit is a NEW activity, not a rewrite — except a
// moderation Announce rewritten once at claim for the service moderation
// Person (ReassignModerationActivityTx).
type OutboundActivities interface {
	// Insert idempotently writes one activity. It returns inserted=true when a
	// new row was written and inserted=false (no error) when the activity id
	// already existed: the ON CONFLICT DO NOTHING is deliberate — the payload
	// of an activity a peer may already hold must never be overwritten.
	Insert(ctx context.Context, activity OutboundActivity) (inserted bool, err error)

	// InsertTx is Insert on an existing transaction — the seam the enqueuer
	// uses so the activity, its deliveries and the rev-gate advance land in ONE
	// commit (an enqueue whose gate tx rolls back must leave no activity or
	// delivery row). A nil tx is an error satisfying errors.IsValidation.
	InsertTx(ctx context.Context, tx *sql.Tx, activity OutboundActivity) (inserted bool, err error)

	// Get returns the canonical activity for an id. A miss is an error
	// satisfying errors.IsNotFound.
	Get(ctx context.Context, activityID string) (*OutboundActivity, error)

	// MarkMediaReady records that the media gate settled for the activity, so
	// later deliveries of it skip the probe. Idempotent: an already-marked
	// activity keeps its first timestamp. A missing activity is an error
	// satisfying errors.IsNotFound.
	MarkMediaReady(ctx context.Context, activityID string) error
}

// OutboundDeliveries is the per-inbox delivery queue (task 15). It generalizes
// the inbox_events fenced work queue: claimed_until fencing, per-ordering-key
// serialization via a loose index scan, SKIP LOCKED concurrency. The ordering
// key is the community AP id, so all deliveries bound for one community form a
// single serial line.
type OutboundDeliveries interface {
	// Enqueue writes one pending delivery keyed on (ActivityID, TargetInbox)
	// and returns the stored row. A duplicate (activity, inbox) is an error
	// satisfying errors.IsAlreadyExists.
	Enqueue(ctx context.Context, delivery OutboundDelivery) (*OutboundDelivery, error)

	// EnqueueTx is Enqueue on an existing transaction — rides the enqueuer's
	// gate tx — and is IDEMPOTENT where Enqueue refuses: a duplicate (activity,
	// inbox) returns the STANDING row instead of an error.
	//
	// Both halves of that are load-bearing. A unique violation inside a caller's
	// transaction aborts the whole transaction, so the rev-gate advance riding it
	// dies too and the event replays forever. And a duplicate is not a caller
	// bug here: ONE activity fans out to MANY inboxes, so a redelivery re-visits
	// pairs that already exist while others still need writing. Returning the
	// standing row (never resetting it) is what keeps a delivered, cancelled or
	// poisoned delivery from being revived by a replay.
	//
	// A nil tx is an error satisfying errors.IsValidation.
	EnqueueTx(ctx context.Context, tx *sql.Tx, delivery OutboundDelivery) (*OutboundDelivery, error)

	// ClaimNext atomically claims the oldest processable delivery and
	// increments its attempt counter. A delivery is processable when it is
	// pending, past its next_attempt_at, unleased (or the lease expired), and —
	// the per-community ordering guarantee — is the head (min Seq) of its
	// ordering key among pending rows: a younger delivery on a key is invisible
	// while an older PENDING sibling exists, and a delivered/poisoned/cancelled
	// sibling stops blocking. An empty queue returns an error satisfying
	// errors.IsNotFound.
	//
	// The returned delivery's ClaimedUntil is the fencing/claim token: the
	// Mark*/Release methods require it so a worker whose lease expired and was
	// re-claimed by another cannot clobber the newer attempt's outcome.
	ClaimNext(ctx context.Context, lease time.Duration) (*OutboundDelivery, error)
	// ClaimNextAt is ClaimNext on the caller's clock: a delivery is due when
	// its next_attempt_at is not after now, a lease is lapsed when its
	// claimed_until is not after now, and the new lease runs from now. It
	// also refuses a head while a lower-seq delivery on its ordering key is
	// held on its dropped host (HeldReasonHost). ClaimNext is ClaimNextAt at
	// time.Now. The worker claims through it with its injected clock.
	ClaimNextAt(ctx context.Context, now time.Time, lease time.Duration) (*OutboundDelivery, error)

	// MarkDelivered stamps the delivery delivered (delivered_at set, lease
	// cleared), recording lastStatusCode. claimToken must equal the claim's
	// ClaimedUntil. It returns exists=false for a missing (activity, inbox);
	// applied=false (no error) when the claim was stale or the row already
	// terminal, so the outcome was discarded without a clobber.
	MarkDelivered(ctx context.Context, activityID, targetInbox string, lastStatusCode int, claimToken time.Time) (exists, applied bool, err error)

	// MarkDeliveredByDedupe is MarkDelivered for a delivery the peer's
	// activity-dedupe answer settled: same fence and (exists, applied) split,
	// and it also records last_error_class DeliveryClassDuplicate and the
	// peer's body as the excerpt.
	MarkDeliveredByDedupe(ctx context.Context, activityID, targetInbox, excerpt string, lastStatusCode int, claimToken time.Time) (exists, applied bool, err error)

	// Release records a transient failure and schedules the retry (error class,
	// status and excerpt stored, lease cleared, next_attempt_at set), leaving
	// the delivery pending. claimToken must equal the claim's ClaimedUntil.
	// The outcome joins the POST history (UnansweredPosts for transport,
	// timeout and 5xx classes; RejectedStatusCode for a definitive 4xx).
	// Same (exists, applied) split as MarkDelivered.
	Release(ctx context.Context, activityID, targetInbox, errorClass, excerpt string, lastStatusCode int, nextAttempt, claimToken time.Time) (exists, applied bool, err error)

	// ReleaseParked is Release for a delivery that was HELD, not tried: an
	// operator kill switch, dry-run, or a causal wait. It is identical in every
	// respect but one — it is ATTEMPT-NEUTRAL, handing back the single increment
	// its own claim took (ClaimNext does attempts = attempts + 1), so a hold
	// costs the delivery none of the retry budget it will need when the hold
	// lifts. Real failures still spend it; only park claims are given back.
	//
	// Same fence and non-terminal guard as Release (state = 'pending' AND
	// claimed_until = claimToken), which is what stops a stale park from
	// un-counting a newer claim's attempt. Same (exists, applied) split.
	ReleaseParked(ctx context.Context, activityID, targetInbox, errorClass, excerpt string, lastStatusCode int, nextAttempt, claimToken time.Time) (exists, applied bool, err error)

	// ReleaseRateLimited is ReleaseParked for a Group delivery the peer
	// answered 429: attempt-neutral, with the same fence, and it adds one to
	// the delivery's RateLimitedStreak, which the worker's 429 backoff grows
	// on. Release resets the streak.
	ReleaseRateLimited(ctx context.Context, activityID, targetInbox, errorClass, excerpt string, lastStatusCode int, nextAttempt, claimToken time.Time) (exists, applied bool, err error)

	// MarkPoisoned permanently fails the delivery (state=poisoned, lease
	// cleared, error class/status/excerpt stored). Poisoned rows are skipped by
	// ClaimNext and stop blocking their ordering key. The outcome joins the
	// POST history as in Release. claimToken must equal the claim's
	// ClaimedUntil. Same (exists, applied) split.
	MarkPoisoned(ctx context.Context, activityID, targetInbox, errorClass, excerpt string, lastStatusCode int, claimToken time.Time) (exists, applied bool, err error)

	// HoldForRefusalSettlement records a peer's terminal refusal on the
	// delivery while the claim keeps it: last_error_class becomes
	// DeliveryHeldForRefusalSettlement with the peer's status and excerpt, and
	// the status joins the POST history as a rejection. The row stays pending
	// and claimed, so the claim can finish the local write and poison it; if
	// the claim is lost first, the next claim resumes at the hold without
	// POSTing again, and a redelivery's dedupe answer reads as after a
	// rejection. claimToken must equal the claim's ClaimedUntil. Same
	// (exists, applied) split.
	HoldForRefusalSettlement(ctx context.Context, activityID, targetInbox, excerpt string, lastStatusCode int, claimToken time.Time) (exists, applied bool, err error)

	// CancelForActor moves every PENDING delivery of the actor's activities to
	// cancelled (the consent/kill-switch withdrawal — a disabled or paused
	// actor's create/update work is parked, never poisoned). Terminal
	// deliveries are untouched. Returns how many rows were cancelled.
	//
	// The moderation Announces the actor acts as a moderator (inner author,
	// ModerationInnerKinds) stay pending: they are the community's decision,
	// never cancelled by an operator's stop. RebuildPendingModerationForActor
	// moves them to the service Person (or, with none,
	// MarkPendingModerationAwaitingServicePerson holds them for it). A Group's own moderation Announces
	// are cancelled by a cancel of the Group's DID.
	//
	// It is scoped to the ACTOR across every community they have work in,
	// because that is the scope of the decision: an opt-out cancelled per
	// community would leave the user federating everywhere else they ever
	// posted. (A community BAN is the other shape and has its own statement.)
	CancelForActor(ctx context.Context, actorDID string) (int64, error)

	// CancelForActorTx is CancelForActor on an existing transaction. A nil tx is
	// an error satisfying errors.IsValidation.
	CancelForActorTx(ctx context.Context, tx *sql.Tx, actorDID string) (int64, error)

	// RebuildPendingModerationForActor rewrites, in one transaction, each
	// moderation Announce the actor acts (inner author, ModerationInnerKinds)
	// that still has a pending delivery to rebuild(payload), with no inner
	// author (ReassignModerationActivityTx): the service Person acts it
	// instead. rebuild is outbound.GroupModerationAnnounceAs for the service
	// Person; an error from it rolls every rewrite back. Returns how many
	// activities were rewritten.
	RebuildPendingModerationForActor(ctx context.Context, actorDID string,
		rebuild func(payload []byte) ([]byte, error)) (int64, error)

	// MarkPendingModerationAwaitingServicePerson sets the reroute_reason of
	// each pending delivery of a moderation Announce the actor acts (inner
	// author, ModerationInnerKinds) to DeliveryAwaitingServicePerson, for an
	// actor cancel made while no service moderation Person exists, claimed
	// rows included: the worker then sends it only as the service Person's,
	// parking it until that Person exists. Returns how many deliveries were
	// marked.
	MarkPendingModerationAwaitingServicePerson(ctx context.Context, actorDID string) (int64, error)

	// RerouteReasonClaimed reads the reroute_reason of a pending delivery
	// still held under claimToken, so a worker that claimed it before an
	// actor cancel marked it sees the mark before its POST. held is false
	// when the claim was lost or the row is terminal.
	RerouteReasonClaimed(ctx context.Context, activityID, targetInbox string,
		claimToken time.Time) (reason string, held bool, err error)

	// CancelOutwardForActorTx is the CONSENT withdrawal, and the one an opt-out
	// uses: it cancels everything that PUBLISHES for the actor and leaves their
	// RETRACTIONS (Delete, Undo — see RetractionKinds) to go out. Work held on
	// a takedown pause (HeldReasonPause) is cancelled with the pending rows.
	//
	// A user who deletes a post and then opts out must still have that delete
	// delivered, or it stands on the peer forever; and the destructive tier's own
	// Delete{Person} is a retraction too, so a sweeping cancel on a replay would
	// silently cancel the erasure a previous attempt already committed. The
	// worker draws the identical line at claim time — one list, so the two
	// cannot disagree about what a stopped user is still owed.
	//
	// A nil tx is an error satisfying errors.IsValidation.
	CancelOutwardForActorTx(ctx context.Context, tx *sql.Tx, actorDID string) (int64, error)

	// CancelForCommunity moves every PENDING delivery on an ordering key (a
	// community AP id) to cancelled — a community deleted or unfollowed out
	// from under pending work. A Group-signed row matches on its
	// KillSwitchCommunity (the Group's actor id) instead. Returns how many
	// rows were cancelled.
	CancelForCommunity(ctx context.Context, orderingKey string) (int64, error)
	// CancelPendingOnOrderingKey cancels, labelled class, every pending
	// unclaimed delivery on one ordering key (a Group delivery's (Group,
	// inbox) line), sparing rows held for settlement. It returns how many.
	CancelPendingOnOrderingKey(ctx context.Context, orderingKey, class string) (int64, error)

	// Get returns the delivery for an (activity, inbox) pair. A miss is an
	// error satisfying errors.IsNotFound.
	Get(ctx context.Context, activityID, targetInbox string) (*OutboundDelivery, error)

	// DistinctInboxesForActor lists every inbox this actor's content has been
	// delivered to, one row per inbox, each carrying an ordering key. It is the address book the destructive tier fans a Delete{Person}
	// out over — the delivery history is the only record of which instances hold
	// a user's content — and it is deliberately blind to delivery STATE (see the
	// implementation for why, and for the instances it cannot reach). It also
	// lists the current follower inboxes of every hosted Group that announced
	// the actor's content, since those instances can hold it from the Group's
	// outbox without a delivery.
	DistinctInboxesForActor(ctx context.Context, actorDID string) ([]DeliveryTarget, error)

	// ParentDeliveryDisposition reports what has become of the deliveries of the
	// child's ACTUAL parent (the activities that federated parentATURI as their
	// object, to the same inbox) — the causal signal task 15's worker reads to
	// decide a child whose bridge-origin parent will NEVER land, as distinct
	// from one merely waiting for a pending parent (parent_unaccepted).
	//
	// Keyed on the parent's object id, NOT on seq-ancestry, so an unrelated
	// poisoned row on the same serial line does not poison the child. Poisoned
	// is reported if ANY delivery poisoned; cancelled only if EVERY delivery was
	// cancelled and there is at least one, so a pending sibling keeps the parent
	// open and a parent with no deliveries at all (fediverse-origin) never reads
	// as decided against.
	ParentDeliveryDisposition(ctx context.Context, parentATURI, targetInbox string) (ParentDeliveryDisposition, error)

	// CancelClaimed cancels a SINGLE claimed delivery under its fencing token
	// (the consent-block outcome for one create/update), leaving the actor's
	// other pending work — its Delete/Undo retractions above all — untouched.
	// Same (exists, applied) fencing contract as MarkDelivered.
	CancelClaimed(ctx context.Context, activityID, targetInbox string, claimToken time.Time) (exists, applied bool, err error)
	// CancelClaimedWithClassTx is CancelClaimed on the caller's transaction,
	// recording errorClass (non-empty) as the cancelled row's
	// last_error_class: why it was cancelled. A nil tx is an error satisfying
	// errors.IsValidation.
	CancelClaimedWithClassTx(ctx context.Context, tx *sql.Tx, activityID, targetInbox, errorClass string, claimToken time.Time) (exists, applied bool, err error)

	// CountsByState returns the number of deliveries in each state — the
	// operator queue-inspect (GET /admin/outbound).
	CountsByState(ctx context.Context) (map[DeliveryState]int, error)

	// RedrivePoisoned resets poisoned deliveries back to pending for
	// redelivery, clearing the lease and rescheduling now. activityID and
	// orderingKey are optional filters (empty = no filter on that column;
	// orderingKey matches a Group-signed row's KillSwitchCommunity); the
	// attempt counter, and a Group row's counted failures, are reset so a
	// redriven delivery gets a fresh budget.
	// Returns how many rows were redriven.
	//
	// A poisoned vote Undo whose (actor, post) now holds a live vote row under
	// another activity is superseded: sending it would withdraw that live vote
	// on the peer. It stays poisoned and is counted in superseded instead.
	RedrivePoisoned(ctx context.Context, activityID, orderingKey string) (redriven, superseded int64, err error)

	// HoldForObjectTx holds the object's own pending, unclaimed deliveries that
	// are not held for settlement, taking them off their ordering queue.
	// Returns how many rows were held.
	HoldForObjectTx(ctx context.Context, tx *sql.Tx, atURI string) (int64, error)

	// HoldCommunityWorkTx holds, on HeldReasonCommunity with communityDID as
	// the subject, every pending, unclaimed Create, Update, Like and Dislike
	// on communityAPID's ordering key that is not held for settlement: the
	// work into a bridged community whose `!takedown` stands. The caller holds
	// communityDID's takedown-subject lock. Returns how many rows were held.
	HoldCommunityWorkTx(ctx context.Context, tx *sql.Tx, communityAPID, communityDID string) (int64, error)

	// HoldObjectOnConsentTx is HoldForObjectTx on HeldReasonConsent: it holds
	// the object's queued Create/Update behind its restore Undo{Delete}, held
	// while the author's consent is withdrawn. Returns how many rows were held.
	HoldObjectOnConsentTx(ctx context.Context, tx *sql.Tx, atURI string) (int64, error)

	// HasConsentHoldTx reports whether any delivery is held on consent with
	// atURI as its subject: the object's takedown restore Undo{Delete} (or
	// the object's work behind it) waits for its author's consent. The caller
	// takes atURI's takedown-subject lock first, so the read serializes with
	// ReleaseConsentHeldTx.
	HasConsentHoldTx(ctx context.Context, tx *sql.Tx, atURI string) (bool, error)

	// ReleaseHeldTx releases the rows held on subjectATURI whose every blocker
	// (own object's takedown set and parent) has cleared, to the tail of their
	// ordering key with fresh seq, original relative order kept. A held
	// Create or Update of an object whose outbound state is tombstoned (its
	// author deleted it) is cancelled instead. Before it reads the held rows
	// it takes the takedown-subject locks (LockTakedownSubjectsTx) of
	// subjectATURI and of those rows' parents, in one sorted call. Rows held
	// on consent or on a pause are left for ReleaseConsentHeldTx. Returns how
	// many rows were released.
	ReleaseHeldTx(ctx context.Context, tx *sql.Tx, subjectATURI string) (int64, error)

	// ReleaseConsentHeldTx releases actorDID's rows held on consent
	// (HeldReasonConsent) or on a takedown pause (HeldReasonPause) once its
	// consent has returned, its pause source set included; while the actor is
	// still paused, disabled or opted out it releases nothing, and once no
	// takedown source pauses it the rows held on its pause are cancelled
	// (consent is withdrawn for another reason). Every pause
	// clear and the opt-in call it. It share-locks
	// the actor's ap_actors row and takes each subject's takedown lock, then
	// decides each row by ReleaseHeldTx's rules, with one more: a restore
	// Undo{Delete} whose object is removed again is cancelled. Released rows go
	// to the tail with fresh seq, the Undo before its object's rows. Returns how
	// many rows were released.
	ReleaseConsentHeldTx(ctx context.Context, tx *sql.Tx, actorDID string) (int64, error)

	// HoldActivityTx holds activityID's pending, unclaimed deliveries that are
	// not held for settlement, on reason (HeldReasonObject, HeldReasonParent,
	// HeldReasonConsent, HeldReasonPause or HeldReasonCommunity) and subject,
	// the blocker's at-uri (the actor DID for a pause, the community DID for
	// a community). Returns how many rows were held.
	HoldActivityTx(ctx context.Context, tx *sql.Tx, activityID, reason, subject string) (int64, error)

	// HoldClaimedTx holds one claimed delivery in tx under its fencing token,
	// on reason and subject, handing back the attempt the claim charged: a hold
	// is a wait, not a failure. Same (exists, applied) shape as MarkDelivered.
	// The caller takes the subject's lock (LockTakedownSubjectsTx) and rechecks
	// the blocker in tx first.
	HoldClaimedTx(ctx context.Context, tx *sql.Tx, activityID, targetInbox, reason, subject string, claimToken time.Time) (exists, applied bool, err error)
}

// RecordImageSource is one source of a record's gallery image: the image's
// blob CID and the URL it was fetched from.
type RecordImageSource struct {
	CID string
	URL string
}

// RecordImageSources is the record_image_sources table: the source URL of
// each gallery image a bridged post or comment record holds, keyed by the
// record's did and "collection/rkey" path. The record does not carry its
// images' source URLs; an edit reads them to carry an inline image forward.
type RecordImageSources interface {
	// ReplaceTx replaces the record's rows with sources, in tx (the record's
	// commit transaction).
	ReplaceTx(ctx context.Context, tx *sql.Tx, did, path string, sources []RecordImageSource) error
	// List returns the record's rows, ordered by CID then URL; none when the
	// record has none.
	List(ctx context.Context, did, path string) ([]RecordImageSource, error)
}
