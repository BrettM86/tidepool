package outbound

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"tidepool/internal/apobject"
	"tidepool/internal/consume"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// EnqueuerOptions configures an Enqueuer.
type EnqueuerOptions struct {
	// DB is the bridge database.
	DB *sql.DB
	// Translator renders intents into canonical AP activities.
	Translator *Translator
	// Inboxes resolves a community's target inbox at enqueue time (one delivery
	// row per target; v2 targets are single-community). The (activity, inbox)
	// pair is the delivery primary key, so the inbox is known when the row is
	// written.
	Inboxes InboxResolver
	// Actors resolves an actor DID to its AP actor id (the single-string
	// attributedTo the Translator addresses as).
	Actors store.APActors
	// Activities / Deliveries are the split queue. Optional: nil is
	// constructed from DB.
	Activities store.OutboundActivities
	Deliveries store.OutboundDeliveries
	// UserOrigin is AP_USER_ORIGIN.
	UserOrigin string
	// Logger receives drop reasons. Nil uses slog.Default().
	Logger *slog.Logger
	// Now stamps host_held_at on Group deliveries written held at enqueue.
	// Nil uses time.Now.
	Now func() time.Time
	// HostContacts, when set, turns on dead-follower shedding for Group
	// fan-out: deliveries to a dropped follower host are written held
	// (store.ShedFanoutHostsTx); a host whose contact lock the enqueue
	// could not take is written pending and held at claim. Only whether it
	// is set matters; nil writes every delivery pending.
	HostContacts store.HostContacts
}

// Enqueuer is the real OutboundEnqueuer (task 15): it translates one intent and
// writes its canonical activity plus one per-target delivery, INSIDE the rev
// gate transaction the consumer hands it — the enqueue must commit with the
// gate advance or a rolled-back gate would leave the activity/delivery behind
// and a replay could not reproduce it.
type Enqueuer struct {
	db         *sql.DB
	translator *Translator
	inboxes    InboxResolver
	actors     store.APActors
	activities store.OutboundActivities
	deliveries store.OutboundDeliveries
	apObjects  store.APObjects
	takedowns  store.OutboundTakedowns
	userOrigin string
	originHost string
	logger     *slog.Logger
	// Dead-follower shedding (see EnqueuerOptions).
	now          func() time.Time
	hostContacts store.HostContacts
}

// NewEnqueuer wires an Enqueuer.
func NewEnqueuer(opts EnqueuerOptions) (*Enqueuer, error) {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	activities := opts.Activities
	if activities == nil {
		activities = store.NewOutboundActivities(opts.DB)
	}
	deliveries := opts.Deliveries
	if deliveries == nil {
		deliveries = store.NewOutboundDeliveries(opts.DB)
	}
	// originHost labels bridge-emitted ap_objects rows (origin_instance): the
	// host a re-fetch of this object dials, which is our own origin.
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	originHost := opts.UserOrigin
	if parsed, err := url.Parse(opts.UserOrigin); err == nil && parsed.Host != "" {
		originHost = strings.ToLower(parsed.Host)
	}
	return &Enqueuer{
		db:           opts.DB,
		translator:   opts.Translator,
		inboxes:      opts.Inboxes,
		actors:       opts.Actors,
		activities:   activities,
		deliveries:   deliveries,
		apObjects:    store.NewAPObjects(opts.DB),
		takedowns:    store.NewOutboundTakedowns(opts.DB),
		userOrigin:   opts.UserOrigin,
		originHost:   originHost,
		logger:       logger,
		now:          now,
		hostContacts: opts.HostContacts,
	}, nil
}

// EnqueueActivity translates the intent and writes, ON THE CALLER'S TX, the
// canonical activity, the ap_objects mapping that makes the object fetchable,
// and one per-inbox delivery — so all of it commits with the gate advance or
// leaves nothing behind (a rolled-back gate must not strand a delivery a replay
// cannot reproduce).
//
// The community for both the inbox resolution and the delivery's ordering key
// is read from the intent (the per-community serial line), not the orderingKey
// argument: the consumer passes the actor DID there as a coarse hint, but a
// delivery is serialized and addressed by the target COMMUNITY.
func (e *Enqueuer) EnqueueActivity(ctx context.Context, tx *sql.Tx, actorDID, orderingKey, parentATURI string, intent consume.Intent) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	actor, err := e.actors.GetByDID(ctx, actorDID)
	if err != nil {
		return fmt.Errorf("resolve actor %s: %w", actorDID, err)
	}
	translated, err := e.translator.Translate(actor.ActorID, intent)
	if err != nil {
		return fmt.Errorf("translate intent %s: %w", intent.ActivityID(), err)
	}

	// The activity is the atomicity anchor: ON CONFLICT DO NOTHING, so a
	// redelivered intent re-derives the same id and simply finds it there. The
	// canonical payload is never rewritten here — a peer may already hold it
	// (the worker's one-time service-Person rebuild of a moderation Announce,
	// store.ReassignModerationActivityTx, is the only rewrite).
	//
	// IT DOES NOT DECIDE WHETHER THE DELIVERY EXISTS, and it used to: an early
	// return here on an already-present activity assumed one activity meant one
	// delivery, which is true of everything addressed to a single community and
	// false of the one case the fan-out schema was built for. Delete{Person} is
	// ONE activity to EVERY inbox an actor reached, so the second leg found the
	// activity present and returned before resolving an inbox or writing
	// anything — an erasure request reaching one instance out of many, with an
	// activity row, a delivery row, a clean worker and clean metrics. It bit on
	// REDELIVERY rather than first send, which is exactly when the destructive
	// tier runs.
	//
	// The two questions are now asked separately: this one is "does the activity
	// exist", the delivery's own idempotent insert below is "does THIS delivery
	// exist" (EnqueueTx, which returns the standing row rather than violating
	// its PK and poisoning this transaction).
	if _, err := e.activities.InsertTx(ctx, tx, store.OutboundActivity{
		ActivityID:  intent.ActivityID(),
		ActorDID:    actorDID,
		Kind:        translated.Kind,
		Payload:     translated.Payload,
		ParentATURI: parentATURI,
		ObjectATURI: linkedObjectATURI(translated.Kind, intent),
	}); err != nil {
		return fmt.Errorf("insert outbound activity %s: %w", intent.ActivityID(), err)
	}

	// The object mapping (bridge-origin) makes GET /ap/object serve the record.
	// Votes have no servable object and a self-delete maps nothing new.
	if mapping, ok, err := e.objectMapping(intent, parentATURI); err != nil {
		return err
	} else if ok {
		if _, err := e.apObjects.PutMappingTx(ctx, tx, mapping); err != nil {
			return fmt.Errorf("map outbound object %s: %w", mapping.APID, err)
		}
	}

	community := communityOf(intent)
	inbox, err := e.inboxes.ResolveInbox(ctx, community)
	if err != nil {
		// No inbox means no delivery target: fail so the whole tx rolls back
		// rather than writing a delivery to nowhere.
		return fmt.Errorf("resolve inbox for community %s: %w", community, err)
	}
	if _, err := e.deliveries.EnqueueTx(ctx, tx, store.OutboundDelivery{
		ActivityID:  intent.ActivityID(),
		TargetInbox: inbox,
		OrderingKey: community,
	}); err != nil {
		return fmt.Errorf("enqueue delivery for %s: %w", intent.ActivityID(), err)
	}
	publishing := translated.Kind == "Create" || translated.Kind == "Update"
	vote := translated.Kind == "Like" || translated.Kind == "Dislike"
	if !publishing && !vote {
		return nil
	}
	// The takedown reads below run under the subjects' takedown locks, so a
	// restore committing concurrently either commits first (and is read) or
	// runs after this tx and finds the held row. The parent's account is a
	// subject too: a bridged account's label release takes it; so are the
	// communities the work is bound to, which a community's release takes.
	// So is the object's own account: an account-wide takedown holds it from
	// its objects reread to its commit, so a new object of the actor commits
	// either before that reread (and is taken down with the rest) or after
	// the pause, which the worker then reads before delivering it.
	communities, err := e.takedowns.CommunitySubjectsTx(ctx, tx, community, parentATURI)
	if err != nil {
		return err
	}
	objectATURI := publishedObjectATURI(intent)
	subjects := append([]string{objectATURI, store.AccountSubjectOf(objectATURI), parentATURI,
		store.AccountSubjectOf(parentATURI)}, communities...)
	if err := store.LockTakedownSubjectsTx(ctx, tx, subjects...); err != nil {
		return err
	}
	if publishing {
		if err := e.holdIfTakenDown(ctx, tx, objectATURI, intent); err != nil {
			return err
		}
		// Before the parent check: a row held on its parent would be released
		// by the parent's restore ahead of the object's consent-held restore
		// Undo.
		if err := e.holdIfRestoreHeldOnConsent(ctx, tx, objectATURI, intent); err != nil {
			return err
		}
		if err := e.holdIfParentTakenDown(ctx, tx, parentATURI, intent); err != nil {
			return err
		}
	}
	return e.holdIfCommunityRemoved(ctx, tx, communities, intent)
}

// holdIfCommunityRemoved holds a Create, Update or vote just enqueued into a
// bridged community whose `!takedown` stands, on the community: the work of an
// object created during the removal (which has no takedown source of its own)
// and every vote wait for the negation, whose release takes the community's
// subject lock. A row an earlier check already held stays on that blocker
// (HoldActivityTx holds only pending rows); its release rechecks the parent.
func (e *Enqueuer) holdIfCommunityRemoved(ctx context.Context, tx *sql.Tx, communities []string, intent consume.Intent) error {
	removed, err := e.takedowns.RemovedCommunityTx(ctx, tx, communities)
	if err != nil || removed == "" {
		return err
	}
	if _, err := e.deliveries.HoldActivityTx(ctx, tx, intent.ActivityID(), store.HeldReasonCommunity, removed); err != nil {
		return fmt.Errorf("hold %s for its community's removal: %w", intent.ActivityID(), err)
	}
	return nil
}

// holdIfRestoreHeldOnConsent holds a Create or Update just enqueued on consent
// while its object's takedown restore is held on consent, so the edit is
// released behind the restore Undo{Delete} and the older work held with it:
// the restore delivers the latest state. A row already held on its object's
// takedown stays on that blocker (HoldActivityTx holds only pending rows).
// ReleaseConsentHeldTx rechecks the parent when it releases the row.
func (e *Enqueuer) holdIfRestoreHeldOnConsent(ctx context.Context, tx *sql.Tx, atURI string, intent consume.Intent) error {
	if atURI == "" {
		return nil
	}
	held, err := e.deliveries.HasConsentHoldTx(ctx, tx, atURI)
	if err != nil {
		return fmt.Errorf("read consent hold of %s: %w", atURI, err)
	}
	if !held {
		return nil
	}
	if _, err := e.deliveries.HoldActivityTx(ctx, tx, intent.ActivityID(), store.HeldReasonConsent, atURI); err != nil {
		return fmt.Errorf("hold %s behind its consent-held restore: %w", intent.ActivityID(), err)
	}
	return nil
}

// holdIfParentTakenDown holds a reply's Create or Update just enqueued while
// the parent it answers is taken down: a native parent with a non-empty
// takedown set, or a bridged parent under a standing `!takedown` label. The
// parent's restore releases it. A row the object's own takedown already held
// is left on that blocker; its release rechecks the parent.
func (e *Enqueuer) holdIfParentTakenDown(ctx context.Context, tx *sql.Tx, parentATURI string, intent consume.Intent) error {
	if parentATURI == "" {
		return nil
	}
	removed, err := e.takedowns.IsParentRemovedTx(ctx, tx, parentATURI)
	if err != nil {
		return fmt.Errorf("read takedown of parent %s: %w", parentATURI, err)
	}
	if !removed {
		return nil
	}
	if _, err := e.deliveries.HoldActivityTx(ctx, tx, intent.ActivityID(), store.HeldReasonParent, parentATURI); err != nil {
		return fmt.Errorf("hold %s for its parent's takedown: %w", intent.ActivityID(), err)
	}
	return nil
}

// holdIfTakenDown holds a Create or Update just enqueued for an object whose
// takedown source set is non-empty, so it waits off the queue until the
// object is restored. A label can stand before the object is first seen.
func (e *Enqueuer) holdIfTakenDown(ctx context.Context, tx *sql.Tx, atURI string, intent consume.Intent) error {
	if atURI == "" {
		return nil
	}
	removed, err := e.takedowns.IsRemovedTx(ctx, tx, atURI)
	if err != nil {
		return fmt.Errorf("read takedown of %s: %w", atURI, err)
	}
	if !removed {
		return nil
	}
	if _, err := e.deliveries.HoldForObjectTx(ctx, tx, atURI); err != nil {
		return fmt.Errorf("hold %s for its takedown: %w", intent.ActivityID(), err)
	}
	return nil
}

// linkedObjectATURI is the object a Create/Update of kind carries, stored so
// GET /ap/activity can stop serving it once that object is deleted or taken
// down; empty for every other kind (a Delete keeps serving).
func linkedObjectATURI(kind string, intent consume.Intent) string {
	if kind != "Create" && kind != "Update" {
		return ""
	}
	return publishedObjectATURI(intent)
}

// publishedObjectATURI is the at-uri of the post or comment intent publishes;
// empty for any other intent.
func publishedObjectATURI(intent consume.Intent) string {
	switch typed := intent.(type) {
	case consume.CommentIntent:
		return typed.ATURI
	case consume.PostIntent:
		return typed.ATURI
	default:
		return ""
	}
}

// enqueueTranslatedTx writes an already-translated activity by actorDID and
// its delivery to community's inbox, on the community's ordering key, in tx.
// It is the takedown path's enqueue: the activity is minted from stored state,
// not from a consume.Intent.
func (e *Enqueuer) enqueueTranslatedTx(ctx context.Context, tx *sql.Tx, actorDID, community string,
	translated *TranslatedActivity) error {
	if _, err := e.activities.InsertTx(ctx, tx, store.OutboundActivity{
		ActivityID:  translated.ActivityID,
		ActorDID:    actorDID,
		Kind:        translated.Kind,
		Payload:     translated.Payload,
		ParentATURI: translated.ParentATURI,
	}); err != nil {
		return fmt.Errorf("insert outbound activity %s: %w", translated.ActivityID, err)
	}
	inbox, err := e.inboxes.ResolveInbox(ctx, community)
	if err != nil {
		return fmt.Errorf("resolve inbox for community %s: %w", community, err)
	}
	if _, err := e.deliveries.EnqueueTx(ctx, tx, store.OutboundDelivery{
		ActivityID:  translated.ActivityID,
		TargetInbox: inbox,
		OrderingKey: community,
	}); err != nil {
		return fmt.Errorf("enqueue delivery for %s: %w", translated.ActivityID, err)
	}
	return nil
}

// EnqueueFanOut writes ONE activity and a delivery for EVERY target — the shape
// EnqueueActivity cannot express, because that one derives its single inbox from
// the intent's community and this one is addressed to instances rather than to a
// community.
//
// It is the destructive tier's entry point: Delete{Person} goes to every inbox
// the actor's content reached, from the delivery history (store's
// DistinctInboxesForActor). The canonical payload is shared by all of them, so
// the peer sees one erasure request however many times it is addressed.
//
// Each target keeps its own ordering key so the withdrawal serializes on the
// line that instance's other traffic already uses. Duplicates are no-ops: the
// delivery insert returns the standing row rather than violating its PK, which
// is what makes a retried fan-out reach the inboxes it missed without disturbing
// the ones it did not.
//
// Zero targets is NOT an error. An actor whose content never reached anyone has
// nothing to withdraw, and failing here would turn "nothing to do" into an event
// that retries forever.
func (e *Enqueuer) EnqueueFanOut(ctx context.Context, tx *sql.Tx, actorDID, parentATURI string,
	intent consume.Intent, targets []store.DeliveryTarget) error {

	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if len(targets) == 0 {
		return nil
	}
	actor, err := e.actors.GetByDID(ctx, actorDID)
	if err != nil {
		return fmt.Errorf("resolve actor %s: %w", actorDID, err)
	}
	translated, err := e.translator.Translate(actor.ActorID, intent)
	if err != nil {
		return fmt.Errorf("translate intent %s: %w", intent.ActivityID(), err)
	}
	if _, err := e.activities.InsertTx(ctx, tx, store.OutboundActivity{
		ActivityID:  intent.ActivityID(),
		ActorDID:    actorDID,
		Kind:        translated.Kind,
		Payload:     translated.Payload,
		ParentATURI: parentATURI,
		ObjectATURI: linkedObjectATURI(translated.Kind, intent),
	}); err != nil {
		return fmt.Errorf("insert outbound activity %s: %w", intent.ActivityID(), err)
	}
	for _, target := range targets {
		if _, err := e.deliveries.EnqueueTx(ctx, tx, store.OutboundDelivery{
			ActivityID:  intent.ActivityID(),
			TargetInbox: target.Inbox,
			OrderingKey: target.OrderingKey,
		}); err != nil {
			return fmt.Errorf("enqueue delivery for %s to %s: %w",
				intent.ActivityID(), target.Inbox, err)
		}
	}
	return nil
}

// Inbox resolves a community's shared inbox through the same cached resolver
// EnqueueActivity uses.
//
// It is exported for ONE caller with one reason: the destructive tier must
// resolve every target BEFORE it opens its transaction. Resolving inside would
// hold locks on outbound_deliveries for as long as N remote actor fetches take,
// and everything else that touches those rows — the worker, another opt-out, a
// test harness truncating between cases — waits behind a network call.
func (e *Enqueuer) Inbox(ctx context.Context, communityAPID string) (string, error) {
	return e.inboxes.ResolveInbox(ctx, communityAPID)
}

// objectMapping derives the bridge-origin ap_objects mapping for an intent that
// produces a servable object (a comment or post create/update). Votes have no
// object; a self-delete's object was mapped on its create. ok=false means no
// mapping is written. parentATURI is the activity's causal parent, which for a
// comment is what it replies to: recorded as the mapping's parent edge.
func (e *Enqueuer) objectMapping(intent consume.Intent, parentATURI string) (store.APObjectMapping, bool, error) {
	var atURI, apType, communityDID, commentParentATURI string
	var snapshot []byte
	switch typed := intent.(type) {
	case consume.CommentIntent:
		if typed.Op == "delete" {
			return store.APObjectMapping{}, false, nil
		}
		atURI, apType, snapshot = typed.ATURI, "Note", typed.Snapshot
		communityDID = typed.CommunityDID
		commentParentATURI = parentATURI
	case consume.PostIntent:
		if typed.Op == "delete" {
			return store.APObjectMapping{}, false, nil
		}
		atURI, apType, snapshot = typed.ATURI, "Page", typed.Snapshot
		communityDID = typed.CommunityDID
	default:
		return store.APObjectMapping{}, false, nil
	}

	trimmed := strings.TrimPrefix(atURI, "at://")
	parts := strings.SplitN(trimmed, "/", 3)
	if len(parts) != 3 {
		return store.APObjectMapping{}, false,
			errors.NewValidationError("intent.atUri", "must be at://did/collection/rkey, got "+atURI)
	}
	snap, err := apobject.ParseSnapshot(snapshot)
	if err != nil {
		return store.APObjectMapping{}, false, err
	}
	cid, _ := snap["cid"].(string)
	return store.APObjectMapping{
		APID:           e.userOrigin + "/ap/object/" + trimmed,
		APType:         apType,
		OriginInstance: e.originHost,
		Origin:         store.OriginBridge,
		DID:            parts[0],
		// The AUTHOR is the at-uri's repo: an author-owned postv2 or comment
		// lives in their own repo, so DID and AuthorDID are the same DID here.
		// Recorded rather than left empty because deleteIsByAuthor reads this
		// column to tell a self-delete from a moderator removal, and an empty
		// one answers "not provably the author" for every native record.
		AuthorDID: parts[0],
		// The COMMUNITY this object was federated into. Without it
		// CommunityDIDOf answers "" for a bridge-origin mapping — an
		// author-owned postv2 lives in the AUTHOR's repo, so the community
		// cannot be read off DID — and every announced moderation action
		// against native content is refused before it is even evaluated.
		CommunityDID: communityDID,
		ParentATURI:  commentParentATURI,
		Collection:   parts[1],
		RKey:         parts[2],
		CID:          cid,
	}, true, nil
}

// communityOf reads the target community AP id off any intent — the per-
// community serial line every delivery is ordered and addressed by.
func communityOf(intent consume.Intent) string {
	switch typed := intent.(type) {
	case consume.CommentIntent:
		return typed.CommunityAPID
	case consume.PostIntent:
		return typed.CommunityAPID
	case consume.VoteIntent:
		return typed.CommunityAPID
	default:
		return ""
	}
}
