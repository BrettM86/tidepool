package personas

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/apobject"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

const (
	webfingerPath = "/.well-known/webfinger"
	// actorPathPrefix and inboxPath are the origin's URL shape. Serving
	// derives every absolute URL from the stored actor_id rather than from
	// these plus config (decision 10), so a vanity-origin actor advertises
	// its OWN origin, not AP_USER_ORIGIN.
	actorPathPrefix = "/ap/actor/"
	outboxSuffix    = "/outbox"
	inboxPath       = "/ap/inbox"
	// objectPathPrefix and activityPathPrefix are the outbound serving surface
	// (task 15): a peer re-fetches a native object or activity by the id the
	// bridge minted under it.
	objectPathPrefix   = "/ap/object/"
	activityPathPrefix = "/ap/activity/"

	// jrdContentType is WebFinger's media type (v1 precedent:
	// ingest/inbox.go's service-actor webfinger).
	jrdContentType = "application/jrd+json"
	// asNamespace is the ActivityStreams context every served document
	// names; securityNamespace is what makes publicKey meaningful to
	// Mastodon's and Lemmy's parsers.
	asNamespace       = "https://www.w3.org/ns/activitystreams"
	securityNamespace = "https://w3id.org/security/v1"
)

// ServeHTTP serves the user-origin surface:
//
//	GET  /.well-known/webfinger   discovery for a local part on the routed Host
//	GET  /ap/actor/{did}          the user's Person document
//	GET  /ap/actor/{did}/outbox   the (empty) outbox Lemmy requires
//	GET  /ap/actor/{did}/followers|featured|moderators  a Group's collections
//	POST /ap/inbox                shared inbox, dispatched to the ingest inbox
//	GET/HEAD /                    the origin's instance (Application) actor
//	GET  /.well-known/nodeinfo    nodeinfo discovery
//	GET  /nodeinfo/2.0            nodeinfo 2.0 document
//
// Routing reads r.URL.Path, which net/http has already percent-decoded. A
// DID's colons are legal unescaped, so both "did:plc:x" and "did%3Aplc%3Ax"
// arrive from real implementations and must reach the same actor; matching on
// the raw path would answer one spelling and 404 the other.
func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	switch {
	case path == webfingerPath:
		if !isGET(w, r) {
			return
		}
		s.handleWebFinger(w, r)
	case path == "/":
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		s.handleInstanceActor(w, r)
	case path == nodeInfoDiscoveryPath:
		if !isGET(w, r) {
			return
		}
		s.handleNodeInfoDiscovery(w, r)
	case path == nodeInfoSchemaPath:
		if !isGET(w, r) {
			return
		}
		s.handleNodeInfo(w, r)
	case path == inboxPath:
		// The method check comes FIRST, so a GET learns only that an inbox
		// is write-only — never whether one is wired up here.
		if !requireMethod(w, r, http.MethodPost) {
			return
		}
		s.handleInbox(w, r)
	case strings.HasPrefix(path, objectPathPrefix):
		if !isGET(w, r) {
			return
		}
		s.handleObject(w, r, strings.TrimPrefix(path, objectPathPrefix))
	case strings.HasPrefix(path, activityPathPrefix):
		if !isGET(w, r) {
			return
		}
		s.handleActivity(w, r, strings.TrimPrefix(path, activityPathPrefix))
	case strings.HasPrefix(path, actorPathPrefix):
		rest := strings.TrimPrefix(path, actorPathPrefix)
		if !isGET(w, r) {
			return
		}
		if did, collection, ok := splitActorCollection(rest); ok {
			s.handleActorCollection(w, r, did, collection)
			return
		}
		if rest == "" || strings.Contains(rest, "/") {
			http.NotFound(w, r)
			return
		}
		s.handleActorDocument(w, r, rest)
	default:
		http.NotFound(w, r)
	}
}

// handleObject serves a native record as its AP object (Note/Page), rendered
// from the outbound_objects SNAPSHOT so it survives a PDS outage — Lemmy
// re-fetches a delivered object by id, and the snapshot is the byte-stable
// source the delivery itself was built from. A tombstoned row is 410 Gone (the
// record was deleted, and serving the stale body would resurrect it); an object
// we hold no state for is 404. Serving is bound to the origin's own host, like
// the actor document: the object id sits on this authority, and answering under
// another Host would publish a cross-authority claim.
func (s *Service) handleObject(w http.ResponseWriter, r *http.Request, rest string) {
	if normalizeHost(r.Host) != s.userHost {
		http.NotFound(w, r)
		return
	}
	// rest is did/collection/rkey — the at-uri's three parts.
	parts := strings.SplitN(rest, "/", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		http.NotFound(w, r)
		return
	}
	atURI := "at://" + rest
	if !s.nativeCommunityFederation && parts[0] == ModerationPersonDID {
		// Nothing the service Person wrote is served while the switch is
		// off, as its actor document is not.
		http.NotFound(w, r)
		return
	}
	// Only the hosted path fills object entries, for a native subject with
	// the switch on, so a hit is served before any store read: every
	// follower instance refetches an announced object.
	if s.nativeCommunityFederation {
		if cached, ok := s.groupCache.GetObject(s.userOrigin + objectPathPrefix + rest); ok {
			writeObjectEntry(w, r, cached)
			return
		}
	}
	// The fill is taken before the first store read, so an invalidation
	// committed during the reads refuses the stale document.
	fill := s.groupCache.BeginObjectFill()
	hosted, err := s.announceStates.GetBySubject(r.Context(), atURI)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	if hosted != nil {
		s.serveHostedObject(w, r, rest, parts[1], hosted, fill)
		return
	}

	object, err := s.outboundObjects.GetByATURI(r.Context(), atURI)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	if object.IsTombstoned() {
		http.Error(w, "gone", http.StatusGone)
		return
	}
	// THE AUTHOR'S TOMBSTONE GATES THIS SURFACE TOO. The destructive tier
	// answers 410 on the actor document, but the object URL is its own stable,
	// previously-published, discoverable id — a 200 here would keep serving the
	// erased user's full content to anyone, forever, which is the bridge itself
	// breaking the erasure promise (and hands a re-fetching peer the bytes to
	// resurrect what the withdrawal just asked it to drop). The row stays in the
	// database: the 17e sweep reads tables, not HTTP. A plain 410 (matching the
	// per-object tombstone above) is deliberate — the AS2 Tombstone body ruling
	// was about the ACTOR document, where a peer still needs the public key.
	withdrawn, err := s.authorWithdrawn(r.Context(), parts[0])
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	if withdrawn {
		http.Error(w, "gone", http.StatusGone)
		return
	}
	// A taken-down object answers an AS2 Tombstone rather than a plain 410: a
	// peer re-fetching it after our takedown Delete learns the object is gone
	// on purpose, and the restore's Undo{Delete} brings the 200 back.
	removed, err := s.outboundTakedowns.IsRemoved(r.Context(), atURI)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	if removed {
		s.writeTakenDownObject(w, rest, parts[1])
		return
	}

	doc, err := apobject.RenderObject(s.userOrigin, s.mediaBaseURL, object.TranslatedSnapshot)
	if err != nil {
		s.logger.Error("failed to render served object from snapshot",
			"at_uri", atURI, "host", r.Host, "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	writeJSON(w, ap.ContentTypeActivityJSON, doc)
}

// handleActivity serves a canonical activity payload VERBATIM. Activities are
// immutable (objects are current): an already-served activity must not change
// when the object it created is later edited, so the stored payload is written
// byte-for-byte. The one rewritten payload is a hosted Group's moderation
// Announce rebuilt once at claim for the service moderation Person
// (store.ReassignModerationActivityTx): from then on it serves that version.
// An activity id we never minted is 404.
func (s *Service) handleActivity(w http.ResponseWriter, r *http.Request, hash string) {
	if normalizeHost(r.Host) != s.userHost {
		http.NotFound(w, r)
		return
	}
	if hash == "" || strings.Contains(hash, "/") {
		http.NotFound(w, r)
		return
	}
	activity, err := s.outboundActivities.Get(r.Context(), s.userOrigin+activityPathPrefix+hash)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	if !s.nativeCommunityFederation && s.servicePersonActs(activity) {
		http.NotFound(w, r)
		return
	}
	// A hosted Group's activities follow its actor document: none is served
	// with the switch off, and once the Group is deleted an Announce
	// publishing an object answers 410 as /ap/actor and /ap/object do.
	groupActs, err := s.groupActs(r.Context(), activity)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	if groupActs && !s.nativeCommunityFederation {
		http.NotFound(w, r)
		return
	}
	if groupActs && publishesObject(activity) {
		deleted, _, err := s.hostedGroup(r.Context(), activity.ActorDID)
		if err != nil {
			s.writeStoreError(w, r, err)
			return
		}
		if deleted {
			http.Error(w, "gone", http.StatusGone)
			return
		}
	}
	// Same erasure gate as handleObject: an activity is served by hash, so the
	// author is resolved from the stored row's actor_did. Immutability does not
	// survive the author's withdrawal — the payload embeds the user's content,
	// and serving it past the purge would republish what every peer was just
	// asked to delete. A Group's Announce embeds its inner author's activity,
	// so that author's withdrawal gates it as well as the Group's.
	authors := []string{activity.ActorDID}
	if activity.InnerAuthorDID.Valid {
		authors = append(authors, activity.InnerAuthorDID.String)
	}
	for _, author := range authors {
		withdrawn, err := s.authorWithdrawn(r.Context(), author)
		if err != nil {
			s.writeStoreError(w, r, err)
			return
		}
		if withdrawn {
			http.Error(w, "gone", http.StatusGone)
			return
		}
	}
	// A Group's Announce publishing an object also follows its inner
	// author's federation standing, as /ap/object and the outbox do: a
	// disabled persona, a soft opt-out, or a remote author's withdrawn
	// consent withholds it.
	if groupActs && publishesObject(activity) && activity.InnerAuthorDID.Valid {
		federates, err := s.announceStates.AnnouncedAuthorMayFederate(r.Context(), activity.InnerAuthorDID.String)
		if err != nil {
			s.writeStoreError(w, r, err)
			return
		}
		if !federates {
			http.Error(w, "gone", http.StatusGone)
			return
		}
	}
	// Only an activity publishing its object (a Create or Update, or a
	// Group's Announce of one) is withheld once the object is gone: a
	// moderation Announce{Delete} that records its subject, which is
	// deleted by then, is served.
	if publishesObject(activity) && activity.ObjectATURI != "" {
		if !s.serveLinkedObjectGone(w, r, activity.ObjectATURI) {
			return
		}
		if activity.InnerKind.Valid && !s.serveAnnouncedSubjectGone(w, r, activity) {
			return
		}
	}
	w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
	_, _ = w.Write(activity.Payload)
}

// groupActs reports whether activity was signed by a Group actor of this
// origin: a hosted Group. An actor with no row is not one.
func (s *Service) groupActs(ctx context.Context, activity *store.OutboundActivity) (bool, error) {
	actor, err := s.actors.GetByDID(ctx, activity.ActorDID)
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return actor.Kind == store.ActorTypeGroup, nil
}

// publishesObject reports whether activity publishes its object: a Create or
// Update, or a Group's Announce whose inner activity is one.
func publishesObject(activity *store.OutboundActivity) bool {
	kind := activity.Kind
	if activity.InnerKind.Valid {
		kind = activity.InnerKind.String
	}
	return kind == ap.TypeCreate || kind == ap.TypeUpdate
}

// serveLinkedObjectGone answers for a Create/Update whose linked object was
// deleted (plain 410) or taken down (the same Tombstone GET /ap/object serves),
// and reports whether the caller should go on to serve the payload. A missing
// object row is not a deletion: the activity predates or bypassed mapping.
func (s *Service) serveLinkedObjectGone(w http.ResponseWriter, r *http.Request, objectATURI string) bool {
	object, err := s.outboundObjects.GetByATURI(r.Context(), objectATURI)
	if err != nil {
		if errors.IsNotFound(err) {
			return true
		}
		s.writeStoreError(w, r, err)
		return false
	}
	if object.IsTombstoned() {
		http.Error(w, "gone", http.StatusGone)
		return false
	}
	removed, err := s.outboundTakedowns.IsRemoved(r.Context(), objectATURI)
	if err != nil {
		s.writeStoreError(w, r, err)
		return false
	}
	if removed {
		rest := strings.TrimPrefix(objectATURI, "at://")
		collection := ""
		if parts := strings.SplitN(rest, "/", 3); len(parts) == 3 {
			collection = parts[1]
		}
		s.writeTakenDownObject(w, rest, collection)
		return false
	}
	return true
}

// The group_announce_states states serveAnnouncedSubjectGone withholds: the
// values of fanout.StateDeleted, fanout.StateHeld and fanout.StateRemoved.
const (
	announceStateDeleted = "deleted"
	announceStateHeld    = "held"
	announceStateRemoved = "removed"
)

// serveAnnouncedSubjectGone answers for a Group's Announce{Create/Update}
// whose subject's announce state in that Group says peers must not see it:
// deleted by its author (plain 410), or held or removed by the community (the
// Tombstone a taken-down object answers with). It reports whether the caller should go on
// to serve the payload. A hosted-Group subject has no outbound_objects row, so
// serveLinkedObjectGone cannot see either; a missing state row withholds
// nothing.
func (s *Service) serveAnnouncedSubjectGone(w http.ResponseWriter, r *http.Request, activity *store.OutboundActivity) bool {
	state, err := s.announceStates.Get(r.Context(), activity.ActorDID, activity.ObjectATURI)
	if err != nil {
		s.writeStoreError(w, r, err)
		return false
	}
	if state == nil {
		return true
	}
	switch state.State {
	case announceStateDeleted:
		http.Error(w, "gone", http.StatusGone)
		return false
	case announceStateHeld, announceStateRemoved:
		rest := strings.TrimPrefix(activity.ObjectATURI, "at://")
		collection := ""
		if parts := strings.SplitN(rest, "/", 3); len(parts) == 3 {
			collection = parts[1]
		}
		s.writeTakenDownObject(w, rest, collection)
		return false
	}
	return true
}

// writeTakenDownObject writes the AS2 Tombstone for the object at
// did/collection/rkey (rest), shared by the object and activity surfaces so a
// peer sees the identical document from either URL.
func (s *Service) writeTakenDownObject(w http.ResponseWriter, rest, collection string) {
	writeObjectTombstone(w, s.userOrigin+objectPathPrefix+rest, formerObjectType(collection))
}

// authorWithdrawn reports whether the actor owning a served object or activity
// was withdrawn by the destructive tier (task 17d). It is the read behind the
// content-surface 410s: a tombstoned author's objects and activities must stop
// serving with the actor document, or the erasure is only skin-deep.
//
// A MISSING actor row is NOT a withdrawal. The purge tombstones the ap_actors
// row rather than deleting it, so a purged author always has one; an absent row
// means the content predates or bypassed actor minting, and failing closed on
// it would 410 content nobody asked to erase.
func (s *Service) authorWithdrawn(ctx context.Context, did string) (bool, error) {
	actor, err := s.actors.GetByDID(ctx, did)
	if err != nil {
		if errors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return actor.IsTombstoned(), nil
}

func isGET(w http.ResponseWriter, r *http.Request) bool {
	return requireMethod(w, r, http.MethodGet)
}

func requireMethod(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method != method {
		w.Header().Set("Allow", method)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return false
	}
	return true
}

// handleInbox hands the delivery to the ingest inbox VERBATIM — same request,
// same body, same headers. The user origin publishes a shared inbox but must
// not grow a second verify pipeline: signature verification, actor binding,
// dedupe, admission control, and the refusal taxonomy Lemmy reads to decide
// retry-vs-drop all stay in one implementation, and the inbox's own response
// is what the remote sees.
func (s *Service) handleInbox(w http.ResponseWriter, r *http.Request) {
	if s.inboxHandler == nil {
		// Advertising an inbox this origin cannot serve; 404 is the honest
		// answer.
		http.NotFound(w, r)
		return
	}
	s.inboxHandler.ServeHTTP(w, r)
}

// handleActorDocument serves the Person document. A DISABLED actor still
// serves it: disabling removes an actor from discovery, not from the network,
// and already-federated references to it must not become dangling. Paused
// actors are invisible here too — delivery_paused is about outbound traffic
// and has no read-side meaning at all.
//
// Nothing on this path unseals a key: the published PEM is a stored column,
// so serving an actor document never touches the KEK.
func (s *Service) handleActorDocument(w http.ResponseWriter, r *http.Request, did string) {
	if s.serveCachedGroup(w, r, did, groupDocument) {
		return
	}
	fill := s.beginGroupFill(did)
	actor, err := s.actors.GetByDID(r.Context(), did)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	if actor.Kind == store.ActorTypeGroup {
		s.handleGroup(w, r, fill, actor, groupDocument)
		return
	}
	// The gate runs BEFORE the tombstone branch: the Tombstone body publishes
	// the same actor_id (as its id, and inside publicKey), so a row this
	// refuses to serve as a Person must not slip out as a Gone document either.
	origin, err := s.servedActor(actor, normalizeHost(r.Host))
	if err != nil {
		s.writeServedActorError(w, r, actor, err)
		return
	}
	// WITHDRAWN (task 17d's destructive tier): 410 Gone, and specifically not
	// 404. Gone is the statement "this existed and was withdrawn", which is what
	// lets a peer stop re-fetching and clean up its own copy; 404 reads as
	// "never heard of them", which several implementations treat as a transient
	// lookup failure and retry indefinitely.
	//
	// This is the ONE observable difference between the two opt-out tiers, which
	// is why it is a status code rather than a flag: a soft-disabled actor's
	// document keeps resolving, because every Note and Page already delivered
	// names it and revoking it would orphan the author reference on every
	// existing thread.
	//
	// THE BODY IS AN AS2 TOMBSTONE CARRYING THE PUBLIC KEY, and the key is there
	// for a race this tier cannot otherwise win. The tombstone commits when the
	// withdrawal is ENQUEUED; the worker POSTs it minutes later, with retries. In
	// that window a peer verifying the signature on the very Delete that
	// announces the withdrawal may re-dereference this actor, and a bare 410
	// leaves it with no key to verify with — so the erasure fails, retries and
	// poisons, and the user is never actually withdrawn anywhere.
	//
	// Serving the key inside the Tombstone costs nothing a withdrawal cares
	// about (the key was already public, and publicKey alone federates nothing)
	// and gives a peer that reads the body what it needs to accept the last
	// activity we will ever send as this actor.
	//
	// RESIDUAL, and it is real: a peer that reads only the STATUS still cannot
	// verify. The complete fix is to keep serving the actor document until every
	// delivery of the person-delete is terminal, which is a contract change —
	// the tier's own test pins 410 immediately — and belongs to whoever changes
	// that test.
	if actor.IsTombstoned() {
		s.writeActorTombstone(w, actor)
		return
	}

	canRead := did != ModerationPersonDID && actor.Enabled && !actor.DeliveryPaused
	checked := canRead && s.isAggregator != nil && s.refreshAggregator(r.Context(), did)
	avatarChecked := canRead && s.fetchProfile != nil && !actor.AvatarChecked && s.backfillAvatar(r.Context(), did)
	if checked || avatarChecked {
		// A profile may predate the first federating interaction. Re-read after
		// the network call so a concurrent removal or withdrawal wins.
		actor, err = s.actors.GetByDID(r.Context(), did)
		if err != nil {
			s.writeStoreError(w, r, err)
			return
		}
		if actor.IsTombstoned() {
			s.writeActorTombstone(w, actor)
			return
		}
	}
	inbox := origin + inboxPath
	// The display name falls back to the local part: Lemmy renders `name`,
	// and an empty one shows as a blank user until task 14's profile sync
	// fills the cache.
	name := actor.DisplayName
	if name == "" {
		name = actor.LocalPart
	}

	doc := map[string]any{
		"@context":          []any{asNamespace, securityNamespace},
		"id":                actor.ActorID,
		"type":              nativeActorType(actor),
		"preferredUsername": actor.LocalPart,
		"name":              name,
		"inbox":             inbox,
		// One shared inbox serves every actor on the origin.
		"endpoints": map[string]any{"sharedInbox": inbox},
		// outbox is REQUIRED for Lemmy's Person deserialization: omitting
		// it rejects the whole actor, not just the collection.
		"outbox": actor.ActorID + outboxSuffix,
		"publicKey": map[string]any{
			"id":           actor.ActorID + "#main-key",
			"owner":        actor.ActorID,
			"publicKeyPem": actor.PublicKeyPEM,
		},
		"published": actor.CreatedAt.UTC().Format(time.RFC3339),
	}
	// Empty profile fields are OMITTED rather than served blank: a present
	// but empty summary or icon is a claim about the user that the cache
	// cannot yet support.
	if actor.Summary != "" {
		doc["summary"] = actor.Summary
	}
	if actor.AvatarURL != "" {
		icon := map[string]any{"type": ap.TypeImage, "url": actor.AvatarURL}
		// A proxy move doesn't change the blob or generate a profile event.
		if cached, err := url.Parse(actor.AvatarURL); err == nil && s.mediaBaseURL != "" && strings.HasPrefix(cached.Path, "/img/avatar/plain/"+did+"/") {
			icon["url"] = s.mediaBaseURL + cached.EscapedPath()
			// Mbin needs a media type for extensionless URLs. The avatar
			// preset renders WebP regardless of the source blob's format.
			icon["mediaType"] = "image/webp"
		}
		doc["icon"] = icon
	}

	writeJSON(w, ap.ContentTypeActivityJSON, doc)
}

// Lemmy and PieFed mark bots on the actor document. Their WebFinger links
// still use Person to distinguish user accounts from same-name Groups.
func nativeActorType(actor *store.APActor) string {
	if actor.Aggregator {
		return ap.TypeService
	}
	return ap.TypePerson
}

// Only the refresh deadline is local. An outage, restart or busy worker
// leaves the last confirmed type on the actor, including after withdrawal.
func (s *Service) refreshAggregator(ctx context.Context, did string) bool {
	if until, ok := s.aggregatorRetry.Get(did); ok && time.Now().Before(until) {
		return false
	}
	result := s.actorTypeFlight.DoChan(did, func() (any, error) {
		if until, ok := s.aggregatorRetry.Get(did); ok && time.Now().Before(until) {
			return true, nil // another lookup finished after the caller read the actor
		}
		// Share the avatar lookup budget so peer traffic cannot drive
		// unbounded PLC and PDS reads.
		select {
		case s.avatarSlots <- struct{}{}:
			defer func() { <-s.avatarSlots }()
		default:
			return false, nil
		}
		lookup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		bot, err := s.isAggregator(lookup, did)
		if err == nil {
			err = s.actors.SetAggregator(lookup, did, bot)
		}
		if err != nil {
			s.logger.Warn("could not check aggregator declaration", "did", did, "error", err)
			s.aggregatorRetry.Add(did, time.Now().Add(time.Minute))
		} else {
			s.aggregatorRetry.Add(did, time.Now().Add(time.Hour))
		}
		return true, nil
	})
	select {
	case res := <-result:
		return res.Val.(bool)
	case <-ctx.Done():
		return false
	}
}

// backfillAvatar reports whether the caller waited on I/O and should re-read
// the actor. Never queue a public key request behind unrelated profiles.
func (s *Service) backfillAvatar(ctx context.Context, did string) bool {
	result := s.avatarFlight.DoChan(did, func() (any, error) {
		if until, ok := s.avatarRetry.Get(did); ok && time.Now().Before(until) {
			return false, nil
		}
		select {
		case s.avatarSlots <- struct{}{}:
			defer func() { <-s.avatarSlots }()
		default:
			return false, nil
		}
		// One disconnected peer must not cancel the lookup for every waiter.
		lookup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if err := s.loadAvatar(lookup, did); err != nil {
			s.avatarRetry.Add(did, time.Now().Add(time.Minute))
			s.logger.Warn("could not backfill actor avatar", "did", did, "error", err)
		}
		return true, nil
	})
	select {
	case res := <-result:
		return res.Val.(bool)
	case <-ctx.Done():
		return false
	}
}

func (s *Service) loadAvatar(ctx context.Context, did string) error {
	record, err := s.fetchProfile(ctx, did)
	if err != nil {
		return err
	}
	media := apobject.MediaSource{BaseURL: s.mediaBaseURL, AuthorDID: did}
	avatar := media.AvatarURL(record)
	if _, present := record["avatar"]; present && avatar == "" {
		return fmt.Errorf("invalid profile avatar")
	}
	return s.actors.BackfillAvatar(ctx, did, avatar)
}

// splitActorCollection splits rest ("{did}/{collection}") into the DID and a
// collection an actor can serve.
func splitActorCollection(rest string) (did, collection string, ok bool) {
	for _, suffix := range []string{outboxSuffix, followersSuffix, featuredSuffix, moderatorsSuffix} {
		if did, found := strings.CutSuffix(rest, suffix); found {
			if did == "" || strings.Contains(did, "/") {
				return "", "", false
			}
			return did, suffix, true
		}
	}
	return "", "", false
}

// handleActorCollection serves an actor's collection: a Group serves all four,
// a Person only its outbox.
func (s *Service) handleActorCollection(w http.ResponseWriter, r *http.Request, did, collection string) {
	if s.serveCachedGroup(w, r, did, collection) {
		return
	}
	fill := s.beginGroupFill(did)
	actor, err := s.actors.GetByDID(r.Context(), did)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	if actor.Kind == store.ActorTypeGroup {
		s.handleGroup(w, r, fill, actor, collection)
		return
	}
	if collection != outboxSuffix {
		http.NotFound(w, r)
		return
	}
	s.handleOutbox(w, r, actor)
}

// handleOutbox serves the (empty) collection Lemmy dereferences after parsing
// the actor. Task 13 mints identities only, so no content flows yet — but a
// MISSING outbox breaks the actor, so it is served empty rather than not at
// all.
func (s *Service) handleOutbox(w http.ResponseWriter, r *http.Request, actor *store.APActor) {
	// Same gate as the actor document, and for the same reason: this collection's
	// id IS the actor_id with a suffix, so an id the actor document refuses to
	// publish must not reach a peer through the outbox instead.
	if _, err := s.servedActor(actor, normalizeHost(r.Host)); err != nil {
		s.writeServedActorError(w, r, actor, err)
		return
	}
	// The outbox answers the same way the actor does. An actor that is Gone with
	// a collection that is still 200 is a contradiction a peer has to resolve,
	// and it invites exactly the re-fetch loop the 410 exists to end.
	if actor.IsTombstoned() {
		s.writeActorTombstone(w, actor)
		return
	}
	writeJSON(w, ap.ContentTypeActivityJSON, map[string]any{
		"@context":     asNamespace,
		"id":           actor.ActorID + outboxSuffix,
		"type":         ap.TypeOrderedCollection,
		"totalItems":   0,
		"orderedItems": []any{},
	})
}

// writeActorTombstone answers 410 Gone with an AS2 Tombstone for a withdrawn
// identity. formerType and deleted are what tell a peer WHAT is gone and WHEN,
// so it can retire its own copy rather than treat the status as a fetch failure.
func (s *Service) writeActorTombstone(w http.ResponseWriter, actor *store.APActor) {
	w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
	w.WriteHeader(http.StatusGone)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"@context":   []any{asNamespace, securityNamespace},
		"id":         actor.ActorID,
		"type":       ap.TypeTombstone,
		"formerType": nativeActorType(actor),
		"deleted":    actor.TombstonedAt.UTC().Format(time.RFC3339),
		// See handleActorDocument: this is here so a peer can still verify the
		// signature on the withdrawal activity itself, which may arrive after
		// this document started answering Gone.
		"publicKey": map[string]any{
			"id":           actor.ActorID + "#main-key",
			"owner":        actor.ActorID,
			"publicKeyPem": actor.PublicKeyPEM,
		},
	})
}

// writeObjectTombstone answers 410 Gone with an AS2 Tombstone for a taken-down
// native object.
func writeObjectTombstone(w http.ResponseWriter, objectID, formerType string) {
	w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
	w.WriteHeader(http.StatusGone)
	_ = json.NewEncoder(w).Encode(objectTombstone(objectID, formerType))
}

// objectTombstone is the AS2 Tombstone document of a gone native object.
func objectTombstone(objectID, formerType string) map[string]any {
	return map[string]any{
		"@context":   asNamespace,
		"id":         objectID,
		"type":       ap.TypeTombstone,
		"formerType": formerType,
	}
}

// objectTombstoneBody is objectTombstone encoded, as writeObjectTombstone
// writes it.
func objectTombstoneBody(objectID, formerType string) ([]byte, error) {
	body, err := json.Marshal(objectTombstone(objectID, formerType))
	if err != nil {
		return nil, fmt.Errorf("encode object tombstone: %w", err)
	}
	return append(body, '\n'), nil
}

// commentCollection is the native comment NSID (consume.CollectionComment;
// personas cannot import consume, which imports it back through materialize).
const commentCollection = "social.coves.community.comment"

// formerObjectType is the AP type a native record of collection federates as:
// a post is a Page, a comment a Note.
func formerObjectType(collection string) string {
	if collection == commentCollection {
		return ap.TypeNote
	}
	return ap.TypePage
}

// handleWebFinger answers discovery for the local parts hosted on the ROUTED
// Host. A Group is listed only while it federates (groupWithheld). The
// lookup is (host, local part), so this origin can never answer for
// an account it does not host, and two origins hosting the same local part
// stay two different people. Names are unique per kind, so one name can
// answer with a Person and a Group: every enabled actor of the name is listed,
// Person first, each link typed so a resolver can tell them apart.
func (s *Service) handleWebFinger(w http.ResponseWriter, r *http.Request) {
	resource := strings.TrimSpace(r.URL.Query().Get("resource"))
	if resource == "" {
		// Malformed, not a miss: remote resolvers cache 404s as "no such
		// account" but read 400s as our bug, so the distinction has to be
		// right at the protocol layer.
		http.Error(w, "missing resource parameter", http.StatusBadRequest)
		return
	}

	host := normalizeHost(r.Host)
	actors, err := s.lookupResource(r.Context(), resource, host)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	// Discovery is exactly what disabling removes.
	var enabled []*store.APActor
	for _, actor := range actors {
		if actor.Enabled {
			enabled = append(enabled, actor)
		}
	}
	if len(enabled) == 0 {
		http.Error(w, "resource not found", http.StatusNotFound)
		return
	}

	// The subject echoes the canonical acct form whichever spelling was
	// asked for, so both resolutions answer identically.
	response := ap.WebFingerResponse{
		Subject: "acct:" + enabled[0].LocalPart + "@" + enabled[0].NormalizedOrigin,
	}
	for _, actor := range enabled {
		actorType := ap.TypePerson
		if actor.Kind == store.ActorTypeGroup {
			actorType = ap.TypeGroup
		}
		properties := map[string]any{"https://www.w3.org/ns/activitystreams#type": actorType}
		response.Aliases = append(response.Aliases, actor.ActorID)
		// Two rel=self links per actor, activity+json FIRST: resolvers that
		// take the first match must land on the AP document, and Lemmy
		// accepts either type.
		response.Links = append(response.Links,
			ap.WebFingerLink{Rel: "self", Type: ap.ContentTypeActivityJSON, Href: actor.ActorID, Properties: properties},
			ap.WebFingerLink{Rel: "self", Type: ap.ContentTypeLDJSON, Href: actor.ActorID, Properties: properties},
		)
	}
	writeJSON(w, jrdContentType, response)
}

// lookupResource resolves a WebFinger resource to the actors it names on
// host. Both spellings are accepted — acct:local@host and the actor URL itself
// (v1 precedent: ingest/inbox.go's service-actor webfinger accepts both) — and
// each is bound to the routed Host, which is what stops this origin from
// answering for accounts hosted elsewhere. The acct form returns every actor
// of the name, Person first; the URL form returns its one actor. Every actor
// returned has passed the served-actor gate; a miss is NotFound.
func (s *Service) lookupResource(ctx context.Context, resource, host string) ([]*store.APActor, error) {
	if !strings.Contains(resource, "://") {
		local, acctHost, err := ap.ParseHandle(resource)
		if err != nil {
			return nil, err
		}
		if normalizeHost(acctHost) != host {
			return nil, errors.NewNotFoundError("ap_actor", resource)
		}
		listed, err := s.actors.ListByOriginLocalPart(ctx, host, strings.ToLower(local))
		if err != nil {
			return nil, err
		}
		if len(listed) == 0 {
			return nil, errors.NewNotFoundError("ap_actor", resource)
		}
		actors := make([]*store.APActor, 0, len(listed))
		for i := range listed {
			// Left out rather than refused: the name answers exactly as it
			// would with no service Person row, so another actor of the name
			// still resolves.
			if s.servicePersonWithheld(&listed[i]) {
				continue
			}
			withheld, err := s.groupWithheld(ctx, &listed[i])
			if err != nil {
				return nil, err
			}
			if withheld {
				continue
			}
			actor, err := s.servedActorOrError(&listed[i], host)
			if err != nil {
				return nil, err
			}
			actors = append(actors, actor)
		}
		if len(actors) == 0 {
			return nil, errors.NewNotFoundError("ap_actor", resource)
		}
		return actors, nil
	}

	parsed, err := url.Parse(resource)
	if err != nil {
		return nil, errors.NewValidationError("resource", err.Error())
	}
	if normalizeHost(parsed.Host) != host {
		return nil, errors.NewNotFoundError("ap_actor", resource)
	}
	did, ok := strings.CutPrefix(parsed.Path, actorPathPrefix)
	if !ok || did == "" {
		return nil, errors.NewNotFoundError("ap_actor", resource)
	}
	actor, err := s.actors.GetByDID(ctx, did)
	if err != nil {
		return nil, err
	}
	// The DID is global but this answer must not be: an actor minted on
	// another origin does not resolve here. servedActor is what enforces that,
	// together with the actor_id check WebFinger needs most — its href is the
	// value every remote resolver caches.
	withheld, err := s.groupWithheld(ctx, actor)
	if err != nil {
		return nil, err
	}
	if withheld {
		return nil, errors.NewNotFoundError("ap_actor", resource)
	}
	served, err := s.servedActorOrError(actor, host)
	if err != nil {
		return nil, err
	}
	return []*store.APActor{served}, nil
}

// servedActorOrError runs the served-actor gate and hands back the actor, so
// lookupResource's two spellings both return a row that has already been
// checked. WebFinger never sees an actor the other two handlers would refuse.
func (s *Service) servedActorOrError(actor *store.APActor, host string) (*store.APActor, error) {
	if _, err := s.servedActor(actor, host); err != nil {
		s.logUnusableActor(actor, err)
		return nil, err
	}
	return actor, nil
}

// writeServedActorError reports a refused actor. A host miss is an ordinary
// 404 — this origin simply does not host that account. A corrupt actor_id is
// OUR bug: 500, never 404, because a resolver caches a 404 as "no such account"
// and would stop asking about a row an operator can still repair.
func (s *Service) writeServedActorError(w http.ResponseWriter, r *http.Request, actor *store.APActor, err error) {
	if errors.IsNotFound(err) {
		http.NotFound(w, r)
		return
	}
	s.logUnusableActor(actor, err)
	http.Error(w, "internal error", http.StatusInternalServerError)
}

// logUnusableActor records the offending row. Nothing else in the system would
// ever mention it: the response body says "internal error", and a row that
// cannot state its own identity is not something to discover from a traffic
// graph.
func (s *Service) logUnusableActor(actor *store.APActor, err error) {
	if errors.IsNotFound(err) {
		return
	}
	s.logger.Error("refusing to publish an actor whose stored actor_id is unusable",
		"did", actor.DID, "actor_id", actor.ActorID,
		"normalized_origin", actor.NormalizedOrigin, "error", err)
}

// servedActor is THE gate every surface that publishes an actor_id passes
// through: the actor document, the outbox, and WebFinger. It answers "is this
// row safe to publish under the routed Host", and returns the origin the row's
// ids sit on so the caller does not re-derive it.
//
// It exists as ONE function because the guard is only worth what its narrowest
// coverage is. The fail-closed actor_id check used to live inside
// handleActorDocument alone, so a row it refused to serve as a Person document
// still went out as an outbox collection and — worse — as WebFinger's alias and
// both rel=self hrefs, which is the value every remote resolver caches and
// re-fetches. Three handlers publishing one field cannot each carry their own
// idea of when that field is trustworthy.
//
// Three conditions, all fail-closed:
//
//   - SWITCH. The service moderation Person is not served while the native
//     community federation switch is off (servicePersonWithheld). A miss, so
//     NotFound.
//
//   - HOST BINDING. The DID is global but the actor is not: serving a
//     vanity-origin actor under another Host would publish a document whose id
//     sits on a different authority — the cross-authority claim ap.Client's key
//     resolution refuses, and the mirror image of the binding webfinger already
//     enforces. A miss here is NotFound, so it reads as "no such account".
//
//   - ID INTEGRITY. The stored actor_id must be an absolute URL on the SAME
//     authority the row is bound to. A row failing that is corrupt, and every
//     document built from it would pair this origin's inbox and key with an id
//     that belongs to someone else — quietly, and cached by every peer that
//     fetched it. This is not a miss and must not be cached as one: it surfaces
//     as a plain error, which the callers log and answer 500 for.
func (s *Service) servedActor(actor *store.APActor, host string) (string, error) {
	if actor.NormalizedOrigin != host || s.servicePersonWithheld(actor) {
		return "", errors.NewNotFoundError("ap_actor", actor.DID)
	}
	origin, err := actorOrigin(actor)
	if err != nil {
		return "", err
	}
	return origin, nil
}

// servicePersonWithheld reports whether actor is the service moderation Person
// while the native community federation switch is off. Switching off stops
// serving it — WebFinger, the actor document and its outbox answer as for an
// unknown actor — but keeps its row and sealed key, so switching on again
// serves the same actor and key.
func (s *Service) servicePersonWithheld(actor *store.APActor) bool {
	return !s.nativeCommunityFederation && actor.DID == ModerationPersonDID
}

// actorOrigin recovers the scheme+host an actor was minted under from its
// stored actor_id, so a vanity-origin actor advertises its own inbox rather
// than the configured one. It FAILS CLOSED: an actor_id that will not parse,
// or that names an authority other than the one the row is bound to, means the
// row is corrupt, and publishing it would put this origin's inbox and key on a
// document whose id belongs to a different authority.
func actorOrigin(actor *store.APActor) (string, error) {
	parsed, err := url.Parse(actor.ActorID)
	if err != nil {
		return "", fmt.Errorf("parse actor_id %q: %w", actor.ActorID, err)
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("actor_id %q is not an absolute URL", actor.ActorID)
	}
	// normalized_origin is derived from actor_id at mint, so the two can only
	// disagree if the row was written by something other than the mint path or
	// edited afterwards. Either way the row no longer states one identity.
	if host := normalizeHost(parsed.Host); host != actor.NormalizedOrigin {
		return "", fmt.Errorf("actor_id %q names authority %q but the row is bound to %q",
			actor.ActorID, host, actor.NormalizedOrigin)
	}
	return parsed.Scheme + "://" + parsed.Host, nil
}

func writeJSON(w http.ResponseWriter, contentType string, doc any) {
	w.Header().Set("Content-Type", contentType)
	_ = json.NewEncoder(w).Encode(doc)
}

// writeStoreError maps a store/validation error onto the status a remote
// resolver will read correctly: a miss is cacheable as "no such account", a
// malformed request is the caller's fault, and anything else is ours — and
// the last case is LOGGED, because a 500 body says nothing and a database
// that has started failing under a peer's discovery traffic is otherwise
// invisible.
func (s *Service) writeStoreError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.IsNotFound(err):
		http.Error(w, "resource not found", http.StatusNotFound)
	case errors.IsValidation(err):
		http.Error(w, "malformed request", http.StatusBadRequest)
	default:
		s.logger.Error("user origin request failed",
			"path", r.URL.Path, "host", r.Host, "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}
