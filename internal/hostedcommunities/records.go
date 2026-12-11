package hostedcommunities

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"expvar"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"golang.org/x/net/publicsuffix"

	"tidepool/internal/consume"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// profileCollection is the NSID of a community's profile record.
const profileCollection = "social.coves.community.profile"

// profileRecordKey is the profile record's only key (lexicon literal:self).
const profileRecordKey = "self"

// Commit operations HandleCommunityRecord applies.
const (
	operationCreate = "create"
	operationUpdate = "update"
	operationDelete = "delete"
)

// MetricHostingRefusals counts community.profile records whose hosting claim
// did not verify, and minted Groups whose community.get names another
// instance as host at reconcile.
const MetricHostingRefusals = "tidepool_hosted_community_hosting_refusals"

var hostingRefusals = expvar.NewInt(MetricHostingRefusals)

// HostingRefusals returns how many community.profile hosting claims this
// process refused.
func HostingRefusals() int64 {
	return hostingRefusals.Value()
}

// MetricRecordSkips counts community record outcomes no retry can change (a
// community name that makes no Group name, a DID that is already a Person, a
// roster member whose handle permanently does not resolve): logged, counted
// and handled rather than retried.
const MetricRecordSkips = "tidepool_hosted_community_record_skips"

var recordSkips = expvar.NewInt(MetricRecordSkips)

// RecordSkips returns how many community record outcomes this process skipped
// as permanent.
func RecordSkips() int64 {
	return recordSkips.Value()
}

// profileRecord is the part of a social.coves.community.profile record a
// hosted community's Group reads.
type profileRecord struct {
	Name            string   `json:"name"`
	DisplayName     string   `json:"displayName"`
	Description     string   `json:"description"`
	HostedBy        string   `json:"hostedBy"`
	Visibility      string   `json:"visibility"`
	ContentWarnings []string `json:"contentWarnings"`
	Avatar          *blobRef `json:"avatar"`
	Banner          *blobRef `json:"banner"`
}

// blobRef is an atproto blob reference; only its CID is read.
type blobRef struct {
	Ref struct {
		Link string `json:"$link"`
	} `json:"ref"`
}

// cid is the blob's CID, "" for no blob.
func (b *blobRef) cid() string {
	if b == nil {
		return ""
	}
	return b.Ref.Link
}

// moderatorRecord is a social.coves.community.moderator record.
type moderatorRecord struct {
	Subject   string `json:"subject"`
	Role      string `json:"role"`
	CreatedAt string `json:"createdAt"`
	// Moderator is the DID of the member who made the role (Coves: the
	// inviter, offerer or creator); it acts the role's Add.
	Moderator string `json:"moderator"`
}

// HandleCommunityRecord applies one commit of a community.profile or
// community.moderator record in repoDID. Records of other collections are
// ignored. While the switch is off (or on a nil Reconciler) it returns
// consume.ErrSkipUnclaimed, so the event claims no gate row and a later start
// with the switch on replays it.
//
// A profile delete at rkey self deletes the community's Group
// (markGroupDeleted); one for a DID with no hosted community returns
// consume.ErrSkipUnclaimed, and one at another key is logged and handled.
//
// A profile create or update must sit at rkey self and carry a verified
// hosting claim (see verifyHostingClaim); a refused claim mints nothing,
// freezes a minted Group (keeping its actor and key) and is counted. A
// community with no Group is minted only when community.get says it federates,
// and from that view (mintFromAppView). A minted Group has its profile fields
// refreshed, is frozen while its visibility is not public, and gets any
// roster persona an earlier attempt failed to mint.
//
// It holds the community's lock (communityLocks) against a reconcile's writes
// to the same community, which never hold it across AppView reads, and notes
// the record for a reconcile reading that community (communityChanges). Its
// AppView reads do not retry a 429 in place: the
// event fails at once and the consumer's own retry and dead letter take over,
// rather than the read holding the serial stream for the retry bound.
//
// Moderator records apply only in the repo of a minted Group: a create or
// update writes the roster row, mints the member's persona unless they
// opted out and, when that brings the member into the Group's moderators
// collection, announces their Add (announceRosterAdd); a delete removes the
// row by record URI and announces the member's Remove (deleteRole).
//
// A malformed record, and an outcome no retry can change (see RecordSkips), is
// logged and handled. An error is returned only for failures a retry may cure.
func (r *Reconciler) HandleCommunityRecord(ctx context.Context, repoDID, collection, rkey, operation string, record map[string]any) error {
	if r == nil || !r.enabled {
		return consume.ErrSkipUnclaimed
	}
	if collection != profileCollection && collection != moderatorCollection {
		return nil
	}
	// A reconcile may be working on the same community beside the
	// consumer; its lock orders their writes, and the note makes a
	// reconcile that read the community before this record was applied
	// write nothing. The note is made again when the handler returns, still
	// under the lock: a reconcile that started watching while the handler
	// worked (its network reads run under the lock) misses the first one.
	unlock := r.communityLocks.lock(repoDID)
	defer unlock()
	deleted := collection == profileCollection && operation == operationDelete && rkey == profileRecordKey
	r.communityChanges.note(repoDID, deleted)
	defer r.communityChanges.note(repoDID, deleted)
	ctx = withoutRateLimitRetry(ctx)
	switch collection {
	case profileCollection:
		switch operation {
		case operationCreate, operationUpdate:
			return r.handleProfile(ctx, repoDID, rkey, record)
		case operationDelete:
			return r.handleProfileDelete(ctx, repoDID, rkey)
		default:
			// An operation this build does not know claims no gate row, so
			// a later build that handles it replays it.
			return consume.ErrSkipUnclaimed
		}
	case moderatorCollection:
		return r.handleModerator(ctx, repoDID, rkey, operation, record)
	default:
		return nil
	}
}

// handleProfile applies a community.profile create or update.
func (r *Reconciler) handleProfile(ctx context.Context, repoDID, rkey string, record map[string]any) error {
	if rkey != profileRecordKey {
		// The lexicon's key is literal:self; Coves reads no other.
		r.logger.Warn("hosted community profile record skipped: key is not self", "community_did", repoDID, "rkey", rkey)
		return nil
	}
	var profile profileRecord
	if err := decodeRecord(record, &profile); err != nil {
		r.logger.Warn("hosted community profile record skipped: malformed", "community_did", repoDID, "error", err)
		return nil
	}
	if profile.Name == "" {
		r.logger.Warn("hosted community profile record skipped: no name", "community_did", repoDID)
		return nil
	}
	visibility := profile.Visibility
	if visibility == "" {
		// The lexicon's default.
		visibility = visibilityPublic
	}

	// Deletion is terminal: a create or update replayed after the Group was
	// deleted (a Jetstream replay after the restart reconcile deleted it)
	// is claimed and ignored, never minted again or written into the row.
	stored, err := r.communities.GetFederationState(ctx, repoDID)
	if err == nil && stored.Community.DeletedAt != nil {
		r.logger.Info("hosted community profile record ignored: its Group is deleted", "community_did", repoDID)
		return nil
	}
	if err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("read hosted community %s: %w", repoDID, err)
	}

	existing, err := r.communities.GetServable(ctx, repoDID, r.enabled)
	minted := err == nil
	if err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("read hosted community %s: %w", repoDID, err)
	}
	if !minted && visibility != visibilityPublic {
		// Nothing to mint.
		return nil
	}

	handle, err := r.verifyHostingClaim(ctx, repoDID, profile.HostedBy)
	switch {
	case stderrors.Is(err, errHostingRefused):
		if !minted {
			return nil
		}
		// A Group hosted elsewhere now, or whose handle no longer binds, stops
		// federating. Freezing keeps its actor and key, so a verified claim
		// later resumes it.
		now := r.now()
		if err := r.communities.SetFrozen(ctx, repoDID, &now); err != nil {
			return err
		}
		r.invalidateGroup(repoDID)
		r.logger.Warn("minted hosted community frozen: hosting claim refused", "community_did", repoDID)
		return nil
	case err != nil:
		if !minted {
			// Transient: the event fails and is retried.
			return fmt.Errorf("verify hosting claim of %s: %w", repoDID, err)
		}
		if existing.FrozenAt != nil && visibility == visibilityPublic {
			// Only a verified claim lifts a freeze (a refused claim's may be
			// what set it): the event fails and is retried.
			return fmt.Errorf("verify hosting claim of frozen Group %s: %w", repoDID, err)
		}
		// The handle was verified at mint; an outage keeps it.
		r.logger.Warn("hosted community handle not resolved; keeping the stored handle",
			"community_did", repoDID, "error", err)
		handle = existing.Handle
	}

	if !minted {
		return r.mintFromAppView(ctx, repoDID)
	}

	avatarURL, bannerURL, superseded, err := r.profileImageURLs(ctx, repoDID, profile, existing)
	if err != nil {
		return err
	}
	if !superseded && existing.FrozenAt != nil && visibility == visibilityPublic {
		if superseded, err = r.resumeSuperseded(ctx, repoDID, profile); err != nil {
			return err
		}
	}
	if superseded {
		// A later commit's state is already stored or is still to come:
		// applying this one would only write older fields over it.
		r.logger.Info("hosted community profile record ignored: superseded by a later profile commit",
			"community_did", repoDID)
		return nil
	}
	var frozenAt *time.Time
	if visibility != visibilityPublic {
		now := r.now()
		frozenAt = &now
	}
	if err := r.writeProfile(ctx, store.HostedCommunity{
		DID:         repoDID,
		ActorID:     existing.ActorID,
		Name:        profile.Name,
		Handle:      handle,
		DisplayName: profile.DisplayName,
		Description: profile.Description,
		AvatarURL:   avatarURL,
		BannerURL:   bannerURL,
		Visibility:  visibility,
		Sensitive:   slices.Contains(profile.ContentWarnings, warningNSFW),
	}, frozenAt); err != nil {
		return err
	}
	// A retry of a mint whose roster personas partly failed finishes it here.
	return r.mintMissingMembers(ctx, repoDID)
}

// profileImageURLs is the avatar and banner URL a minted Group's profile
// record serves. The record carries only blob CIDs and the served URLs are
// the AppView's, which name the CID (coves internal/core/blobs
// HydrateImageURL). While the stored URLs match the record they are kept.
// When the record names a blob the stored URL does not, or names none where
// one is stored, the URLs come from community.get. A new blob the view does
// not name, or a removal the view does not show, is either indexing lag or a
// commit the AppView has moved past, and the view cannot tell them apart
// (after a restart reconcile stored the later image, stored and viewed URLs
// agree in both cases), so the repo's current profile record decides: when
// its avatar and banner are not this commit's, or it no longer exists, the
// commit is superseded and reported so; otherwise a removal is applied (no
// URL is needed to serve no image) and a new blob fails the event, which is
// retried. Without a PDS resolver every such commit is retried.
func (r *Reconciler) profileImageURLs(ctx context.Context, did string, profile profileRecord, existing *store.HostedCommunity) (avatarURL, bannerURL string, superseded bool, err error) {
	avatar, banner := profile.Avatar.cid(), profile.Banner.cid()
	if namesBlob(existing.AvatarURL, avatar) && namesBlob(existing.BannerURL, banner) {
		return existing.AvatarURL, existing.BannerURL, false, nil
	}
	view, err := r.getCommunity(ctx, did)
	if err != nil {
		return "", "", false, fmt.Errorf("read the new avatar and banner of %s: %w", did, err)
	}
	avatarURL, avatarShown := servedImageURL(existing.AvatarURL, view.Avatar, avatar)
	bannerURL, bannerShown := servedImageURL(existing.BannerURL, view.Banner, banner)
	if avatarShown && bannerShown {
		return avatarURL, bannerURL, false, nil
	}
	if r.pds != nil {
		current, found, err := r.currentProfile(ctx, did)
		if err != nil {
			return "", "", false, fmt.Errorf("read the current profile record of %s: %w", did, err)
		}
		if !found || current.Avatar.cid() != avatar || current.Banner.cid() != banner {
			return "", "", true, nil
		}
		// The commit is the current record: an image it dropped is served
		// as none, whatever the view still shows.
		avatarShown = avatarShown || avatar == ""
		bannerShown = bannerShown || banner == ""
		if avatarShown && bannerShown {
			return avatarURL, bannerURL, false, nil
		}
	}
	return "", "", false, fmt.Errorf("hostedcommunities: community.get for %s does not show the profile's new avatar or banner yet", did)
}

// resumeSuperseded reports whether a public commit that would lift a frozen
// Group's freeze is superseded: the repo's current profile record is gone,
// is not public, or names other images. A restart reconcile may have frozen
// the Group from a later private record, and an older public commit
// replayed after it must not resume the Group, even briefly. Without a PDS
// resolver it reports false, as before.
func (r *Reconciler) resumeSuperseded(ctx context.Context, did string, profile profileRecord) (bool, error) {
	if r.pds == nil {
		return false, nil
	}
	current, found, err := r.currentProfile(ctx, did)
	if err != nil {
		return false, fmt.Errorf("read the current profile record of %s: %w", did, err)
	}
	if !found {
		return true, nil
	}
	visibility := current.Visibility
	if visibility == "" {
		visibility = visibilityPublic
	}
	return visibility != visibilityPublic ||
		current.Avatar.cid() != profile.Avatar.cid() ||
		current.Banner.cid() != profile.Banner.cid(), nil
}

// currentProfile reads the community repo's current community.profile self
// record from its PDS. found is false when the PDS answers 400
// RecordNotFound; the same error name with any other status is a failed
// read.
func (r *Reconciler) currentProfile(ctx context.Context, did string) (profile profileRecord, found bool, err error) {
	base, err := r.pdsBase(ctx, did)
	if err != nil {
		return profileRecord{}, false, err
	}
	query := url.Values{
		"repo":       {did},
		"collection": {profileCollection},
		"rkey":       {profileRecordKey},
	}
	var out struct {
		Value map[string]any `json:"value"`
	}
	err = r.getXRPC(ctx, base, "com.atproto.repo.getRecord", query, &out)
	var status *statusError
	if stderrors.As(err, &status) && status.status == http.StatusBadRequest && status.errorName == xrpcRecordNotFound {
		return profileRecord{}, false, nil
	}
	if err != nil {
		return profileRecord{}, false, err
	}
	if err := decodeRecord(out.Value, &profile); err != nil {
		return profileRecord{}, false, fmt.Errorf("decode the current profile record of %s: %w", did, err)
	}
	return profile, true, nil
}

// servedImageURL is the URL to serve for the record's blob cid ("" for none),
// given the stored URL and the one community.get answered. It reports false
// when cid is a blob the view does not name yet, or none while the view
// still shows an image.
func servedImageURL(stored, viewed, cid string) (string, bool) {
	switch {
	case namesBlob(stored, cid):
		return stored, true
	case namesBlob(viewed, cid):
		return viewed, true
	default:
		return "", false
	}
}

// namesBlob reports whether imageURL is the URL of the blob cid: it names
// the CID, or both are empty.
func namesBlob(imageURL, cid string) bool {
	if cid == "" {
		return imageURL == ""
	}
	return strings.Contains(imageURL, cid)
}

// handleProfileDelete applies a community.profile delete: Coves deleted the
// community, so its Group is deleted.
func (r *Reconciler) handleProfileDelete(ctx context.Context, repoDID, rkey string) error {
	if rkey != profileRecordKey {
		r.logger.Warn("hosted community profile delete skipped: key is not self", "community_did", repoDID, "rkey", rkey)
		return nil
	}
	err := r.markGroupDeleted(ctx, repoDID)
	if stderrors.Is(err, errNotHosted) {
		// Not a hosted community: nothing of it is bridged here.
		return consume.ErrSkipUnclaimed
	}
	return err
}

// mintFromAppView mints the Group of a community whose public profile record
// arrived on the firehose, only when community.get says the community
// federates, and from that view: the record alone is not enough, since any
// account whose handle is under the instance domain can write one. A
// community the AppView does not know yet, or still shows as not public, may
// be indexing lag: the event fails and is retried. A view hosted elsewhere or
// removed mints nothing. Its AppView reads are paced (they wait for the
// shared limiter while the consumer holds the event) and fail at once on a
// 429 (HandleCommunityRecord).
func (r *Reconciler) mintFromAppView(ctx context.Context, did string) error {
	view, err := r.getCommunity(ctx, did)
	if err != nil {
		return fmt.Errorf("read community %s from the AppView: %w", did, err)
	}
	if view.HostedBy != r.instanceDID || view.Status == statusRemoved {
		r.logger.Info("hosted community profile record not minted: community.get says it does not federate here",
			"community_did", did, "hosted_by", view.HostedBy, "status", view.Status)
		return nil
	}
	if view.Visibility != visibilityPublic {
		return fmt.Errorf("hostedcommunities: community.get for %s answers visibility %q to a public profile record; the AppView may not have indexed it yet",
			did, view.Visibility)
	}
	err = r.refreshCommunity(ctx, view)
	if errors.IsValidation(err) || errors.IsAlreadyExists(err) {
		// A name that makes no Group name, or a DID that is already a
		// Person: no retry changes either.
		r.skipRecord("group not minted", did, err)
		return nil
	}
	if err != nil {
		// A mint that committed the Group and then failed on a roster
		// persona still loads the bans: the replay finds the Group minted
		// and only finishes the roster (mintMissingMembers).
		minted, mintedErr := r.communities.IsMintedGroup(ctx, did)
		if mintedErr != nil || !minted {
			return stderrors.Join(err, mintedErr)
		}
		r.loadBansAfterMint(ctx, did)
		return err
	}
	r.loadBansAfterMint(ctx, did)
	return nil
}

// loadBansAfterMint loads the bans of a community whose Group a live mint
// committed: its bans written before the mint were skipped on the firehose
// (not yet a hosted community). A failed load is queued for
// RetryFailedBanLoads and does not undo the mint.
func (r *Reconciler) loadBansAfterMint(ctx context.Context, did string) {
	if err := r.loadBans(ctx, did); err != nil {
		r.logger.Warn("hosted community ban load after a live mint failed; queued for retry",
			"community_did", did, "error", err)
	}
}

// skipRecord logs and counts an outcome no retry can change.
func (r *Reconciler) skipRecord(what, did string, err error) {
	recordSkips.Add(1)
	r.logger.Warn("hosted community record skipped: "+what, "did", did, "error", err)
}

// errHostingRefused is verifyHostingClaim's refusal; it has been logged and
// counted.
var errHostingRefused = stderrors.New("hosting claim refused")

// verifyHostingClaim checks a profile's hosting claim the way Coves does
// (coves docs/SECURITY_MODEL.md, "Community handles and hostedBy"): hostedBy
// is the configured instance's did:web, and the repo's handle, resolved
// bidirectionally, has that did:web's domain as its registrable domain.
// Coves also fetches the instance's did.json to verify an untrusted hostedBy;
// here hostedBy must equal the configured InstanceDID, so that fetch would
// prove nothing more.
//
// It returns the verified handle. A refused claim (including a handle whose
// resolution failed permanently, consume.ErrPermanentEvent) is logged,
// counted and returned as errHostingRefused. A transient resolution failure is
// returned as it is, uncounted: the caller decides whether to retry.
func (r *Reconciler) verifyHostingClaim(ctx context.Context, repoDID, hostedBy string) (string, error) {
	if hostedBy != r.instanceDID {
		r.refuseHostingClaim(repoDID, "hostedBy is not this instance")
		return "", errHostingRefused
	}
	domain, ok := didWebDomain(r.instanceDID)
	if !ok {
		r.refuseHostingClaim(repoDID, "the configured instance DID is not a did:web")
		return "", errHostingRefused
	}
	handle, err := r.resolver.ResolveDIDHandle(ctx, repoDID)
	if err != nil {
		if stderrors.Is(err, consume.ErrPermanentEvent) {
			r.refuseHostingClaim(repoDID, "handle does not bind")
			return "", errHostingRefused
		}
		return "", err
	}
	if registrableDomain(handle) != domain {
		r.refuseHostingClaim(repoDID, "handle is outside the instance's domain")
		return "", errHostingRefused
	}
	return handle, nil
}

func (r *Reconciler) refuseHostingClaim(repoDID, reason string) {
	hostingRefusals.Add(1)
	r.logger.Warn("hosted community hosting claim refused", "community_did", repoDID, "reason", reason)
}

// didWebDomain is the lowercase host of a did:web, without port or path.
func didWebDomain(did string) (string, bool) {
	rest, ok := strings.CutPrefix(did, "did:web:")
	if !ok || rest == "" {
		return "", false
	}
	host, _, _ := strings.Cut(rest, ":")
	host, err := url.PathUnescape(host)
	if err != nil || host == "" {
		return "", false
	}
	if withoutPort, _, err := net.SplitHostPort(host); err == nil {
		host = withoutPort
	}
	return strings.ToLower(host), true
}

// registrableDomain is a handle's eTLD+1. Where the public suffix list has no
// answer (an IP, a single label) it falls back to the last two labels, as
// Coves's extractDomainFromHandle does.
func registrableDomain(handle string) string {
	handle = strings.ToLower(strings.TrimSuffix(handle, "."))
	if domain, err := publicsuffix.EffectiveTLDPlusOne(handle); err == nil {
		return domain
	}
	labels := strings.Split(handle, ".")
	if len(labels) < 2 {
		return ""
	}
	return strings.Join(labels[len(labels)-2:], ".")
}

// handleModerator applies a community.moderator commit in the repo of a
// minted Group.
func (r *Reconciler) handleModerator(ctx context.Context, repoDID, rkey, operation string, record map[string]any) error {
	if operation != operationCreate && operation != operationUpdate && operation != operationDelete {
		return nil
	}
	if _, err := r.communities.GetServable(ctx, repoDID, r.enabled); err != nil {
		if errors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("read hosted community %s: %w", repoDID, err)
	}
	recordURI := "at://" + repoDID + "/" + moderatorCollection + "/" + rkey
	if operation == operationDelete {
		return r.deleteRole(ctx, repoDID, recordURI)
	}

	var role moderatorRecord
	if err := decodeRecord(record, &role); err != nil || !strings.HasPrefix(role.Subject, "did:") {
		r.logger.Warn("hosted community role record skipped: malformed", "community_did", repoDID, "rkey", rkey, "error", err)
		return nil
	}
	if rkey != RoleRecordKey(role.Subject) {
		// Coves ignores a role record at any other key (lexicon
		// social.coves.community.moderator).
		r.logger.Warn("hosted community role record skipped: key is not the subject's role key",
			"community_did", repoDID, "rkey", rkey)
		return nil
	}
	if role.Role != roleOwner && role.Role != roleModerator {
		// An unknown role grants nothing: a record rewritten to one no
		// longer grants the role it held.
		return r.deleteRole(ctx, repoDID, recordURI)
	}
	createdAt, err := time.Parse(time.RFC3339Nano, role.CreatedAt)
	if err != nil {
		r.logger.Warn("hosted community role record skipped: malformed createdAt",
			"community_did", repoDID, "rkey", rkey, "error", err)
		return nil
	}
	stored := store.HostedCommunityRole{
		CommunityDID:    repoDID,
		MemberDID:       role.Subject,
		Role:            role.Role,
		RecordURI:       recordURI,
		RecordCreatedAt: createdAt.UTC(),
	}
	if err := r.communities.UpsertRole(ctx, stored); err != nil {
		return err
	}
	// The moderators collection lists the role, and the persona minted
	// below (mintMembers invalidates again once it is minted).
	r.invalidateGroup(repoDID)
	// Minted on an update too: a record created with an unknown role, or a
	// create Jetstream never delivered, gets its persona here. A failed mint
	// announces nothing: the retried event announces the Add.
	if err := r.mintMembers(ctx, repoDID, []store.HostedCommunityRole{{CommunityDID: repoDID, MemberDID: role.Subject}}); err != nil {
		return err
	}
	moderatorDID := ""
	if strings.HasPrefix(role.Moderator, "did:") {
		moderatorDID = role.Moderator
	}
	return r.announceRosterAdd(ctx, operation, stored, moderatorDID)
}

// decodeRecord decodes a commit's record into out.
func decodeRecord(record map[string]any, out any) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encode record: %w", err)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("decode record: %w", err)
	}
	return nil
}
