package hostedcommunities

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"tidepool/internal/consume"
	"tidepool/internal/moderationactor"
	"tidepool/internal/outbound"
	"tidepool/internal/personas"
	"tidepool/internal/store"
)

// banListPageLimit is com.atproto.repo.listRecords's maximum page size.
const banListPageLimit = 100

// banListTimeout bounds one community's whole ban listing, every page
// included.
const banListTimeout = 2 * time.Minute

// BanRecordKey is the record key a community's social.coves.moderation.ban
// record of subjectDID must have: the lowercase unpadded base32 encoding of
// SHA-256(subjectDID) (coves internal/core/communities: BanRecordKey, the
// same derivation as RoleRecordKey).
func BanRecordKey(subjectDID string) string {
	return RoleRecordKey(subjectDID)
}

// banRecordFields is a social.coves.moderation.ban record.
type banRecordFields struct {
	Subject   string `json:"subject"`
	Moderator string `json:"moderator"`
	ExpiresAt string `json:"expiresAt"`
}

// parseBanRecord reads a social.coves.moderation.ban record stored at rkey
// into the mirror row's subject, moderator and expiry. A record whose subject
// is not a DID, whose rkey is not BanRecordKey(subject) (Coves reads a ban
// only at that key), or whose expiresAt does not parse is an error. A
// moderator that is not a DID is not stored (the ban still is), and
// createdAt is not read: the mirror stores neither, and Coves enforces the
// ban whatever they hold.
func parseBanRecord(rkey string, record map[string]any) (store.HostedCommunityBan, error) {
	var ban banRecordFields
	if err := decodeRecord(record, &ban); err != nil {
		return store.HostedCommunityBan{}, err
	}
	if _, err := syntax.ParseDID(ban.Subject); err != nil {
		return store.HostedCommunityBan{}, fmt.Errorf("ban subject %q is not a DID: %w", ban.Subject, err)
	}
	if rkey != BanRecordKey(ban.Subject) {
		return store.HostedCommunityBan{}, fmt.Errorf("ban record key %q is not the subject's ban key", rkey)
	}
	parsed := store.HostedCommunityBan{SubjectDID: ban.Subject}
	if _, err := syntax.ParseDID(ban.Moderator); err == nil {
		parsed.ModeratorDID = ban.Moderator
	}
	if ban.ExpiresAt != "" {
		expiresAt, err := time.Parse(time.RFC3339Nano, ban.ExpiresAt)
		if err != nil {
			return store.HostedCommunityBan{}, fmt.Errorf("ban expiresAt %q: %w", ban.ExpiresAt, err)
		}
		expiresAt = expiresAt.UTC()
		parsed.ExpiresAt = &expiresAt
	}
	return parsed, nil
}

// banRecordURI is the at-uri of a ban record in a community repo.
func banRecordURI(communityDID, rkey string) string {
	return "at://" + communityDID + "/" + consume.CollectionModerationBan + "/" + rkey
}

// Version tags of the preimages of a ban's activity ids.
const (
	banBlockIDVersionTag         = "tidepool:group-ban-block:v1"
	banBlockAnnounceIDVersionTag = "tidepool:group-ban-block-announce:v1"
	banUndoIDVersionTag          = "tidepool:group-ban-undo:v1"
	banUndoAnnounceIDVersionTag  = "tidepool:group-ban-undo-announce:v1"
)

// HandleBanRecord applies one social.coves.moderation.ban commit in a hosted
// community repo to the ban mirror and, while the Group federates, announces
// it to the Group's followers. A repo that is not a hosted community (and
// any commit while the switch is off) is consume.ErrSkipUnclaimed. A create
// or update upserts the subject's row in place, with the commit CID, and may
// announce a Block of the banned actor (announceBanTx); a delete removes the
// row by record URI, records the delete for the listings
// (store.HostedCommunityBans.DeleteByRecordURI) and announces the Undo of
// the Block announced for the ban, if any (announceUnbanTx). An invalid
// record writes nothing (a row already mirrored stays) and is logged and
// counted (RecordSkips). Any other operation is consume.ErrPermanentEvent.
//
// Each commit is one transaction. Lock order: the hosted community's row,
// then the mirror row, then the kept Block row; the delivery rows last.
//
// It takes neither communityLocks nor communityChanges.note (02b), unlike
// the community.profile and community.moderator paths: a ban write never
// touches the profile or the roster, the hosted row's FOR UPDATE lock
// serialises it with every other write of the community, its announce
// decisions read only the kept Block and the subject's actor, and a ban
// listing (ReplaceForCommunity) is guarded by its listedSince clock and
// the delete tombstones.
func (r *Reconciler) HandleBanRecord(ctx context.Context, repoDID, rkey, operation, cid string, record map[string]any) error {
	if r == nil || !r.enabled {
		return consume.ErrSkipUnclaimed
	}
	hosted, err := r.communities.IsMintedGroup(ctx, repoDID)
	if err != nil {
		return err
	}
	if !hosted {
		return consume.ErrSkipUnclaimed
	}
	recordURI := banRecordURI(repoDID, rkey)
	switch operation {
	case operationDelete:
		return r.inBanTx(ctx, repoDID, func(tx *sql.Tx, state store.FederationState) error {
			if err := r.bans.DeleteByRecordURITx(ctx, tx, repoDID, recordURI); err != nil {
				return err
			}
			return r.announceUnbanTx(ctx, tx, state, recordURI)
		})
	case operationCreate, operationUpdate:
	default:
		return fmt.Errorf("%w: ban record operation %s", consume.ErrPermanentEvent, strconv.Quote(operation))
	}
	ban, err := parseBanRecord(rkey, record)
	if err != nil {
		r.skipRecord("invalid ban record", repoDID, err)
		return nil
	}
	ban.CommunityDID = repoDID
	ban.RecordURI = recordURI
	ban.RecordCID = cid
	return r.inBanTx(ctx, repoDID, func(tx *sql.Tx, state store.FederationState) error {
		if err := r.bans.UpsertTx(ctx, tx, ban); err != nil {
			return err
		}
		return r.announceBanTx(ctx, tx, state, operation, ban)
	})
}

// inBanTx runs write in one transaction holding the hosted community's row
// FOR UPDATE, with the row's federation state as it read it.
func (r *Reconciler) inBanTx(ctx context.Context, communityDID string, write func(*sql.Tx, store.FederationState) error) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("hostedcommunities: begin ban write of %s: %w", communityDID, err)
	}
	defer func() { _ = tx.Rollback() }()
	state, err := r.communities.GetFederationStateForUpdateTx(ctx, tx, communityDID)
	if err != nil {
		return fmt.Errorf("hostedcommunities: lock hosted community %s: %w", communityDID, err)
	}
	if err := write(tx, state); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("hostedcommunities: commit ban write of %s: %w", communityDID, err)
	}
	return nil
}

// announceBanTx enqueues, on tx, the Group's Announce of a moderator's Block
// of ban's subject to the Group's accepted followers, and keeps that Block
// for the ban's delete, when the Group federates and:
//
//   - the ban has not expired by now: a Block whose endTime has passed is
//     never sent (PieFed's ban_user stores a ban_until only when it is in
//     the future, so a past endTime would ban for good); a kept Block whose
//     endTime differs from the ended ban's is undone instead, by the service
//     Person, as for the ban's delete (retractKeptBlockTx);
//   - the commit is not the one the kept Block was announced for (a
//     replay), and no Block is kept for the ban or the kept Block's endTime
//     differs from the ban's expiry (set, changed or removed);
//   - the subject has an AP actor (BanSubjectActorIDTx; none is minted).
//
// When a Block is kept, the new Block follows the service Person's Undo of
// the kept one (enqueueBlockUndoTx) on the same ordering keys: PieFed's
// ban_user acts only when no ban exists, so a second Block alone would
// leave its old expiry in place.
//
// The Block is acted by the ban's moderator's persona while that moderator
// may act (moderationactor.Resolve), else by the service Person. It never
// carries the ban's reason, which Coves shows only to the banned account.
// Each Block's id derives from the record, its CID, the kept Block's id and
// the time, so every announced Block has its own id. With the service Person absent, nothing that needs
// it is enqueued, the kept Block stays and the ban record is recorded owed
// (store.RecordModerationOwedTx): the reconciler's retry pass sends the
// ban's state once the service Person is back.
func (r *Reconciler) announceBanTx(ctx context.Context, tx *sql.Tx, state store.FederationState, operation string, ban store.HostedCommunityBan) error {
	if !state.Federates(r.enabled) {
		return nil
	}
	announced, err := r.bans.AnnouncedBlockForUpdateTx(ctx, tx, ban.RecordURI)
	if err != nil {
		return err
	}
	if ban.ExpiresAt != nil && !ban.ExpiresAt.After(r.now()) {
		// The ban has ended: no Block is sent, but a kept Block with
		// another endTime (permanent, or ending later) still stands at
		// peers, so it is undone as for the ban's delete.
		if announced == nil || sameEndTime(announced.EndTime, ban.ExpiresAt) {
			return nil
		}
		return r.retractKeptBlockTx(ctx, tx, state.Community, *announced)
	}
	if announced != nil && (announced.RecordCID == ban.RecordCID || sameEndTime(announced.EndTime, ban.ExpiresAt)) {
		return nil
	}
	objectID, err := r.bans.BanSubjectActorIDTx(ctx, tx, ban.SubjectDID)
	if err != nil || objectID == "" {
		return err
	}
	community := state.Community
	inboxes, err := r.followers.AcceptedInboxesTx(ctx, tx, community.DID)
	if err != nil {
		return fmt.Errorf("hostedcommunities: follower inboxes of %s: %w", community.DID, err)
	}
	if len(inboxes) == 0 {
		return nil
	}
	serviceActorID, err := personas.ServiceModeratorActorID(ctx, r.actors)
	if err != nil {
		return fmt.Errorf("hostedcommunities: %w", err)
	}
	actor, err := moderationactor.Resolve(ctx, moderationactor.NewStoreLookup(tx), community.DID,
		operation, ban.ModeratorDID, serviceActorID, r.disabledActors)
	if err != nil {
		return err
	}
	if actor.ActorID == "" || (announced != nil && serviceActorID == "") {
		r.logger.Error("hosted community ban Block not announced: the service moderation Person is absent; recorded owed",
			"community_did", community.DID)
		return store.RecordModerationOwedTx(ctx, tx, community.DID, ban.RecordURI)
	}
	if announced != nil {
		if err := r.enqueueBlockUndoTx(ctx, tx, community, *announced, serviceActorID, inboxes); err != nil {
			return err
		}
	}
	// The kept Block's id and the time make each announced Block's id
	// unique: a commit back to an earlier CID (A -> B -> A), or a ban
	// recreated after its delete, gets a new id that peers do not drop as
	// one they have seen.
	previousBlockID := ""
	if announced != nil {
		previousBlockID = announced.BlockID
	}
	announcedAt := r.now().UTC().Format(time.RFC3339Nano)
	blockID, err := groupActivityID(community.ActorID, banBlockIDVersionTag, ban.RecordURI, ban.RecordCID, previousBlockID, announcedAt)
	if err != nil {
		return err
	}
	announceID, err := groupActivityID(community.ActorID, banBlockAnnounceIDVersionTag, ban.RecordURI, ban.RecordCID, previousBlockID, announcedAt)
	if err != nil {
		return err
	}
	activity, err := outbound.GroupAnnounceBlock(outbound.GroupBan{
		GroupActorID: community.ActorID,
		ActorID:      actor.ActorID,
		ObjectID:     objectID,
		BlockID:      blockID,
		EndTime:      ban.ExpiresAt,
	}, announceID)
	if err != nil {
		return err
	}
	activity.ObjectATURI = ban.RecordURI
	if err := r.groupDeliveries.EnqueueGroupAnnounce(ctx, tx, community.DID, community.ActorID,
		actor.AuthorDID, activity, inboxes); err != nil {
		return fmt.Errorf("hostedcommunities: enqueue Block of %s in Group %s: %w", ban.SubjectDID, community.DID, err)
	}
	return r.bans.RecordAnnouncedBlockTx(ctx, tx, store.HostedCommunityBanBlock{
		RecordURI:    ban.RecordURI,
		CommunityDID: community.DID,
		SubjectDID:   ban.SubjectDID,
		ObjectID:     objectID,
		BlockID:      blockID,
		RecordCID:    ban.RecordCID,
		EndTime:      ban.ExpiresAt,
	})
}

// sameEndTime reports whether two ban expiries (nil: permanent) are equal.
func sameEndTime(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

// announceUnbanTx enqueues, on tx, the Group's Announce of an Undo of the
// Block kept for the ban record at recordURI, and drops the kept Block,
// when one is kept and the Group federates. A ban record delete names no
// moderator, so the Undo is the service Person's (enqueueBlockUndoTx). No
// accepted follower drops the kept Block without an Undo; with the service
// Person absent the kept Block stays and the ban record is recorded owed.
func (r *Reconciler) announceUnbanTx(ctx context.Context, tx *sql.Tx, state store.FederationState, recordURI string) error {
	if !state.Federates(r.enabled) {
		return nil
	}
	announced, err := r.bans.AnnouncedBlockForUpdateTx(ctx, tx, recordURI)
	if err != nil || announced == nil {
		return err
	}
	return r.retractKeptBlockTx(ctx, tx, state.Community, *announced)
}

// retractKeptBlockTx enqueues, on tx, the Group's Announce of the service
// Person's Undo of the kept Block announced to the Group's accepted
// followers, and drops the kept Block. No accepted follower drops it without
// an Undo; with the service Person absent the kept Block stays and its ban
// record is recorded owed.
func (r *Reconciler) retractKeptBlockTx(ctx context.Context, tx *sql.Tx, community *store.HostedCommunity,
	announced store.HostedCommunityBanBlock) error {
	recordURI := announced.RecordURI
	inboxes, err := r.followers.AcceptedInboxesTx(ctx, tx, community.DID)
	if err != nil {
		return fmt.Errorf("hostedcommunities: follower inboxes of %s: %w", community.DID, err)
	}
	if len(inboxes) > 0 {
		serviceActorID, err := r.serviceModeratorActorID(ctx, community.DID, "Undo{Block}")
		if err != nil {
			return err
		}
		if serviceActorID == "" {
			return store.RecordModerationOwedTx(ctx, tx, community.DID, recordURI)
		}
		if err := r.enqueueBlockUndoTx(ctx, tx, community, announced, serviceActorID, inboxes); err != nil {
			return err
		}
	}
	return r.bans.DeleteAnnouncedBlockTx(ctx, tx, recordURI)
}

// enqueueBlockUndoTx enqueues, on tx, the Group's Announce of the service
// Person's Undo of the kept Block announced. The Undo and the Block it
// embeds are both acted by the service Person (Lemmy 1.0 undo_block_user.rs
// requires the two actors to match). The Undo's id derives from the record
// and the Block's id, so each announced Block has its own Undo.
func (r *Reconciler) enqueueBlockUndoTx(ctx context.Context, tx *sql.Tx, community *store.HostedCommunity,
	announced store.HostedCommunityBanBlock, serviceActorID string, inboxes []string) error {
	undoID, err := groupActivityID(community.ActorID, banUndoIDVersionTag, announced.RecordURI, announced.BlockID)
	if err != nil {
		return err
	}
	announceID, err := groupActivityID(community.ActorID, banUndoAnnounceIDVersionTag, announced.RecordURI, announced.BlockID)
	if err != nil {
		return err
	}
	activity, err := outbound.GroupAnnounceUnblock(outbound.GroupBan{
		GroupActorID: community.ActorID,
		ActorID:      serviceActorID,
		ObjectID:     announced.ObjectID,
		BlockID:      announced.BlockID,
		EndTime:      announced.EndTime,
	}, undoID, announceID)
	if err != nil {
		return err
	}
	activity.ObjectATURI = announced.RecordURI
	if err := r.groupDeliveries.EnqueueGroupAnnounce(ctx, tx, community.DID, community.ActorID,
		"", activity, inboxes); err != nil {
		return fmt.Errorf("hostedcommunities: enqueue Undo{Block} of %s in Group %s: %w",
			announced.SubjectDID, community.DID, err)
	}
	return nil
}

// listedRecord is one com.atproto.repo.listRecords#record.
type listedRecord struct {
	URI   string         `json:"uri"`
	CID   string         `json:"cid"`
	Value map[string]any `json:"value"`
}

// loadBans makes the community repo's ban records, listed from its PDS, the
// community's ban mirror. A community with no PDS resolver configured is
// skipped. A failed listing or write keeps the mirror as it was, is counted
// as a reconcile failure and is queued for RetryFailedBanLoads; an invalid
// listed record is skipped and counted (RecordSkips), and a ban the mirror
// already holds under its URI is kept. It may run beside the firehose's ban
// writes (store.HostedCommunityBans.ReplaceForCommunity).
func (r *Reconciler) loadBans(ctx context.Context, communityDID string) error {
	if r.pds == nil {
		return nil
	}
	err := r.listAndReplaceBans(ctx, communityDID)
	r.banLoadsMu.Lock()
	defer r.banLoadsMu.Unlock()
	if err != nil {
		reconcileFailures.Add(1)
		r.failedBanLoads[communityDID] = true
		return fmt.Errorf("load ban records: %w", err)
	}
	delete(r.failedBanLoads, communityDID)
	return nil
}

func (r *Reconciler) listAndReplaceBans(ctx context.Context, communityDID string) error {
	bans, keep, listedSince, err := r.listBans(ctx, communityDID)
	if err != nil {
		return err
	}
	return r.bans.ReplaceForCommunity(ctx, communityDID, bans, keep, listedSince)
}

// RetryFailedBanLoads loads again the ban mirror of every community whose
// last load failed (Run calls it on every tick). Each failure is logged; the
// joined failures are returned.
func (r *Reconciler) RetryFailedBanLoads(ctx context.Context) error {
	r.banLoadsMu.Lock()
	dids := make([]string, 0, len(r.failedBanLoads))
	for did := range r.failedBanLoads {
		dids = append(dids, did)
	}
	r.banLoadsMu.Unlock()
	slices.Sort(dids)
	var failures []error
	for _, did := range dids {
		if err := r.loadBans(ctx, did); err != nil {
			r.logger.Warn("hosted community ban load retry failed", "community_did", did, "error", err)
			failures = append(failures, fmt.Errorf("community %s: %w", did, err))
		}
	}
	return stderrors.Join(failures...)
}

// pdsBase is the absolute http(s) base URL, without a trailing slash, of the
// PDS that hosts did's repo.
func (r *Reconciler) pdsBase(ctx context.Context, did string) (string, error) {
	endpoint, err := r.pds.PDSEndpoint(ctx, did)
	if err != nil {
		return "", fmt.Errorf("resolve PDS of %s: %w", did, err)
	}
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("PDS endpoint of %s: %w", did, err)
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return "", fmt.Errorf("PDS endpoint %q of %s is not an absolute http(s) URL", endpoint, did)
	}
	return strings.TrimRight(endpoint, "/"), nil
}

// listBans pages com.atproto.repo.listRecords of the community repo's ban
// collection to its end, within banListTimeout. keep lists the URIs of
// listed records that did not parse. listedSince is the database clock
// before the first page was read.
func (r *Reconciler) listBans(ctx context.Context, communityDID string) (bans []store.HostedCommunityBan, keep []string, listedSince time.Time, err error) {
	ctx, cancel := context.WithTimeout(ctx, banListTimeout)
	defer cancel()
	base, err := r.pdsBase(ctx, communityDID)
	if err != nil {
		return nil, nil, time.Time{}, err
	}
	listedSince, err = r.bans.ListingClock(ctx)
	if err != nil {
		return nil, nil, time.Time{}, err
	}
	prefix := banRecordURI(communityDID, "")
	cursor := ""
	for page := 0; page < maxListPages; page++ {
		query := url.Values{
			"repo":       {communityDID},
			"collection": {consume.CollectionModerationBan},
			"limit":      {strconv.Itoa(banListPageLimit)},
		}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		var out struct {
			Records []listedRecord `json:"records"`
			Cursor  string         `json:"cursor"`
		}
		if err := r.getXRPC(ctx, base, "com.atproto.repo.listRecords", query, &out); err != nil {
			return nil, nil, time.Time{}, err
		}
		for _, listed := range out.Records {
			rkey, ok := strings.CutPrefix(listed.URI, prefix)
			if !ok || rkey == "" || strings.Contains(rkey, "/") {
				r.skipRecord("listed ban record outside the community's ban collection", communityDID,
					fmt.Errorf("record uri %q", listed.URI))
				continue
			}
			ban, err := parseBanRecord(rkey, listed.Value)
			if err != nil {
				r.skipRecord("invalid listed ban record", communityDID, err)
				keep = append(keep, listed.URI)
				continue
			}
			ban.CommunityDID = communityDID
			ban.RecordURI = listed.URI
			ban.RecordCID = listed.CID
			bans = append(bans, ban)
		}
		if out.Cursor == "" || out.Cursor == cursor {
			return bans, keep, listedSince, nil
		}
		cursor = out.Cursor
	}
	return nil, nil, time.Time{}, fmt.Errorf("listRecords of %s bans did not end within %d pages", communityDID, maxListPages)
}
