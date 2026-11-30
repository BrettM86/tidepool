package ingest

import (
	"context"
	"fmt"
	"strings"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// cascadesToReplies reports whether a Lemmy 1.0 comment removal (or the Delete
// its Undo names) carries withReplies:true. Absent and false both mean the
// target alone (lemmy-1.0 protocol/deletion/delete.rs:42-52).
func cascadesToReplies(del *ap.Object) bool {
	return del.WithReplies != nil && *del.WithReplies
}

// bridgedCommentDescendants lists the live BRIDGED comments under target that
// the announcing community may moderate: what a withReplies removal or its
// Undo applies to besides the target.
//
// The walk follows recorded parent edges (parent_at_uri) level by level, and
// passes THROUGH any comment holding an edge — a soft-deleted one, whose edge
// stays, and a native (bridge-origin) one, whose edge the enqueuer records —
// so neither detaches the replies under it. Mappings written before migration
// 073 have no edge; for those in the target's thread the edge is read off
// their record's reply.parent (legacyCommentChildren). A visited set ends any
// cycle.
//
// What the walk cannot reach it does not remove, and says so in a Warn: a
// legacy comment whose record is gone (an author delete before its edge was
// kept) cuts off everything under it, and a target mapped before migration
// 026 records no thread to search for legacy comments in.
//
// Only live fediverse comments are returned, and only those bound to the
// announcer's community (materialize.CommunityDIDOf), so the cascade never
// reaches content another community owns. Native descendants are not returned:
// their removal is a separate path this cascade does not take.
func (h *Handler) bridgedCommentDescendants(ctx context.Context, target *store.APObjectMapping, announcer *store.Community) ([]*store.APObjectMapping, error) {
	if announcer == nil || announcer.DID == "" {
		return nil, nil
	}
	legacyChildren, err := h.legacyCommentChildren(ctx, target)
	if err != nil {
		return nil, err
	}

	visited := map[string]bool{target.ATURI: true}
	frontier := []string{target.ATURI}
	var descendants []*store.APObjectMapping
	for len(frontier) > 0 {
		children, err := h.objects.ListCommentChildren(ctx, frontier)
		if err != nil {
			return nil, fmt.Errorf("ingest: list replies under %s: %w", target.APID, err)
		}
		for _, parent := range frontier {
			children = append(children, legacyChildren[parent]...)
		}
		var next []string
		for _, child := range children {
			if visited[child.ATURI] {
				continue
			}
			visited[child.ATURI] = true
			next = append(next, child.ATURI)
			if child.IsDeleted() || child.Origin != store.OriginFediverse ||
				child.Collection != materialize.CollectionComment {
				continue
			}
			community, err := materialize.CommunityDIDOf(ctx, h.records, child)
			if err != nil {
				return nil, fmt.Errorf("ingest: resolve community of reply %s: %w", child.APID, err)
			}
			if community == "" || community != announcer.DID {
				h.logger.Info("withReplies cascade skipped a reply bound to another community",
					"ap_id", child.APID, "target", target.APID)
				continue
			}
			descendants = append(descendants, child)
		}
		frontier = next
	}
	return descendants, nil
}

// legacyCommentChildren maps a parent at-uri to the bridged comments in
// target's thread, soft-deleted ones included, that carry no recorded parent
// edge, linked through their record's reply.parent. A legacy comment whose
// parent cannot be read (its record is gone, or names no parent) is an orphan:
// nothing under it can be linked to target, so the orphans are named in one
// Warn. A target with no recorded thread (mapped before migration 026) has
// nothing to search, which is a Warn too.
func (h *Handler) legacyCommentChildren(ctx context.Context, target *store.APObjectMapping) (map[string][]*store.APObjectMapping, error) {
	if target.ThreadRootATURI == "" {
		h.logger.Warn("withReplies cascade cannot search legacy comments: the target records no thread",
			"ap_id", target.APID, "at_uri", target.ATURI)
		return nil, nil
	}
	mappings, err := h.objects.ListThreadCommentsWithoutParent(ctx, target.ThreadRootATURI)
	if err != nil {
		return nil, fmt.Errorf("ingest: list comments without a parent edge under %s: %w", target.APID, err)
	}
	children := map[string][]*store.APObjectMapping{}
	var orphaned []string
	for _, mapping := range mappings {
		if mapping.ATURI == target.ATURI || mapping.Origin != store.OriginFediverse ||
			mapping.Collection != materialize.CollectionComment {
			continue
		}
		record, _, err := h.records.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
		if errors.IsNotFound(err) {
			orphaned = append(orphaned, mapping.ATURI)
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("ingest: read comment %s for its parent: %w", mapping.APID, err)
		}
		parent := materialize.ReplyParentATURI(record)
		if parent == "" {
			orphaned = append(orphaned, mapping.ATURI)
			continue
		}
		children[parent] = append(children[parent], mapping)
	}
	if len(orphaned) > 0 {
		h.logger.Warn("withReplies cascade could not link legacy comments whose parent cannot be read",
			"ap_id", target.APID, "at_uri", target.ATURI, "orphaned", strings.Join(orphaned, ","))
	}
	return children, nil
}
