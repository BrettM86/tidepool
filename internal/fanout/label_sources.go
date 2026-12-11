package fanout

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"slices"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"tidepool/internal/consume"
	"tidepool/internal/labels"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// LabelApplier returns the hosted-Group label applier: `!takedown` labels
// are removal sources of hosted Group subjects (docs/PROTOCOL.md "Coves instance takedowns"), beside the
// community removal records (HandleRemovalRecord).
//
//   - On a subject's at-uri the label is its record_label source.
//   - On a bare DID naming a hosted community it sets the community's
//     label_removed (the Group stops federating, with no Delete{Group}) and
//     is the community_label source of every announced, held or removed
//     subject of its Group.
//   - On any other bare DID it is the account_label source of every
//     announced, held or removed subject that DID authored in a hosted Group.
//
// While the label stands the source is added, and once it no longer stands
// (a negation, or a lapse, which labels.ApplyLapsed applies as a negation)
// it is cleared. A subject whose source set empties or fills announces
// through the community removal path: one Delete acted by the service
// Person, or its Undo. A removed Group still announces the Delete of a
// subject its peers may hold, and records its restore for the replay that
// runs once it federates again. Subjects outside hosted Groups and other
// label values are the other appliers' work. With the switch off the
// sources still move and each transition is recorded unsent, for the
// owed-transition retry once the switch is back on, so a takedown or its
// negation consumed meanwhile is not lost. The applier is also a
// labels.Activator: at start every standing label is applied again,
// idempotently, so a label stored while it was not registered (a build
// without it) takes effect on the subjects already announced and on the
// community's label_removed.
//
// Lock order, after the label cursor (and the materializer applier's locks,
// which run first: the repo commit lock for a record label, the DID's
// account lock for a bare-DID label): the labeled key's lock (the DID's
// account lock, store.LockAccountTx, or the at-uri's record label lock,
// store.LockRecordLabelTx), the hosted community rows (DID order), the
// subjects' state rows, the authors' ap_actors rows (shared), the subject
// locks, then delivery rows. It is registered before the bridged takedowns
// applier, which takes the same DID's account lock again (re-entrant) and
// then ap_actors rows. A hosted Group's first announce takes the author's
// account lock and the subject's record label lock before the Group row
// (removedBeforeFirstAnnounceTx), so it and a label of its subject, author
// or community serialize. Every Group it touches has its cached documents
// dropped once the label's transaction commits.
func (s *Service) LabelApplier() labels.Applier {
	return hostedLabelApplier{s: s}
}

type hostedLabelApplier struct{ s *Service }

func (a hostedLabelApplier) ApplyLabel(ctx context.Context, tx *sql.Tx, l labels.Stored) error {
	return a.apply(ctx, tx, l)
}

// Activate brings the removal sources and label_removed up to a standing
// label at start. A source already in a subject's set changes nothing and
// label_removed already set is not written, so a replay is idempotent; it
// only adds, never clears.
func (a hostedLabelApplier) Activate(ctx context.Context, tx *sql.Tx, l labels.Stored) error {
	return a.apply(ctx, tx, l)
}

func (a hostedLabelApplier) apply(ctx context.Context, tx *sql.Tx, l labels.Stored) error {
	s := a.s
	if l.Val != materialize.LabelTakedown {
		return nil
	}
	if _, err := syntax.ParseDID(l.URI); err == nil {
		// The DID's account lock first: a first announce of a subject by
		// this author, and a hosted community's first write (its mint),
		// take it before the Group row.
		if err := store.LockAccountTx(ctx, tx, l.URI); err != nil {
			return err
		}
		standing, err := labels.StandingTx(ctx, tx, l.URI, l.Val)
		if err != nil {
			return err
		}
		hosted, err := s.isHostedCommunityTx(ctx, tx, l.URI)
		if err != nil {
			return err
		}
		if hosted {
			return s.applyCommunityLabelTx(ctx, tx, l.URI, standing)
		}
		return s.applyLabelSourceTx(ctx, tx, store.RemovalSourceAccountLabel, l.URI, standing,
			func() ([]store.GroupSubject, error) {
				return store.RemovableSubjectsTx(ctx, tx, store.RemovableSubjectFilter{AuthorDID: l.URI,
					WithoutSourceKind: store.RemovalSourceAccountLabel, WithoutSourceKey: l.URI})
			})
	}
	if _, err := syntax.ParseATURI(l.URI); err != nil {
		return nil
	}
	// The at-uri's record label lock first: a first announce of the subject
	// takes it before the Group row.
	if err := store.LockRecordLabelTx(ctx, tx, l.URI); err != nil {
		return err
	}
	standing, err := labels.StandingTx(ctx, tx, l.URI, l.Val)
	if err != nil {
		return err
	}
	return s.applyLabelSourceTx(ctx, tx, store.RemovalSourceRecordLabel, l.URI, standing,
		func() ([]store.GroupSubject, error) {
			return store.RemovableSubjectsTx(ctx, tx, store.RemovableSubjectFilter{SubjectURI: l.URI,
				WithoutSourceKind: store.RemovalSourceRecordLabel, WithoutSourceKey: l.URI})
		})
}

// applyLabelSourceTx is applySourceTx in a label's transaction: the moved
// Groups' cached documents are dropped once it commits.
func (s *Service) applyLabelSourceTx(ctx context.Context, tx *sql.Tx, kind, key string, standing bool,
	removable func() ([]store.GroupSubject, error)) error {
	groups, err := s.applySourceTx(ctx, tx, kind, key, standing, removable)
	if err != nil || len(groups) == 0 {
		return err
	}
	return s.invalidateAfterLabelCommit(ctx, groups)
}

// isHostedCommunityTx reports whether did is a hosted community.
func (s *Service) isHostedCommunityTx(ctx context.Context, tx *sql.Tx, did string) (bool, error) {
	var hosted bool
	if err := tx.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM hosted_communities WHERE did = $1)`, did).Scan(&hosted); err != nil {
		return false, fmt.Errorf("read whether %s is a hosted community: %w", did, err)
	}
	return hosted, nil
}

// applyCommunityLabelTx brings groupDID's label_removed and its subjects'
// community_label sources up to the community `!takedown`'s standing, in
// the label's transaction. The sources follow the label alone, whatever
// status_removed or an earlier label_removed holds. Clearing label_removed
// so that the Group federates again replays, in the same transaction, what
// it owes its followers (ReplayOwedTx), such as a restore recorded while it
// was removed.
func (s *Service) applyCommunityLabelTx(ctx context.Context, tx *sql.Tx, groupDID string, standing bool) error {
	federation, err := s.lockGroup(ctx, tx, groupDID)
	if stderrors.Is(err, consume.ErrSkipUnclaimed) {
		// No Group minted: nothing federates and nothing was announced. The
		// mint's first write of the hosted row reads the standing label
		// under the same account lock (hostedcommunities
		// writeProfileWithRoster), and Activate applies it again at start.
		return nil
	}
	if err != nil {
		return err
	}
	changed, err := store.SetLabelRemovedTx(ctx, tx, groupDID, standing)
	if err != nil {
		return err
	}
	if err := s.applyLabelSourceTx(ctx, tx, store.RemovalSourceCommunityLabel, groupDID, standing,
		func() ([]store.GroupSubject, error) {
			return store.RemovableSubjectsTx(ctx, tx, store.RemovableSubjectFilter{GroupDID: groupDID,
				WithoutSourceKind: store.RemovalSourceCommunityLabel, WithoutSourceKey: groupDID})
		}); err != nil {
		return err
	}
	if changed && !standing {
		federation.Community.LabelRemoved = false
		if federation.Federates(s.switchOn) {
			if err := s.ReplayOwedTx(ctx, tx, groupDID); err != nil {
				return err
			}
		}
	}
	if changed {
		return s.invalidateAfterLabelCommit(ctx, []string{groupDID})
	}
	return nil
}

// applySourceTx adds (standing) the source of kind and key to every subject
// removable lists, or clears it from every subject that carries it, in the
// caller's transaction, and announces each resulting transition. removable
// leaves out the subjects that already carry the source: adding it again
// moves nothing, so a label applied again (Activate at each start, a
// redelivery) neither locks nor walks them. It returns
// the Groups whose subjects it moved, for the caller to drop their cached
// documents once tx commits.
//
// The caller holds the lock that serializes this source with a first
// announce: the labeled DID's account lock (account label, account status),
// the at-uri's record label lock (record label), or the Group's row
// (community label). A first announce takes the same lock before its Group
// row, so a subject is either listed here or reads this source when it is
// first announced. The subjects are listed again once the Group rows are
// locked, to read their committed states under those locks.
func (s *Service) applySourceTx(ctx context.Context, tx *sql.Tx, kind, key string, standing bool,
	removable func() ([]store.GroupSubject, error)) ([]string, error) {
	list := removable
	if !standing {
		list = func() ([]store.GroupSubject, error) { return store.RemovalSourceSubjectsTx(ctx, tx, "", kind, key) }
	}
	candidates, err := list()
	if err != nil {
		return nil, err
	}
	groups := map[string]store.FederationState{}
	for _, group := range groupDIDs(candidates) {
		federation, err := s.lockGroup(ctx, tx, group)
		if stderrors.Is(err, consume.ErrSkipUnclaimed) {
			continue
		}
		if err != nil {
			return nil, err
		}
		groups[group] = federation
	}
	if len(groups) == 0 {
		return nil, nil
	}
	// Listed again under the Group locks. The key lock the caller holds keeps
	// any new subject of this key out of a Group not in the first listing,
	// so dropping such a subject drops nothing that could exist.
	subjects, err := list()
	if err != nil {
		return nil, err
	}
	subjects = slices.DeleteFunc(subjects, func(subject store.GroupSubject) bool {
		_, locked := groups[subject.GroupDID]
		return !locked
	})
	if len(subjects) == 0 {
		return nil, nil
	}

	states := make([]*store.AnnounceState, len(subjects))
	for i, subject := range subjects {
		if states[i], err = s.lockRemovalSubjectTx(ctx, tx, subject.GroupDID, subject.SubjectURI); err != nil {
			return nil, err
		}
	}
	authors := []string{}
	uris := make([]string, 0, len(subjects))
	for i, state := range states {
		uris = append(uris, subjects[i].SubjectURI)
		if state != nil {
			authors = append(authors, state.AuthorDID)
		}
	}
	if !standing {
		// A cleared source may restore a subject, which announces the
		// replies held in its thread: their rows are locked before the
		// ap_actors rows, their authors and subjects with the rest.
		for _, state := range states {
			heldAuthors, heldSubjects, err := s.lockHeldThreadTx(ctx, tx, state)
			if err != nil {
				return nil, err
			}
			authors, uris = append(authors, heldAuthors...), append(uris, heldSubjects...)
		}
	}
	if err := lockActorsTx(ctx, tx, authors); err != nil {
		return nil, err
	}
	if err := store.LockTakedownSubjectsTx(ctx, tx, uris...); err != nil {
		return nil, err
	}
	if standing {
		// A removed Group's removal locks each subject's unsent Announce
		// deliveries (removedGroupAnnouncesRemovalTx): every such subject's
		// are locked here first, in one statement in seq order, as a host's
		// Drop and Restore lock a host's rows, so no subject's lock then
		// waits while a higher-seq row is held.
		removedOnly := slices.DeleteFunc(slices.Clone(subjects), func(subject store.GroupSubject) bool {
			return !groups[subject.GroupDID].AnnouncesRemovalsOnly(s.switchOn)
		})
		if err := store.LockGroupSubjectsAnnouncesTx(ctx, tx, removedOnly); err != nil {
			return nil, err
		}
	}

	for i, subject := range subjects {
		source := store.RemovalSource{
			GroupDID: subject.GroupDID, SourceKind: kind, SourceKey: key, SubjectURI: subject.SubjectURI,
		}
		transition, err := writeRemovalSourceTx(ctx, tx, source, standing)
		if err != nil {
			return nil, err
		}
		if states[i] == nil || transition == "" {
			continue
		}
		if err := s.applyRemovalTransitionTx(ctx, tx, groups[subject.GroupDID], states[i], source, transition,
			operationCreate); err != nil {
			return nil, err
		}
	}
	return groupDIDs(subjects), nil
}

// invalidateAfterLabelCommit drops each Group's cached serving state once
// the label's transaction commits.
func (s *Service) invalidateAfterLabelCommit(ctx context.Context, groupDIDs []string) error {
	return labels.AfterCommit(ctx, func(context.Context) {
		for _, group := range groupDIDs {
			s.invalidateGroup(group)
		}
	})
}

// groupDIDs is the distinct Groups of subjects, in DID order.
func groupDIDs(subjects []store.GroupSubject) []string {
	groups := make([]string, 0, len(subjects))
	for _, subject := range subjects {
		groups = append(groups, subject.GroupDID)
	}
	slices.Sort(groups)
	return slices.Compact(groups)
}

// recordStandingLabelSourcesTx records, on tx, the sources standing for
// subjectURI (by authorDID) in groupDID before its first announce: a
// `!takedown` on the subject, its author or the community, and a PDS
// takedown of its author's account. The caller holds the Group's row lock,
// and before it the author's account lock and the subject's record label
// lock (lockFirstAnnounceKeysTx).
func (s *Service) recordStandingLabelSourcesTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI, authorDID string) error {
	for _, label := range []struct{ kind, uri string }{
		{store.RemovalSourceRecordLabel, subjectURI},
		{store.RemovalSourceAccountLabel, authorDID},
		{store.RemovalSourceCommunityLabel, groupDID},
	} {
		if label.uri == "" {
			continue
		}
		standing, err := labels.StandingTx(ctx, tx, label.uri, materialize.LabelTakedown)
		if err != nil {
			return err
		}
		if !standing {
			continue
		}
		if err := store.UpsertRemovalSourceTx(ctx, tx, store.RemovalSource{
			GroupDID: groupDID, SourceKind: label.kind, SourceKey: label.uri, SubjectURI: subjectURI,
		}); err != nil {
			return err
		}
	}
	if authorDID == "" {
		return nil
	}
	takendown, err := store.AccountStatusTakedownTx(ctx, tx, authorDID)
	if err != nil || !takendown {
		return err
	}
	return store.UpsertRemovalSourceTx(ctx, tx, store.RemovalSource{
		GroupDID: groupDID, SourceKind: store.RemovalSourceAccountStatus, SourceKey: authorDID, SubjectURI: subjectURI,
	})
}

// lockFirstAnnounceKeysTx takes, on tx and before the Group's row lock, the
// locks that serialize a possible first announce of subjectURI by authorDID
// with a takedown of either: the author's account lock (an account label's
// transaction and the #account claim hold it) and the subject's record label
// lock (a record label's transaction holds it). See
// removedBeforeFirstAnnounceTx.
func lockFirstAnnounceKeysTx(ctx context.Context, tx *sql.Tx, authorDID, subjectURI string) error {
	if authorDID != "" {
		if err := store.LockAccountTx(ctx, tx, authorDID); err != nil {
			return err
		}
	}
	return store.LockRecordLabelTx(ctx, tx, subjectURI)
}

// AccountStatusTx adds (takendown) or clears the PDS account-status takedown
// source on every announced, held or removed hosted-Group subject of did, in
// tx, announcing each resulting transition as the label sources do. The
// consume dispatcher calls it in its confirmed #account transaction before it
// writes the author's pause, so the lock order is the label applier's, and
// drops the cached documents of the Groups showing did once that commits.
// With the switch off the source still moves and each transition is
// recorded unsent, for the owed-transition retry once the switch is back on.
func (s *Service) AccountStatusTx(ctx context.Context, tx *sql.Tx, did string, takendown bool) error {
	if !takendown {
		// The dispatcher clears did's takedown pause after this returns (its
		// ap_actors row lock comes after the Group rows taken here), so the
		// restores' catch-up Updates and held replies must not read that
		// pause as a ban in force (refuseBanned).
		ctx = context.WithValue(ctx, liftedAccountStatusKey{}, did)
	}
	_, err := s.applySourceTx(ctx, tx, store.RemovalSourceAccountStatus, did, takendown,
		func() ([]store.GroupSubject, error) {
			return store.RemovableSubjectsTx(ctx, tx, store.RemovableSubjectFilter{AuthorDID: did,
				WithoutSourceKind: store.RemovalSourceAccountStatus, WithoutSourceKey: did})
		})
	return err
}

// liftedAccountStatusKey marks a context whose transaction lifts the
// account-status takedown of the DID it holds (AccountStatusTx).
type liftedAccountStatusKey struct{}

// accountStatusLifted reports whether ctx's transaction lifts did's
// account-status takedown.
func accountStatusLifted(ctx context.Context, did string) bool {
	lifted, _ := ctx.Value(liftedAccountStatusKey{}).(string)
	return lifted != "" && lifted == did
}
