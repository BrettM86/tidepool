package ingest

import (
	"cmp"
	"context"
	stderrors "errors"
	"fmt"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/covesreports"
	"tidepool/internal/errors"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// ReportFiler files a remote report in the Coves report queue
// (*covesreports.Client).
type ReportFiler interface {
	File(ctx context.Context, r covesreports.Report) error
}

// reportFilingReserve is the part of the event's lease kept back from the
// filer for recording the outcome.
const reportFilingReserve = 15 * time.Second

// reportBookkeepingTimeout bounds recording a filing Coves accepted, on a
// context detached from the event's.
const reportBookkeepingTimeout = 10 * time.Second

// handleDirectFlag files an admitted Flag as a report by its signer in the
// Coves report queue (docs/PROTOCOL.md "Remote reports in hosted Groups"). The Group must federate and the flagged
// object must be a subject announced in it, with a CID to name. A reporter
// whose Flag of the subject was filed before files nothing again. A
// reporter withholding consent is refused, as is one whose identity is not
// a Person; one with no identity is minted under the follower mint limits
// (ReporterMints), and a mint those limits refuse parks the event.
//
// The (subject, reporter) row is claimed before the report is sent and
// marked filed once Coves accepted it; a filing Coves accepted is never
// sent again, even when marking it fails (logged, the event processed). A
// request that got no answer may have been filed and is sent again by a
// retry: at least once. Coves's 400 is refused report_rejected, a refusal
// no retry changes report_unfileable; its 429s outlasting the filer's
// retries park the event (isThrottled) until its Retry-After; other
// failures are retried.
func (h *Handler) handleDirectFlag(ctx context.Context, activity *ap.Object, signer string, verdict directVerdict) error {
	if h.reports == nil || h.reporterMints == nil {
		return h.refuseDirect(activity, signer, refusalUnsupportedType)
	}
	groupDID, federates, err := h.federatingGroupDID(ctx, verdict)
	if err != nil {
		return err
	}
	if !federates {
		return h.refuseDirect(activity, signer, refusalGroupNotFederating)
	}
	subjectURI, inGroup, err := h.subjectInGroup(ctx, groupDID, refID(activity.Object), true)
	if err != nil {
		return err
	}
	if !inGroup {
		return h.refuseDirect(activity, signer, refusalSubjectNotInGroup)
	}
	var filed bool
	err = h.db.QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM remote_report_filings
		               WHERE subject_uri = $1 AND reporter_ap_id = $2 AND filed_at IS NOT NULL)`,
		subjectURI, signer).Scan(&filed)
	if err != nil {
		return fmt.Errorf("ingest: read report filing of %s by %s: %w", subjectURI, signer, err)
	}
	if filed {
		return skip(activity.ID, "this reporter's report of the subject is already filed")
	}
	state, err := store.NewAnnounceStates(h.db).Get(ctx, groupDID, subjectURI)
	if err != nil {
		return fmt.Errorf("ingest: announce state of %s in %s: %w", subjectURI, groupDID, err)
	}
	if state == nil {
		return h.refuseDirect(activity, signer, refusalSubjectNotInGroup)
	}
	subjectCID := cmp.Or(state.LastAnnouncedCID, state.RecordCID)
	if subjectCID == "" {
		h.logger.Warn("remote flag not filed: the subject has no CID",
			"activity", activity.ID, "group", groupDID, "subject", subjectURI)
		return h.refuseDirect(activity, signer, refusalReportUnfileable)
	}

	reporterDID, refusal, err := h.reporterDID(ctx, signer)
	if err != nil {
		return err
	}
	if refusal != "" {
		return h.refuseDirect(activity, signer, refusal)
	}
	_, err = h.db.ExecContext(ctx, `
		INSERT INTO remote_report_filings (subject_uri, reporter_ap_id, reporter_did, activity_id)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (subject_uri, reporter_ap_id) DO NOTHING`,
		subjectURI, signer, reporterDID, activity.ID)
	if err != nil {
		return fmt.Errorf("ingest: claim report filing %s: %w", activity.ID, err)
	}
	err = h.fileReport(ctx, covesreports.Report{
		ReporterDID: reporterDID,
		SubjectURI:  subjectURI,
		SubjectCID:  subjectCID,
		Reason:      cmp.Or(activity.Content, activity.Summary),
	})
	var refused *covesreports.RefusedError
	switch {
	case stderrors.As(err, &refused) && stderrors.Is(err, covesreports.ErrRejected):
		h.logger.Warn("remote flag refused by Coves",
			"activity", activity.ID, "subject", subjectURI,
			"status", refused.Status, "coves_error", refused.Code, "coves_message", refused.Message)
		return h.refuseDirect(activity, signer, refusalReportRejected)
	case stderrors.Is(err, covesreports.ErrRejected):
		h.logger.Warn("remote flag refused by Coves",
			"activity", activity.ID, "subject", subjectURI, "error", err)
		return h.refuseDirect(activity, signer, refusalReportRejected)
	case stderrors.Is(err, covesreports.ErrUnfileable):
		h.logger.Warn("remote flag cannot be filed",
			"activity", activity.ID, "subject", subjectURI, "error", err)
		return h.refuseDirect(activity, signer, refusalReportUnfileable)
	case err != nil:
		return fmt.Errorf("ingest: file report %s: %w", activity.ID, err)
	}
	bookCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reportBookkeepingTimeout)
	defer cancel()
	_, err = h.db.ExecContext(bookCtx, `
		UPDATE remote_report_filings SET filed_at = CURRENT_TIMESTAMP, reporter_did = $3, activity_id = $4
		WHERE subject_uri = $1 AND reporter_ap_id = $2`,
		subjectURI, signer, reporterDID, activity.ID)
	if err != nil {
		// Coves has the report: sending it again would file it twice.
		h.logger.Error("remote flag filed as a Coves report but its filing was not recorded",
			"activity", activity.ID, "subject", subjectURI, "error", err)
		return skip(activity.ID, "report filed; recording the filing failed")
	}
	h.logger.Info("remote flag filed as a Coves report",
		"activity", activity.ID, "group", groupDID, "subject", subjectURI)
	return nil
}

// fileReport files r within the event's lease less reportFilingReserve, so
// the outcome is recorded before the lease lapses.
func (h *Handler) fileReport(ctx context.Context, r covesreports.Report) error {
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-reportFilingReserve))
		defer cancel()
	}
	return h.reports.File(ctx, r)
}

// reporterDID is the DID a Flag by reporter is filed as: its stored
// identity's, its profile re-read through EnsureActor once stale, or a new
// one minted under the follower mint limits. It answers
// reporter_consent_withheld for a reporter whose stored identity is not
// bridged or whose document opts out, reporter_not_person for an identity
// that is not a Person (an unseen Group is refused before it is minted), and author_not_bridgeable for one the materializer
// cannot bridge otherwise.
func (h *Handler) reporterDID(ctx context.Context, reporter string) (string, directRefusal, error) {
	stored, err := h.actors.GetByAPActorID(ctx, reporter)
	switch {
	case err == nil && stored.ConsentState != store.ConsentStateOK:
		return "", refusalReporterConsentWithheld, nil
	case err == nil && stored.ActorType != store.ActorTypePerson:
		return "", refusalReporterNotPerson, nil
	case err != nil && !errors.IsNotFound(err):
		return "", "", fmt.Errorf("ingest: look up reporter %s: %w", reporter, err)
	}
	host, ok := canonicalActorHost(reporter)
	if !ok {
		return "", refusalAuthorNotBridgeable, nil
	}
	if stored == nil {
		// Refused before any mint: a PLC identity is permanent, and a Group
		// is never a reporter. A document that cannot be read here is left
		// to EnsureActor, which reads it again and answers as before.
		if doc, err := h.fetcher.FetchObjectSameAuthority(ctx, reporter); err == nil && doc.Type == ap.TypeGroup {
			return "", refusalReporterNotPerson, nil
		}
	}
	// A stored identity is not minted again: EnsureActor only refreshes its
	// profile, and only once stale, so a later opt-out is seen.
	admission := followerHostAdmission{s: h.reporterMints, host: host}
	actor, err := h.reporterMints.ensurer.EnsureActor(withFollowerMint(ctx, admission), &ap.Object{ID: reporter})
	switch {
	case stderrors.Is(err, materialize.ErrActorOptedOut):
		return "", refusalReporterConsentWithheld, nil
	case materialize.IsSkip(err):
		return "", refusalAuthorNotBridgeable, nil
	case err != nil:
		return "", "", fmt.Errorf("ingest: ensure reporter %s: %w", reporter, err)
	}
	switch {
	case actor.ConsentState != store.ConsentStateOK:
		return "", refusalReporterConsentWithheld, nil
	case actor.ActorType != store.ActorTypePerson:
		return "", refusalReporterNotPerson, nil
	}
	return actor.DID, "", nil
}
