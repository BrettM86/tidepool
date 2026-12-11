package votes

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"strings"

	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// A hosted Group's native subjects have no ap_objects row: peers know a
// native post by the object id the translator serves it under,
// <origin>/ap/object/<did>/<collection>/<rkey>, and its at-uri and CID live
// on the Group's group_announce_states row. A vote delivered directly to the
// Coves inbox names such a subject and the hosted Group (docs/PROTOCOL.md "Direct deliveries to hosted Groups").

// announcedStateSQL is the SQL test for a group_announce_states row (alias g)
// that peers were sent: announced, and neither a create withheld while the
// Group did not federate nor a reply held while its root post is removed
// (fanout's announcedSubject).
const announcedStateSQL = `g.state = 'announced' AND g.unsent_transition IS DISTINCT FROM '` + store.UnsentCreateWithheld +
	`' AND g.unsent_transition IS DISTINCT FROM '` + store.UnsentReplyHeld + `'`

// hostedSubject resolves subject to the mapping of a subject of the hosted
// Group whose actor id is groupActorID: its canonical vote id (APID), at-uri
// and record CID. subject is a subject's object id on the Group's own origin
// (a native subject's id, or the at-uri form of a remote author's post or
// comment), or a remote author's post or comment's own AP id, mapped in
// ap_objects (not deleted, when announcedOnly). announcedOnly requires the subject to be announced in
// that Group; without it any state row of the Group binds (a retraction of a
// vote on a since-deleted post). It returns nil when groupActorID is not a
// hosted Group or the subject is not one of its subjects.
func (a *Aggregator) hostedSubject(ctx context.Context, subject, groupActorID string, announcedOnly bool) (*store.APObjectMapping, error) {
	origin, _, ok := strings.Cut(groupActorID, "/ap/actor/")
	if !ok || origin == "" {
		return nil, nil
	}
	// canonical is the subject's one vote id: its ap_objects ap_id when it
	// has a row (a remote author's Page or Note id; a native subject's own
	// object id), else the object id on the Group's origin. Votes by either
	// id key on it, so a subject has one aggregate row.
	subjectURI, canonical := "", subject
	var objectMapping *store.APObjectMapping
	var err error
	if rest, ok := strings.CutPrefix(subject, origin+"/ap/object/"); ok && rest != "" {
		subjectURI = "at://" + rest
		objectMapping, err = a.objects.GetByATURI(ctx, subjectURI)
	} else {
		objectMapping, err = a.objects.GetByAPID(ctx, subject)
		if errors.IsNotFound(err) {
			return nil, nil
		}
	}
	switch {
	case errors.IsNotFound(err):
	case err != nil:
		return nil, fmt.Errorf("votes: resolve subject %s: %w", subject, err)
	case announcedOnly && objectMapping.IsDeleted():
		return nil, nil
	default:
		subjectURI, canonical = objectMapping.ATURI, objectMapping.APID
	}
	query := `
		SELECT g.subject_uri, g.record_cid
		FROM ap_actors a
		JOIN group_announce_states g ON g.group_did = a.did
		WHERE a.actor_id = $1 AND a.kind = 'group' AND g.subject_uri = $2`
	if announcedOnly {
		query += ` AND ` + announcedStateSQL
	}
	mapping := &store.APObjectMapping{APID: canonical}
	err = a.db.QueryRowContext(ctx, query, groupActorID, subjectURI).Scan(&mapping.ATURI, &mapping.CID)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("votes: resolve hosted subject %s in %s: %w", subject, groupActorID, err)
	}
	return mapping, nil
}

// hostedGroupSubjectSQL holds for an at-uri expression that is a subject of
// a hosted Group (a group_announce_states row): a native subject, or a
// remote author's post or comment Tidepool wrote into the author's repo.
// Coves polls such a subject's counts from getVoteAggregates; Tidepool never
// stamps or repins it.
func hostedGroupSubjectSQL(atURI string) string {
	return `EXISTS (SELECT 1 FROM group_announce_states g WHERE g.subject_uri = ` + atURI + `)`
}

// isHostedGroupSubject reports whether atURI is a subject of a hosted Group.
func isHostedGroupSubject(ctx context.Context, db *sql.DB, atURI string) (bool, error) {
	var found bool
	if err := db.QueryRowContext(ctx, `SELECT `+hostedGroupSubjectSQL("$1"), atURI).Scan(&found); err != nil {
		return false, fmt.Errorf("votes: hosted Group subject %s: %w", atURI, err)
	}
	return found, nil
}

// hostedRecordSubject resolves a vote row's subject that has no ap_objects
// row to the announced hosted subject its aggregate was keyed to, for a
// feed.vote record's strong ref. found is false when the subject is not an
// announced hosted subject.
func hostedRecordSubject(ctx context.Context, db *sql.DB, subject string) (atURI, cid string, found bool, err error) {
	err = db.QueryRowContext(ctx, `
		SELECT g.subject_uri, g.record_cid
		FROM vote_aggregates va
		JOIN group_announce_states g ON g.subject_uri = va.subject_at_uri
		WHERE va.subject_ap_id = $1 AND `+announcedStateSQL, subject).Scan(&atURI, &cid)
	if stderrors.Is(err, sql.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, fmt.Errorf("votes: resolve hosted vote record subject %s: %w", subject, err)
	}
	return atURI, cid, true, nil
}
