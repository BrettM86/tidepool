-- +goose Up
-- Remote Flags filed as reports in the Coves report queue (docs/PROTOCOL.md "Remote reports in hosted Groups"): one row
-- per subject and reporter. The row is claimed (filed_at NULL) before the
-- report is sent and marked filed once Coves accepted it, so a reporter's
-- repeat Flag of a subject is not filed again. A claimed row whose request
-- got no answer may or may not be filed; the next Flag sends it again.
CREATE TABLE remote_report_filings (
    subject_uri    TEXT NOT NULL,
    reporter_ap_id TEXT NOT NULL,
    reporter_did   TEXT NOT NULL,
    activity_id    TEXT NOT NULL,
    claimed_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    filed_at       TIMESTAMPTZ,
    PRIMARY KEY (subject_uri, reporter_ap_id)
);

-- +goose Down
DROP TABLE IF EXISTS remote_report_filings;
