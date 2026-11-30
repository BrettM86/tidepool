-- +goose Up
-- The nodeinfo software.version an instance reported on its last successful
-- discovery. The listing lister reads it only to tell Lemmy 1.0 (the v4 API)
-- from Lemmy 0.19, which both report software name "lemmy". NULL means never
-- recorded (a pre-082 row, or one created by a failed discovery or by
-- RecordHostGone alone); '' means the last successful discovery reported no
-- usable version. A failed discovery keeps a recorded version, as it keeps
-- software_name. Pre-082 rows are not rediscovered early: they pick a version
-- up on their next refresh within the nodeinfo RefreshInterval.
ALTER TABLE instances ADD COLUMN software_version TEXT NULL;

-- +goose Down
ALTER TABLE instances DROP COLUMN IF EXISTS software_version;
