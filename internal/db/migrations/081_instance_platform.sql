-- +goose Up
-- The origin platform label shown on bridged content (federatedFrom.platform
-- and originSoftware), stored apart from software_name, which the ingest and
-- votes gates read raw (PyLova reports "piefed" and is labelled "pylova").
-- NULL means never recorded (a pre-081 row whose software name is "piefed"
-- or NULL, the latter covering hosts whose discovery never succeeded and rows
-- RecordHostGone created alone), rediscovered on its next nodeinfo Cache
-- lookup; ''
-- means no label has ever been recorded and the last discovery failed (no
-- label is shown); any other value is the label. A failed discovery keeps a
-- recorded label, as it keeps software_name.
ALTER TABLE instances ADD COLUMN platform TEXT NULL;

-- Every pre-081 software name other than "piefed" is its own label, so those
-- rows keep showing one even when their next discovery fails. A "piefed" row
-- may be PyLova and stays NULL until rediscovered, and so does a row with no
-- software name. After deploy every such row is rediscovered on its next
-- lookup: one discovery, up to the 5s deadline, on the inbox, vote-origin or
-- listing path that asks, including every unreachable host.
UPDATE instances SET platform = software_name
WHERE platform IS NULL AND software_name IS NOT NULL AND software_name <> 'piefed';

-- +goose Down
ALTER TABLE instances DROP COLUMN IF EXISTS platform;
