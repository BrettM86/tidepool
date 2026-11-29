-- +goose Up
-- The at-URI of the native object a Create/Update carries. handleActivity reads
-- it to stop serving an activity whose object was deleted or taken down; neither
-- activity_id (a hash) nor parent_at_uri (the causal parent) names the object.
ALTER TABLE outbound_activities ADD COLUMN object_at_uri TEXT NOT NULL DEFAULT '';

UPDATE outbound_activities a
   SET object_at_uri = o.at_uri
  FROM outbound_objects o
 WHERE a.kind IN ('Create', 'Update')
   AND a.object_at_uri = ''
   AND a.payload->'object'->>'id' = o.ap_object_id;

-- +goose StatementBegin
DO $$
DECLARE
    unlinked bigint;
BEGIN
    SELECT count(*) INTO unlinked
      FROM outbound_activities
     WHERE kind IN ('Create', 'Update') AND object_at_uri = '';
    RAISE WARNING 'outbound_activities: % Create/Update rows left without object_at_uri', unlinked;
END
$$;
-- +goose StatementEnd

-- +goose Down
ALTER TABLE outbound_activities DROP COLUMN IF EXISTS object_at_uri;
