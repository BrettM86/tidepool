-- The withhold rule below is copied from covers (internal/blobwithhold/
-- withhold.go) and repo.Manager.SharedRemovalBlobGaps (internal/repo/blob.go);
-- the three change in step.
--
-- Counts the live bridged posts (fediverse post and postv2 records) whose
-- record references a blob CID with no stored bytes under the record's owner,
-- where an active community-removal withhold of another subject names
-- (owner, CID), the post itself has no active community-removal withhold, and
-- no operator or label withhold covers (owner, CID). These are the posts
-- POST /admin/media/backfill-shared-removal-blobs re-fetches; a dry run of
-- that back-fill reports the same number as "affected".
--
-- It reads the record blob reference index (record_blob_refs). Records
-- committed before that index existed are only in it once a back-fill run,
-- dry or not, has rebuilt it, so run the back-fill (a dry run is enough)
-- before trusting this count.
--
-- Read-only. Run with: psql "$DATABASE_URL" -f scripts/count-shared-removal-blob-gaps.sql
SELECT count(DISTINCT (ref.did, ref.path))::integer
FROM record_blob_refs ref
JOIN ap_objects post
  ON post.at_uri = 'at://' || ref.did || '/' || ref.path
 AND post.deleted_at IS NULL
 AND post.origin = 'fediverse'
 AND post.collection IN ('social.coves.community.post', 'social.coves.community.postv2')
WHERE NOT EXISTS (
        SELECT 1 FROM blobs b WHERE b.did = ref.did AND b.cid = ref.cid
      )
  AND EXISTS (
        SELECT 1 FROM blob_withholds removal
        WHERE removal.cid = ref.cid AND removal.owner_did = ref.did
          AND removal.source = 'community-removal' AND removal.lifted_at IS NULL
          AND removal.subject_uri <> post.at_uri
      )
  AND NOT EXISTS (
        SELECT 1 FROM blob_withholds own
        WHERE own.source = 'community-removal' AND own.lifted_at IS NULL
          AND own.subject_uri = post.at_uri
      )
  AND NOT EXISTS (
        SELECT 1 FROM blob_withholds strict
        WHERE strict.cid = ref.cid AND strict.lifted_at IS NULL
          AND (strict.scope = 'every-owner'
               OR (strict.scope IN ('subject', 'owner', 'community') AND strict.owner_did = ref.did
                   AND strict.source <> 'community-removal'))
      )
  AND NOT EXISTS (
        SELECT 1 FROM blob_withholds account
        WHERE account.cid IS NULL AND account.source = 'label' AND account.scope = 'owner'
          AND account.owner_did = ref.did AND account.lifted_at IS NULL
      );
