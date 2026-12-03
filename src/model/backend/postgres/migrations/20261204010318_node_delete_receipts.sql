ALTER TABLE node_object_changes DROP CONSTRAINT node_object_changes_outcome_check;
ALTER TABLE node_object_changes ADD CONSTRAINT node_object_changes_outcome_check CHECK (
    outcome IN ('"applied"', '"no_such_key"', '"precondition_failed"')
    OR (outcome ? 'removed' AND outcome - 'removed' = '{}' AND jsonb_typeof(outcome->'removed') = 'array')
    OR (outcome ? 'deleted_batch' AND outcome - 'deleted_batch' = '{}' AND jsonb_typeof(outcome->'deleted_batch') = 'array')
);

UPDATE mokyu_meta SET schema_version=20261204010318 WHERE singleton;
