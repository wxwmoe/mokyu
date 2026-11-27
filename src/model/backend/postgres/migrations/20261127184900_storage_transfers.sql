ALTER TABLE transfer_members ADD COLUMN decoded_offset BIGINT NOT NULL DEFAULT 0;

UPDATE transfer_members AS m SET decoded_offset=offsets.base FROM (SELECT unit_id,source_chunk,COALESCE(SUM(length) OVER (PARTITION BY unit_id ORDER BY source_offset ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),0) AS base FROM transfer_members) AS offsets WHERE offsets.unit_id=m.unit_id AND offsets.source_chunk=m.source_chunk;

ALTER TABLE transfer_sources ADD COLUMN batch_no BIGINT NOT NULL DEFAULT 0, DROP CONSTRAINT transfer_sources_pkey;
ALTER TABLE transfer_sources ADD PRIMARY KEY (task_id,source_type,source_id,batch_no);

-- An older run may have recorded additional members after copying a pack.
-- Route those runs through cancellation before they can publish a stale candidate.
UPDATE transfer_runs SET phase='cancel'
WHERE phase IN ('scan','plan','verify','publish') AND EXISTS (
    SELECT 1 FROM transfer_sources u
    WHERE u.task_id=transfer_runs.task_id AND u.source_type='pack' AND u.state='ready'
      AND u.input IS NOT NULL AND (SELECT count(*) FROM transfer_members m WHERE m.unit_id=u.id)
          > jsonb_array_length(u.input->'members')
);

DROP INDEX transfer_sources_work;
CREATE INDEX transfer_sources_work ON transfer_sources(task_id,state,source_type,source_id,batch_no) WHERE state<>'ready';

UPDATE mokyu_meta SET schema_version=20261127184900 WHERE singleton;
