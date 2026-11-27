ALTER TABLE transfer_members ADD COLUMN decoded_offset BIGINT NOT NULL DEFAULT 0;

UPDATE transfer_members AS m SET decoded_offset=offsets.base FROM (SELECT unit_id,source_chunk,COALESCE(SUM(length) OVER (PARTITION BY unit_id ORDER BY source_offset ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),0) AS base FROM transfer_members) AS offsets WHERE offsets.unit_id=m.unit_id AND offsets.source_chunk=m.source_chunk;

PRAGMA legacy_alter_table=ON;

CREATE TABLE transfer_sources_next (
    id INTEGER PRIMARY KEY,
    task_id BLOB NOT NULL REFERENCES transfer_runs(task_id) ON DELETE CASCADE,
    source_type TEXT NOT NULL CHECK (source_type IN ('raw','chunk','pack')),
    source_id INTEGER NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0 CHECK (generation>=0),
    snapshot TEXT,
    input TEXT,
    output TEXT,
    candidate INTEGER REFERENCES streams(id),
    state TEXT NOT NULL DEFAULT 'selected'
        CHECK (state IN ('selected','scanning','copying','verifying','ready')),
    scanned_bytes BIGINT NOT NULL DEFAULT 0 CHECK (scanned_bytes>=0),
    written_bytes BIGINT NOT NULL DEFAULT 0 CHECK (written_bytes>=0),
    checksum TEXT,
    upload_id TEXT,
    source_encoding INTEGER REFERENCES chunk_encodings(encoding_id),
    source_pack INTEGER REFERENCES packs(id),
    source_raw INTEGER REFERENCES raw_sources(id),
    batch_no BIGINT NOT NULL DEFAULT 0,
    UNIQUE (task_id,source_type,source_id,batch_no)
);

INSERT INTO transfer_sources_next(id,task_id,source_type,source_id,generation,snapshot,input,output,candidate,state,scanned_bytes,written_bytes,checksum,upload_id,source_encoding,source_pack,source_raw) SELECT id,task_id,source_type,source_id,generation,snapshot,input,output,candidate,state,scanned_bytes,written_bytes,checksum,upload_id,source_encoding,source_pack,source_raw FROM transfer_sources;
DROP TABLE transfer_sources;
ALTER TABLE transfer_sources_next RENAME TO transfer_sources;
CREATE INDEX transfer_sources_candidate ON transfer_sources(candidate);
CREATE INDEX transfer_sources_encoding ON transfer_sources(source_encoding);
CREATE INDEX transfer_sources_pack ON transfer_sources(source_pack);
CREATE INDEX transfer_sources_protection ON transfer_sources(source_type,source_id,task_id);
CREATE INDEX transfer_sources_raw ON transfer_sources(source_raw);
CREATE INDEX transfer_sources_work ON transfer_sources(task_id,state,source_type,source_id,batch_no) WHERE state<>'ready';

PRAGMA legacy_alter_table=OFF;

-- An older run may have recorded additional members after copying a pack.
-- Route those runs through cancellation before they can publish a stale candidate.
UPDATE transfer_runs SET phase='cancel'
WHERE phase IN ('scan','plan','verify','publish') AND EXISTS (
    SELECT 1 FROM transfer_sources u
    WHERE u.task_id=transfer_runs.task_id AND u.source_type='pack' AND u.state='ready'
      AND u.input IS NOT NULL AND (SELECT count(*) FROM transfer_members m WHERE m.unit_id=u.id)
          > json_array_length(u.input,'$.members')
);

UPDATE mokyu_meta SET schema_version=20261127184900 WHERE id=1;
