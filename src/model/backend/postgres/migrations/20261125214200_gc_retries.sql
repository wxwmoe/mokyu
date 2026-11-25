ALTER TABLE chunk_encodings ADD COLUMN gc_retry_at TIMESTAMPTZ;
ALTER TABLE packs ADD COLUMN gc_retry_at TIMESTAMPTZ;
ALTER TABLE raw_sources ADD COLUMN gc_retry_at TIMESTAMPTZ;
ALTER TABLE staging_objects ADD COLUMN gc_retry_at TIMESTAMPTZ;
ALTER TABLE storages ADD COLUMN gc_next_kind SMALLINT NOT NULL DEFAULT 0;

UPDATE mokyu_meta SET schema_version=20261125214200 WHERE singleton;
