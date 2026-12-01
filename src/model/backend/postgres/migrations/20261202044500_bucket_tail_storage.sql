UPDATE runtime_settings SET value=value-'staging_storage_id' WHERE section='uploads' AND value ? 'staging_storage_id';

UPDATE mokyu_meta SET schema_version=20261202044500 WHERE singleton;
