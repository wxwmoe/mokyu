UPDATE runtime_settings SET value=json_remove(value,'$.staging_storage_id') WHERE section='uploads' AND json_type(value,'$.staging_storage_id') IS NOT NULL;

UPDATE mokyu_meta SET schema_version=20261202044500 WHERE id=1;
