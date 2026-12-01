UPDATE runtime_settings SET value=JSON_REMOVE(value,'$.staging_storage_id') WHERE section='uploads' AND JSON_CONTAINS_PATH(value,'one','$.staging_storage_id');

UPDATE mokyu_meta SET schema_version=20261202044500 WHERE id=1;
