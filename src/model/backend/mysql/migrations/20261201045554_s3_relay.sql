ALTER TABLE storage_profiles ADD COLUMN relay_region VARCHAR(128);

UPDATE mokyu_meta SET schema_version=20261201045554 WHERE id=1;
