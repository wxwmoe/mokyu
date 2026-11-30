ALTER TABLE storage_profiles ADD COLUMN relay_region TEXT;

UPDATE mokyu_meta SET schema_version=20261201045554 WHERE singleton;
