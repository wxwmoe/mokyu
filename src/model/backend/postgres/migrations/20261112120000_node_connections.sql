ALTER TABLE nodes ADD COLUMN data_region TEXT;
ALTER TABLE nodes ADD COLUMN data_url TEXT;
CREATE INDEX nodes_data_region ON nodes(data_region);

ALTER TABLE nodes ADD COLUMN node_public_key VARCHAR(43);
ALTER TABLE nodes ADD COLUMN key_generation BIGINT;
ALTER TABLE nodes ADD COLUMN node_endpoint TEXT;
ALTER TABLE nodes ADD COLUMN endpoint_generation BIGINT;
ALTER TABLE mokyu_meta ADD COLUMN node_directory_revision BIGINT NOT NULL DEFAULT 1;

CREATE TABLE node_key_rotations (
    node_id UUID NOT NULL PRIMARY KEY,
    operation_id UUID NOT NULL UNIQUE,
    expected_generation BIGINT NOT NULL,
    phase TEXT NOT NULL CHECK (phase IN ('requested','prepared','fencing','committed')),
    previous_key VARCHAR(43) NOT NULL,
    public_key VARCHAR(43),
    retire_after BIGINT,
    FOREIGN KEY (node_id) REFERENCES nodes(id) ON DELETE CASCADE
);

CREATE FUNCTION bump_node_directory() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE singleton;
    RETURN NEW;
END;
$$;
CREATE TRIGGER nodes_directory_update AFTER UPDATE OF node_endpoint,enabled,credential_generation ON nodes
FOR EACH ROW WHEN (OLD.role='control' AND (OLD.node_endpoint IS DISTINCT FROM NEW.node_endpoint OR OLD.enabled<>NEW.enabled OR OLD.credential_generation<>NEW.credential_generation))
EXECUTE FUNCTION bump_node_directory();

UPDATE mokyu_meta SET schema_version=20261112120000 WHERE singleton;
