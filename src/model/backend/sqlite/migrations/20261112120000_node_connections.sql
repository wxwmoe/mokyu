ALTER TABLE nodes ADD COLUMN data_region TEXT;
ALTER TABLE nodes ADD COLUMN data_url TEXT;
CREATE INDEX nodes_data_region ON nodes(data_region);

ALTER TABLE nodes ADD COLUMN node_public_key TEXT;
ALTER TABLE nodes ADD COLUMN key_generation INTEGER;
ALTER TABLE nodes ADD COLUMN node_endpoint TEXT;
ALTER TABLE nodes ADD COLUMN endpoint_generation INTEGER;
ALTER TABLE mokyu_meta ADD COLUMN node_directory_revision INTEGER NOT NULL DEFAULT 1;

CREATE TABLE node_key_rotations (
    node_id BLOB NOT NULL PRIMARY KEY CHECK (length(node_id)=16),
    operation_id BLOB NOT NULL UNIQUE CHECK (length(operation_id)=16),
    expected_generation INTEGER NOT NULL,
    phase TEXT NOT NULL CHECK (phase IN ('requested','prepared','fencing','committed')),
    previous_key TEXT NOT NULL,
    public_key TEXT,
    retire_after INTEGER,
    FOREIGN KEY (node_id) REFERENCES nodes(id) ON DELETE CASCADE
) STRICT;

CREATE TRIGGER nodes_directory_update AFTER UPDATE OF node_endpoint,enabled,credential_generation ON nodes
WHEN OLD.role='control' AND (OLD.node_endpoint IS NOT NEW.node_endpoint OR OLD.enabled<>NEW.enabled OR OLD.credential_generation<>NEW.credential_generation)
BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;

UPDATE mokyu_meta SET schema_version=20261112120000 WHERE id=1;
