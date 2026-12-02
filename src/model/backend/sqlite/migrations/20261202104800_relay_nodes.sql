PRAGMA legacy_alter_table=ON;

CREATE TABLE nodes_new (
    id BLOB NOT NULL PRIMARY KEY CHECK(length(id)=16),
    name TEXT NOT NULL UNIQUE,
    role TEXT NOT NULL CHECK(role IN ('control','relay','data','worker','node','storage')),
    enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0,1)),
    credential_generation INTEGER NOT NULL CHECK(credential_generation>0),
    credential_encrypted BLOB,
    run_state TEXT CHECK(run_state IS NULL OR json_valid(run_state)),
    report TEXT CHECK(report IS NULL OR json_valid(report)),
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    last_seen_at INTEGER,
    reported_at INTEGER
, data_region TEXT, data_url TEXT, node_public_key TEXT, key_generation INTEGER, node_endpoint TEXT, endpoint_generation INTEGER) STRICT, WITHOUT ROWID;
INSERT INTO nodes_new SELECT * FROM nodes;
DROP TABLE nodes;
ALTER TABLE nodes_new RENAME TO nodes;
CREATE INDEX nodes_data_region ON nodes(data_region);
CREATE TRIGGER nodes_directory_update AFTER UPDATE OF node_endpoint,enabled,credential_generation,endpoint_generation ON nodes
WHEN (OLD.node_endpoint IS NOT NULL OR NEW.node_endpoint IS NOT NULL) AND (OLD.node_endpoint IS NOT NEW.node_endpoint OR OLD.enabled<>NEW.enabled OR OLD.credential_generation<>NEW.credential_generation OR OLD.endpoint_generation IS NOT NEW.endpoint_generation)
BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;

CREATE TABLE notification_consumers_new (
    node_id BLOB NOT NULL PRIMARY KEY,
    generation BLOB NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('control','relay','data','worker','node','storage')),
    expires_at INTEGER NOT NULL,
    FOREIGN KEY (node_id) REFERENCES nodes(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;
INSERT INTO notification_consumers_new SELECT * FROM notification_consumers;
DROP TABLE notification_consumers;
ALTER TABLE notification_consumers_new RENAME TO notification_consumers;

CREATE UNIQUE INDEX nodes_active_control ON nodes(role) WHERE role='control';
PRAGMA legacy_alter_table=OFF;
CREATE TRIGGER nodes_directory_delete AFTER DELETE ON nodes WHEN OLD.node_endpoint IS NOT NULL BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;
CREATE TRIGGER node_directory_handoff_insert AFTER INSERT ON node_handoffs WHEN NEW.state='offline_ready' BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;
CREATE TRIGGER node_directory_handoff_update AFTER UPDATE ON node_handoffs WHEN ((OLD.state='offline_ready')<>(NEW.state='offline_ready')) BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;
CREATE TRIGGER node_directory_handoff_delete AFTER DELETE ON node_handoffs WHEN OLD.state='offline_ready' BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;
CREATE TRIGGER node_directory_rotation_insert AFTER INSERT ON node_key_rotations WHEN NEW.phase='fencing' BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;
CREATE TRIGGER node_directory_rotation_update AFTER UPDATE ON node_key_rotations WHEN ((OLD.phase='fencing')<>(NEW.phase='fencing')) BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;
CREATE TRIGGER node_directory_rotation_delete AFTER DELETE ON node_key_rotations WHEN OLD.phase='fencing' BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;

UPDATE mokyu_meta SET schema_version=20261202104800 WHERE id=1;
