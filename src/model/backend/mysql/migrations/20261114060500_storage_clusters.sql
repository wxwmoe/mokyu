SET @check_drop = IF(LOCATE('MariaDB',VERSION())>0,' DROP CONSTRAINT ',' DROP CHECK ');
SET @role_check = (SELECT tc.CONSTRAINT_NAME FROM information_schema.TABLE_CONSTRAINTS tc JOIN information_schema.CHECK_CONSTRAINTS cc ON cc.CONSTRAINT_SCHEMA=tc.CONSTRAINT_SCHEMA AND cc.CONSTRAINT_NAME=tc.CONSTRAINT_NAME WHERE tc.TABLE_SCHEMA=DATABASE() AND tc.TABLE_NAME='nodes' AND tc.CONSTRAINT_TYPE='CHECK' AND cc.CHECK_CLAUSE LIKE '%role%' LIMIT 1);
SET @ddl = IF(LOCATE('MariaDB',VERSION())>0,
    'ALTER TABLE nodes MODIFY COLUMN role VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL',
    CONCAT('ALTER TABLE nodes DROP CHECK `',REPLACE(@role_check,'`','``'),'`'));
PREPARE storage_ddl FROM @ddl;
EXECUTE storage_ddl;
DEALLOCATE PREPARE storage_ddl;
ALTER TABLE nodes ADD CONSTRAINT nodes_role CHECK(role IN (_ascii'control',_ascii'data',_ascii'worker',_ascii'node',_ascii'storage'));
SET @role_check = (SELECT tc.CONSTRAINT_NAME FROM information_schema.TABLE_CONSTRAINTS tc JOIN information_schema.CHECK_CONSTRAINTS cc ON cc.CONSTRAINT_SCHEMA=tc.CONSTRAINT_SCHEMA AND cc.CONSTRAINT_NAME=tc.CONSTRAINT_NAME WHERE tc.TABLE_SCHEMA=DATABASE() AND tc.TABLE_NAME='notification_consumers' AND tc.CONSTRAINT_TYPE='CHECK' AND cc.CHECK_CLAUSE LIKE '%role%' LIMIT 1);
SET @ddl = IF(LOCATE('MariaDB',VERSION())>0,
    'ALTER TABLE notification_consumers MODIFY COLUMN role VARCHAR(8) NOT NULL',
    CONCAT('ALTER TABLE notification_consumers DROP CHECK `',REPLACE(@role_check,'`','``'),'`'));
PREPARE storage_ddl FROM @ddl;
EXECUTE storage_ddl;
DEALLOCATE PREPARE storage_ddl;
ALTER TABLE notification_consumers ADD CONSTRAINT notification_consumers_role CHECK(role IN ('control','data','worker','node','storage'));

CREATE TABLE storage_cluster_lock (id integer PRIMARY KEY, CONSTRAINT storage_cluster_lock_singleton CHECK(id=1));
INSERT INTO storage_cluster_lock VALUES(1);
CREATE TABLE storage_clusters (
    id binary(16) PRIMARY KEY,
    name varchar(128) COLLATE utf8mb4_bin NOT NULL UNIQUE,
    revision bigint NOT NULL,
    policy json NOT NULL,
    manifest json NOT NULL,
    allocation_group BINARY(16),
    CONSTRAINT storage_clusters_revision CHECK(revision>0)
) ENGINE=InnoDB;
CREATE TABLE storage_cluster_history (
    cluster_id binary(16) NOT NULL,
    revision bigint NOT NULL,
    manifest json NOT NULL,
    digest char(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY(cluster_id,revision),
    FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id),
    CONSTRAINT storage_cluster_history_revision CHECK(revision>0)
) ENGINE=InnoDB;
CREATE TABLE storage_devices (
    media_id binary(16) PRIMARY KEY,
    node_id binary(16) NOT NULL UNIQUE,
    cluster_id binary(16),
    observed_at bigint NOT NULL,
    announcement json NOT NULL,
    FOREIGN KEY(node_id) REFERENCES nodes(id),
    FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id)
) ENGINE=InnoDB;
ALTER TABLE storages ADD COLUMN cluster_id binary(16), ADD CONSTRAINT storages_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id);
SET @ddl = CONCAT('ALTER TABLE storages',@check_drop,'storages_type,',@check_drop,'storages_connection');
PREPARE storage_ddl FROM @ddl;
EXECUTE storage_ddl;
DEALLOCATE PREPARE storage_ddl;
ALTER TABLE storages ADD CONSTRAINT storages_type CHECK(type IN ('local','s3','mokyu'));
ALTER TABLE storages ADD CONSTRAINT storages_connection CHECK(
    (type='local' AND cluster_id IS NULL AND path IS NOT NULL AND endpoint_url IS NULL AND remote_bucket_name IS NULL AND region IS NULL AND access_key_encrypted IS NULL AND secret_key_encrypted IS NULL)
    OR (type='s3' AND cluster_id IS NULL AND path IS NULL AND endpoint_url IS NOT NULL AND remote_bucket_name IS NOT NULL AND region IS NOT NULL AND access_key_encrypted IS NOT NULL AND secret_key_encrypted IS NOT NULL)
    OR (type='mokyu' AND cluster_id IS NOT NULL AND path IS NULL AND endpoint_url IS NULL AND remote_bucket_name IS NULL AND region IS NULL AND access_key_encrypted IS NULL AND secret_key_encrypted IS NULL AND prefix='')
);

CREATE TABLE storage_payloads (
    operation BINARY(16) NOT NULL PRIMARY KEY,
    namespace_id BINARY(16) NOT NULL,
    payload_id BINARY(16) NOT NULL,
    revision BIGINT NOT NULL,
    cluster_id BINARY(16) NOT NULL,
    intent JSON NOT NULL,
    state VARCHAR(16) NOT NULL DEFAULT 'prepared',
    write_until BIGINT NOT NULL DEFAULT 0,
    protected_until BIGINT NOT NULL DEFAULT 0,
    collect_after BIGINT NOT NULL DEFAULT 0 CHECK(collect_after>=0),
    collect_cursor BINARY(16),
    collect_token BINARY(16),
    CONSTRAINT storage_payload_revision CHECK (revision>0),
    CONSTRAINT storage_payload_state CHECK (state IN ('prepared','published','retired')),
    CONSTRAINT storage_payload_protection CHECK (protected_until>=0),
    CONSTRAINT storage_payload_cluster FOREIGN KEY (cluster_id) REFERENCES storage_clusters(id),
    CONSTRAINT storage_payload_identity UNIQUE(namespace_id,payload_id,revision)
);

CREATE TABLE storage_fragments (
    id BINARY(16) NOT NULL PRIMARY KEY,
    operation BINARY(16) NOT NULL,
    media_id BINARY(16) NOT NULL,
    sequence BIGINT NOT NULL,
    copy_index INTEGER NOT NULL,
    shard_index INTEGER NOT NULL,
    header BLOB NOT NULL,
    file_bytes BIGINT NOT NULL,
    required BOOLEAN NOT NULL,
    root BLOB,
    commitment BLOB,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    CONSTRAINT storage_fragment_operation FOREIGN KEY (operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_fragment_slot UNIQUE(operation,sequence,copy_index,shard_index),
    CONSTRAINT storage_fragment_sequence CHECK (sequence BETWEEN 0 AND 4294967295),
    CONSTRAINT storage_fragment_copy CHECK (copy_index BETWEEN 0 AND 255),
    CONSTRAINT storage_fragment_shard CHECK (shard_index BETWEEN 0 AND 255),
    CONSTRAINT storage_fragment_header CHECK (octet_length(header)=320),
    CONSTRAINT storage_fragment_size CHECK (file_bytes>=432),
    CONSTRAINT storage_fragment_receipt CHECK ((root IS NULL AND commitment IS NULL) OR (root IS NOT NULL AND commitment IS NOT NULL AND octet_length(root)=32 AND octet_length(commitment)=32))
);

CREATE INDEX storage_fragment_media ON storage_fragments(media_id,operation);
CREATE INDEX storage_fragment_reclaim ON storage_fragments(operation,deleted,id);

CREATE TABLE storage_recovery_catalogs (
    id BINARY(16) NOT NULL PRIMARY KEY,
    namespace_id BINARY(16) NOT NULL,
    anchor JSON NOT NULL,
    publication JSON,
    indexed_revision BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE storage_recovery_cursors (
    catalog BINARY(16) NOT NULL,
    media BINARY(16) NOT NULL,
    scope VARCHAR(16) NOT NULL,
    revision BIGINT NOT NULL,
    cursor_value JSON NOT NULL,
    batch_hash BINARY(32) NOT NULL,
    CONSTRAINT storage_recovery_cursor_id PRIMARY KEY(catalog,media,scope),
    CONSTRAINT storage_recovery_cursor_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE,
    CONSTRAINT storage_recovery_cursor_revision CHECK(revision>0),
    CONSTRAINT storage_recovery_cursor_hash CHECK(octet_length(batch_hash)=32)
);

CREATE TABLE storage_recovery_entries (
    catalog BINARY(16) NOT NULL,
    category SMALLINT NOT NULL,
    owner_id BINARY(16) NOT NULL,
    id BINARY(16) NOT NULL,
    position BIGINT NOT NULL,
    content_hash BINARY(32) NOT NULL,
    encoded_bytes INTEGER NOT NULL,
    content JSON NOT NULL,
    CONSTRAINT storage_recovery_entry_id PRIMARY KEY(catalog,category,id,position),
    CONSTRAINT storage_recovery_entry_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE,
    CONSTRAINT storage_recovery_entry_category CHECK(category BETWEEN 0 AND 6),
    CONSTRAINT storage_recovery_entry_position CHECK(position>=0),
    CONSTRAINT storage_recovery_entry_hash CHECK(octet_length(content_hash)=32),
    CONSTRAINT storage_recovery_entry_size CHECK(encoded_bytes BETWEEN 1 AND 8388608)
);

CREATE INDEX storage_recovery_entry_owner ON storage_recovery_entries(catalog,category,owner_id,id,position);

CREATE TABLE storage_objects (
    namespace_id BINARY(16) NOT NULL,
    payload_id BINARY(16) NOT NULL,
    path_hash BINARY(32) NOT NULL,
    path VARBINARY(1024) NOT NULL,
    revision BIGINT NOT NULL DEFAULT 0,
    head BINARY(16),
    pending BINARY(16),
    modified BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY(namespace_id,payload_id),
    CONSTRAINT storage_object_path UNIQUE(namespace_id,path_hash),
    CONSTRAINT storage_object_revision CHECK(revision>=0),
    CONSTRAINT storage_object_head FOREIGN KEY(head) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_object_pending FOREIGN KEY(pending) REFERENCES storage_payloads(operation)
);

CREATE TABLE storage_object_writes (
    operation BINARY(16) NOT NULL PRIMARY KEY,
    owner BINARY(16) NOT NULL,
    `condition` JSON NOT NULL,
    previous BINARY(16),
    CONSTRAINT storage_object_write FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_object_previous FOREIGN KEY(previous) REFERENCES storage_payloads(operation)
);

SET @ddl = IF(LOCATE('MariaDB',VERSION())>0,
    'SET @medium_column=(SELECT COUNT(*) FROM information_schema.CHECK_CONSTRAINTS WHERE CONSTRAINT_SCHEMA=DATABASE() AND TABLE_NAME=''raw_sources'' AND LEVEL=''Column'' AND CHECK_CLAUSE LIKE ''%shared_s3%'')',
    'SET @medium_column=0');
PREPARE storage_ddl FROM @ddl;
EXECUTE storage_ddl;
DEALLOCATE PREPARE storage_ddl;
SET @ddl = IF(@medium_column>0,
    'ALTER TABLE raw_sources MODIFY COLUMN medium varchar(10) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''local''', 'SELECT 1');
PREPARE storage_ddl FROM @ddl;
EXECUTE storage_ddl;
DEALLOCATE PREPARE storage_ddl;
SET @medium_check = (SELECT tc.CONSTRAINT_NAME FROM information_schema.TABLE_CONSTRAINTS tc JOIN information_schema.CHECK_CONSTRAINTS cc ON cc.CONSTRAINT_SCHEMA=tc.CONSTRAINT_SCHEMA AND cc.CONSTRAINT_NAME=tc.CONSTRAINT_NAME WHERE tc.TABLE_SCHEMA=DATABASE() AND tc.TABLE_NAME='raw_sources' AND tc.CONSTRAINT_TYPE='CHECK' AND cc.CHECK_CLAUSE LIKE '%shared_s3%' LIMIT 1);
SET @ddl = IF(@medium_check IS NULL,'SELECT 1',CONCAT('ALTER TABLE raw_sources DROP ',
    IF(LOCATE('MariaDB',VERSION())>0,'CONSTRAINT','CHECK'),' `',REPLACE(@medium_check,'`','``'),'`'));
PREPARE storage_ddl FROM @ddl;
EXECUTE storage_ddl;
DEALLOCATE PREPARE storage_ddl;
UPDATE raw_sources SET medium='shared' WHERE medium='shared_s3';
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.TABLE_CONSTRAINTS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='raw_sources' AND CONSTRAINT_NAME='raw_sources_medium'),'SELECT 1',
    'ALTER TABLE raw_sources ADD CONSTRAINT raw_sources_medium CHECK(medium IN (''local'',''memory'',''shared''))');
PREPARE storage_ddl FROM @ddl;
EXECUTE storage_ddl;
DEALLOCATE PREPARE storage_ddl;

CREATE INDEX storage_objects_listing ON storage_objects(namespace_id,path);

CREATE TABLE storage_reservations (
    operation BINARY(16) NOT NULL,
    media_id BINARY(16) NOT NULL,
    cluster_id BINARY(16) NOT NULL,
    bytes BIGINT NOT NULL CHECK(bytes>0),
    accounting_boot BINARY(16),
    accounting_revision BIGINT NOT NULL DEFAULT 0 CHECK(accounting_revision>=0),
    complete BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY(operation,media_id),
    CONSTRAINT storage_reservation_payload FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_reservation_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id)
);

CREATE INDEX storage_reservation_totals ON storage_reservations(cluster_id,media_id);
CREATE INDEX storage_reservation_settlement ON storage_reservations(media_id,complete,accounting_boot,accounting_revision);

CREATE TABLE storage_journal_sources (
    operation BINARY(16) NOT NULL PRIMARY KEY,
    namespace_id BINARY(16) NOT NULL,
    path VARCHAR(1024) COLLATE utf8mb4_bin NOT NULL,
    revision BIGINT NOT NULL DEFAULT 1 CHECK(revision>0),
    allocated_revision BIGINT NOT NULL DEFAULT 0 CHECK(allocated_revision>=0),
    cursor_id BINARY(16) NOT NULL,
    file_id BINARY(16),
    published_revision BIGINT NOT NULL DEFAULT 0 CHECK(published_revision>=0),
    CONSTRAINT storage_journal_source_payload FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_journal_source_file FOREIGN KEY(file_id) REFERENCES journal_files(id) ON DELETE SET NULL
);

CREATE INDEX storage_journal_pending ON storage_journal_sources(namespace_id,allocated_revision,revision,operation);

CREATE TABLE storage_journal_publications (
    id BINARY(16) NOT NULL PRIMARY KEY,
    namespace_id BINARY(16) NOT NULL,
    cluster_id BINARY(16) NOT NULL,
    revision BIGINT NOT NULL CHECK(revision>0),
    manifest_revision BIGINT NOT NULL CHECK(manifest_revision>0),
    proof JSON NOT NULL,
    settled BOOLEAN NOT NULL DEFAULT FALSE,
    CONSTRAINT storage_journal_publication_revision UNIQUE(namespace_id,revision)
);

CREATE TABLE storage_journal_receipts (
    namespace_id BINARY(16) NOT NULL,
    media_id BINARY(16) NOT NULL,
    revision BIGINT NOT NULL CHECK(revision>=0),
    PRIMARY KEY(namespace_id,media_id)
);

ALTER TABLE journal_snapshots ADD COLUMN checkpoint_body LONGBLOB;
ALTER TABLE journal_snapshots ADD COLUMN checkpoint_size BIGINT NOT NULL DEFAULT 0;
UPDATE journal_snapshots SET checkpoint_size=index_size;

CREATE TABLE storage_recovery_files (
    catalog BINARY(16) NOT NULL,
    operation BINARY(16) NOT NULL,
    path_hash BINARY(32) NOT NULL,
    path VARCHAR(1024) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    publication_revision BIGINT NOT NULL,
    through_sequence BIGINT NOT NULL,
    retired BOOLEAN NOT NULL DEFAULT FALSE,
    part JSON NOT NULL,
    decoded JSON,
    CONSTRAINT storage_recovery_file_id PRIMARY KEY(catalog,operation),
    CONSTRAINT storage_recovery_file_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE,
    CONSTRAINT storage_recovery_file_revision CHECK(publication_revision>0),
    CONSTRAINT storage_recovery_file_sequence CHECK(through_sequence>=0),
    CONSTRAINT storage_recovery_file_hash CHECK(octet_length(path_hash)=32)
);

CREATE INDEX storage_recovery_file_path ON storage_recovery_files(catalog,path_hash,publication_revision);

CREATE INDEX storage_payload_collection ON storage_payloads(namespace_id,state,collect_after,operation);

CREATE TABLE storage_repairs (
    id BINARY(16) NOT NULL PRIMARY KEY,
    operation BINARY(16) NOT NULL,
    sequence BIGINT NOT NULL,
    original_receipt JSON NOT NULL,
    candidate_id BINARY(16),
    candidate JSON,
    state VARCHAR(16) NOT NULL DEFAULT 'queued',
    original_removed BOOLEAN NOT NULL DEFAULT FALSE,
    candidate_removed BOOLEAN NOT NULL DEFAULT FALSE,
    protected_until BIGINT NOT NULL DEFAULT 0 CHECK(protected_until>=0),
    collecting BOOLEAN NOT NULL DEFAULT FALSE,
    CONSTRAINT storage_repair_payload FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_repair_state CHECK(state IN ('queued','healthy','writing','installed'))
);

CREATE INDEX storage_repair_operation ON storage_repairs(operation,state,id);

CREATE TABLE upload_staging (
    upload_id BINARY(16) NOT NULL PRIMARY KEY,
    storage_id BINARY(16),
    policy_revision BIGINT NOT NULL CHECK(policy_revision>0),
    tail_upload VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL CHECK(tail_upload IN ('immediate','on_demand_timeout','on_demand')),
    tail_wait_seconds BIGINT NOT NULL CHECK(tail_wait_seconds>0),
    FOREIGN KEY (upload_id) REFERENCES uploads(id) ON DELETE CASCADE,
    FOREIGN KEY (storage_id) REFERENCES storages(id),
    INDEX upload_staging_storage(storage_id)
) ENGINE=InnoDB;

INSERT INTO upload_staging(upload_id,storage_id,policy_revision,tail_upload,tail_wait_seconds)
SELECT u.id,CASE WHEN m.deployment_mode='single' THEN NULL ELSE coalesce(UNHEX(REPLACE(JSON_UNQUOTE(JSON_EXTRACT(r.value,'$.staging_storage_id')),'-','')),b.storage_id) END,r.revision,'immediate',600
FROM uploads u JOIN buckets b ON b.id=u.bucket_id CROSS JOIN mokyu_meta m JOIN runtime_settings r ON r.section='uploads'
WHERE u.state IN ('active','completing');

CREATE TABLE multipart_carriers (
    location_id BINARY(16) NOT NULL PRIMARY KEY,
    upload_id BINARY(16),
    stream_id BIGINT,
    storage_id BINARY(16) NOT NULL,
    created_at BIGINT NOT NULL,
    UNIQUE(upload_id,stream_id),
    FOREIGN KEY (upload_id) REFERENCES uploads(id) ON DELETE SET NULL,
    FOREIGN KEY (stream_id) REFERENCES streams(id) ON DELETE SET NULL,
    FOREIGN KEY (storage_id) REFERENCES storages(id)
) ENGINE=InnoDB;
CREATE INDEX multipart_carriers_storage ON multipart_carriers(storage_id,created_at);
CREATE INDEX multipart_carriers_stream ON multipart_carriers(stream_id);

CREATE TABLE multipart_tails (
    fragment_id BIGINT NOT NULL PRIMARY KEY,
    upload_id BINARY(16) NOT NULL,
    node_id BINARY(16) NOT NULL,
    created_at BIGINT NOT NULL,
    object_key VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
    requested BOOLEAN NOT NULL DEFAULT FALSE,
    token BINARY(16),
    retry_at BIGINT NOT NULL DEFAULT 0,
    source_error VARCHAR(32),
    FOREIGN KEY (fragment_id) REFERENCES fragments(id) ON DELETE CASCADE,
    FOREIGN KEY (upload_id) REFERENCES uploads(id) ON DELETE CASCADE,
    FOREIGN KEY (node_id) REFERENCES nodes(id)
) ENGINE=InnoDB;
CREATE INDEX multipart_tails_owner ON multipart_tails(node_id,requested,retry_at,created_at);
CREATE INDEX multipart_tails_upload ON multipart_tails(upload_id);

CREATE TABLE node_handoffs (
    node_id BINARY(16) PRIMARY KEY,
    operation BINARY(16) NOT NULL,
    revision BIGINT NOT NULL CHECK(revision>0),
    state VARCHAR(16) NOT NULL CHECK(state IN ('serving','preparing','offline_ready','resuming')),
    FOREIGN KEY (node_id) REFERENCES nodes(id) ON DELETE CASCADE
) ENGINE=InnoDB;

CREATE TABLE storage_backups (
    id BINARY(16) NOT NULL PRIMARY KEY,
    operation BINARY(16) NOT NULL,
    ordinal SMALLINT NOT NULL,
    verify_since BIGINT NOT NULL DEFAULT 0,
    storage_group VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,
    created_at BIGINT NOT NULL,
    verified_at BIGINT,
    CONSTRAINT storage_backup_payload FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_backup_ordinal UNIQUE(operation,ordinal),
    CONSTRAINT storage_backup_domain UNIQUE(operation,storage_group),
    CONSTRAINT storage_backup_bounds CHECK(ordinal>=0 AND ordinal<256)
);

CREATE INDEX storage_backup_debt ON storage_backups(verified_at,created_at,id);

CREATE TABLE storage_backup_files (
    backup_id BINARY(16) NOT NULL,
    sequence BIGINT NOT NULL,
    shard SMALLINT NOT NULL,
    media_id BINARY(16) NOT NULL,
    receipt JSON NOT NULL,
    verified_at BIGINT,
    PRIMARY KEY(backup_id,sequence,shard),
    CONSTRAINT storage_backup_file_slot FOREIGN KEY(backup_id) REFERENCES storage_backups(id)
);

CREATE INDEX storage_backup_recheck ON storage_backup_files(backup_id,verified_at,sequence,shard);

CREATE INDEX storage_backup_location ON storage_backup_files(media_id,backup_id);

CREATE TABLE storage_backup_scans (
    cluster_id BINARY(16) NOT NULL PRIMARY KEY,
    after_id BINARY(16) NOT NULL,
    verify_since BIGINT NOT NULL DEFAULT 0,
    through_id BINARY(16) NOT NULL DEFAULT X'00000000000000000000000000000000',
    last_served BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT storage_backup_scan_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id) ON DELETE CASCADE
);

CREATE INDEX storage_backup_scan_payload ON storage_payloads(cluster_id,state,operation);

CREATE TABLE storage_recovery_objects (
    catalog BINARY(16) NOT NULL,
    path_hash BINARY(32) NOT NULL,
    path TEXT NOT NULL,
    revision BIGINT NOT NULL,
    published BOOLEAN NOT NULL,
    intent JSON NOT NULL,
    PRIMARY KEY(catalog,path_hash),
    CONSTRAINT storage_recovery_object_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE
);

CREATE TABLE storage_recovery_shards (
    catalog BINARY(16) NOT NULL,
    operation BINARY(16) NOT NULL,
    sequence BIGINT NOT NULL,
    copy_index SMALLINT NOT NULL,
    shard_index SMALLINT NOT NULL,
    receipt JSON NOT NULL,
    PRIMARY KEY(catalog,operation,sequence,shard_index,copy_index),
    CONSTRAINT storage_recovery_shard_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE
);

CREATE TABLE storage_member_moves (
    id BINARY(16) NOT NULL PRIMARY KEY,
    cluster_id BINARY(16) NOT NULL,
    group_id BINARY(16) NOT NULL,
    source_media BINARY(16) NOT NULL,
    target_media BINARY(16) NOT NULL,
    state VARCHAR(16) NOT NULL,
    created_at BIGINT NOT NULL,
    checked_at BIGINT NOT NULL DEFAULT 0,
    bytes_per_second BIGINT NOT NULL,
    handoff_operation BINARY(16),
    interrupted BOOLEAN NOT NULL DEFAULT FALSE,
    copy_token BINARY(16),
    io_only_until BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT storage_move_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id),
    CONSTRAINT storage_move_state CHECK(state IN ('moving','paused','reverting','cleaning','undo_cleanup','completed','cancelled')),
    CONSTRAINT storage_move_members CHECK(source_media<>target_media AND bytes_per_second>0)
);

CREATE INDEX storage_move_due ON storage_member_moves(state,checked_at,id);
CREATE INDEX storage_move_source ON storage_member_moves(cluster_id,source_media,state);
CREATE INDEX storage_move_target ON storage_member_moves(cluster_id,target_media,state);

CREATE TABLE storage_backup_moves (
    job_id BINARY(16) NOT NULL,
    backup_id BINARY(16) NOT NULL,
    sequence INTEGER NOT NULL,
    shard INTEGER NOT NULL,
    receipt JSON NOT NULL,
    copied BOOLEAN NOT NULL DEFAULT FALSE,
    removed BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY(job_id,backup_id,sequence,shard),
    CONSTRAINT storage_backup_move_job FOREIGN KEY(job_id) REFERENCES storage_member_moves(id),
    CONSTRAINT storage_backup_move_slot FOREIGN KEY(backup_id) REFERENCES storage_backups(id)
);

CREATE TABLE storage_cluster_runs (
    id BINARY(16) NOT NULL PRIMARY KEY,
    cluster_id BINARY(16) NOT NULL,
    media_id BINARY(16),
    revision BIGINT NOT NULL,
    layout JSON NOT NULL,
    kind VARCHAR(16) NOT NULL,
    state VARCHAR(16) NOT NULL,
    cursor_id BINARY(16) NOT NULL,
    ceiling BINARY(16) NOT NULL,
    check_token BINARY(16),
    lease_until BIGINT NOT NULL DEFAULT 0,
    checked BIGINT NOT NULL DEFAULT 0,
    byte_count BIGINT NOT NULL DEFAULT 0,
    bytes_per_second BIGINT NOT NULL,
    last_error TEXT,
    backup_group VARCHAR(128),
    CONSTRAINT storage_run_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id),
    CONSTRAINT storage_run_kind CHECK(kind IN ('rebuild','scrub','sync')),
    CONSTRAINT storage_run_state CHECK(state IN ('objects','snapshots','completed','cancelled'))
);

CREATE INDEX storage_run_due ON storage_cluster_runs(state,lease_until,id);
CREATE INDEX storage_run_cluster ON storage_cluster_runs(cluster_id,state);

CREATE TABLE storage_run_snapshots (
    run_id BINARY(16) NOT NULL,
    storage_id BINARY(16) NOT NULL,
    snapshot_id BINARY(16) NOT NULL,
    PRIMARY KEY(run_id,storage_id),
    CONSTRAINT storage_run_snapshot_job FOREIGN KEY(run_id) REFERENCES storage_cluster_runs(id)
);

CREATE INDEX storage_backup_scan_due ON storage_backup_scans(last_served,cluster_id);
CREATE INDEX storage_backup_scan_window ON storage_payloads(cluster_id,operation);

CREATE TABLE storage_backup_discards (
    media_id BINARY(16) NOT NULL,
    fragment_id BINARY(16) NOT NULL,
    receipt JSON NOT NULL,
    ready_at BIGINT NOT NULL,
    token BINARY(16),
    removed BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY(media_id,fragment_id)
);

CREATE INDEX storage_backup_discard_due ON storage_backup_discards(removed,ready_at,media_id,fragment_id);

CREATE INDEX storage_move_handoff ON storage_member_moves(handoff_operation,state);

UPDATE mokyu_meta SET schema_version=20261114060500 WHERE id=1;
