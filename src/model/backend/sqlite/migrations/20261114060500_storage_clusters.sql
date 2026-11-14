CREATE TABLE storage_cluster_lock (id INTEGER PRIMARY KEY CHECK(id=1)) STRICT;
INSERT INTO storage_cluster_lock VALUES(1);
CREATE TABLE storage_clusters (
    id BLOB PRIMARY KEY CHECK(length(id)=16),
    name TEXT NOT NULL UNIQUE CHECK(length(CAST(name AS BLOB)) BETWEEN 1 AND 128),
    revision INTEGER NOT NULL CHECK(revision>0),
    policy TEXT NOT NULL CHECK(json_valid(policy)),
    manifest TEXT NOT NULL CHECK(json_valid(manifest))
, allocation_group BLOB) STRICT, WITHOUT ROWID;
CREATE TABLE storage_cluster_history (
    cluster_id BLOB NOT NULL REFERENCES storage_clusters(id),
    revision INTEGER NOT NULL CHECK(revision>0),
    manifest TEXT NOT NULL CHECK(json_valid(manifest)),
    digest TEXT NOT NULL CHECK(length(digest)=64),
    PRIMARY KEY(cluster_id,revision)
) STRICT, WITHOUT ROWID;
CREATE TABLE storage_devices (
    media_id BLOB PRIMARY KEY CHECK(length(media_id)=16),
    node_id BLOB NOT NULL UNIQUE REFERENCES nodes(id),
    cluster_id BLOB REFERENCES storage_clusters(id),
    observed_at INTEGER NOT NULL,
    announcement TEXT NOT NULL CHECK(json_valid(announcement))
) STRICT, WITHOUT ROWID;

PRAGMA legacy_alter_table=ON;

CREATE TABLE nodes_new (
    id BLOB NOT NULL PRIMARY KEY CHECK(length(id)=16),
    name TEXT NOT NULL UNIQUE,
    role TEXT NOT NULL CHECK(role IN ('control','data','worker','node','storage')),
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
CREATE TRIGGER nodes_directory_update AFTER UPDATE OF node_endpoint,enabled,credential_generation ON nodes
WHEN OLD.role='control' AND (OLD.node_endpoint IS NOT NEW.node_endpoint OR OLD.enabled<>NEW.enabled OR OLD.credential_generation<>NEW.credential_generation)
BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;

CREATE TABLE notification_consumers_new (
    node_id BLOB NOT NULL PRIMARY KEY,
    generation BLOB NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('control','data','worker','node','storage')),
    expires_at INTEGER NOT NULL,
    FOREIGN KEY (node_id) REFERENCES nodes(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;
INSERT INTO notification_consumers_new SELECT * FROM notification_consumers;
DROP TABLE notification_consumers;
ALTER TABLE notification_consumers_new RENAME TO notification_consumers;

CREATE TABLE storages_new (
    id BLOB CHECK (id IS NULL OR length(id)=16) NOT NULL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    type TEXT NOT NULL,
    cluster_id BLOB REFERENCES storage_clusters(id) CHECK (cluster_id IS NULL OR length(cluster_id)=16),
    path TEXT,
    endpoint_url TEXT,
    remote_bucket_name TEXT,
    region TEXT,
    prefix TEXT NOT NULL DEFAULT (''),
    access_key_encrypted BLOB,
    secret_key_encrypted BLOB,
    identity_marker TEXT CHECK (json_valid(identity_marker)) NOT NULL,
    enabled INTEGER CHECK (enabled IN (0,1)) NOT NULL DEFAULT TRUE,
    block_key_id BLOB CHECK (block_key_id IS NULL OR length(block_key_id)=16),
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    updated_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    CONSTRAINT storages_name CHECK (length(CAST(name AS BLOB)) BETWEEN 1 AND 128),
    CONSTRAINT storages_type CHECK (type IN ('local','s3','mokyu')),
    CONSTRAINT storages_connection CHECK (
        (type='local' AND cluster_id IS NULL AND path IS NOT NULL AND endpoint_url IS NULL AND remote_bucket_name IS NULL AND region IS NULL AND access_key_encrypted IS NULL AND secret_key_encrypted IS NULL)
        OR (type='s3' AND cluster_id IS NULL AND path IS NULL AND endpoint_url IS NOT NULL AND remote_bucket_name IS NOT NULL AND region IS NOT NULL AND access_key_encrypted IS NOT NULL AND secret_key_encrypted IS NOT NULL)
        OR (type='mokyu' AND cluster_id IS NOT NULL AND path IS NULL AND endpoint_url IS NULL AND remote_bucket_name IS NULL AND region IS NULL AND access_key_encrypted IS NULL AND secret_key_encrypted IS NULL AND prefix='')
    ),
    CONSTRAINT storages_cluster_connection CHECK ((type='mokyu')=(cluster_id IS NOT NULL)),
    CONSTRAINT storages_key FOREIGN KEY (block_key_id) REFERENCES managed_keys(id)
) STRICT, WITHOUT ROWID;
INSERT INTO storages_new(id,name,type,path,endpoint_url,remote_bucket_name,region,prefix,access_key_encrypted,secret_key_encrypted,identity_marker,enabled,block_key_id,created_at,updated_at) SELECT id,name,type,path,endpoint_url,remote_bucket_name,region,prefix,access_key_encrypted,secret_key_encrypted,identity_marker,enabled,block_key_id,created_at,updated_at FROM storages;
DROP TABLE storages;
ALTER TABLE storages_new RENAME TO storages;

CREATE UNIQUE INDEX nodes_active_control ON nodes(role) WHERE role='control';

CREATE INDEX storages_block_key ON storages(block_key_id);

CREATE TRIGGER storages_notice_delete AFTER DELETE ON storages
BEGIN
    INSERT INTO notice_changes VALUES('storage',OLD.id,X'');
END;

CREATE TRIGGER storages_notice_update AFTER UPDATE ON storages
BEGIN
    INSERT INTO notice_changes VALUES('storage',NEW.id,X'');
END;
CREATE INDEX storages_cluster ON storages(cluster_id);
PRAGMA legacy_alter_table=OFF;

CREATE TABLE storage_payloads (
    operation BLOB NOT NULL PRIMARY KEY,
    namespace_id BLOB NOT NULL,
    payload_id BLOB NOT NULL,
    revision INTEGER NOT NULL,
    cluster_id BLOB NOT NULL,
    intent TEXT NOT NULL CHECK(json_valid(intent)),
    state TEXT NOT NULL DEFAULT 'prepared',
    write_until INTEGER NOT NULL DEFAULT 0,
    protected_until INTEGER NOT NULL DEFAULT 0, collect_after INTEGER NOT NULL DEFAULT 0 CHECK(collect_after>=0), collect_cursor BLOB, collect_token BLOB,
    CONSTRAINT storage_payload_revision CHECK (revision>0),
    CONSTRAINT storage_payload_state CHECK (state IN ('prepared','published','retired')),
    CONSTRAINT storage_payload_protection CHECK (protected_until>=0),
    CONSTRAINT storage_payload_cluster FOREIGN KEY (cluster_id) REFERENCES storage_clusters(id),
    CONSTRAINT storage_payload_identity UNIQUE(namespace_id,payload_id,revision)
) STRICT, WITHOUT ROWID;

CREATE TABLE storage_fragments (
    id BLOB NOT NULL PRIMARY KEY,
    operation BLOB NOT NULL,
    media_id BLOB NOT NULL,
    sequence INTEGER NOT NULL,
    copy_index INTEGER NOT NULL,
    shard_index INTEGER NOT NULL,
    header BLOB NOT NULL,
    file_bytes INTEGER NOT NULL,
    required INTEGER NOT NULL CHECK(required IN (0,1)),
    root BLOB,
    commitment BLOB,
    deleted INTEGER NOT NULL DEFAULT FALSE CHECK(deleted IN (0,1)),
    CONSTRAINT storage_fragment_operation FOREIGN KEY (operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_fragment_slot UNIQUE(operation,sequence,copy_index,shard_index),
    CONSTRAINT storage_fragment_sequence CHECK (sequence BETWEEN 0 AND 4294967295),
    CONSTRAINT storage_fragment_copy CHECK (copy_index BETWEEN 0 AND 255),
    CONSTRAINT storage_fragment_shard CHECK (shard_index BETWEEN 0 AND 255),
    CONSTRAINT storage_fragment_header CHECK (length(header)=320),
    CONSTRAINT storage_fragment_size CHECK (file_bytes>=432),
    CONSTRAINT storage_fragment_receipt CHECK ((root IS NULL AND commitment IS NULL) OR (root IS NOT NULL AND commitment IS NOT NULL AND length(root)=32 AND length(commitment)=32))
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_fragment_media ON storage_fragments(media_id,operation);
CREATE INDEX storage_fragment_reclaim ON storage_fragments(operation,deleted,id);

CREATE TABLE storage_recovery_catalogs (
    id BLOB NOT NULL PRIMARY KEY,
    namespace_id BLOB NOT NULL,
    anchor TEXT NOT NULL CHECK(json_valid(anchor))
, publication TEXT CHECK(publication IS NULL OR json_valid(publication)), indexed_revision INTEGER NOT NULL DEFAULT 0) STRICT, WITHOUT ROWID;

CREATE TABLE storage_recovery_cursors (
    catalog BLOB NOT NULL,
    media BLOB NOT NULL,
    scope TEXT NOT NULL,
    revision INTEGER NOT NULL,
    cursor_value TEXT NOT NULL CHECK(json_valid(cursor_value)),
    batch_hash BLOB NOT NULL,
    CONSTRAINT storage_recovery_cursor_id PRIMARY KEY(catalog,media,scope),
    CONSTRAINT storage_recovery_cursor_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE,
    CONSTRAINT storage_recovery_cursor_revision CHECK(revision>0),
    CONSTRAINT storage_recovery_cursor_hash CHECK(length(batch_hash)=32)
) STRICT, WITHOUT ROWID;

CREATE TABLE storage_recovery_entries (
    catalog BLOB NOT NULL,
    category INTEGER NOT NULL,
    owner_id BLOB NOT NULL,
    id BLOB NOT NULL,
    position INTEGER NOT NULL,
    content_hash BLOB NOT NULL,
    encoded_bytes INTEGER NOT NULL,
    content TEXT NOT NULL CHECK(json_valid(content)),
    CONSTRAINT storage_recovery_entry_id PRIMARY KEY(catalog,category,id,position),
    CONSTRAINT storage_recovery_entry_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE,
    CONSTRAINT storage_recovery_entry_category CHECK(category BETWEEN 0 AND 6),
    CONSTRAINT storage_recovery_entry_position CHECK(position>=0),
    CONSTRAINT storage_recovery_entry_hash CHECK(length(content_hash)=32),
    CONSTRAINT storage_recovery_entry_size CHECK(encoded_bytes BETWEEN 1 AND 8388608)
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_recovery_entry_owner ON storage_recovery_entries(catalog,category,owner_id,id,position);

CREATE TABLE "storage_objects" (
    namespace_id BLOB NOT NULL,
    payload_id BLOB NOT NULL,
    path_hash BLOB NOT NULL CHECK(length(path_hash)=32),
    path TEXT NOT NULL CHECK(length(CAST(path AS BLOB))<=1024),
    revision INTEGER NOT NULL DEFAULT 0 CHECK(revision>=0),
    head BLOB REFERENCES storage_payloads(operation),
    pending BLOB REFERENCES storage_payloads(operation),
    modified INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(namespace_id,payload_id),
    UNIQUE(namespace_id,path_hash)
) STRICT, WITHOUT ROWID;

CREATE TABLE storage_object_writes (
    operation BLOB NOT NULL PRIMARY KEY REFERENCES storage_payloads(operation),
    owner BLOB NOT NULL,
    condition TEXT NOT NULL CHECK(json_valid(condition)),
    previous BLOB REFERENCES storage_payloads(operation)
) STRICT, WITHOUT ROWID;

PRAGMA legacy_alter_table=ON;

CREATE TABLE raw_sources_next (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    location_id BLOB NOT NULL UNIQUE CHECK(length(location_id)=16),
    storage_id BLOB NOT NULL REFERENCES storages(id),
    owner_stream INTEGER REFERENCES streams(id) ON DELETE SET NULL,
    medium TEXT NOT NULL DEFAULT 'local' CHECK (medium IN ('local','memory','shared')),
    durability TEXT NOT NULL DEFAULT 'durable' CHECK (durability IN ('durable','buffered','volatile')),
    boot_id BLOB CHECK (boot_id IS NULL OR length(boot_id)=16),
    state TEXT NOT NULL DEFAULT 'writing' CHECK (state IN ('writing','ready','unavailable','deleting')),
    size INTEGER NOT NULL DEFAULT 0 CHECK (size>=0),
    digest BLOB CHECK (digest IS NULL OR length(digest)=16),
    content_hash BLOB CHECK (content_hash IS NULL OR length(content_hash)=32),
    upload_id TEXT,
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision>0),
    profile_revision INTEGER NOT NULL CHECK (profile_revision>0),
    quarantined_at INTEGER,
    quarantine_code TEXT,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    unreferenced_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)), pending_upload INTEGER NOT NULL DEFAULT false, processing_task BLOB REFERENCES tasks(id) ON DELETE SET NULL, page_count INTEGER CHECK (page_count >= 0),
    CHECK (state<>'ready' OR digest IS NOT NULL),
    CHECK ((medium='memory')=(boot_id IS NOT NULL))
) STRICT;

INSERT INTO raw_sources_next(id,location_id,storage_id,owner_stream,medium,durability,boot_id,state,size,digest,content_hash,upload_id,revision,profile_revision,quarantined_at,quarantine_code,created_at,unreferenced_at,pending_upload,processing_task,page_count)
SELECT id,location_id,storage_id,owner_stream,CASE WHEN medium='shared_s3' THEN 'shared' ELSE medium END,durability,boot_id,state,size,digest,content_hash,upload_id,revision,profile_revision,quarantined_at,quarantine_code,created_at,unreferenced_at,pending_upload,processing_task,page_count FROM raw_sources;
UPDATE sqlite_sequence SET seq=MAX(seq,(SELECT seq FROM sqlite_sequence WHERE name='raw_sources')) WHERE name='raw_sources_next';
DROP TABLE raw_sources;
ALTER TABLE raw_sources_next RENAME TO raw_sources;

CREATE INDEX raw_sources_cleanup ON raw_sources(storage_id,state,unreferenced_at,id);
CREATE UNIQUE INDEX raw_sources_content ON raw_sources(storage_id,content_hash,size);
CREATE INDEX raw_sources_owner ON raw_sources(owner_stream) WHERE owner_stream IS NOT NULL;
CREATE INDEX raw_sources_processing ON raw_sources(processing_task);
CREATE INDEX raw_sources_sync ON raw_sources(id) WHERE durability IN ('buffered','volatile') AND state='ready' AND quarantine_code IS NULL;

CREATE TRIGGER raw_sources_notice_update AFTER UPDATE ON raw_sources
WHEN OLD.quarantine_code IS NOT NEW.quarantine_code
BEGIN
    INSERT INTO notice_changes VALUES('storage',NEW.storage_id,X'');
END;

PRAGMA legacy_alter_table=OFF;

CREATE INDEX storage_objects_listing ON storage_objects(namespace_id,path) WHERE head IS NOT NULL;

CREATE TABLE storage_reservations (
    operation BLOB NOT NULL,
    media_id BLOB NOT NULL,
    cluster_id BLOB NOT NULL,
    bytes INTEGER NOT NULL CHECK(bytes>0),
    accounting_boot BLOB,
    accounting_revision INTEGER NOT NULL DEFAULT 0 CHECK(accounting_revision>=0),
    complete INTEGER NOT NULL DEFAULT 0 CHECK(complete IN (0,1)),
    PRIMARY KEY(operation,media_id),
    CONSTRAINT storage_reservation_payload FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_reservation_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id)
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_reservation_totals ON storage_reservations(cluster_id,media_id);
CREATE INDEX storage_reservation_settlement ON storage_reservations(media_id,complete,accounting_boot,accounting_revision);

CREATE TABLE storage_journal_sources (
    operation BLOB NOT NULL PRIMARY KEY,
    namespace_id BLOB NOT NULL,
    path TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1 CHECK(revision>0),
    allocated_revision INTEGER NOT NULL DEFAULT 0 CHECK(allocated_revision>=0),
    cursor_id BLOB NOT NULL,
    file_id BLOB, published_revision INTEGER NOT NULL DEFAULT 0 CHECK(published_revision>=0),
    CONSTRAINT storage_journal_source_payload FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_journal_source_file FOREIGN KEY(file_id) REFERENCES journal_files(id) ON DELETE SET NULL
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_journal_pending ON storage_journal_sources(namespace_id,allocated_revision,revision,operation);

CREATE TABLE storage_journal_publications (
    id BLOB NOT NULL PRIMARY KEY,
    namespace_id BLOB NOT NULL,
    cluster_id BLOB NOT NULL,
    revision INTEGER NOT NULL CHECK(revision>0),
    manifest_revision INTEGER NOT NULL CHECK(manifest_revision>0),
    proof TEXT NOT NULL CHECK(json_valid(proof)),
    settled INTEGER NOT NULL DEFAULT FALSE,
    CONSTRAINT storage_journal_publication_revision UNIQUE(namespace_id,revision)
) STRICT, WITHOUT ROWID;

CREATE TABLE storage_journal_receipts (
    namespace_id BLOB NOT NULL,
    media_id BLOB NOT NULL,
    revision INTEGER NOT NULL CHECK(revision>=0),
    PRIMARY KEY(namespace_id,media_id)
) STRICT, WITHOUT ROWID;

ALTER TABLE journal_snapshots ADD COLUMN checkpoint_body BLOB;
ALTER TABLE journal_snapshots ADD COLUMN checkpoint_size INTEGER NOT NULL DEFAULT 0;
UPDATE journal_snapshots SET checkpoint_size=index_size;

CREATE TABLE storage_recovery_files (
    catalog BLOB NOT NULL,
    operation BLOB NOT NULL,
    path_hash BLOB NOT NULL,
    path TEXT NOT NULL,
    publication_revision INTEGER NOT NULL,
    through_sequence INTEGER NOT NULL,
    retired INTEGER NOT NULL DEFAULT 0,
    part TEXT NOT NULL CHECK(json_valid(part)),
    decoded TEXT CHECK(decoded IS NULL OR json_valid(decoded)),
    CONSTRAINT storage_recovery_file_id PRIMARY KEY(catalog,operation),
    CONSTRAINT storage_recovery_file_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE,
    CONSTRAINT storage_recovery_file_revision CHECK(publication_revision>0),
    CONSTRAINT storage_recovery_file_sequence CHECK(through_sequence>=0),
    CONSTRAINT storage_recovery_file_hash CHECK(length(path_hash)=32),
    CONSTRAINT storage_recovery_file_retired CHECK(retired IN (0,1))
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_recovery_file_path ON storage_recovery_files(catalog,path_hash,publication_revision);

CREATE INDEX storage_payload_collection ON storage_payloads(namespace_id,state,collect_after,operation);

CREATE TABLE storage_repairs (
    id BLOB NOT NULL PRIMARY KEY,
    operation BLOB NOT NULL,
    sequence INTEGER NOT NULL,
    original_receipt TEXT NOT NULL CHECK(json_valid(original_receipt)),
    candidate_id BLOB,
    candidate TEXT CHECK(candidate IS NULL OR json_valid(candidate)),
    state TEXT NOT NULL DEFAULT 'queued',
    original_removed INTEGER NOT NULL DEFAULT FALSE,
    candidate_removed INTEGER NOT NULL DEFAULT FALSE, protected_until INTEGER NOT NULL DEFAULT 0 CHECK(protected_until>=0), collecting INTEGER NOT NULL DEFAULT FALSE,
    CONSTRAINT storage_repair_payload FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_repair_state CHECK(state IN ('queued','healthy','writing','installed'))
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_repair_operation ON storage_repairs(operation,state,id);

CREATE TABLE upload_staging (
    upload_id BLOB NOT NULL PRIMARY KEY REFERENCES uploads(id) ON DELETE CASCADE,
    storage_id BLOB REFERENCES storages(id),
    policy_revision INTEGER NOT NULL CHECK(policy_revision>0),
    tail_upload TEXT NOT NULL CHECK(tail_upload IN ('immediate','on_demand_timeout','on_demand')),
    tail_wait_seconds INTEGER NOT NULL CHECK(tail_wait_seconds>0)
) STRICT, WITHOUT ROWID;
CREATE INDEX upload_staging_storage ON upload_staging(storage_id);

INSERT INTO upload_staging(upload_id,storage_id,policy_revision,tail_upload,tail_wait_seconds)
SELECT u.id,CASE WHEN m.deployment_mode='single' THEN NULL ELSE coalesce(unhex(replace(json_extract(r.value,'$.staging_storage_id'),'-','')),b.storage_id) END,r.revision,'immediate',600
FROM uploads u JOIN buckets b ON b.id=u.bucket_id CROSS JOIN mokyu_meta m JOIN runtime_settings r ON r.section='uploads'
WHERE u.state IN ('active','completing');

CREATE TABLE multipart_carriers (
    location_id BLOB NOT NULL PRIMARY KEY,
    upload_id BLOB REFERENCES uploads(id) ON DELETE SET NULL,
    stream_id INTEGER REFERENCES streams(id) ON DELETE SET NULL,
    storage_id BLOB NOT NULL REFERENCES storages(id),
    created_at INTEGER NOT NULL,
    UNIQUE(upload_id,stream_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX multipart_carriers_storage ON multipart_carriers(storage_id,created_at);
CREATE INDEX multipart_carriers_stream ON multipart_carriers(stream_id);

CREATE TABLE multipart_tails (
    fragment_id INTEGER NOT NULL PRIMARY KEY,
    upload_id BLOB NOT NULL,
    node_id BLOB NOT NULL,
    created_at INTEGER NOT NULL,
    object_key TEXT NOT NULL UNIQUE,
    requested INTEGER NOT NULL DEFAULT FALSE,
    token BLOB,
    retry_at INTEGER NOT NULL DEFAULT 0,
    source_error TEXT,
    FOREIGN KEY (fragment_id) REFERENCES fragments(id) ON DELETE CASCADE,
    FOREIGN KEY (upload_id) REFERENCES uploads(id) ON DELETE CASCADE,
    FOREIGN KEY (node_id) REFERENCES nodes(id)
) STRICT, WITHOUT ROWID;
CREATE INDEX multipart_tails_owner ON multipart_tails(node_id,requested,retry_at,created_at);
CREATE INDEX multipart_tails_upload ON multipart_tails(upload_id);

CREATE TABLE node_handoffs (
    node_id BLOB PRIMARY KEY,
    operation BLOB NOT NULL,
    revision INTEGER NOT NULL CHECK(revision>0),
    state TEXT NOT NULL CHECK(state IN ('serving','preparing','offline_ready','resuming')),
    FOREIGN KEY (node_id) REFERENCES nodes(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE storage_backups (
    id BLOB NOT NULL PRIMARY KEY,
    operation BLOB NOT NULL,
    ordinal INTEGER NOT NULL,
    verify_since INTEGER NOT NULL DEFAULT 0,
    storage_group TEXT,
    created_at INTEGER NOT NULL,
    verified_at INTEGER,
    CONSTRAINT storage_backup_payload FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_backup_ordinal UNIQUE(operation,ordinal),
    CONSTRAINT storage_backup_domain UNIQUE(operation,storage_group),
    CONSTRAINT storage_backup_bounds CHECK(ordinal>=0 AND ordinal<256)
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_backup_debt ON storage_backups(verified_at,created_at,id);

CREATE TABLE storage_backup_files (
    backup_id BLOB NOT NULL,
    sequence INTEGER NOT NULL,
    shard INTEGER NOT NULL,
    media_id BLOB NOT NULL,
    receipt TEXT NOT NULL CHECK(json_valid(receipt)),
    verified_at INTEGER,
    PRIMARY KEY(backup_id,sequence,shard),
    CONSTRAINT storage_backup_file_slot FOREIGN KEY(backup_id) REFERENCES storage_backups(id)
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_backup_recheck ON storage_backup_files(backup_id,verified_at,sequence,shard);

CREATE INDEX storage_backup_location ON storage_backup_files(media_id,backup_id);

CREATE TABLE storage_backup_scans (
    cluster_id BLOB NOT NULL PRIMARY KEY,
    after_id BLOB NOT NULL,
    verify_since INTEGER NOT NULL DEFAULT 0, through_id BLOB NOT NULL DEFAULT X'00000000000000000000000000000000', last_served INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT storage_backup_scan_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_backup_scan_payload ON storage_payloads(cluster_id,state,operation);

CREATE TABLE storage_recovery_objects (
    catalog BLOB NOT NULL,
    path_hash BLOB NOT NULL,
    path TEXT NOT NULL,
    revision INTEGER NOT NULL,
    published INTEGER NOT NULL,
    intent TEXT NOT NULL,
    PRIMARY KEY(catalog,path_hash),
    CONSTRAINT storage_recovery_object_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE storage_recovery_shards (
    catalog BLOB NOT NULL,
    operation BLOB NOT NULL,
    sequence INTEGER NOT NULL,
    copy_index INTEGER NOT NULL,
    shard_index INTEGER NOT NULL,
    receipt TEXT NOT NULL,
    PRIMARY KEY(catalog,operation,sequence,shard_index,copy_index),
    CONSTRAINT storage_recovery_shard_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE storage_member_moves (
    id BLOB NOT NULL PRIMARY KEY,
    cluster_id BLOB NOT NULL,
    group_id BLOB NOT NULL,
    source_media BLOB NOT NULL,
    target_media BLOB NOT NULL,
    state TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    checked_at INTEGER NOT NULL DEFAULT 0,
    bytes_per_second INTEGER NOT NULL, handoff_operation BLOB, interrupted INTEGER NOT NULL DEFAULT 0 CHECK (interrupted IN (0,1)), copy_token BLOB, io_only_until INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT storage_move_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id),
    CONSTRAINT storage_move_state CHECK(state IN ('moving','paused','reverting','cleaning','undo_cleanup','completed','cancelled')),
    CONSTRAINT storage_move_members CHECK(source_media<>target_media AND bytes_per_second>0)
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_move_due ON storage_member_moves(state,checked_at,id);
CREATE INDEX storage_move_source ON storage_member_moves(cluster_id,source_media,state);
CREATE INDEX storage_move_target ON storage_member_moves(cluster_id,target_media,state);

CREATE TABLE storage_backup_moves (
    job_id BLOB NOT NULL,
    backup_id BLOB NOT NULL,
    sequence INTEGER NOT NULL,
    shard INTEGER NOT NULL,
    receipt TEXT NOT NULL CHECK(json_valid(receipt)),
    copied INTEGER NOT NULL DEFAULT FALSE,
    removed INTEGER NOT NULL DEFAULT FALSE,
    PRIMARY KEY(job_id,backup_id,sequence,shard),
    CONSTRAINT storage_backup_move_job FOREIGN KEY(job_id) REFERENCES storage_member_moves(id),
    CONSTRAINT storage_backup_move_slot FOREIGN KEY(backup_id) REFERENCES storage_backups(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE storage_cluster_runs (
    id BLOB NOT NULL PRIMARY KEY,
    cluster_id BLOB NOT NULL,
    media_id BLOB,
    revision INTEGER NOT NULL,
    layout TEXT NOT NULL,
    kind TEXT NOT NULL,
    state TEXT NOT NULL,
    cursor_id BLOB NOT NULL,
    ceiling BLOB NOT NULL,
    check_token BLOB,
    lease_until INTEGER NOT NULL DEFAULT 0,
    checked INTEGER NOT NULL DEFAULT 0,
    byte_count INTEGER NOT NULL DEFAULT 0,
    bytes_per_second INTEGER NOT NULL,
    last_error TEXT,
    backup_group TEXT,
    CONSTRAINT storage_run_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id),
    CONSTRAINT storage_run_kind CHECK(kind IN ('rebuild','scrub','sync')),
    CONSTRAINT storage_run_state CHECK(state IN ('objects','snapshots','completed','cancelled'))
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_run_due ON storage_cluster_runs(state,lease_until,id);
CREATE INDEX storage_run_cluster ON storage_cluster_runs(cluster_id,state);

CREATE TABLE storage_run_snapshots (
    run_id BLOB NOT NULL,
    storage_id BLOB NOT NULL,
    snapshot_id BLOB NOT NULL,
    PRIMARY KEY(run_id,storage_id),
    CONSTRAINT storage_run_snapshot_job FOREIGN KEY(run_id) REFERENCES storage_cluster_runs(id)
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_backup_scan_due ON storage_backup_scans(last_served,cluster_id);
CREATE INDEX storage_backup_scan_window ON storage_payloads(cluster_id,operation);

CREATE TABLE storage_backup_discards (
    media_id BLOB NOT NULL,
    fragment_id BLOB NOT NULL,
    receipt TEXT NOT NULL CHECK(json_valid(receipt)),
    ready_at INTEGER NOT NULL,
    token BLOB,
    removed INTEGER NOT NULL DEFAULT FALSE,
    PRIMARY KEY(media_id,fragment_id)
) STRICT, WITHOUT ROWID;

CREATE INDEX storage_backup_discard_due ON storage_backup_discards(removed,ready_at,media_id,fragment_id);

CREATE INDEX storage_move_handoff ON storage_member_moves(handoff_operation,state);

CREATE INDEX storage_backup_move_witness ON storage_backup_moves(backup_id,sequence,shard) WHERE removed;

UPDATE mokyu_meta SET schema_version=20261114060500 WHERE id=1;
