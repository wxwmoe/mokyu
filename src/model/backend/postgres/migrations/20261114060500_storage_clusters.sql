ALTER TABLE nodes DROP CONSTRAINT nodes_role_check;
ALTER TABLE nodes ADD CONSTRAINT nodes_role_check CHECK(role IN ('control','data','worker','node','storage'));
ALTER TABLE notification_consumers DROP CONSTRAINT notification_consumers_role_check;
ALTER TABLE notification_consumers ADD CONSTRAINT notification_consumers_role_check CHECK(role IN ('control','data','worker','node','storage'));

CREATE TABLE storage_cluster_lock (id integer PRIMARY KEY CHECK(id=1));
INSERT INTO storage_cluster_lock VALUES(1);
CREATE TABLE storage_clusters (
    id uuid PRIMARY KEY,
    name text NOT NULL UNIQUE CHECK(octet_length(name) BETWEEN 1 AND 128),
    revision bigint NOT NULL CHECK(revision>0),
    policy jsonb NOT NULL,
    manifest jsonb NOT NULL,
    allocation_group UUID
);
CREATE TABLE storage_cluster_history (
    cluster_id uuid NOT NULL REFERENCES storage_clusters(id),
    revision bigint NOT NULL CHECK(revision>0),
    manifest jsonb NOT NULL,
    digest text NOT NULL CHECK(length(digest)=64),
    PRIMARY KEY(cluster_id,revision)
);
CREATE TABLE storage_devices (
    media_id uuid PRIMARY KEY,
    node_id uuid NOT NULL UNIQUE REFERENCES nodes(id),
    cluster_id uuid REFERENCES storage_clusters(id),
    observed_at bigint NOT NULL,
    announcement jsonb NOT NULL
);

ALTER TABLE storages ADD COLUMN cluster_id uuid REFERENCES storage_clusters(id);
ALTER TABLE storages DROP CONSTRAINT storage_targets_type_check;
ALTER TABLE storages DROP CONSTRAINT storage_targets_check;
ALTER TABLE storages ADD CONSTRAINT storage_targets_type_check CHECK(type IN ('local','s3','mokyu'));
ALTER TABLE storages ADD CONSTRAINT storage_targets_check CHECK(
    (type='local' AND cluster_id IS NULL AND path IS NOT NULL AND endpoint_url IS NULL AND remote_bucket_name IS NULL AND region IS NULL AND access_key_encrypted IS NULL AND secret_key_encrypted IS NULL)
    OR (type='s3' AND cluster_id IS NULL AND path IS NULL AND endpoint_url IS NOT NULL AND remote_bucket_name IS NOT NULL AND region IS NOT NULL AND access_key_encrypted IS NOT NULL AND secret_key_encrypted IS NOT NULL)
    OR (type='mokyu' AND cluster_id IS NOT NULL AND path IS NULL AND endpoint_url IS NULL AND remote_bucket_name IS NULL AND region IS NULL AND access_key_encrypted IS NULL AND secret_key_encrypted IS NULL AND prefix='')
);
CREATE INDEX storages_cluster ON storages(cluster_id);

CREATE TABLE storage_payloads (
    operation UUID NOT NULL PRIMARY KEY,
    namespace_id UUID NOT NULL,
    payload_id UUID NOT NULL,
    revision BIGINT NOT NULL,
    cluster_id UUID NOT NULL,
    intent JSONB NOT NULL,
    state TEXT NOT NULL DEFAULT 'prepared',
    write_until BIGINT NOT NULL DEFAULT 0,
    protected_until BIGINT NOT NULL DEFAULT 0,
    collect_after BIGINT NOT NULL DEFAULT 0 CHECK(collect_after>=0),
    collect_cursor UUID,
    collect_token UUID,
    CONSTRAINT storage_payload_revision CHECK (revision>0),
    CONSTRAINT storage_payload_state CHECK (state IN ('prepared','published','retired')),
    CONSTRAINT storage_payload_protection CHECK (protected_until>=0),
    CONSTRAINT storage_payload_cluster FOREIGN KEY (cluster_id) REFERENCES storage_clusters(id),
    CONSTRAINT storage_payload_identity UNIQUE(namespace_id,payload_id,revision)
);

CREATE TABLE storage_fragments (
    id UUID NOT NULL PRIMARY KEY,
    operation UUID NOT NULL,
    media_id UUID NOT NULL,
    sequence BIGINT NOT NULL,
    copy_index INTEGER NOT NULL,
    shard_index INTEGER NOT NULL,
    header BYTEA NOT NULL,
    file_bytes BIGINT NOT NULL,
    required BOOLEAN NOT NULL,
    root BYTEA,
    commitment BYTEA,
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
    id UUID NOT NULL PRIMARY KEY,
    namespace_id UUID NOT NULL,
    anchor JSONB NOT NULL,
    publication JSONB,
    indexed_revision BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE storage_recovery_cursors (
    catalog UUID NOT NULL,
    media UUID NOT NULL,
    scope TEXT NOT NULL,
    revision BIGINT NOT NULL,
    cursor_value JSONB NOT NULL,
    batch_hash BYTEA NOT NULL,
    CONSTRAINT storage_recovery_cursor_id PRIMARY KEY(catalog,media,scope),
    CONSTRAINT storage_recovery_cursor_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE,
    CONSTRAINT storage_recovery_cursor_revision CHECK(revision>0),
    CONSTRAINT storage_recovery_cursor_hash CHECK(octet_length(batch_hash)=32)
);

CREATE TABLE storage_recovery_entries (
    catalog UUID NOT NULL,
    category SMALLINT NOT NULL,
    owner_id UUID NOT NULL,
    id UUID NOT NULL,
    position BIGINT NOT NULL,
    content_hash BYTEA NOT NULL,
    encoded_bytes INTEGER NOT NULL,
    content JSONB NOT NULL,
    CONSTRAINT storage_recovery_entry_id PRIMARY KEY(catalog,category,id,position),
    CONSTRAINT storage_recovery_entry_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE,
    CONSTRAINT storage_recovery_entry_category CHECK(category BETWEEN 0 AND 6),
    CONSTRAINT storage_recovery_entry_position CHECK(position>=0),
    CONSTRAINT storage_recovery_entry_hash CHECK(octet_length(content_hash)=32),
    CONSTRAINT storage_recovery_entry_size CHECK(encoded_bytes BETWEEN 1 AND 8388608)
);

CREATE INDEX storage_recovery_entry_owner ON storage_recovery_entries(catalog,category,owner_id,id,position);

CREATE TABLE storage_objects (
    namespace_id UUID NOT NULL,
    payload_id UUID NOT NULL,
    path_hash BYTEA NOT NULL CHECK(octet_length(path_hash)=32),
    path TEXT NOT NULL,
    revision BIGINT NOT NULL DEFAULT 0 CHECK(revision>=0),
    head UUID REFERENCES storage_payloads(operation),
    pending UUID REFERENCES storage_payloads(operation),
    modified BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT storage_object_path_size CHECK(octet_length(path)<=1024),
    PRIMARY KEY(namespace_id,payload_id),
    UNIQUE(namespace_id,path_hash)
);

CREATE TABLE storage_object_writes (
    operation UUID NOT NULL PRIMARY KEY REFERENCES storage_payloads(operation),
    owner UUID NOT NULL,
    condition JSONB NOT NULL,
    previous UUID REFERENCES storage_payloads(operation)
);

ALTER TABLE raw_sources DROP CONSTRAINT raw_sources_medium_check;
UPDATE raw_sources SET medium='shared' WHERE medium='shared_s3';
ALTER TABLE raw_sources ADD CONSTRAINT raw_sources_medium_check CHECK(medium IN ('local','memory','shared'));

CREATE INDEX storage_objects_listing ON storage_objects(namespace_id,path COLLATE "C") WHERE head IS NOT NULL;

CREATE TABLE storage_reservations (
    operation UUID NOT NULL,
    media_id UUID NOT NULL,
    cluster_id UUID NOT NULL,
    bytes BIGINT NOT NULL CHECK(bytes>0),
    accounting_boot UUID,
    accounting_revision BIGINT NOT NULL DEFAULT 0 CHECK(accounting_revision>=0),
    complete BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY(operation,media_id),
    CONSTRAINT storage_reservation_payload FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_reservation_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id)
);

CREATE INDEX storage_reservation_totals ON storage_reservations(cluster_id,media_id);
CREATE INDEX storage_reservation_settlement ON storage_reservations(media_id,complete,accounting_boot,accounting_revision);

CREATE TABLE storage_journal_sources (
    operation UUID NOT NULL PRIMARY KEY,
    namespace_id UUID NOT NULL,
    path TEXT NOT NULL,
    revision BIGINT NOT NULL DEFAULT 1 CHECK(revision>0),
    allocated_revision BIGINT NOT NULL DEFAULT 0 CHECK(allocated_revision>=0),
    cursor_id UUID NOT NULL,
    file_id UUID,
    published_revision BIGINT NOT NULL DEFAULT 0 CHECK(published_revision>=0),
    CONSTRAINT storage_journal_source_payload FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_journal_source_file FOREIGN KEY(file_id) REFERENCES journal_files(id) ON DELETE SET NULL
);

CREATE INDEX storage_journal_pending ON storage_journal_sources(namespace_id,allocated_revision,revision,operation);

CREATE TABLE storage_journal_publications (
    id UUID NOT NULL PRIMARY KEY,
    namespace_id UUID NOT NULL,
    cluster_id UUID NOT NULL,
    revision BIGINT NOT NULL CHECK(revision>0),
    manifest_revision BIGINT NOT NULL CHECK(manifest_revision>0),
    proof JSONB NOT NULL,
    settled BOOLEAN NOT NULL DEFAULT FALSE,
    CONSTRAINT storage_journal_publication_revision UNIQUE(namespace_id,revision)
);

CREATE TABLE storage_journal_receipts (
    namespace_id UUID NOT NULL,
    media_id UUID NOT NULL,
    revision BIGINT NOT NULL CHECK(revision>=0),
    PRIMARY KEY(namespace_id,media_id)
);

ALTER TABLE journal_snapshots ADD COLUMN checkpoint_body BYTEA;
ALTER TABLE journal_snapshots ADD COLUMN checkpoint_size BIGINT NOT NULL DEFAULT 0;
UPDATE journal_snapshots SET checkpoint_size=index_size;

CREATE TABLE storage_recovery_files (
    catalog UUID NOT NULL,
    operation UUID NOT NULL,
    path_hash BYTEA NOT NULL,
    path TEXT NOT NULL,
    publication_revision BIGINT NOT NULL,
    through_sequence BIGINT NOT NULL,
    retired BOOLEAN NOT NULL DEFAULT FALSE,
    part JSONB NOT NULL,
    decoded JSONB,
    CONSTRAINT storage_recovery_file_id PRIMARY KEY(catalog,operation),
    CONSTRAINT storage_recovery_file_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE,
    CONSTRAINT storage_recovery_file_revision CHECK(publication_revision>0),
    CONSTRAINT storage_recovery_file_sequence CHECK(through_sequence>=0),
    CONSTRAINT storage_recovery_file_hash CHECK(octet_length(path_hash)=32)
);

CREATE INDEX storage_recovery_file_path ON storage_recovery_files(catalog,path_hash,publication_revision);

CREATE INDEX storage_payload_collection ON storage_payloads(namespace_id,state,collect_after,operation);

CREATE TABLE storage_repairs (
    id UUID NOT NULL PRIMARY KEY,
    operation UUID NOT NULL,
    sequence BIGINT NOT NULL,
    original_receipt JSONB NOT NULL,
    candidate_id UUID,
    candidate JSONB,
    state VARCHAR(16) NOT NULL DEFAULT 'queued',
    original_removed BOOLEAN NOT NULL DEFAULT FALSE,
    candidate_removed BOOLEAN NOT NULL DEFAULT FALSE,
    protected_until BIGINT NOT NULL DEFAULT 0 CHECK(protected_until>=0),
    collecting BOOLEAN NOT NULL DEFAULT FALSE,
    CONSTRAINT storage_repair_payload FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_repair_state CHECK(state::text IN ('queued','healthy','writing','installed'))
);

CREATE INDEX storage_repair_operation ON storage_repairs(operation,state,id);

CREATE TABLE upload_staging (
    upload_id uuid PRIMARY KEY REFERENCES uploads(id) ON DELETE CASCADE,
    storage_id uuid REFERENCES storages(id),
    policy_revision bigint NOT NULL CHECK(policy_revision>0),
    tail_upload text NOT NULL CHECK(tail_upload IN ('immediate','on_demand_timeout','on_demand')),
    tail_wait_seconds bigint NOT NULL CHECK(tail_wait_seconds>0)
);
CREATE INDEX upload_staging_storage ON upload_staging(storage_id);

INSERT INTO upload_staging(upload_id,storage_id,policy_revision,tail_upload,tail_wait_seconds)
SELECT u.id,CASE WHEN m.deployment_mode='single' THEN NULL ELSE coalesce(NULLIF(r.value->>'staging_storage_id','')::uuid,b.storage_id) END,r.revision,'immediate',600
FROM uploads u JOIN buckets b ON b.id=u.bucket_id CROSS JOIN mokyu_meta m JOIN runtime_settings r ON r.section='uploads'
WHERE u.state IN ('active','completing');

CREATE TABLE multipart_carriers (
    location_id uuid NOT NULL PRIMARY KEY,
    upload_id uuid REFERENCES uploads(id) ON DELETE SET NULL,
    stream_id uuid REFERENCES streams(id) ON DELETE SET NULL,
    storage_id uuid NOT NULL REFERENCES storages(id),
    created_at BIGINT NOT NULL,
    UNIQUE(upload_id,stream_id)
);
CREATE INDEX multipart_carriers_storage ON multipart_carriers(storage_id,created_at);
CREATE INDEX multipart_carriers_stream ON multipart_carriers(stream_id);

CREATE TABLE multipart_tails (
    fragment_id uuid NOT NULL PRIMARY KEY,
    upload_id uuid NOT NULL,
    node_id uuid NOT NULL,
    created_at BIGINT NOT NULL,
    object_key TEXT NOT NULL UNIQUE,
    requested BOOLEAN NOT NULL DEFAULT FALSE,
    token uuid,
    retry_at BIGINT NOT NULL DEFAULT 0,
    source_error TEXT,
    FOREIGN KEY (fragment_id) REFERENCES fragments(id) ON DELETE CASCADE,
    FOREIGN KEY (upload_id) REFERENCES uploads(id) ON DELETE CASCADE,
    FOREIGN KEY (node_id) REFERENCES nodes(id)
);
CREATE INDEX multipart_tails_owner ON multipart_tails(node_id,requested,retry_at,created_at);
CREATE INDEX multipart_tails_upload ON multipart_tails(upload_id);

CREATE FUNCTION notify_multipart_tail() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('mokyu_tasks','work:'||NEW.node_id::text);
    RETURN NEW;
END;
$$;
CREATE TRIGGER multipart_tail_requested AFTER UPDATE OF requested ON multipart_tails
FOR EACH ROW WHEN (NEW.requested AND NOT OLD.requested) EXECUTE FUNCTION notify_multipart_tail();

CREATE TABLE node_handoffs (
    node_id uuid PRIMARY KEY,
    operation uuid NOT NULL,
    revision BIGINT NOT NULL CHECK(revision>0),
    state TEXT NOT NULL CHECK(state IN ('serving','preparing','offline_ready','resuming')),
    FOREIGN KEY (node_id) REFERENCES nodes(id) ON DELETE CASCADE
);

CREATE FUNCTION notify_node_handoff() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('mokyu_tasks','node-state');
    PERFORM pg_notify('mokyu_tasks','work:'||NEW.node_id::text);
    RETURN NEW;
END;
$$;
CREATE TRIGGER node_handoff_changed AFTER INSERT OR UPDATE ON node_handoffs
FOR EACH ROW EXECUTE FUNCTION notify_node_handoff();

CREATE TABLE storage_backups (
    id UUID NOT NULL PRIMARY KEY,
    operation UUID NOT NULL,
    ordinal SMALLINT NOT NULL,
    verify_since BIGINT NOT NULL DEFAULT 0,
    storage_group VARCHAR(128),
    created_at BIGINT NOT NULL,
    verified_at BIGINT,
    CONSTRAINT storage_backup_payload FOREIGN KEY(operation) REFERENCES storage_payloads(operation),
    CONSTRAINT storage_backup_ordinal UNIQUE(operation,ordinal),
    CONSTRAINT storage_backup_domain UNIQUE(operation,storage_group),
    CONSTRAINT storage_backup_bounds CHECK(ordinal>=0 AND ordinal<256)
);

CREATE INDEX storage_backup_debt ON storage_backups(verified_at,created_at,id);

CREATE TABLE storage_backup_files (
    backup_id UUID NOT NULL,
    sequence BIGINT NOT NULL,
    shard SMALLINT NOT NULL,
    media_id UUID NOT NULL,
    receipt JSONB NOT NULL,
    verified_at BIGINT,
    PRIMARY KEY(backup_id,sequence,shard),
    CONSTRAINT storage_backup_file_slot FOREIGN KEY(backup_id) REFERENCES storage_backups(id)
);

CREATE INDEX storage_backup_recheck ON storage_backup_files(backup_id,verified_at,sequence,shard);

CREATE INDEX storage_backup_location ON storage_backup_files(media_id,backup_id);

CREATE TABLE storage_backup_scans (
    cluster_id UUID NOT NULL PRIMARY KEY,
    after_id UUID NOT NULL,
    verify_since BIGINT NOT NULL DEFAULT 0,
    through_id UUID NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    last_served BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT storage_backup_scan_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id) ON DELETE CASCADE
);

CREATE INDEX storage_backup_scan_payload ON storage_payloads(cluster_id,state,operation);

CREATE TABLE storage_recovery_objects (
    catalog UUID NOT NULL,
    path_hash BYTEA NOT NULL,
    path TEXT NOT NULL,
    revision BIGINT NOT NULL,
    published BOOLEAN NOT NULL,
    intent JSONB NOT NULL,
    PRIMARY KEY(catalog,path_hash),
    CONSTRAINT storage_recovery_object_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE
);

CREATE TABLE storage_recovery_shards (
    catalog UUID NOT NULL,
    operation UUID NOT NULL,
    sequence BIGINT NOT NULL,
    copy_index SMALLINT NOT NULL,
    shard_index SMALLINT NOT NULL,
    receipt JSONB NOT NULL,
    PRIMARY KEY(catalog,operation,sequence,shard_index,copy_index),
    CONSTRAINT storage_recovery_shard_catalog FOREIGN KEY(catalog) REFERENCES storage_recovery_catalogs(id) ON DELETE CASCADE
);

CREATE TABLE storage_member_moves (
    id UUID NOT NULL PRIMARY KEY,
    cluster_id UUID NOT NULL,
    group_id UUID NOT NULL,
    source_media UUID NOT NULL,
    target_media UUID NOT NULL,
    state TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    checked_at BIGINT NOT NULL DEFAULT 0,
    bytes_per_second BIGINT NOT NULL,
    handoff_operation UUID,
    interrupted BOOLEAN NOT NULL DEFAULT FALSE,
    copy_token UUID,
    io_only_until BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT storage_move_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id),
    CONSTRAINT storage_move_state CHECK(state IN ('moving','paused','reverting','cleaning','undo_cleanup','completed','cancelled')),
    CONSTRAINT storage_move_members CHECK(source_media<>target_media AND bytes_per_second>0)
);

CREATE INDEX storage_move_due ON storage_member_moves(state,checked_at,id);
CREATE INDEX storage_move_source ON storage_member_moves(cluster_id,source_media,state);
CREATE INDEX storage_move_target ON storage_member_moves(cluster_id,target_media,state);

CREATE TABLE storage_backup_moves (
    job_id UUID NOT NULL,
    backup_id UUID NOT NULL,
    sequence INTEGER NOT NULL,
    shard INTEGER NOT NULL,
    receipt JSONB NOT NULL,
    copied BOOLEAN NOT NULL DEFAULT FALSE,
    removed BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY(job_id,backup_id,sequence,shard),
    CONSTRAINT storage_backup_move_job FOREIGN KEY(job_id) REFERENCES storage_member_moves(id),
    CONSTRAINT storage_backup_move_slot FOREIGN KEY(backup_id) REFERENCES storage_backups(id)
);

CREATE TABLE storage_cluster_runs (
    id UUID NOT NULL PRIMARY KEY,
    cluster_id UUID NOT NULL,
    media_id UUID,
    revision BIGINT NOT NULL,
    layout JSONB NOT NULL,
    kind TEXT NOT NULL,
    state TEXT NOT NULL,
    cursor_id UUID NOT NULL,
    ceiling UUID NOT NULL,
    check_token UUID,
    lease_until BIGINT NOT NULL DEFAULT 0,
    checked BIGINT NOT NULL DEFAULT 0,
    byte_count BIGINT NOT NULL DEFAULT 0,
    bytes_per_second BIGINT NOT NULL,
    last_error TEXT,
    backup_group TEXT,
    CONSTRAINT storage_run_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id),
    CONSTRAINT storage_run_kind CHECK(kind IN ('rebuild','scrub','sync')),
    CONSTRAINT storage_run_state CHECK(state IN ('objects','snapshots','completed','cancelled'))
);

CREATE INDEX storage_run_due ON storage_cluster_runs(state,lease_until,id);
CREATE INDEX storage_run_cluster ON storage_cluster_runs(cluster_id,state);

CREATE TABLE storage_run_snapshots (
    run_id UUID NOT NULL,
    storage_id UUID NOT NULL,
    snapshot_id UUID NOT NULL,
    PRIMARY KEY(run_id,storage_id),
    CONSTRAINT storage_run_snapshot_job FOREIGN KEY(run_id) REFERENCES storage_cluster_runs(id)
);

CREATE INDEX storage_backup_scan_due ON storage_backup_scans(last_served,cluster_id);
CREATE INDEX storage_backup_scan_window ON storage_payloads(cluster_id,operation);

CREATE TABLE storage_backup_discards (
    media_id UUID NOT NULL,
    fragment_id UUID NOT NULL,
    receipt JSONB NOT NULL,
    ready_at BIGINT NOT NULL,
    token UUID,
    removed BOOLEAN NOT NULL DEFAULT FALSE,
    witness_media uuid NOT NULL,
    PRIMARY KEY(media_id,fragment_id)
);

CREATE INDEX storage_backup_discard_due ON storage_backup_discards(removed,ready_at,media_id,fragment_id);

CREATE INDEX storage_move_handoff ON storage_member_moves(handoff_operation,state);

CREATE INDEX storage_backup_discard_media_due ON storage_backup_discards(media_id,((receipt #>> '{header,cluster}')::uuid),ready_at,fragment_id) WHERE NOT removed;

CREATE FUNCTION storage_discard_witness(target uuid, saved jsonb)
RETURNS TABLE (backup_id uuid, media_id uuid, receipt jsonb, verified_at bigint)
LANGUAGE sql STABLE AS $$
    SELECT f.backup_id, f.media_id, f.receipt, f.verified_at
    FROM storage_backups b
    JOIN storage_backup_files f ON f.backup_id=b.id
        AND f.sequence=(saved #>> '{header,sequence}')::bigint
        AND f.shard=(saved #>> '{header,shard}')::integer
    WHERE b.operation=(saved #>> '{header,operation}')::uuid AND EXISTS (
        SELECT 1 FROM storage_backup_moves m JOIN storage_member_moves j ON j.id=m.job_id
        WHERE m.backup_id=f.backup_id AND m.sequence=f.sequence AND m.shard=f.shard
            AND j.cluster_id=(saved #>> '{header,cluster}')::uuid AND m.removed AND m.receipt=saved
            AND ((m.copied AND j.source_media=target)
                OR (NOT m.copied AND j.target_media=target AND f.verified_at IS NOT NULL))
    )
    ORDER BY (f.media_id=target) DESC, f.backup_id LIMIT 1
$$;

CREATE FUNCTION storage_discard_dependency(target uuid, saved jsonb) RETURNS uuid
LANGUAGE sql STABLE AS $$
    SELECT CASE WHEN target=(saved #>> '{header,media}')::uuid THEN target
        ELSE coalesce((SELECT w.media_id FROM storage_discard_witness(target,saved) w),target) END
$$;

-- A discard can be queued in the same transaction that marks its move removed.
-- Serialize that lookup with changes to this object's backup mapping in other transactions.
CREATE FUNCTION lock_storage_discard_dependency(op uuid) RETURNS void
LANGUAGE sql VOLATILE STRICT AS $$
    SELECT pg_advisory_xact_lock(hashtextextended('mokyu:discard:' || op::text,0))
$$;

CREATE FUNCTION set_storage_discard_dependency() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND NEW.removed THEN
        RETURN NEW;
    END IF;
    IF NEW.media_id=(NEW.receipt #>> '{header,media}')::uuid THEN
        NEW.witness_media := NEW.media_id;
    ELSE
        PERFORM lock_storage_discard_dependency((NEW.receipt #>> '{header,operation}')::uuid);
        NEW.witness_media := storage_discard_dependency(NEW.media_id,NEW.receipt);
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION refresh_storage_discard_dependencies() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    slot_id uuid;
    seq bigint;
    shard_no integer;
    op uuid;
BEGIN
    IF TG_OP='DELETE' THEN
        slot_id := OLD.backup_id;
        seq := OLD.sequence;
        shard_no := OLD.shard;
    ELSE
        slot_id := NEW.backup_id;
        seq := NEW.sequence;
        shard_no := NEW.shard;
    END IF;
    SELECT operation INTO STRICT op FROM storage_backups WHERE id=slot_id;
    PERFORM lock_storage_discard_dependency(op);
    WITH dependencies AS MATERIALIZED (
        SELECT d.media_id,d.fragment_id,storage_discard_dependency(d.media_id,d.receipt) AS witness
        FROM storage_backup_discards d
        WHERE NOT d.removed AND d.media_id<>(d.receipt #>> '{header,media}')::uuid
            AND (d.receipt #>> '{header,operation}')::uuid=op
            AND (d.receipt #>> '{header,sequence}')::bigint=seq
            AND (d.receipt #>> '{header,shard}')::integer=shard_no
    )
    UPDATE storage_backup_discards d SET witness_media=c.witness FROM dependencies c
    WHERE d.media_id=c.media_id AND d.fragment_id=c.fragment_id AND NOT d.removed
        AND d.witness_media IS DISTINCT FROM c.witness;
    RETURN NULL;
END;
$$;

CREATE TRIGGER storage_discard_dependency BEFORE INSERT OR UPDATE OF media_id,receipt,removed ON storage_backup_discards
FOR EACH ROW EXECUTE FUNCTION set_storage_discard_dependency();
CREATE TRIGGER storage_discard_file_presence AFTER INSERT OR DELETE ON storage_backup_files
FOR EACH ROW EXECUTE FUNCTION refresh_storage_discard_dependencies();
CREATE TRIGGER storage_discard_file_mapping AFTER UPDATE OF media_id,verified_at ON storage_backup_files
FOR EACH ROW WHEN (OLD.media_id<>NEW.media_id OR (OLD.verified_at IS NULL)<>(NEW.verified_at IS NULL))
EXECUTE FUNCTION refresh_storage_discard_dependencies();
CREATE TRIGGER storage_discard_move_insert AFTER INSERT ON storage_backup_moves
FOR EACH ROW WHEN (NEW.removed) EXECUTE FUNCTION refresh_storage_discard_dependencies();
CREATE TRIGGER storage_discard_move_delete AFTER DELETE ON storage_backup_moves
FOR EACH ROW WHEN (OLD.removed) EXECUTE FUNCTION refresh_storage_discard_dependencies();
CREATE TRIGGER storage_discard_move_state AFTER UPDATE OF copied,removed,receipt ON storage_backup_moves
FOR EACH ROW WHEN (OLD.removed OR NEW.removed) EXECUTE FUNCTION refresh_storage_discard_dependencies();

CREATE INDEX storage_backup_discard_dependencies ON storage_backup_discards(
    ((receipt #>> '{header,operation}')::uuid),
    ((receipt #>> '{header,sequence}')::bigint),
    ((receipt #>> '{header,shard}')::integer)
) WHERE NOT removed AND media_id<>(receipt #>> '{header,media}')::uuid;
CREATE INDEX storage_backup_discard_witness_due ON storage_backup_discards(
    media_id,((receipt #>> '{header,cluster}')::uuid),witness_media,ready_at,fragment_id
) WHERE NOT removed;

UPDATE mokyu_meta SET schema_version=20261114060500 WHERE singleton;
