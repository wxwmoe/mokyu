ALTER TABLE bucket_change_gates ADD COLUMN journal_mode SMALLINT NOT NULL DEFAULT 0 CHECK (journal_mode IN (0,1,2));

CREATE TABLE journal_buckets (
    bucket_id BINARY(16) PRIMARY KEY,
    storage_id BINARY(16) NOT NULL,
    bucket_name VARCHAR(128) NOT NULL,
    generation BIGINT NOT NULL DEFAULT 1 CHECK (generation > 0),
    last_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
    published_seq BIGINT NOT NULL DEFAULT 0,
    CHECK (published_seq >= 0 AND published_seq <= last_seq),
    scanning BOOLEAN NOT NULL DEFAULT TRUE,
    scan_after VARBINARY(1024),
    scan_until VARBINARY(1024),
    dirty BOOLEAN NOT NULL DEFAULT FALSE,
    prepared_generation BIGINT NOT NULL DEFAULT 0,
    prepare_error VARCHAR(1024),
    flush_seq BIGINT NOT NULL DEFAULT 0,
    confirmed_log_bytes BIGINT NOT NULL DEFAULT 0,
    CHECK (prepared_generation>=0),
    CHECK (flush_seq>=0),
    FOREIGN KEY (storage_id) REFERENCES storages(id)
);
CREATE INDEX journal_buckets_storage ON journal_buckets(storage_id,bucket_id);
CREATE INDEX journal_buckets_scan ON journal_buckets(scanning,bucket_id);

CREATE TABLE journal_entries (
    encrypt_frames BOOLEAN NOT NULL DEFAULT FALSE,
    bucket_id BINARY(16) NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    generation BIGINT NOT NULL CHECK (generation > 0),
    operation VARCHAR(8) NOT NULL CHECK (operation IN ('start','ready','put','delete','pause','resume','drop')),
    object_key VARBINARY(1024),
    stream_id BIGINT,
    payload_revision BIGINT,
    attributes JSON,
    recorded_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (bucket_id,seq),
    FOREIGN KEY (bucket_id) REFERENCES journal_buckets(bucket_id),
    FOREIGN KEY (stream_id) REFERENCES streams(id)
);
CREATE INDEX journal_entries_stream ON journal_entries(stream_id);

CREATE TRIGGER journal_insert AFTER INSERT ON objects FOR EACH ROW
BEGIN
    DECLARE mode_value SMALLINT DEFAULT 0;
    IF NEW.stream_id IS NOT NULL THEN
        SELECT journal_mode INTO mode_value FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id LOCK IN SHARE MODE;
        IF mode_value=2 THEN
            UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.bucket_id AND NOT dirty;
        ELSEIF mode_value=1 THEN
            UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.bucket_id;
            INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes)
        SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=j.storage_id),j.bucket_id,j.last_seq,j.generation,'put',NEW.object_key,NEW.stream_id,
            s.payload_revision,CASE WHEN s.id IS NOT NULL THEN JSON_OBJECT('size',s.size,'etag',s.etag,'metadata',JSON_EXTRACT(s.metadata,'$'),'checksums',JSON_EXTRACT(s.checksums,'$'),'payload',s.payload_type,'modified_us',TIMESTAMPDIFF(MICROSECOND,'1970-01-01',s.touched_at)) END
        FROM journal_buckets j LEFT JOIN streams s ON s.id=NEW.stream_id
        WHERE j.bucket_id=NEW.bucket_id;
        END IF;
    END IF;
END;

CREATE TRIGGER journal_update AFTER UPDATE ON objects FOR EACH ROW
BEGIN
    DECLARE mode_value SMALLINT DEFAULT 0;
    IF NOT (OLD.stream_id <=> NEW.stream_id) THEN
        SELECT journal_mode INTO mode_value FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id LOCK IN SHARE MODE;
        IF mode_value=2 THEN
            UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.bucket_id AND NOT dirty;
        ELSEIF mode_value=1 THEN
            UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.bucket_id;
            INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes)
        SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=j.storage_id),j.bucket_id,j.last_seq,j.generation,CASE WHEN NEW.stream_id IS NULL THEN 'delete' ELSE 'put' END,NEW.object_key,NEW.stream_id,
            s.payload_revision,CASE WHEN s.id IS NOT NULL THEN JSON_OBJECT('size',s.size,'etag',s.etag,'metadata',JSON_EXTRACT(s.metadata,'$'),'checksums',JSON_EXTRACT(s.checksums,'$'),'payload',s.payload_type,'modified_us',TIMESTAMPDIFF(MICROSECOND,'1970-01-01',s.touched_at)) END
        FROM journal_buckets j LEFT JOIN streams s ON s.id=NEW.stream_id
        WHERE j.bucket_id=NEW.bucket_id;
        END IF;
    END IF;
END;

CREATE TRIGGER journal_delete AFTER DELETE ON objects FOR EACH ROW
BEGIN
    DECLARE mode_value SMALLINT DEFAULT 0;
    IF OLD.stream_id IS NOT NULL THEN
        SELECT journal_mode INTO mode_value FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id LOCK IN SHARE MODE;
        IF mode_value=2 THEN
            UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=OLD.bucket_id AND NOT dirty;
        ELSEIF mode_value=1 THEN
            UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=OLD.bucket_id;
            INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes)
        SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=j.storage_id),j.bucket_id,j.last_seq,j.generation,'delete',OLD.object_key,NULL,
            NULL,NULL
        FROM journal_buckets j
        WHERE j.bucket_id=OLD.bucket_id;
        END IF;
    END IF;
END;

CREATE TRIGGER journal_stream AFTER UPDATE ON streams FOR EACH ROW
BEGIN
    DECLARE mode_value SMALLINT DEFAULT 0;
    IF (OLD.payload_revision<>NEW.payload_revision OR NOT (OLD.metadata <=> NEW.metadata) OR NOT (OLD.checksums <=> NEW.checksums) OR OLD.etag<>NEW.etag OR OLD.size<>NEW.size) AND EXISTS (SELECT 1 FROM objects WHERE bucket_id=NEW.bucket_id AND object_key=NEW.object_key AND stream_id=NEW.id) THEN
        SELECT journal_mode INTO mode_value FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id LOCK IN SHARE MODE;
        IF mode_value=2 THEN
            UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.bucket_id AND NOT dirty;
        ELSEIF mode_value=1 THEN
            UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.bucket_id;
            INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes)
        SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=j.storage_id),j.bucket_id,j.last_seq,j.generation,'put',NEW.object_key,NEW.id,
            NEW.payload_revision,JSON_OBJECT('size',NEW.size,'etag',NEW.etag,'metadata',JSON_EXTRACT(NEW.metadata,'$'),'checksums',JSON_EXTRACT(NEW.checksums,'$'),'payload',NEW.payload_type,'modified_us',TIMESTAMPDIFF(MICROSECOND,'1970-01-01',NEW.touched_at))
        FROM journal_buckets j
        WHERE j.bucket_id=NEW.bucket_id;
        END IF;
    END IF;
END;

CREATE TRIGGER journal_drop BEFORE DELETE ON buckets FOR EACH ROW
BEGIN
    DECLARE mode_value SMALLINT DEFAULT 0;
    SELECT journal_mode INTO mode_value FROM bucket_change_gates WHERE bucket_id=OLD.id FOR UPDATE;
    IF mode_value>0 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1,scanning=FALSE,scan_after=NULL,scan_until=NULL WHERE bucket_id=OLD.id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,generation,seq,operation)
            SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=journal_buckets.storage_id),bucket_id,generation,last_seq,'drop' FROM journal_buckets WHERE bucket_id=OLD.id;
    END IF;
END;

CREATE TABLE journal_stores (
    storage_id BINARY(16) NOT NULL PRIMARY KEY,
    policy JSON NOT NULL,
    pending_policy JSON,
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision > 0),
    descriptor JSON,
    marker_installed BOOLEAN NOT NULL DEFAULT FALSE,
    emitted_seq BIGINT NOT NULL DEFAULT 0 CHECK (emitted_seq >= 0),
    seal_digest BINARY(32),
    allocated_seq BIGINT NOT NULL DEFAULT 0 CHECK (allocated_seq >= 0),
    allocated_digest BINARY(32),
    open_file BINARY(16),
    last_bucket BINARY(16),
    lease_token BINARY(16),
    lease_until DATETIME(6),
    flush_requested BOOLEAN NOT NULL DEFAULT FALSE,
    confirmed_at DATETIME(6),
    last_error VARCHAR(1024),
    snapshot_id BINARY(16),
    snapshot_revision BIGINT NOT NULL DEFAULT 0,
    snapshot_log_bytes BIGINT NOT NULL DEFAULT 0,
    snapshot_auto_due BOOLEAN NOT NULL DEFAULT FALSE,
    snapshot_delete_bytes BIGINT NOT NULL DEFAULT 0,
    snapshot_invalid_bytes BIGINT NOT NULL DEFAULT 0,
    snapshot_token BINARY(16),
    snapshot_lease_until DATETIME(6),
    snapshot_gc_error TEXT,
    FOREIGN KEY (storage_id) REFERENCES storages(id)
);

CREATE TABLE journal_files (
    encrypt_frames BOOLEAN NOT NULL DEFAULT FALSE,
    id BINARY(16) NOT NULL PRIMARY KEY,
    storage_id BINARY(16) NOT NULL,
    epoch BINARY(16) NOT NULL,
    first_seq BIGINT NOT NULL CHECK (first_seq > 0),
    last_seq BIGINT NOT NULL,
    previous_digest BINARY(32) NOT NULL,
    digest BINARY(32) NOT NULL,
    byte_count BIGINT NOT NULL DEFAULT 0 CHECK (byte_count >= 0),
    oldest_at DATETIME(6) NOT NULL,
    part_cut BIGINT NOT NULL DEFAULT 0 CHECK (part_cut>=0),
    part_since_us BIGINT,
    upload_opened_at DATETIME(6),
    mode VARCHAR(16) NOT NULL CHECK (mode IN ('put','multipart')),
    state VARCHAR(16) NOT NULL CHECK (state IN ('open','sealed','published','gc','gone')),
    opened_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    upload_id VARCHAR(1024),
    etag VARCHAR(255),
    object_version VARCHAR(1024),
    confirmed_at DATETIME(6),
    FOREIGN KEY (storage_id) REFERENCES journal_stores(storage_id),
    UNIQUE (storage_id,epoch,first_seq)
);
CREATE INDEX journal_files_state ON journal_files(storage_id,state,first_seq);

CREATE TABLE journal_file_frames (
    file_id BINARY(16) NOT NULL,
    byte_offset BIGINT NOT NULL,
    encoded LONGBLOB NOT NULL,
    PRIMARY KEY (file_id,byte_offset),
    FOREIGN KEY (file_id) REFERENCES journal_files(id)
);

CREATE TABLE journal_file_entries (
    file_id BINARY(16) NOT NULL,
    bucket_id BINARY(16) NOT NULL,
    seq BIGINT NOT NULL,
    byte_offset BIGINT NOT NULL CHECK (byte_offset >= 0),
    encoded_bytes BIGINT NOT NULL CHECK (encoded_bytes > 0),
    page INTEGER NOT NULL,
    final_page BOOLEAN NOT NULL,
    part_number INTEGER,
    PRIMARY KEY (file_id,bucket_id,seq,page,byte_offset),
    FOREIGN KEY (file_id) REFERENCES journal_files(id),
    FOREIGN KEY (bucket_id,seq) REFERENCES journal_entries(bucket_id,seq)
);
CREATE INDEX journal_file_entry ON journal_file_entries(bucket_id,seq);

CREATE TABLE journal_parts (
    file_id BINARY(16) NOT NULL,
    number INTEGER NOT NULL CHECK (number BETWEEN 1 AND 10000),
    byte_offset BIGINT NOT NULL CHECK (byte_offset >= 0),
    byte_count BIGINT NOT NULL CHECK (byte_count > 0),
    digest BINARY(32) NOT NULL,
    etag VARCHAR(255),
    PRIMARY KEY (file_id,number),
    FOREIGN KEY (file_id) REFERENCES journal_files(id)
);

CREATE TABLE journal_dictionary (
    storage_id BINARY(16) NOT NULL,
    epoch BINARY(16) NOT NULL,
    identity_hash BINARY(32) NOT NULL,
    content_hash BINARY(32) NOT NULL,
    first_file BINARY(16) NOT NULL,
    PRIMARY KEY (storage_id,epoch,identity_hash),
    FOREIGN KEY (first_file) REFERENCES journal_files(id)
);

CREATE TABLE journal_drafts (
    bucket_id BINARY(16) NOT NULL,
    seq BIGINT NOT NULL,
    page INTEGER NOT NULL,
    end_offset BIGINT NOT NULL,
    range_count BIGINT NOT NULL,
    range_digest BINARY(32) NOT NULL,
    source_revision BIGINT,
    final_page BOOLEAN NOT NULL,
    ready_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    assigned BOOLEAN NOT NULL DEFAULT FALSE,
    encrypted LONGBLOB NOT NULL,
    PRIMARY KEY (bucket_id,seq,page),
    FOREIGN KEY (bucket_id,seq) REFERENCES journal_entries(bucket_id,seq)
);

CREATE INDEX journal_draft_queue ON journal_drafts(assigned,bucket_id,seq,page);
CREATE INDEX journal_complete_draft ON journal_drafts(bucket_id,seq,final_page);

CREATE TABLE journal_holds (
    bucket_id BINARY(16) NOT NULL,
    seq BIGINT NOT NULL,
    storage_id BINARY(16) NOT NULL,
    unit VARCHAR(16) NOT NULL CHECK (unit IN ('chunk','pack','raw','fragment')),
    address BINARY(16) NOT NULL,
    block_key BINARY(16),
    PRIMARY KEY (bucket_id,seq,storage_id,unit,address),
    FOREIGN KEY (bucket_id,seq) REFERENCES journal_entries(bucket_id,seq),
    FOREIGN KEY (storage_id) REFERENCES storages(id),
    FOREIGN KEY (block_key) REFERENCES managed_keys(id)
);
CREATE INDEX journal_held_address ON journal_holds(storage_id,unit,address);
CREATE INDEX journal_held_identity ON journal_holds(address,unit);
CREATE INDEX journal_held_key ON journal_holds(block_key);

ALTER TABLE managed_keys ADD COLUMN recovery_read_only BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE journal_recoveries (
    id BINARY(16) NOT NULL PRIMARY KEY,
    state VARCHAR(128) NOT NULL CHECK (state IN ('locked','preview','queued','verifying','importing','claiming','completed','failed','cancelled')),
    source LONGBLOB NOT NULL,
    selection JSON,
    progress JSON NOT NULL,
    error_detail VARCHAR(1024),
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision>0),
    source_storage BINARY(16) NOT NULL,
    target_storage BINARY(16),
    lease_token BINARY(16),
    lease_until DATETIME(6),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
);
CREATE INDEX journal_recoveries_work ON journal_recoveries(state,created_at);
CREATE INDEX journal_recoveries_source ON journal_recoveries(source_storage,state);

CREATE TABLE journal_restore_buckets (
    job BINARY(16) NOT NULL,
    source_bucket BINARY(16) NOT NULL,
    target_bucket BINARY(16) NOT NULL UNIQUE,
    target_name VARCHAR(128) NOT NULL,
    generation BIGINT NOT NULL,
    watermark BIGINT NOT NULL,
    state VARCHAR(128) NOT NULL CHECK (state IN ('planned','building','published')),
    next_key VARBINARY(1024),
    restored_objects BIGINT NOT NULL DEFAULT 0,
    restored_bytes BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (job,source_bucket),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
);

CREATE TABLE journal_restore_materials (
    job BINARY(16) NOT NULL,
    identity_hash BINARY(32) NOT NULL,
    unit VARCHAR(16) NOT NULL,
    address BINARY(16) NOT NULL,
    native_id BIGINT NOT NULL,
    content_hash BINARY(32) NOT NULL,
    PRIMARY KEY (job,identity_hash),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
);

CREATE INDEX journal_restore_addresses ON journal_restore_materials(address);

CREATE TABLE journal_restore_items (
    job BINARY(16) NOT NULL,
    source_bucket BINARY(16) NOT NULL,
    object_key VARBINARY(1024) NOT NULL,
    size BIGINT NOT NULL,
    etag VARCHAR(128) NOT NULL,
    metadata JSON NOT NULL,
    checksums JSON NOT NULL,
    payload VARCHAR(128) NOT NULL,
    modified_us BIGINT NOT NULL,
    content_type TEXT NOT NULL,
    category VARCHAR(128) NOT NULL,
    PRIMARY KEY (job,source_bucket,object_key),
    FOREIGN KEY (job,source_bucket) REFERENCES journal_restore_buckets(job,source_bucket)
);

CREATE TABLE journal_restore_ranges (
    job BINARY(16) NOT NULL,
    source_bucket BINARY(16) NOT NULL,
    object_key VARBINARY(1024) NOT NULL,
    offset_bytes BIGINT NOT NULL,
    length BIGINT NOT NULL,
    source_offset BIGINT NOT NULL,
    kind VARCHAR(128) NOT NULL CHECK (kind IN ('raw','chunk','fragment')),
    native_id BIGINT NOT NULL,
    PRIMARY KEY (job,source_bucket,object_key,offset_bytes),
    FOREIGN KEY (job,source_bucket,object_key) REFERENCES journal_restore_items(job,source_bucket,object_key) ON DELETE CASCADE
);

CREATE TABLE journal_restore_scopes (
    storage_id BINARY(16) NOT NULL,
    job BINARY(16) NOT NULL,
    protect_unknown BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (storage_id,job),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
);

CREATE TABLE journal_restore_orphans (
    job BINARY(16) NOT NULL,
    address BINARY(16) NOT NULL,
    file_path VARCHAR(1024) NOT NULL,
    byte_count BIGINT NOT NULL CHECK (byte_count>=0),
    PRIMARY KEY (job,address),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
);

CREATE TABLE journal_snapshots (
    encrypt_frames BOOLEAN NOT NULL DEFAULT FALSE,
    id BINARY(16) PRIMARY KEY NOT NULL,
    storage_id BINARY(16) NOT NULL,
    kind VARCHAR(32) NOT NULL CHECK (kind IN ('append','compact','new')),
    state VARCHAR(32) NOT NULL CHECK (state IN ('queued','building','prepared','current','retained','failed','gone')),
    parent BINARY(16),
    revision BIGINT NOT NULL DEFAULT 0,
    sequence_no BIGINT NOT NULL DEFAULT 0,
    digest BINARY(32),
    epoch BINARY(16),
    page_limit BIGINT NOT NULL DEFAULT 0,
    covered_bytes BIGINT NOT NULL DEFAULT 0,
    manifest LONGBLOB,
    root_index LONGBLOB,
    manifest_etag VARCHAR(255),
    manifest_version VARCHAR(255),
    index_etag VARCHAR(255),
    checkpoint_etag VARCHAR(255),
    checkpoint_version VARCHAR(255),
    manifest_size BIGINT NOT NULL DEFAULT 0,
    index_size BIGINT NOT NULL DEFAULT 0,
    planned_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    confirmed_at DATETIME(6),
    gc_after DATETIME(6),
    lease_token BINARY(16),
    lease_until DATETIME(6),
    attempts BIGINT NOT NULL DEFAULT 0,
    retry_after DATETIME(6),
    error_detail TEXT,
    UNIQUE (storage_id,id),
    FOREIGN KEY (storage_id) REFERENCES journal_stores(storage_id)
);
CREATE INDEX journal_snapshot_queue ON journal_snapshots(storage_id,state,planned_at);

CREATE TABLE journal_snapshot_buckets (
    snapshot_id BINARY(16) NOT NULL,
    bucket_id BINARY(16) NOT NULL,
    bucket_name VARCHAR(255) NOT NULL,
    generation BIGINT NOT NULL,
    watermark BIGINT NOT NULL,
    included BOOLEAN NOT NULL,
    mode_revision BIGINT NOT NULL,
    PRIMARY KEY (snapshot_id,bucket_id),
    FOREIGN KEY (snapshot_id) REFERENCES journal_snapshots(id)
);

CREATE TABLE journal_snapshot_pages (
    owner BINARY(16) NOT NULL,
    page_no BIGINT NOT NULL,
    family BIGINT NOT NULL,
    bucket_id BINARY(16) NOT NULL,
    description JSON NOT NULL,
    encrypted LONGBLOB,
    byte_count BIGINT NOT NULL,
    etag VARCHAR(255),
    remote_version VARCHAR(255),
    gc_state VARCHAR(32) NOT NULL DEFAULT 'live' CHECK (gc_state IN ('live','pending','gone')),
    PRIMARY KEY (owner,page_no),
    FOREIGN KEY (owner) REFERENCES journal_snapshots(id)
);
CREATE INDEX journal_snapshot_family ON journal_snapshot_pages(owner,family);
CREATE TABLE journal_snapshot_refs (
    snapshot_id BINARY(16) NOT NULL,
    position_no BIGINT NOT NULL,
    owner BINARY(16) NOT NULL,
    page_no BIGINT NOT NULL,
    PRIMARY KEY (snapshot_id,position_no),
    UNIQUE (snapshot_id,owner,page_no),
    FOREIGN KEY (owner,page_no) REFERENCES journal_snapshot_pages(owner,page_no),
    FOREIGN KEY (snapshot_id) REFERENCES journal_snapshots(id)
);
CREATE INDEX journal_snapshot_ref_owner ON journal_snapshot_refs(owner,page_no);

CREATE TABLE journal_snapshot_members (
    owner BINARY(16) NOT NULL,
    family BIGINT NOT NULL,
    bucket_id BINARY(16) NOT NULL,
    generation BIGINT NOT NULL,
    seq BIGINT NOT NULL,
    object_key VARBINARY(1024) NOT NULL,
    deleted BOOLEAN NOT NULL,
    encoded_bytes BIGINT NOT NULL,
    PRIMARY KEY (owner,family,bucket_id,seq),
    FOREIGN KEY (owner,family) REFERENCES journal_snapshot_pages(owner,page_no)
);
CREATE INDEX journal_snapshot_member_key ON journal_snapshot_members(bucket_id,object_key,seq);

CREATE TABLE journal_snapshot_current (
    storage_id BINARY(16) NOT NULL,
    bucket_id BINARY(16) NOT NULL,
    object_key VARBINARY(1024) NOT NULL,
    generation BIGINT NOT NULL,
    seq BIGINT NOT NULL,
    deleted BOOLEAN NOT NULL,
    PRIMARY KEY (storage_id,bucket_id,object_key)
);

CREATE TABLE journal_snapshot_usage (
    storage_id BINARY(16) NOT NULL,
    bucket_id BINARY(16) NOT NULL,
    page_bytes BIGINT NOT NULL,
    invalid_bytes BIGINT NOT NULL,
    PRIMARY KEY (storage_id,bucket_id)
);

CREATE TABLE journal_snapshot_work (
    snapshot_id BINARY(16) NOT NULL,
    bucket_id BINARY(16) NOT NULL,
    object_key VARBINARY(1024) NOT NULL,
    generation BIGINT NOT NULL,
    seq BIGINT NOT NULL,
    deleted BOOLEAN NOT NULL,
    output_row BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (snapshot_id,bucket_id,object_key),
    FOREIGN KEY (snapshot_id) REFERENCES journal_snapshots(id)
);

CREATE TABLE journal_snapshot_inputs (
    bucket_id BINARY(16) NOT NULL,
    seq BIGINT NOT NULL,
    page INT NOT NULL,
    encrypted LONGBLOB NOT NULL,
    PRIMARY KEY (bucket_id,seq,page)
);

CREATE TABLE journal_snapshot_holds (
    bucket_id BINARY(16) NOT NULL,
    seq BIGINT NOT NULL,
    storage_id BINARY(16) NOT NULL,
    unit VARCHAR(32) NOT NULL,
    address BINARY(16) NOT NULL,
    block_key BINARY(16),
    PRIMARY KEY (bucket_id,seq,storage_id,unit,address)
);
CREATE INDEX journal_snapshot_hold_address ON journal_snapshot_holds(address,unit);

CREATE TABLE journal_snapshot_gc (
    storage_id BINARY(16) NOT NULL,
    object_id BINARY(16) NOT NULL,
    page_no BIGINT NOT NULL,
    kind VARCHAR(32) NOT NULL CHECK (kind IN ('segment','page','manifest','checkpoint')),
    file_path VARCHAR(512) NOT NULL,
    etag VARCHAR(255) NOT NULL,
    remote_version VARCHAR(255),
    byte_count BIGINT NOT NULL,
    reclaim_at DATETIME(6) NOT NULL,
    PRIMARY KEY (storage_id,object_id,kind,page_no)
);
CREATE INDEX journal_snapshot_gc_due ON journal_snapshot_gc(storage_id,reclaim_at);

CREATE VIEW journal_protected_addresses AS
SELECT address,unit FROM journal_holds
UNION ALL
SELECT address,unit FROM journal_snapshot_holds
UNION ALL
SELECT m.address,m.unit FROM journal_restore_materials m JOIN journal_recoveries j ON j.id=m.job
WHERE j.state NOT IN ('completed','cancelled');

UPDATE mokyu_meta SET schema_version=20261107134057 WHERE id=1;
