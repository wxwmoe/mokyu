ALTER TABLE bucket_change_gates ADD COLUMN journal_mode INTEGER NOT NULL DEFAULT 0 CHECK (journal_mode IN (0,1,2));

CREATE TABLE journal_buckets (
    bucket_id BLOB PRIMARY KEY,
    storage_id BLOB NOT NULL REFERENCES storages(id),
    bucket_name TEXT NOT NULL,
    generation INTEGER NOT NULL DEFAULT 1 CHECK (generation > 0),
    last_seq INTEGER NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
    published_seq INTEGER NOT NULL DEFAULT 0 CHECK (published_seq >= 0 AND published_seq <= last_seq),
    scanning INTEGER NOT NULL DEFAULT TRUE,
    scan_after BLOB,
    scan_until BLOB,
    dirty INTEGER NOT NULL DEFAULT FALSE
, prepared_generation INTEGER NOT NULL DEFAULT 0 CHECK (prepared_generation>=0), prepare_error TEXT, flush_seq INTEGER NOT NULL DEFAULT 0 CHECK (flush_seq>=0), confirmed_log_bytes INTEGER NOT NULL DEFAULT 0) STRICT, WITHOUT ROWID;
CREATE INDEX journal_buckets_storage ON journal_buckets(storage_id,bucket_id);
CREATE INDEX journal_buckets_scan ON journal_buckets(scanning,bucket_id);

CREATE TABLE journal_entries (
    encrypt_frames INTEGER NOT NULL DEFAULT 0 CHECK (encrypt_frames IN (0,1)),
    bucket_id BLOB NOT NULL,
    seq INTEGER NOT NULL CHECK (seq > 0),
    generation INTEGER NOT NULL CHECK (generation > 0),
    operation TEXT NOT NULL CHECK (operation IN ('start','ready','put','delete','pause','resume','drop')),
    object_key BLOB,
    stream_id INTEGER,
    payload_revision INTEGER,
    attributes TEXT,
    recorded_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    PRIMARY KEY (bucket_id,seq),
    FOREIGN KEY (bucket_id) REFERENCES journal_buckets(bucket_id),
    FOREIGN KEY (stream_id) REFERENCES streams(id)
) STRICT, WITHOUT ROWID;
CREATE INDEX journal_entries_stream ON journal_entries(stream_id);

CREATE TRIGGER journal_insert AFTER INSERT ON objects
WHEN NEW.stream_id IS NOT NULL AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)>0
BEGIN
    UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=1;
    UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.bucket_id AND NOT dirty AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=2;
    INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes)
        SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=j.storage_id),j.bucket_id,j.last_seq,j.generation,'put',NEW.object_key,NEW.stream_id,
            s.payload_revision,CASE WHEN s.id IS NOT NULL THEN JSON_OBJECT('size',s.size,'etag',s.etag,'metadata',json(s.metadata),'checksums',json(s.checksums),'payload',s.payload_type,'modified_us',s.touched_at) END
        FROM journal_buckets j LEFT JOIN streams s ON s.id=NEW.stream_id
        WHERE j.bucket_id=NEW.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=1;
END;

CREATE TRIGGER journal_update AFTER UPDATE OF stream_id ON objects
WHEN OLD.stream_id IS NOT NEW.stream_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)>0
BEGIN
    UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=1;
    UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.bucket_id AND NOT dirty AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=2;
    INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes)
        SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=j.storage_id),j.bucket_id,j.last_seq,j.generation,CASE WHEN NEW.stream_id IS NULL THEN 'delete' ELSE 'put' END,NEW.object_key,NEW.stream_id,
            s.payload_revision,CASE WHEN s.id IS NOT NULL THEN JSON_OBJECT('size',s.size,'etag',s.etag,'metadata',json(s.metadata),'checksums',json(s.checksums),'payload',s.payload_type,'modified_us',s.touched_at) END
        FROM journal_buckets j LEFT JOIN streams s ON s.id=NEW.stream_id
        WHERE j.bucket_id=NEW.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=1;
END;

CREATE TRIGGER journal_delete AFTER DELETE ON objects
WHEN OLD.stream_id IS NOT NULL AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id)>0
BEGIN
    UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=OLD.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id)=1;
    UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=OLD.bucket_id AND NOT dirty AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id)=2;
    INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes)
        SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=j.storage_id),j.bucket_id,j.last_seq,j.generation,'delete',OLD.object_key,NULL,
            NULL,NULL
        FROM journal_buckets j
        WHERE j.bucket_id=OLD.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id)=1;
END;

CREATE TRIGGER journal_stream AFTER UPDATE OF payload_revision,metadata,checksums,etag,size ON streams
WHEN (OLD.payload_revision<>NEW.payload_revision OR OLD.metadata<>NEW.metadata OR OLD.checksums<>NEW.checksums OR OLD.etag<>NEW.etag OR OLD.size<>NEW.size) AND EXISTS (SELECT 1 FROM objects WHERE bucket_id=NEW.bucket_id AND object_key=NEW.object_key AND stream_id=NEW.id) AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)>0
BEGIN
    UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=1;
    UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.bucket_id AND NOT dirty AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=2;
    INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes)
        SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=j.storage_id),j.bucket_id,j.last_seq,j.generation,'put',NEW.object_key,NEW.id,
            NEW.payload_revision,JSON_OBJECT('size',NEW.size,'etag',NEW.etag,'metadata',json(NEW.metadata),'checksums',json(NEW.checksums),'payload',NEW.payload_type,'modified_us',NEW.touched_at)
        FROM journal_buckets j
        WHERE j.bucket_id=NEW.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=1;
END;

CREATE TRIGGER journal_drop BEFORE DELETE ON buckets
WHEN (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.id)>0
BEGIN
    UPDATE journal_buckets SET last_seq=last_seq+1,scanning=FALSE,scan_after=NULL,scan_until=NULL WHERE bucket_id=OLD.id;
    INSERT INTO journal_entries(encrypt_frames,bucket_id,generation,seq,operation)
        SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=journal_buckets.storage_id),bucket_id,generation,last_seq,'drop' FROM journal_buckets WHERE bucket_id=OLD.id;
END;

CREATE TABLE journal_stores (
    storage_id BLOB NOT NULL PRIMARY KEY,
    policy TEXT NOT NULL,
    pending_policy TEXT,
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision > 0),
    descriptor TEXT,
    marker_installed INTEGER NOT NULL DEFAULT FALSE,
    emitted_seq INTEGER NOT NULL DEFAULT 0 CHECK (emitted_seq >= 0),
    seal_digest BLOB,
    allocated_seq INTEGER NOT NULL DEFAULT 0 CHECK (allocated_seq >= 0),
    allocated_digest BLOB,
    open_file BLOB,
    last_bucket BLOB,
    lease_token BLOB,
    lease_until INTEGER,
    flush_requested INTEGER NOT NULL DEFAULT FALSE,
    confirmed_at INTEGER,
    last_error TEXT, snapshot_id BLOB, snapshot_revision INTEGER NOT NULL DEFAULT 0, snapshot_log_bytes INTEGER NOT NULL DEFAULT 0, snapshot_auto_due INTEGER NOT NULL DEFAULT FALSE, snapshot_delete_bytes INTEGER NOT NULL DEFAULT 0, snapshot_invalid_bytes INTEGER NOT NULL DEFAULT 0, snapshot_token BLOB, snapshot_lease_until INTEGER, snapshot_gc_error TEXT,
    FOREIGN KEY (storage_id) REFERENCES storages(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_files (
    encrypt_frames INTEGER NOT NULL DEFAULT 0 CHECK (encrypt_frames IN (0,1)),
    id BLOB NOT NULL PRIMARY KEY,
    storage_id BLOB NOT NULL,
    epoch BLOB NOT NULL,
    first_seq INTEGER NOT NULL CHECK (first_seq > 0),
    last_seq INTEGER NOT NULL,
    previous_digest BLOB NOT NULL,
    digest BLOB NOT NULL,
    byte_count INTEGER NOT NULL DEFAULT 0 CHECK (byte_count >= 0),
    oldest_at INTEGER NOT NULL,
    part_cut INTEGER NOT NULL DEFAULT 0 CHECK (part_cut>=0),
    part_since_us INTEGER,
    upload_opened_at INTEGER,
    mode TEXT NOT NULL CHECK (mode IN ('put','multipart')),
    state TEXT NOT NULL CHECK (state IN ('open','sealed','published','gc','gone')),
    opened_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    upload_id TEXT,
    etag TEXT,
    object_version TEXT,
    confirmed_at INTEGER,
    FOREIGN KEY (storage_id) REFERENCES journal_stores(storage_id),
    UNIQUE (storage_id,epoch,first_seq)
) STRICT, WITHOUT ROWID;
CREATE INDEX journal_files_state ON journal_files(storage_id,state,first_seq);

CREATE TABLE journal_file_frames (
    file_id BLOB NOT NULL,
    byte_offset INTEGER NOT NULL,
    encoded BLOB NOT NULL,
    PRIMARY KEY (file_id,byte_offset),
    FOREIGN KEY (file_id) REFERENCES journal_files(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_file_entries (
    file_id BLOB NOT NULL,
    bucket_id BLOB NOT NULL,
    seq INTEGER NOT NULL,
    byte_offset INTEGER NOT NULL CHECK (byte_offset >= 0),
    encoded_bytes INTEGER NOT NULL CHECK (encoded_bytes > 0),
    page INTEGER NOT NULL,
    final_page INTEGER NOT NULL,
    part_number INTEGER,
    PRIMARY KEY (file_id,bucket_id,seq,page,byte_offset),
    FOREIGN KEY (file_id) REFERENCES journal_files(id),
    FOREIGN KEY (bucket_id,seq) REFERENCES journal_entries(bucket_id,seq)
) STRICT, WITHOUT ROWID;
CREATE INDEX journal_file_entry ON journal_file_entries(bucket_id,seq);

CREATE TABLE journal_parts (
    file_id BLOB NOT NULL,
    number INTEGER NOT NULL CHECK (number BETWEEN 1 AND 10000),
    byte_offset INTEGER NOT NULL CHECK (byte_offset >= 0),
    byte_count INTEGER NOT NULL CHECK (byte_count > 0),
    digest BLOB NOT NULL,
    etag TEXT,
    PRIMARY KEY (file_id,number),
    FOREIGN KEY (file_id) REFERENCES journal_files(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_dictionary (
    storage_id BLOB NOT NULL,
    epoch BLOB NOT NULL,
    identity_hash BLOB NOT NULL,
    content_hash BLOB NOT NULL,
    first_file BLOB NOT NULL,
    PRIMARY KEY (storage_id,epoch,identity_hash),
    FOREIGN KEY (first_file) REFERENCES journal_files(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_drafts (
    bucket_id BLOB NOT NULL,
    seq INTEGER NOT NULL,
    page INTEGER NOT NULL,
    end_offset INTEGER NOT NULL,
    range_count INTEGER NOT NULL,
    range_digest BLOB NOT NULL,
    source_revision INTEGER,
    final_page INTEGER NOT NULL,
    ready_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    assigned INTEGER NOT NULL DEFAULT FALSE,
    encrypted BLOB NOT NULL,
    PRIMARY KEY (bucket_id,seq,page),
    FOREIGN KEY (bucket_id,seq) REFERENCES journal_entries(bucket_id,seq)
) STRICT, WITHOUT ROWID;

CREATE INDEX journal_draft_queue ON journal_drafts(assigned,bucket_id,seq,page);
CREATE INDEX journal_complete_draft ON journal_drafts(bucket_id,seq,final_page);

CREATE TABLE journal_holds (
    bucket_id BLOB NOT NULL,
    seq INTEGER NOT NULL,
    storage_id BLOB NOT NULL,
    unit TEXT NOT NULL CHECK (unit IN ('chunk','pack','raw','fragment')),
    address BLOB NOT NULL,
    block_key BLOB,
    PRIMARY KEY (bucket_id,seq,storage_id,unit,address),
    FOREIGN KEY (bucket_id,seq) REFERENCES journal_entries(bucket_id,seq),
    FOREIGN KEY (storage_id) REFERENCES storages(id),
    FOREIGN KEY (block_key) REFERENCES managed_keys(id)
) STRICT, WITHOUT ROWID;
CREATE INDEX journal_held_address ON journal_holds(storage_id,unit,address);
CREATE INDEX journal_held_identity ON journal_holds(address,unit);
CREATE INDEX journal_held_key ON journal_holds(block_key);

ALTER TABLE managed_keys ADD COLUMN recovery_read_only INTEGER NOT NULL DEFAULT FALSE;

CREATE TABLE journal_recoveries (
    id BLOB NOT NULL PRIMARY KEY,
    state TEXT NOT NULL CHECK (state IN ('locked','preview','queued','verifying','importing','claiming','completed','failed','cancelled')),
    source BLOB NOT NULL,
    selection TEXT,
    progress TEXT NOT NULL,
    error_detail TEXT,
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision>0),
    source_storage BLOB NOT NULL,
    target_storage BLOB,
    lease_token BLOB,
    lease_until INTEGER,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    updated_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER))
) STRICT, WITHOUT ROWID;
CREATE INDEX journal_recoveries_work ON journal_recoveries(state,created_at);
CREATE INDEX journal_recoveries_source ON journal_recoveries(source_storage,state);

CREATE TABLE journal_restore_buckets (
    job BLOB NOT NULL,
    source_bucket BLOB NOT NULL,
    target_bucket BLOB NOT NULL UNIQUE,
    target_name TEXT NOT NULL,
    generation INTEGER NOT NULL,
    watermark INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('planned','building','published')),
    next_key BLOB,
    restored_objects INTEGER NOT NULL DEFAULT 0,
    restored_bytes INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (job,source_bucket),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_restore_materials (
    job BLOB NOT NULL,
    identity_hash BLOB NOT NULL,
    unit TEXT NOT NULL,
    address BLOB NOT NULL,
    native_id INTEGER NOT NULL,
    content_hash BLOB NOT NULL,
    PRIMARY KEY (job,identity_hash),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
) STRICT, WITHOUT ROWID;

CREATE INDEX journal_restore_addresses ON journal_restore_materials(address);

CREATE TABLE journal_restore_items (
    job BLOB NOT NULL,
    source_bucket BLOB NOT NULL,
    object_key BLOB NOT NULL,
    size INTEGER NOT NULL,
    etag TEXT NOT NULL,
    metadata TEXT NOT NULL,
    checksums TEXT NOT NULL,
    payload TEXT NOT NULL,
    modified_us INTEGER NOT NULL,
    content_type TEXT NOT NULL,
    category TEXT NOT NULL,
    PRIMARY KEY (job,source_bucket,object_key),
    FOREIGN KEY (job,source_bucket) REFERENCES journal_restore_buckets(job,source_bucket)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_restore_ranges (
    job BLOB NOT NULL,
    source_bucket BLOB NOT NULL,
    object_key BLOB NOT NULL,
    offset_bytes INTEGER NOT NULL,
    length INTEGER NOT NULL,
    source_offset INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('raw','chunk','fragment')),
    native_id INTEGER NOT NULL,
    PRIMARY KEY (job,source_bucket,object_key,offset_bytes),
    FOREIGN KEY (job,source_bucket,object_key) REFERENCES journal_restore_items(job,source_bucket,object_key) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_restore_scopes (
    storage_id BLOB NOT NULL,
    job BLOB NOT NULL,
    protect_unknown INTEGER NOT NULL DEFAULT TRUE,
    PRIMARY KEY (storage_id,job),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_restore_orphans (
    job BLOB NOT NULL,
    address BLOB NOT NULL,
    file_path TEXT NOT NULL,
    byte_count INTEGER NOT NULL CHECK (byte_count>=0),
    PRIMARY KEY (job,address),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_snapshots (
    encrypt_frames INTEGER NOT NULL DEFAULT 0 CHECK (encrypt_frames IN (0,1)),
    id BLOB PRIMARY KEY NOT NULL,
    storage_id BLOB NOT NULL REFERENCES journal_stores(storage_id),
    kind TEXT NOT NULL CHECK (kind IN ('append','compact','new')),
    state TEXT NOT NULL CHECK (state IN ('queued','building','prepared','current','retained','failed','gone')),
    parent BLOB,
    revision INTEGER NOT NULL DEFAULT 0,
    sequence_no INTEGER NOT NULL DEFAULT 0,
    digest BLOB,
    epoch BLOB,
    page_limit INTEGER NOT NULL DEFAULT 0,
    covered_bytes INTEGER NOT NULL DEFAULT 0,
    manifest BLOB,
    root_index BLOB,
    manifest_etag TEXT,
    manifest_version TEXT,
    index_etag TEXT,
    checkpoint_etag TEXT,
    checkpoint_version TEXT,
    manifest_size INTEGER NOT NULL DEFAULT 0,
    index_size INTEGER NOT NULL DEFAULT 0,
    planned_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    confirmed_at INTEGER,
    gc_after INTEGER,
    lease_token BLOB,
    lease_until INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0,
    retry_after INTEGER,
    error_detail TEXT,
    UNIQUE (storage_id,id)
) STRICT, WITHOUT ROWID;
CREATE INDEX journal_snapshot_queue ON journal_snapshots(storage_id,state,planned_at);

CREATE TABLE journal_snapshot_buckets (
    snapshot_id BLOB NOT NULL REFERENCES journal_snapshots(id),
    bucket_id BLOB NOT NULL,
    bucket_name TEXT NOT NULL,
    generation INTEGER NOT NULL,
    watermark INTEGER NOT NULL,
    included INTEGER NOT NULL,
    mode_revision INTEGER NOT NULL,
    PRIMARY KEY (snapshot_id,bucket_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_snapshot_pages (
    owner BLOB NOT NULL REFERENCES journal_snapshots(id),
    page_no INTEGER NOT NULL,
    family INTEGER NOT NULL,
    bucket_id BLOB NOT NULL,
    description TEXT NOT NULL,
    encrypted BLOB,
    byte_count INTEGER NOT NULL,
    etag TEXT,
    remote_version TEXT,
    gc_state TEXT NOT NULL DEFAULT 'live' CHECK (gc_state IN ('live','pending','gone')),
    PRIMARY KEY (owner,page_no)
) STRICT, WITHOUT ROWID;
CREATE INDEX journal_snapshot_family ON journal_snapshot_pages(owner,family);
CREATE TABLE journal_snapshot_refs (
    snapshot_id BLOB NOT NULL REFERENCES journal_snapshots(id),
    position_no INTEGER NOT NULL,
    owner BLOB NOT NULL,
    page_no INTEGER NOT NULL,
    PRIMARY KEY (snapshot_id,position_no),
    UNIQUE (snapshot_id,owner,page_no),
    FOREIGN KEY (owner,page_no) REFERENCES journal_snapshot_pages(owner,page_no)
) STRICT, WITHOUT ROWID;
CREATE INDEX journal_snapshot_ref_owner ON journal_snapshot_refs(owner,page_no);

CREATE TABLE journal_snapshot_members (
    owner BLOB NOT NULL,
    family INTEGER NOT NULL,
    bucket_id BLOB NOT NULL,
    generation INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    object_key BLOB NOT NULL,
    deleted INTEGER NOT NULL,
    encoded_bytes INTEGER NOT NULL,
    PRIMARY KEY (owner,family,bucket_id,seq),
    FOREIGN KEY (owner,family) REFERENCES journal_snapshot_pages(owner,page_no)
) STRICT, WITHOUT ROWID;
CREATE INDEX journal_snapshot_member_key ON journal_snapshot_members(bucket_id,object_key,seq);

CREATE TABLE journal_snapshot_current (
    storage_id BLOB NOT NULL,
    bucket_id BLOB NOT NULL,
    object_key BLOB NOT NULL,
    generation INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    deleted INTEGER NOT NULL,
    PRIMARY KEY (storage_id,bucket_id,object_key)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_snapshot_usage (
    storage_id BLOB NOT NULL,
    bucket_id BLOB NOT NULL,
    page_bytes INTEGER NOT NULL,
    invalid_bytes INTEGER NOT NULL,
    PRIMARY KEY (storage_id,bucket_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_snapshot_work (
    snapshot_id BLOB NOT NULL REFERENCES journal_snapshots(id),
    bucket_id BLOB NOT NULL,
    object_key BLOB NOT NULL,
    generation INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    deleted INTEGER NOT NULL,
    output_row INTEGER NOT NULL DEFAULT TRUE,
    PRIMARY KEY (snapshot_id,bucket_id,object_key)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_snapshot_inputs (
    bucket_id BLOB NOT NULL,
    seq INTEGER NOT NULL,
    page INTEGER NOT NULL,
    encrypted BLOB NOT NULL,
    PRIMARY KEY (bucket_id,seq,page)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_snapshot_holds (
    bucket_id BLOB NOT NULL,
    seq INTEGER NOT NULL,
    storage_id BLOB NOT NULL,
    unit TEXT NOT NULL,
    address BLOB NOT NULL,
    block_key BLOB,
    PRIMARY KEY (bucket_id,seq,storage_id,unit,address)
) STRICT, WITHOUT ROWID;
CREATE INDEX journal_snapshot_hold_address ON journal_snapshot_holds(address,unit);

CREATE TABLE journal_snapshot_gc (
    storage_id BLOB NOT NULL,
    object_id BLOB NOT NULL,
    page_no INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('segment','page','manifest','checkpoint')),
    file_path TEXT NOT NULL,
    etag TEXT NOT NULL,
    remote_version TEXT,
    byte_count INTEGER NOT NULL,
    reclaim_at INTEGER NOT NULL,
    PRIMARY KEY (storage_id,object_id,kind,page_no)
) STRICT, WITHOUT ROWID;
CREATE INDEX journal_snapshot_gc_due ON journal_snapshot_gc(storage_id,reclaim_at);

CREATE VIEW journal_protected_addresses AS
SELECT address,unit FROM journal_holds
UNION ALL
SELECT address,unit FROM journal_snapshot_holds
UNION ALL
SELECT m.address,m.unit FROM journal_restore_materials m JOIN journal_recoveries j ON j.id=m.job
WHERE j.state NOT IN ('completed','cancelled');

UPDATE mokyu_meta SET schema_version=20261107134057 WHERE id=1;
