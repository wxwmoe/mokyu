-- Generated from the complete sqlite migration chain through 20261202104800.
-- Do not edit directly. The initializer owns deployment metadata and migration history.

PRAGMA defer_foreign_keys = ON;

CREATE TABLE access_state (
    id INTEGER NOT NULL PRIMARY KEY,
    coverage_since INTEGER,
    flushed_at INTEGER,
    CONSTRAINT access_state_singleton CHECK (id=1)
) STRICT, WITHOUT ROWID;

CREATE TABLE api_tokens (
    id BLOB NOT NULL PRIMARY KEY CHECK(length(id)=16),
    user_id BLOB NOT NULL REFERENCES web_users(id) ON DELETE CASCADE,
    label TEXT NOT NULL CHECK(octet_length(label) BETWEEN 1 AND 128),
    token_hash BLOB NOT NULL UNIQUE CHECK(length(token_hash)=32),
    prefix TEXT NOT NULL,
    system_access INTEGER NOT NULL DEFAULT 0 CHECK(system_access IN (0,1)),
    auth_revision INTEGER NOT NULL,
    authorization_revision INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL DEFAULT(CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    expires_at INTEGER,
    last_used_at INTEGER,
    revoked_at INTEGER
) STRICT, WITHOUT ROWID;

CREATE TABLE "audit_events" (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at INTEGER NOT NULL DEFAULT(CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    finished_at INTEGER,
    actor_id BLOB,
    actor_label TEXT NOT NULL,
    token_id BLOB,
    source TEXT NOT NULL CHECK(source IN ('web','token','cli','s3')),
    action TEXT NOT NULL,
    target TEXT NOT NULL DEFAULT '',
    project_id BLOB,
    bucket_id BLOB,
    outcome TEXT NOT NULL DEFAULT 'unknown' CHECK(outcome IN ('unknown','succeeded','failed','partial')),
    request_id TEXT,
    http_status INTEGER,
    detail TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(detail))
) STRICT;

CREATE TABLE bucket_change_gates (
    bucket_id BLOB PRIMARY KEY REFERENCES buckets(id) ON DELETE CASCADE,
    subscribers INTEGER NOT NULL DEFAULT 0 CHECK (subscribers>=0)
, managed INTEGER NOT NULL DEFAULT 0 CHECK (managed>=0), required_targets INTEGER NOT NULL DEFAULT 0 CHECK (required_targets>=0), journal_mode INTEGER NOT NULL DEFAULT 0 CHECK (journal_mode IN (0,1,2)));

CREATE TABLE bucket_domains (
    host TEXT NOT NULL PRIMARY KEY,
    bucket_id BLOB CHECK (bucket_id IS NULL OR length(bucket_id)=16) NOT NULL,
    CONSTRAINT bucket_domains_bucket FOREIGN KEY (bucket_id) REFERENCES buckets(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE bucket_mirroring (
    bucket_id BLOB NOT NULL PRIMARY KEY REFERENCES buckets(id) ON DELETE CASCADE,
    revision INTEGER NOT NULL CHECK (revision > 0),
    enabled INTEGER NOT NULL DEFAULT FALSE CHECK (enabled IN (0,1)),
    config_encrypted BLOB NOT NULL
, authority TEXT);

CREATE TABLE bucket_tiering (
    bucket_id BLOB NOT NULL PRIMARY KEY,
    hot_storage BLOB NOT NULL,
    cold_storage BLOB NOT NULL,
    cold_domain BLOB NOT NULL,
    cold_space TEXT NOT NULL,
    policy TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    state VARCHAR(12) NOT NULL CHECK (state IN ('active','paused','draining')),
    observed_since TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    FOREIGN KEY (bucket_id) REFERENCES buckets(id),
    FOREIGN KEY (hot_storage) REFERENCES storages(id),
    FOREIGN KEY (cold_storage) REFERENCES storages(id),
    CHECK (hot_storage <> cold_storage)
);

CREATE TABLE bucket_time_windows (
    bucket_id BLOB PRIMARY KEY NOT NULL,
    seconds INTEGER NOT NULL CHECK(seconds>0),
    gaps TEXT NOT NULL,
    floor_us INTEGER NOT NULL,
    last_us INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    FOREIGN KEY(bucket_id) REFERENCES buckets(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE buckets (
    id BLOB CHECK (id IS NULL OR length(id)=16) NOT NULL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    state TEXT NOT NULL DEFAULT 'active',
    cors TEXT CHECK (json_valid(cors)) NOT NULL DEFAULT ('[]'),
    website_enabled INTEGER CHECK (website_enabled IN (0,1)) NOT NULL DEFAULT FALSE,
    index_document TEXT NOT NULL DEFAULT ('index.html'),
    error_document TEXT NOT NULL DEFAULT ('404.html'),
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    project_id BLOB CHECK (project_id IS NULL OR length(project_id)=16) NOT NULL,
    settings_revision INTEGER NOT NULL DEFAULT 0,
    uploads_paused INTEGER CHECK (uploads_paused IN (0,1)) NOT NULL DEFAULT FALSE,
    public_base_url TEXT NOT NULL DEFAULT (''),
    storage_id BLOB CHECK (storage_id IS NULL OR length(storage_id)=16) NOT NULL, image_revision INTEGER NOT NULL DEFAULT 0, image_families INTEGER NOT NULL DEFAULT 0, image_policy TEXT, image_import_token TEXT, version_mode INTEGER NOT NULL DEFAULT 0 CHECK (version_mode IN (0,1,2)), restore_job BLOB REFERENCES journal_recoveries(id),
    UNIQUE (id,project_id),
    CONSTRAINT buckets_state CHECK (state IN ('active','purging')),
    CONSTRAINT buckets_project FOREIGN KEY (project_id) REFERENCES projects(id),
    CONSTRAINT buckets_storage FOREIGN KEY (storage_id) REFERENCES storages(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE cache_pins (
    chunk_id INTEGER NOT NULL,
    pin_type TEXT NOT NULL,
    owner_id INTEGER NOT NULL,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    PRIMARY KEY (chunk_id,pin_type,owner_id),
    CONSTRAINT cache_pins_chunk FOREIGN KEY (chunk_id) REFERENCES chunks(id),
    CONSTRAINT cache_pins_type CHECK (pin_type IN ('upload','pack'))
) STRICT, WITHOUT ROWID;

CREATE TABLE chunk_access_stats (
    chunk_id INTEGER NOT NULL PRIMARY KEY,
    read_count INTEGER NOT NULL DEFAULT 0,
    range_read_count INTEGER NOT NULL DEFAULT 0,
    read_bytes INTEGER NOT NULL DEFAULT 0,
    last_read_at INTEGER NOT NULL,
    CONSTRAINT chunk_access_stats_chunk FOREIGN KEY (chunk_id) REFERENCES chunks(id) ON DELETE CASCADE,
    CONSTRAINT chunk_access_stats_counts CHECK (read_count>=0 AND range_read_count>=0 AND read_bytes>=0)
) STRICT, WITHOUT ROWID;

CREATE TABLE chunk_access_windows (
    chunk_id INTEGER NOT NULL,
    window_start INTEGER NOT NULL,
    read_count INTEGER NOT NULL DEFAULT 0,
    range_read_count INTEGER NOT NULL DEFAULT 0,
    read_bytes INTEGER NOT NULL DEFAULT 0,
    range_origin_reads INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (chunk_id,window_start),
    CONSTRAINT chunk_access_source FOREIGN KEY (chunk_id) REFERENCES chunks(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE chunk_encodings (
    encoding_id INTEGER PRIMARY KEY AUTOINCREMENT,
    chunk_id INTEGER NOT NULL,
    location_id BLOB CHECK (location_id IS NULL OR length(location_id)=16) NOT NULL UNIQUE,
    storage_id BLOB CHECK (storage_id IS NULL OR length(storage_id)=16) NOT NULL,
    standalone_size INTEGER,
    standalone_compressed INTEGER CHECK (standalone_compressed IN (0,1)) NOT NULL DEFAULT FALSE,
    nonce BLOB,
    state TEXT NOT NULL,
    owner_task BLOB CHECK (owner_task IS NULL OR length(owner_task)=16),
    encryption_algorithm TEXT NOT NULL,
    block_key_id BLOB CHECK (block_key_id IS NULL OR length(block_key_id)=16),
    encoding_fingerprint TEXT CHECK (json_valid(encoding_fingerprint)) NOT NULL,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    unreferenced_at INTEGER,
    deleted_at INTEGER,
    stored_at INTEGER, quarantined_at INTEGER, quarantine_code TEXT CONSTRAINT encodings_quarantine CHECK ((quarantined_at IS NULL) = (quarantine_code IS NULL)), quarantine_revision INTEGER NOT NULL DEFAULT 0 CONSTRAINT encodings_quarantine_revision CHECK (quarantine_revision >= 0), owner_stream INTEGER
    REFERENCES streams(id) ON DELETE RESTRICT
    CONSTRAINT encodings_owner_exclusive CHECK (owner_task IS NULL OR owner_stream IS NULL), recovery_pending INTEGER NOT NULL DEFAULT FALSE CHECK (recovery_pending IN (0,1)), nonce_id INTEGER, sync_pending INTEGER NOT NULL DEFAULT FALSE CHECK(sync_pending IN (0,1)), boot_id BLOB CHECK(boot_id IS NULL OR (length(boot_id)=16 AND sync_pending)), gc_retry_at INTEGER,
    CONSTRAINT encodings_chunk FOREIGN KEY (storage_id,chunk_id) REFERENCES chunks(storage_id,id) ON DELETE CASCADE,
    CONSTRAINT encodings_owner FOREIGN KEY (owner_task) REFERENCES tasks(id) ON DELETE SET NULL,
    CONSTRAINT encodings_key FOREIGN KEY (block_key_id) REFERENCES managed_keys(id),
    CONSTRAINT encodings_algorithm CHECK (encryption_algorithm IN ('none','aes-256-gcm','chacha20-poly1305')),
    CONSTRAINT encodings_encryption CHECK ((encryption_algorithm='none' AND block_key_id IS NULL) OR (encryption_algorithm<>'none' AND block_key_id IS NOT NULL)),
    CONSTRAINT encodings_size CHECK (standalone_size IS NULL OR standalone_size BETWEEN 1 AND 4194320),
    CONSTRAINT encodings_nonce CHECK (nonce IS NULL OR length(CAST(nonce AS BLOB))=12),
    CONSTRAINT encodings_state CHECK (state IN ('uploading','ready','retired','deleting','deleted'))
) STRICT;

CREATE TABLE chunks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    storage_id BLOB CHECK (storage_id IS NULL OR length(storage_id)=16) NOT NULL,
    owner_stream INTEGER,
    hash BLOB CHECK (hash IS NULL OR length(hash)=32) NOT NULL,
    raw_size INTEGER NOT NULL,
    standalone_size INTEGER,
    encryption_algorithm TEXT NOT NULL,
    block_key_id BLOB CHECK (block_key_id IS NULL OR length(block_key_id)=16),
    standalone_compressed INTEGER CHECK (standalone_compressed IN (0,1)) NOT NULL DEFAULT FALSE,
    nonce BLOB,
    uuid BLOB NOT NULL CHECK(length(uuid)=16),
    format INTEGER NOT NULL DEFAULT 2,
    state TEXT NOT NULL,
    current_encoding_id INTEGER NOT NULL DEFAULT 0,
    pack_id INTEGER,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    unreferenced_at INTEGER,
    deleted_at INTEGER,
    reference_changed_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    split_at INTEGER,
    range_split_at INTEGER,
    repack_after INTEGER,
    CONSTRAINT chunks_storage FOREIGN KEY (storage_id) REFERENCES storages(id),
    CONSTRAINT chunks_owner FOREIGN KEY (owner_stream) REFERENCES streams(id) ON DELETE SET NULL,
    CONSTRAINT chunks_key FOREIGN KEY (block_key_id) REFERENCES managed_keys(id),
    CONSTRAINT chunks_pack FOREIGN KEY (storage_id,pack_id) REFERENCES packs(storage_id,id),
    CONSTRAINT chunks_algorithm CHECK (encryption_algorithm IN ('none','aes-256-gcm','chacha20-poly1305')),
    CONSTRAINT chunks_encryption CHECK ((encryption_algorithm='none' AND block_key_id IS NULL) OR (encryption_algorithm<>'none' AND block_key_id IS NOT NULL)),
    CONSTRAINT chunks_raw_size CHECK (raw_size BETWEEN 1 AND 4194304),
    CONSTRAINT chunks_stored_size CHECK (standalone_size IS NULL OR standalone_size BETWEEN 1 AND 4194320),
    CONSTRAINT chunks_format CHECK (format=2),
    CONSTRAINT chunks_state CHECK (state IN ('preparing','uploading','ready','failed','deleting','deleted')),
    CONSTRAINT chunks_encoding CHECK (current_encoding_id>0 OR state='preparing')
) STRICT;

CREATE TABLE cluster_runtime_samples (
    captured_at INTEGER PRIMARY KEY,
    sample TEXT NOT NULL
);

CREATE TABLE extents (
    stream_id INTEGER NOT NULL,
    offset_bytes INTEGER NOT NULL,
    length INTEGER NOT NULL,
    chunk_id INTEGER,
    fragment_id INTEGER,
    source_offset INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (stream_id,offset_bytes),
    CONSTRAINT extents_stream FOREIGN KEY (stream_id) REFERENCES streams(id) ON DELETE CASCADE,
    CONSTRAINT extents_chunk FOREIGN KEY (chunk_id) REFERENCES chunks(id),
    CONSTRAINT extents_fragment FOREIGN KEY (fragment_id) REFERENCES fragments(id),
    CONSTRAINT extents_source CHECK ((chunk_id IS NULL)<>(fragment_id IS NULL)),
    CONSTRAINT extents_length CHECK (length BETWEEN 1 AND 4194304),
    CONSTRAINT extents_offset CHECK (offset_bytes>=0),
    CONSTRAINT extents_source_offset CHECK (source_offset>=0 AND source_offset+length<=4194304)
) STRICT, WITHOUT ROWID;

CREATE TABLE external_buckets (
    id BLOB NOT NULL PRIMARY KEY CHECK (length(id)=16),
    project_id BLOB NOT NULL REFERENCES projects(id) CHECK (length(project_id)=16),
    name TEXT NOT NULL CHECK (length(CAST(name AS BLOB)) BETWEEN 1 AND 128),
    connection TEXT NOT NULL CHECK (json_valid(connection) AND json_type(connection)='object'),
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision>0),
    access_encrypted BLOB NOT NULL,
    secret_encrypted BLOB NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0,1)),
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    updated_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    UNIQUE (project_id,name),
    UNIQUE (id,project_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE external_tests (
    id BLOB NOT NULL PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE CHECK (length(id)=16),
    external_id BLOB REFERENCES external_buckets(id) ON DELETE SET NULL CHECK (external_id IS NULL OR length(external_id)=16),
    revision INTEGER NOT NULL CHECK (revision>0),
    connection_encrypted BLOB,
    node_id BLOB CHECK (node_id IS NULL OR length(node_id)=16),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts>=0),
    report TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(report) AND json_type(report)='object'),
    cleanup_required INTEGER NOT NULL DEFAULT 1 CHECK (cleanup_required IN (0,1)),
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    updated_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER))
) STRICT, WITHOUT ROWID;

CREATE TABLE fragments (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    location_id BLOB NOT NULL UNIQUE CHECK(length(location_id)=16),
    owner_stream INTEGER,
    sealed INTEGER CHECK (sealed IN (0,1)) NOT NULL DEFAULT FALSE,
    size INTEGER NOT NULL,
    hash BLOB CHECK (hash IS NULL OR length(hash)=32) NOT NULL,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)), file_id BLOB REFERENCES multipart_files(id), file_offset INTEGER CHECK ((file_id IS NULL)=(file_offset IS NULL) AND (file_offset IS NULL OR file_offset>=0)), staging_storage_id BLOB, staging_object_key TEXT,
    CONSTRAINT fragments_stream FOREIGN KEY (owner_stream) REFERENCES streams(id) ON DELETE SET NULL,
    CONSTRAINT fragments_size CHECK (size BETWEEN 1 AND 4194304)
) STRICT;

CREATE TABLE image_styles (
    bucket_id BLOB NOT NULL,
    name TEXT COLLATE BINARY NOT NULL,
    enabled BOOLEAN NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (bucket_id, name),
    FOREIGN KEY (bucket_id) REFERENCES buckets(id) ON DELETE CASCADE
);

CREATE TABLE integrity_issues (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id BLOB CHECK (task_id IS NULL OR length(task_id)=16) NOT NULL,
    subject TEXT NOT NULL,
    code TEXT NOT NULL,
    chunk_id INTEGER,
    location_id BLOB CHECK (location_id IS NULL OR length(location_id)=16),
    stream_id INTEGER,
    bucket_id BLOB CHECK (bucket_id IS NULL OR length(bucket_id)=16),
    object_key BLOB,
    detail TEXT CHECK (json_valid(detail)) NOT NULL DEFAULT (JSON_OBJECT()),
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    CONSTRAINT integrity_issues_task FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE
) STRICT;

CREATE TABLE integrity_packs (
    task_id BLOB CHECK (task_id IS NULL OR length(task_id)=16) NOT NULL,
    pack_id INTEGER NOT NULL,
    error_code TEXT,
    PRIMARY KEY (task_id,pack_id),
    CONSTRAINT integrity_packs_task FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE,
    CONSTRAINT integrity_packs_pack FOREIGN KEY (pack_id) REFERENCES packs(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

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
    recorded_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)), history_subject INTEGER NOT NULL DEFAULT FALSE,
    PRIMARY KEY (bucket_id,seq),
    FOREIGN KEY (bucket_id) REFERENCES journal_buckets(bucket_id),
    FOREIGN KEY (stream_id) REFERENCES streams(id)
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

CREATE TABLE journal_file_frames (
    file_id BLOB NOT NULL,
    byte_offset INTEGER NOT NULL,
    encoded BLOB NOT NULL,
    PRIMARY KEY (file_id,byte_offset),
    FOREIGN KEY (file_id) REFERENCES journal_files(id)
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
    restored_bytes INTEGER NOT NULL DEFAULT 0, prepared_key BLOB, prepared_objects INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (job,source_bucket),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
) STRICT, WITHOUT ROWID;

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
    category TEXT NOT NULL, stage_key BLOB, logical_key BLOB, history_id TEXT, history_seq INTEGER, history_time INTEGER, history_marker INTEGER NOT NULL DEFAULT FALSE, origin_stream BLOB,
    PRIMARY KEY (job,source_bucket,object_key),
    FOREIGN KEY (job,source_bucket) REFERENCES journal_restore_buckets(job,source_bucket)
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

CREATE TABLE journal_restore_orphans (
    job BLOB NOT NULL,
    address BLOB NOT NULL,
    file_path TEXT NOT NULL,
    byte_count INTEGER NOT NULL CHECK (byte_count>=0),
    PRIMARY KEY (job,address),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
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

CREATE TABLE journal_snapshot_current (
    storage_id BLOB NOT NULL,
    bucket_id BLOB NOT NULL,
    object_key BLOB NOT NULL,
    generation INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    deleted INTEGER NOT NULL,
    PRIMARY KEY (storage_id,bucket_id,object_key)
) STRICT, WITHOUT ROWID;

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

CREATE TABLE journal_snapshot_holds (
    bucket_id BLOB NOT NULL,
    seq INTEGER NOT NULL,
    storage_id BLOB NOT NULL,
    unit TEXT NOT NULL,
    address BLOB NOT NULL,
    block_key BLOB,
    PRIMARY KEY (bucket_id,seq,storage_id,unit,address)
) STRICT, WITHOUT ROWID;

CREATE TABLE journal_snapshot_inputs (
    bucket_id BLOB NOT NULL,
    seq INTEGER NOT NULL,
    page INTEGER NOT NULL,
    encrypted BLOB NOT NULL,
    PRIMARY KEY (bucket_id,seq,page)
) STRICT, WITHOUT ROWID;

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

CREATE TABLE journal_snapshot_refs (
    snapshot_id BLOB NOT NULL REFERENCES journal_snapshots(id),
    position_no INTEGER NOT NULL,
    owner BLOB NOT NULL,
    page_no INTEGER NOT NULL,
    PRIMARY KEY (snapshot_id,position_no),
    UNIQUE (snapshot_id,owner,page_no),
    FOREIGN KEY (owner,page_no) REFERENCES journal_snapshot_pages(owner,page_no)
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
    error_detail TEXT, checkpoint_body BLOB, checkpoint_size INTEGER NOT NULL DEFAULT 0,
    UNIQUE (storage_id,id)
) STRICT, WITHOUT ROWID;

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

CREATE TABLE key_replacements (
    id BLOB PRIMARY KEY,
    actor TEXT NOT NULL,
    plan TEXT NOT NULL CHECK(json_valid(plan)),
    result TEXT CHECK(result IS NULL OR json_valid(result)),
    expires_at INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE maintenance_controls (
    policy TEXT NOT NULL PRIMARY KEY,
    paused INTEGER CHECK (paused IN (0,1)) NOT NULL DEFAULT FALSE,
    last_scheduled_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    updated_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    CONSTRAINT maintenance_controls_policy CHECK (policy IN ('pack','reuse','reclaim','repack','range','gc','cleanup'))
) STRICT, WITHOUT ROWID;

CREATE TABLE maintenance_previews (
    id BLOB CHECK (id IS NULL OR length(id)=16) NOT NULL PRIMARY KEY,
    actor_id BLOB CHECK (actor_id IS NULL OR length(actor_id)=16) NOT NULL,
    token_id BLOB CHECK (token_id IS NULL OR length(token_id)=16),
    action TEXT NOT NULL,
    parameters TEXT CHECK (json_valid(parameters)) NOT NULL,
    fingerprint TEXT NOT NULL,
    expires_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)+600000000),
    task_id BLOB CHECK (task_id IS NULL OR length(task_id)=16),
    CONSTRAINT maintenance_previews_actor FOREIGN KEY (actor_id) REFERENCES web_users(id) ON DELETE CASCADE,
    CONSTRAINT maintenance_previews_token FOREIGN KEY (token_id) REFERENCES api_tokens(id) ON DELETE CASCADE,
    CONSTRAINT maintenance_previews_task FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE SET NULL,
    CONSTRAINT maintenance_previews_action CHECK (action IN ('unpack','sweep','quarantine','recheck'))
) STRICT, WITHOUT ROWID;

CREATE TABLE managed_keys (
    id BLOB CHECK (id IS NULL OR length(id)=16) NOT NULL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    purpose TEXT NOT NULL,
    key_algorithm TEXT NOT NULL DEFAULT 'raw',
    secret_encrypted BLOB,
    fingerprint BLOB CHECK (fingerprint IS NULL OR length(fingerprint)=32) NOT NULL,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    revoked_at INTEGER, recovery_read_only INTEGER NOT NULL DEFAULT FALSE,
    CONSTRAINT managed_keys_name CHECK (length(CAST(name AS BLOB)) BETWEEN 1 AND 128),
    CONSTRAINT managed_keys_purpose CHECK (purpose IN ('access','signing','block')),
    CONSTRAINT managed_keys_algorithm CHECK (key_algorithm IN ('raw','aes-256-gcm','chacha20-poly1305'))
) STRICT, WITHOUT ROWID;

CREATE TABLE media_operations (
    id BLOB CHECK (id IS NULL OR length(id)=16) NOT NULL PRIMARY KEY,
    user_id BLOB CHECK (user_id IS NULL OR length(user_id)=16) NOT NULL,
    token_id BLOB CHECK (token_id IS NULL OR length(token_id)=16),
    client_id BLOB CHECK (client_id IS NULL OR length(client_id)=16) NOT NULL,
    request_hash BLOB CHECK (request_hash IS NULL OR length(request_hash)=32) NOT NULL,
    result TEXT CHECK (json_valid(result)),
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    CONSTRAINT media_operations_user FOREIGN KEY (user_id) REFERENCES web_users(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE "member_bucket_grants" (
    user_id BLOB CHECK (user_id IS NULL OR length(user_id)=16) NOT NULL,
    project_id BLOB CHECK (project_id IS NULL OR length(project_id)=16) NOT NULL,
    bucket_id BLOB CHECK (bucket_id IS NULL OR length(bucket_id)=16) NOT NULL,
    actions INTEGER NOT NULL,
    PRIMARY KEY (user_id,bucket_id),
    CONSTRAINT member_grants_actions CHECK (actions BETWEEN 0 AND 2047),
    CONSTRAINT member_grants_member FOREIGN KEY (user_id,project_id) REFERENCES project_members(user_id,project_id) ON DELETE CASCADE,
    CONSTRAINT member_grants_bucket FOREIGN KEY (bucket_id,project_id) REFERENCES buckets(id,project_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE "member_external_grants" (
    user_id BLOB NOT NULL CHECK (length(user_id)=16),
    project_id BLOB NOT NULL CHECK (length(project_id)=16),
    bucket_id BLOB NOT NULL CHECK (length(bucket_id)=16),
    actions INTEGER NOT NULL CHECK (actions BETWEEN 0 AND 31),
    PRIMARY KEY (user_id,bucket_id),
    FOREIGN KEY (user_id,project_id) REFERENCES project_members(user_id,project_id) ON DELETE CASCADE,
    FOREIGN KEY (bucket_id,project_id) REFERENCES external_buckets(id,project_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE mirroring_keys (
    bucket_id BLOB NOT NULL REFERENCES buckets(id) ON DELETE CASCADE,
    object_key BLOB NOT NULL,
    blocked INTEGER NOT NULL DEFAULT FALSE CHECK (blocked IN (0,1)),
    task_id BLOB REFERENCES tasks(id) ON DELETE SET NULL,
    revision INTEGER NOT NULL DEFAULT 0,
    external_id BLOB,
    external_revision INTEGER,
    missing_until INTEGER NOT NULL DEFAULT 0,
    retry_after INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (bucket_id, object_key)
);

CREATE TABLE mokyu_meta (
    id INTEGER PRIMARY KEY CHECK(id=1),
    schema_version INTEGER NOT NULL CHECK(schema_version>0),
    deployment_id BLOB NOT NULL DEFAULT(randomblob(16)) CHECK(length(deployment_id)=16),
    deployment_key_fingerprint BLOB CHECK(length(deployment_key_fingerprint)=32),
    gc_paused INTEGER NOT NULL DEFAULT 0 CHECK(gc_paused IN (0,1)),
    maintenance INTEGER NOT NULL DEFAULT 0 CHECK(maintenance IN (0,1)),
    project_management INTEGER NOT NULL DEFAULT 0 CHECK(project_management IN (0,1)),
    pack_creation_paused INTEGER NOT NULL DEFAULT 0 CHECK(pack_creation_paused IN (0,1))
, deployment_mode TEXT NOT NULL DEFAULT 'single'
    CHECK (deployment_mode IN ('single', 'single_control')), deployment_mode_revision INTEGER NOT NULL DEFAULT 1
    CHECK (deployment_mode_revision > 0), control_epoch INTEGER NOT NULL DEFAULT 0 CHECK (control_epoch >= 0), remote_work INTEGER NOT NULL DEFAULT 0 CHECK(remote_work IN (0,1)), node_directory_revision INTEGER NOT NULL DEFAULT 1) STRICT;

CREATE TABLE multipart_carriers (
    location_id BLOB NOT NULL PRIMARY KEY,
    upload_id BLOB REFERENCES uploads(id) ON DELETE SET NULL,
    stream_id INTEGER REFERENCES streams(id) ON DELETE SET NULL,
    storage_id BLOB NOT NULL REFERENCES storages(id),
    created_at INTEGER NOT NULL,
    UNIQUE(upload_id,stream_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE multipart_files (
    id BLOB NOT NULL PRIMARY KEY CHECK (length(id)=16),
    upload_id BLOB REFERENCES uploads(id) ON DELETE SET NULL,
    storage_id BLOB NOT NULL REFERENCES storages(id),
    source_id INTEGER UNIQUE REFERENCES raw_sources(id),
    reclaim_pending INTEGER NOT NULL DEFAULT 0 CHECK (reclaim_pending IN (0,1)),
    state TEXT NOT NULL DEFAULT 'open' CHECK (state IN ('open','sealed','deleting'))
, node_id BLOB, part_stream INTEGER, request_hash BLOB) STRICT, WITHOUT ROWID;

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

CREATE TABLE native_part_reads (
    token BLOB NOT NULL PRIMARY KEY,
    stream_id INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    FOREIGN KEY (stream_id) REFERENCES streams(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE native_parts (
    upload_id BLOB NOT NULL,
    part_number INTEGER NOT NULL,
    stream_id INTEGER NOT NULL,
    file_id BLOB,
    node_id BLOB NOT NULL,
    size INTEGER NOT NULL,
    remote_etag TEXT,
    cached INTEGER NOT NULL DEFAULT 0,
    token BLOB,
    expires_at INTEGER,
    retry_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    error TEXT,
    PRIMARY KEY (upload_id,part_number),
    FOREIGN KEY (upload_id) REFERENCES native_uploads(upload_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE native_uploads (
    upload_id BLOB NOT NULL PRIMARY KEY,
    storage_id BLOB NOT NULL,
    source_location BLOB NOT NULL UNIQUE,
    raw_id INTEGER,
    profile_revision INTEGER NOT NULL,
    upstream TEXT,
    manifest_hash TEXT,
    token BLOB,
    expires_at INTEGER,
    FOREIGN KEY (raw_id) REFERENCES raw_sources(id) ON DELETE SET NULL,
    FOREIGN KEY (upload_id) REFERENCES uploads(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE node_boots (
    node_id BLOB NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
    boot_id BLOB NOT NULL CHECK (length(boot_id)=16),
    PRIMARY KEY (node_id,boot_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE node_completion_parts (
    upload_id BLOB NOT NULL,
    ordinal INTEGER NOT NULL,
    stream_id INTEGER NOT NULL,
    part_number INTEGER NOT NULL,
    size INTEGER NOT NULL,
    etag TEXT NOT NULL,
    checksums TEXT NOT NULL,
    PRIMARY KEY (upload_id,ordinal),
    FOREIGN KEY (upload_id) REFERENCES node_completions(upload_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE node_completions (
    upload_id BLOB NOT NULL PRIMARY KEY,
    manifest_hash TEXT NOT NULL,
    conditions TEXT NOT NULL,
    summary TEXT NOT NULL,
    FOREIGN KEY (upload_id) REFERENCES uploads(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE node_handoffs (
    node_id BLOB PRIMARY KEY,
    operation BLOB NOT NULL,
    revision INTEGER NOT NULL CHECK(revision>0),
    state TEXT NOT NULL CHECK(state IN ('serving','preparing','offline_ready','resuming')),
    FOREIGN KEY (node_id) REFERENCES nodes(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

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

CREATE TABLE node_native_work (
    node_id BLOB NOT NULL,
    operation_id BLOB NOT NULL,
    credential_generation INTEGER NOT NULL,
    boot_id BLOB NOT NULL,
    fence BLOB NOT NULL,
    target_stream INTEGER,
    token BLOB NOT NULL UNIQUE,
    storage_id BLOB NOT NULL,
    work TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    result_hash BLOB,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    PRIMARY KEY (node_id,operation_id),
    FOREIGN KEY (node_id) REFERENCES nodes(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE node_notices (
    node_id BLOB NOT NULL,
    slot INTEGER NOT NULL CHECK (slot BETWEEN 0 AND 1023),
    generation BLOB NOT NULL,
    event_id BLOB NOT NULL UNIQUE,
    scope TEXT NOT NULL CHECK (scope IN ('object','bucket','storage','reset')),
    resource_id BLOB NOT NULL,
    object_key BLOB NOT NULL,
    retry_at INTEGER,
    PRIMARY KEY (node_id,slot),
    FOREIGN KEY (node_id) REFERENCES notification_consumers(node_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE node_read_permits (
    token BLOB NOT NULL,
    read_id BLOB NOT NULL,
    PRIMARY KEY(token,read_id),
    FOREIGN KEY (token) REFERENCES storage_permits(token) ON DELETE CASCADE,
    FOREIGN KEY (read_id) REFERENCES node_reads(read_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE node_read_sources (
    window_id BLOB NOT NULL,
    source_type TEXT NOT NULL,
    location_id BLOB NOT NULL,
    PRIMARY KEY (window_id,source_type,location_id),
    FOREIGN KEY (window_id) REFERENCES node_read_windows(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE node_read_windows (
    id BLOB NOT NULL PRIMARY KEY,
    read_id BLOB NOT NULL,
    offset_bytes INTEGER NOT NULL,
    mapping TEXT NOT NULL,
    UNIQUE (read_id,offset_bytes),
    FOREIGN KEY (read_id) REFERENCES node_reads(read_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE node_reads (
    read_id BLOB NOT NULL PRIMARY KEY,
    node_id BLOB NOT NULL,
    boot_id BLOB NOT NULL,
    fence BLOB NOT NULL,
    credential_generation INTEGER NOT NULL,
    operation_id BLOB NOT NULL,
    request_hash BLOB NOT NULL,
    stream_id INTEGER NOT NULL,
    payload_revision INTEGER NOT NULL,
    offset_bytes INTEGER NOT NULL,
    end_bytes INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    UNIQUE (node_id,fence,operation_id),
    FOREIGN KEY (node_id) REFERENCES nodes(id),
    FOREIGN KEY (stream_id) REFERENCES streams(id),
    CONSTRAINT node_reads_offsets CHECK (offset_bytes>=0 AND end_bytes>=offset_bytes),
    CONSTRAINT node_reads_generation CHECK (credential_generation>0 AND payload_revision>0)
) STRICT, WITHOUT ROWID;

CREATE TABLE node_receipts (
    node_id BLOB NOT NULL,
    operation_id BLOB NOT NULL,
    action TEXT NOT NULL,
    credential_generation INTEGER NOT NULL,
    request_hash BLOB NOT NULL,
    result TEXT NOT NULL,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    PRIMARY KEY (node_id,operation_id),
    FOREIGN KEY (node_id) REFERENCES nodes(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE node_runtime_samples (
    node_id BLOB NOT NULL REFERENCES nodes(id),
    received_at INTEGER NOT NULL,
    sample TEXT NOT NULL,
    PRIMARY KEY (node_id, received_at)
);

CREATE TABLE node_work (
    node_id BLOB NOT NULL REFERENCES nodes(id),
    operation_id BLOB NOT NULL CHECK(length(operation_id)=16),
    boot_id BLOB NOT NULL CHECK(length(boot_id)=16),
    fence BLOB NOT NULL CHECK(length(fence)=16),
    request_hash BLOB NOT NULL CHECK(length(request_hash)=32),
    task_id BLOB REFERENCES tasks(id) ON DELETE SET NULL,
    token BLOB NOT NULL CHECK(length(token)=16),
    plan TEXT CHECK(plan IS NULL OR json_valid(plan)),
    materials_encrypted BLOB,
    result_hash BLOB CHECK(result_hash IS NULL OR length(result_hash)=32),
    expires_at INTEGER NOT NULL,
    PRIMARY KEY (node_id,operation_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE node_write_batches (
    node_id BLOB NOT NULL,
    operation_id BLOB NOT NULL,
    batch_id INTEGER NOT NULL,
    request_hash BLOB NOT NULL,
    end_bytes INTEGER NOT NULL,
    plan TEXT NOT NULL,
    ready INTEGER NOT NULL DEFAULT 0,
    commit_hash BLOB,
    PRIMARY KEY (node_id,operation_id,batch_id),
    FOREIGN KEY (node_id,operation_id) REFERENCES node_writes(node_id,operation_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE node_write_permits (
    token BLOB NOT NULL PRIMARY KEY,
    node_id BLOB NOT NULL,
    operation_id BLOB NOT NULL, batch_id INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (token) REFERENCES storage_permits(token) ON DELETE CASCADE,
    FOREIGN KEY (node_id,operation_id) REFERENCES node_writes(node_id,operation_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE node_write_raw (
    node_id BLOB NOT NULL,
    operation_id BLOB NOT NULL,
    request_hash BLOB NOT NULL,
    source_id INTEGER NOT NULL,
    location_id BLOB NOT NULL,
    size INTEGER NOT NULL,
    digest BLOB NOT NULL,
    content_hash BLOB,
    committed INTEGER NOT NULL,
    PRIMARY KEY (node_id,operation_id),
    FOREIGN KEY (node_id,operation_id) REFERENCES node_writes(node_id,operation_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE node_write_tails (
    node_id BLOB NOT NULL,
    operation_id BLOB NOT NULL,
    request_hash BLOB NOT NULL,
    fragment_id INTEGER NOT NULL,
    location_id BLOB NOT NULL,
    storage_id BLOB NOT NULL,
    object_key TEXT NOT NULL,
    offset_bytes INTEGER NOT NULL,
    size INTEGER NOT NULL,
    committed INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (node_id,operation_id),
    FOREIGN KEY (node_id,operation_id) REFERENCES node_writes(node_id,operation_id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE node_writes (
    node_id BLOB NOT NULL,
    operation_id BLOB NOT NULL,
    lease_id BLOB NOT NULL UNIQUE,
    boot_id BLOB NOT NULL,
    fence BLOB NOT NULL,
    credential_generation INTEGER NOT NULL,
    request_hash BLOB NOT NULL,
    stream_id INTEGER,
    bucket_id BLOB NOT NULL,
    storage_id BLOB NOT NULL,
    block_key_id BLOB,
    profile TEXT NOT NULL,
    intent TEXT NOT NULL,
    copy_source TEXT,
    next_offset INTEGER NOT NULL DEFAULT 0,
    next_batch INTEGER NOT NULL DEFAULT 1,
    phase TEXT NOT NULL DEFAULT 'active',
    publish_hash BLOB,
    published TEXT,
    expires_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    PRIMARY KEY (node_id,operation_id),
    FOREIGN KEY (node_id) REFERENCES nodes(id),
    FOREIGN KEY (stream_id) REFERENCES streams(id) ON DELETE SET NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE "nodes" (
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

CREATE TABLE nonce_counters (
    block_key_id BLOB NOT NULL REFERENCES managed_keys(id),
    type_tag INTEGER NOT NULL CHECK (type_tag BETWEEN 0 AND 31),
    reserved_id INTEGER NOT NULL DEFAULT 0 CHECK (reserved_id>=0),
    PRIMARY KEY (block_key_id,type_tag)
) STRICT;

CREATE TABLE nonce_observations (
    block_key_id BLOB NOT NULL PRIMARY KEY REFERENCES managed_keys(id),
    data TEXT NOT NULL CHECK(json_valid(data)),
    revision INTEGER NOT NULL CHECK(revision > 0)
) WITHOUT ROWID;

CREATE TABLE "notification_consumers" (
    node_id BLOB NOT NULL PRIMARY KEY,
    generation BLOB NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('control','relay','data','worker','node','storage')),
    expires_at INTEGER NOT NULL,
    FOREIGN KEY (node_id) REFERENCES nodes(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE object_time_points (
    bucket_id BLOB NOT NULL,
    object_key BLOB NOT NULL,
    seq INTEGER NOT NULL,
    seen_us INTEGER NOT NULL,
    stream_id INTEGER,
    PRIMARY KEY(bucket_id,object_key,seq),
    FOREIGN KEY(bucket_id) REFERENCES bucket_time_windows(bucket_id) ON DELETE CASCADE,
    FOREIGN KEY(stream_id) REFERENCES streams(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE object_version_clocks (
    bucket_id BLOB NOT NULL PRIMARY KEY,
    version_seq INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (bucket_id) REFERENCES buckets(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE object_versions (
    bucket_id BLOB NOT NULL,
    object_key BLOB NOT NULL,
    seq INTEGER NOT NULL,
    version_id TEXT NOT NULL,
    stream_id INTEGER,
    modified_us INTEGER NOT NULL,
    PRIMARY KEY (bucket_id,object_key,seq),
    UNIQUE (bucket_id,object_key,version_id),
    FOREIGN KEY (bucket_id) REFERENCES buckets(id),
    FOREIGN KEY (stream_id) REFERENCES streams(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE object_write_receipts (
    stream_id INTEGER NOT NULL PRIMARY KEY REFERENCES streams(id) ON DELETE CASCADE,
    version_id TEXT NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE objects (
    bucket_id BLOB CHECK (bucket_id IS NULL OR length(bucket_id)=16) NOT NULL,
    object_key BLOB NOT NULL,
    stream_id INTEGER,
    write_token INTEGER NOT NULL,
    catalog_size INTEGER,
    catalog_modified INTEGER,
    catalog_type TEXT,
    catalog_category TEXT,
    catalog_public INTEGER CHECK (catalog_public IN (0,1)), version_switch INTEGER NOT NULL DEFAULT FALSE,
    PRIMARY KEY (bucket_id,object_key),
    CONSTRAINT objects_bucket FOREIGN KEY (bucket_id) REFERENCES buckets(id),
    CONSTRAINT objects_stream FOREIGN KEY (stream_id) REFERENCES streams(id),
    CONSTRAINT objects_key CHECK (length(CAST(object_key AS BLOB)) BETWEEN 1 AND 1024)
) STRICT, WITHOUT ROWID;

CREATE TABLE pack_access_windows (
    pack_id INTEGER NOT NULL,
    window_start INTEGER NOT NULL,
    downloads INTEGER NOT NULL DEFAULT 0,
    downloaded_bytes INTEGER NOT NULL DEFAULT 0,
    partial_downloads INTEGER NOT NULL DEFAULT 0,
    useful_bytes INTEGER NOT NULL DEFAULT 0,
    partial_bytes INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    PRIMARY KEY (pack_id,window_start),
    CONSTRAINT pack_access_source FOREIGN KEY (pack_id) REFERENCES packs(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE pack_changes (
    pack_id INTEGER NOT NULL PRIMARY KEY,
    generation INTEGER NOT NULL DEFAULT 1,
    next_check_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    reason TEXT NOT NULL DEFAULT 'reuse',
    CONSTRAINT pack_changes_pack FOREIGN KEY (pack_id) REFERENCES packs(id) ON DELETE CASCADE,
    CONSTRAINT pack_changes_reason CHECK (reason IN ('reuse','reclaim')),
    CONSTRAINT pack_changes_generation CHECK (generation>0)
) STRICT, WITHOUT ROWID;

CREATE TABLE pack_inputs (
    task_id BLOB CHECK (task_id IS NULL OR length(task_id)=16) NOT NULL,
    chunk_id INTEGER NOT NULL,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    PRIMARY KEY (task_id,chunk_id),
    CONSTRAINT pack_inputs_task FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE,
    CONSTRAINT pack_inputs_source FOREIGN KEY (chunk_id) REFERENCES chunks(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE pack_maintenance (
    stream_id INTEGER NOT NULL PRIMARY KEY,
    progress_cursor INTEGER NOT NULL DEFAULT 0,
    generation INTEGER NOT NULL DEFAULT 1,
    next_check_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    updated_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    reason TEXT NOT NULL DEFAULT 'pack',
    CONSTRAINT pack_maintenance_stream FOREIGN KEY (stream_id) REFERENCES streams(id) ON DELETE CASCADE,
    CONSTRAINT pack_maintenance_reason CHECK (reason IN ('pack','repack')),
    CONSTRAINT pack_maintenance_progress CHECK (progress_cursor>=0 AND generation>0)
) STRICT, WITHOUT ROWID;

CREATE TABLE pack_member_access_windows (
    pack_id INTEGER NOT NULL,
    window_start INTEGER NOT NULL,
    chunk_id INTEGER NOT NULL,
    downloads INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (pack_id,window_start,chunk_id),
    CONSTRAINT pack_member_access_pack FOREIGN KEY (pack_id) REFERENCES packs(id) ON DELETE CASCADE,
    CONSTRAINT pack_member_access_chunk FOREIGN KEY (chunk_id) REFERENCES chunks(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE pack_members (
    pack_id INTEGER NOT NULL,
    ordinal INTEGER NOT NULL,
    chunk_id INTEGER NOT NULL,
    offset_bytes INTEGER NOT NULL, encoding_uuid BLOB CHECK (encoding_uuid IS NULL OR length(encoding_uuid) = 16), encoded_size INTEGER CHECK (encoded_size BETWEEN 1 AND 4194320), compressed INTEGER CHECK (compressed IN (0, 1)), encryption_algorithm TEXT, block_key_id BLOB REFERENCES managed_keys(id), nonce BLOB CHECK (nonce IS NULL OR length(nonce) = 12),
    PRIMARY KEY (pack_id,ordinal),
    CONSTRAINT members_pack FOREIGN KEY (pack_id) REFERENCES packs(id) ON DELETE CASCADE,
    CONSTRAINT members_chunk FOREIGN KEY (chunk_id) REFERENCES chunks(id),
    CONSTRAINT members_ordinal CHECK (ordinal BETWEEN 0 AND 4095),
    CONSTRAINT members_offset CHECK (offset_bytes>=0)
) STRICT, WITHOUT ROWID;

CREATE TABLE pack_read_shapes (
    stream_id INTEGER NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
    start_bytes INTEGER NOT NULL,
    end_bytes INTEGER NOT NULL,
    requests INTEGER NOT NULL,
    observed_hour INTEGER NOT NULL,
    saved_gets INTEGER NOT NULL,
    PRIMARY KEY (stream_id, start_bytes, end_bytes, observed_hour),
    CHECK (start_bytes >= 0 AND end_bytes > start_bytes AND requests > 0 AND saved_gets >= 0)
) STRICT, WITHOUT ROWID;

CREATE TABLE pack_repack_queue (
    task_id BLOB NOT NULL,
    stream_id INTEGER NOT NULL,
    saved_gets INTEGER NOT NULL,
    PRIMARY KEY (task_id,stream_id),
    FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE packs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    location_id BLOB CHECK (location_id IS NULL OR length(location_id)=16) NOT NULL UNIQUE,
    storage_id BLOB CHECK (storage_id IS NULL OR length(storage_id)=16) NOT NULL,
    encryption_algorithm TEXT NOT NULL,
    block_key_id BLOB CHECK (block_key_id IS NULL OR length(block_key_id)=16),
    raw_size INTEGER NOT NULL,
    stored_size INTEGER,
    pack_compressed INTEGER CHECK (pack_compressed IN (0,1)) NOT NULL DEFAULT FALSE,
    nonce BLOB,
    digest BLOB CHECK (digest IS NULL OR length(digest)=32),
    member_count INTEGER NOT NULL,
    state TEXT NOT NULL,
    owner_task BLOB CHECK (owner_task IS NULL OR length(owner_task)=16),
    pack_fingerprint TEXT CHECK (json_valid(pack_fingerprint)) NOT NULL,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    unreferenced_at INTEGER,
    deleted_at INTEGER,
    range_checked_at INTEGER,
    stored_at INTEGER, quarantined_at INTEGER, quarantine_code TEXT CONSTRAINT packs_quarantine CHECK ((quarantined_at IS NULL) = (quarantine_code IS NULL)), quarantine_revision INTEGER NOT NULL DEFAULT 0 CONSTRAINT packs_quarantine_revision CHECK (quarantine_revision >= 0), nonce_id INTEGER, gc_retry_at INTEGER,
    CONSTRAINT packs_storage FOREIGN KEY (storage_id) REFERENCES storages(id),
    CONSTRAINT packs_key FOREIGN KEY (block_key_id) REFERENCES managed_keys(id),
    CONSTRAINT packs_owner FOREIGN KEY (owner_task) REFERENCES tasks(id) ON DELETE SET NULL,
    CONSTRAINT packs_algorithm CHECK (encryption_algorithm IN ('none','aes-256-gcm','chacha20-poly1305')),
    CONSTRAINT packs_encryption CHECK ((encryption_algorithm='none' AND block_key_id IS NULL) OR (encryption_algorithm<>'none' AND block_key_id IS NOT NULL)),
    CONSTRAINT packs_size CHECK (raw_size>0 AND (stored_size IS NULL OR stored_size>0)),
    CONSTRAINT packs_members CHECK (member_count BETWEEN 2 AND 4096),
    CONSTRAINT packs_nonce CHECK (nonce IS NULL OR length(CAST(nonce AS BLOB))=12),
    CONSTRAINT packs_state CHECK (state IN ('preparing','ready','retired','deleting','deleted'))
) STRICT;

CREATE TABLE parts (
    upload_id BLOB CHECK (upload_id IS NULL OR length(upload_id)=16) NOT NULL,
    part_number INTEGER NOT NULL,
    stream_id INTEGER,
    write_token INTEGER NOT NULL,
    quota_size INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (upload_id,part_number),
    CONSTRAINT parts_upload FOREIGN KEY (upload_id) REFERENCES uploads(id) ON DELETE CASCADE,
    CONSTRAINT parts_stream FOREIGN KEY (stream_id) REFERENCES streams(id),
    CONSTRAINT parts_number CHECK (part_number BETWEEN 1 AND 10000),
    CONSTRAINT parts_quota_size CHECK (quota_size>=0)
) STRICT, WITHOUT ROWID;

CREATE TABLE pending_uploads (
    chunk_id INTEGER NOT NULL PRIMARY KEY,
    stream_id INTEGER,
    offset_bytes INTEGER NOT NULL,
    staged_size INTEGER NOT NULL,
    cache_key TEXT,
    source_pack_id INTEGER,
    owner_task BLOB CHECK (owner_task IS NULL OR length(owner_task)=16),
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    next_retry_at INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT, encoding_policy TEXT CHECK (encoding_policy IS NULL OR json_valid(encoding_policy)), node_id BLOB,
    CONSTRAINT pending_chunk FOREIGN KEY (chunk_id) REFERENCES chunks(id),
    CONSTRAINT pending_stream FOREIGN KEY (stream_id) REFERENCES streams(id) ON DELETE SET NULL,
    CONSTRAINT pending_pack FOREIGN KEY (source_pack_id) REFERENCES packs(id),
    CONSTRAINT pending_owner FOREIGN KEY (owner_task) REFERENCES tasks(id) ON DELETE SET NULL,
    CONSTRAINT pending_size CHECK (staged_size>0),
    CONSTRAINT pending_offset CHECK (offset_bytes>=0),
    CONSTRAINT pending_attempts CHECK (attempts>=0)
) STRICT, WITHOUT ROWID;

CREATE TABLE physical_demand (
    unit SMALLINT NOT NULL CHECK (unit BETWEEN 0 AND 3),
    physical_id BLOB NOT NULL,
    last_read BIGINT NOT NULL,
    read_count BIGINT NOT NULL,
    served_bytes BIGINT NOT NULL,
    origin_reads BIGINT NOT NULL,
    PRIMARY KEY (unit,physical_id)
);

CREATE TABLE physical_demand_windows (
    unit SMALLINT NOT NULL CHECK (unit BETWEEN 0 AND 3),
    physical_id BLOB NOT NULL,
    hour_start BIGINT NOT NULL,
    read_count BIGINT NOT NULL,
    served_bytes BIGINT NOT NULL,
    origin_reads BIGINT NOT NULL,
    PRIMARY KEY (unit,physical_id,hour_start)
);

CREATE TABLE project_members (
    user_id BLOB CHECK (user_id IS NULL OR length(user_id)=16) NOT NULL,
    project_id BLOB CHECK (project_id IS NULL OR length(project_id)=16) NOT NULL,
    role TEXT NOT NULL,
    scope TEXT NOT NULL,
    PRIMARY KEY (user_id,project_id),
    CONSTRAINT project_members_user FOREIGN KEY (user_id) REFERENCES web_users(id) ON DELETE CASCADE,
    CONSTRAINT project_members_project FOREIGN KEY (project_id) REFERENCES projects(id) ON DELETE CASCADE,
    CONSTRAINT project_members_role CHECK (role IN ('reader','writer','maintainer')),
    CONSTRAINT project_members_scope CHECK (scope IN ('all','selected'))
) STRICT, WITHOUT ROWID;

CREATE TABLE projects (
    id BLOB CHECK (id IS NULL OR length(id)=16) NOT NULL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL DEFAULT '',
    builtin INTEGER CHECK (builtin IN (0,1)) NOT NULL DEFAULT FALSE,
    allow_bucket_create INTEGER CHECK (allow_bucket_create IN (0,1)) NOT NULL DEFAULT FALSE,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    CONSTRAINT projects_name CHECK (length(CAST(name AS BLOB)) BETWEEN 1 AND 128),
    CONSTRAINT projects_description CHECK (length(CAST(description AS BLOB))<=2000)
) STRICT, WITHOUT ROWID;

CREATE TABLE quota_reservations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    bucket_id BLOB CHECK (bucket_id IS NULL OR length(bucket_id)=16) NOT NULL,
    object_key BLOB NOT NULL,
    stream_id INTEGER UNIQUE,
    upload_id BLOB CHECK (upload_id IS NULL OR length(upload_id)=16) UNIQUE,
    result_stream_id INTEGER UNIQUE,
    closed INTEGER CHECK (closed IN (0,1)) NOT NULL DEFAULT FALSE,
    replaced_stream_id INTEGER,
    credit_bytes INTEGER NOT NULL DEFAULT 0,
    logical_bytes INTEGER NOT NULL DEFAULT 0,
    inflight_bytes INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT reservations_bucket FOREIGN KEY (bucket_id) REFERENCES buckets(id),
    CONSTRAINT reservations_stream FOREIGN KEY (stream_id) REFERENCES streams(id),
    CONSTRAINT reservations_upload FOREIGN KEY (upload_id) REFERENCES uploads(id),
    CONSTRAINT reservations_result FOREIGN KEY (result_stream_id) REFERENCES streams(id) ON DELETE SET NULL,
    CONSTRAINT reservations_owner CHECK ((stream_id IS NULL)<>(upload_id IS NULL)),
    CONSTRAINT reservations_bytes CHECK (credit_bytes>=0 AND logical_bytes>=0 AND inflight_bytes>=0)
) STRICT;

CREATE TABLE quota_scopes (
    scope TEXT NOT NULL,
    scope_id BLOB CHECK (length(scope_id)=16) NOT NULL,
    used_bytes INTEGER NOT NULL DEFAULT 0,
    reserved_bytes INTEGER NOT NULL DEFAULT 0,
    inflight_bytes INTEGER NOT NULL DEFAULT 0,
    object_count INTEGER NOT NULL DEFAULT 0,
    bucket_count INTEGER NOT NULL DEFAULT 0,
    logical_bytes_limit INTEGER,
    inflight_bytes_limit INTEGER,
    bucket_count_limit INTEGER,
    PRIMARY KEY (scope,scope_id),
    CONSTRAINT quota_scope CHECK (scope IN ('project','bucket')),
    CONSTRAINT quota_bytes CHECK (used_bytes>=0 AND reserved_bytes>=0 AND inflight_bytes>=0),
    CONSTRAINT quota_counts CHECK (object_count>=0 AND bucket_count>=0),
    CONSTRAINT quota_limits CHECK ((logical_bytes_limit IS NULL OR logical_bytes_limit>=0) AND (inflight_bytes_limit IS NULL OR inflight_bytes_limit>=0) AND (bucket_count_limit IS NULL OR bucket_count_limit>=0))
) STRICT, WITHOUT ROWID;

CREATE TABLE quota_writes (
    stream_id INTEGER NOT NULL PRIMARY KEY,
    reservation_id INTEGER NOT NULL,
    allocated_bytes INTEGER NOT NULL DEFAULT 0,
    contribution_bytes INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT quota_writes_stream FOREIGN KEY (stream_id) REFERENCES streams(id),
    CONSTRAINT quota_writes_reservation FOREIGN KEY (reservation_id) REFERENCES quota_reservations(id) ON DELETE CASCADE,
    CONSTRAINT quota_writes_bytes CHECK (allocated_bytes>=0 AND contribution_bytes>=0)
) STRICT, WITHOUT ROWID;

CREATE TABLE raw_page_groups (
    source_id INTEGER NOT NULL REFERENCES raw_sources(id) ON DELETE CASCADE,
    group_no INTEGER NOT NULL CHECK (group_no >= 0),
    hashes BLOB NOT NULL CHECK (length(hashes) BETWEEN 32 AND 8192 AND length(hashes) % 32 = 0),
    PRIMARY KEY (source_id, group_no)
) WITHOUT ROWID;

CREATE TABLE raw_processing (
    stream_id INTEGER PRIMARY KEY REFERENCES streams(id) ON DELETE CASCADE,
    source_id INTEGER NOT NULL REFERENCES raw_sources(id) ON DELETE CASCADE,
    payload_revision INTEGER NOT NULL,
    content_hash BLOB CHECK (content_hash IS NULL OR length(content_hash)=32),
    source_revision INTEGER,
    token BLOB,
    lease_expires_at INTEGER,
    next_attempt_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
) STRICT;

CREATE TABLE raw_ranges (
    stream_id INTEGER NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
    offset_bytes INTEGER NOT NULL CHECK (offset_bytes>=0),
    length INTEGER NOT NULL CHECK (length>=0),
    source_id INTEGER NOT NULL REFERENCES raw_sources(id),
    source_offset INTEGER NOT NULL DEFAULT 0 CHECK (source_offset>=0),
    PRIMARY KEY (stream_id,offset_bytes)
) STRICT, WITHOUT ROWID;

CREATE TABLE "raw_sources" (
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
    unreferenced_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)), pending_upload INTEGER NOT NULL DEFAULT false, processing_task BLOB REFERENCES tasks(id) ON DELETE SET NULL, page_count INTEGER CHECK (page_count >= 0), page_size INTEGER NOT NULL DEFAULT 1048576
    CONSTRAINT raw_source_page_size CHECK (page_size IN (262144,1048576)), gc_retry_at INTEGER,
    CHECK (state<>'ready' OR digest IS NOT NULL),
    CHECK ((medium='memory')=(boot_id IS NOT NULL))
) STRICT;

CREATE TABLE raw_uploads (
    source_id INTEGER PRIMARY KEY REFERENCES raw_sources(id) ON DELETE CASCADE,
    token BLOB,
    deduplicate INTEGER NOT NULL,
    background INTEGER NOT NULL,
    content_hash BLOB,
    next_attempt_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
, node_id BLOB);

CREATE TABLE redundancy_backlogs (
    id BLOB PRIMARY KEY NOT NULL,
    max_pending_keys INTEGER NOT NULL,
    queued_keys INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (id) REFERENCES redundancy_links(id) ON DELETE CASCADE,
    CONSTRAINT redundancy_queue_capacity CHECK (max_pending_keys BETWEEN 1 AND 1000000),
    CONSTRAINT redundancy_queue_nonnegative CHECK (queued_keys >= 0),
    CONSTRAINT redundancy_queue_full CHECK (queued_keys <= max_pending_keys)
);

CREATE TABLE redundancy_catalog (
    singleton INTEGER PRIMARY KEY DEFAULT 1 CHECK (singleton=1)
);

CREATE TABLE redundancy_links (
    id BLOB NOT NULL PRIMARY KEY REFERENCES transfer_runs(task_id),
    source_bucket BLOB NOT NULL REFERENCES buckets(id),
    target_bucket BLOB REFERENCES buckets(id),
    external_bucket BLOB REFERENCES external_buckets(id),
    target_prefix TEXT NOT NULL,
    source_domain BLOB NOT NULL,
    source_space TEXT NOT NULL,
    target_domain BLOB NOT NULL,
    target_space TEXT NOT NULL,
    settings TEXT NOT NULL,
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision>0),
    scan_credit INTEGER NOT NULL DEFAULT 0 CHECK (scan_credit BETWEEN 0 AND 64),
    state TEXT NOT NULL DEFAULT 'preparing' CHECK (state IN ('preparing','active','reconciling','catchup','idle','pausing','paused','removing')),
    reconcile_prefix TEXT NOT NULL DEFAULT '',
    reconciled_at TEXT,
    next_reconcile_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')), synchronous INTEGER NOT NULL DEFAULT 0 CHECK (synchronous IN (0,1)) CHECK (NOT synchronous OR target_bucket IS NOT NULL),
    CHECK ((target_bucket IS NULL)<>(external_bucket IS NULL)),
    CHECK (target_bucket IS NULL OR source_bucket<>target_bucket),
    CHECK (length(CAST(target_prefix AS BLOB))<=1024 AND length(CAST(reconcile_prefix AS BLOB))<=1024)
);

CREATE TABLE replica_publications (
    id BLOB NOT NULL PRIMARY KEY,
    source_bucket BLOB NOT NULL,
    object_key BLOB NOT NULL,
    source_pin INTEGER,
    phase text NOT NULL DEFAULT 'admitted' CHECK (phase IN ('admitted','preparing','published','aborted')),
    early_ack INTEGER NOT NULL DEFAULT 0 CHECK (early_ack IN (0,1)),
    intent TEXT,
    intent_hash BLOB,
    result TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    FOREIGN KEY (source_bucket) REFERENCES buckets(id),
    FOREIGN KEY (source_pin) REFERENCES streams(id),
    CHECK (length(object_key) BETWEEN 1 AND 1024),
    CHECK (intent_hash IS NULL OR length(intent_hash)=32)
);

CREATE TABLE replica_targets (
    publication_id BLOB NOT NULL,
    link_id BLOB NOT NULL,
    link_revision BIGINT NOT NULL CHECK (link_revision>0),
    target_bucket BLOB NOT NULL,
    target_key BLOB NOT NULL,
    storage_id BLOB NOT NULL,
    profile_revision BIGINT NOT NULL CHECK (profile_revision>0),
    authority TEXT NOT NULL,
    permissions text NOT NULL,
    expected_version INTEGER,
    candidate INTEGER,
    task_id BLOB,
    phase text NOT NULL DEFAULT 'admitted' CHECK (phase IN ('admitted','preparing','prepared','published','aborted')),
    PRIMARY KEY (publication_id,link_id),
    FOREIGN KEY (publication_id) REFERENCES replica_publications(id) ON DELETE CASCADE,
    FOREIGN KEY (target_bucket) REFERENCES buckets(id),
    FOREIGN KEY (storage_id) REFERENCES storages(id),
    FOREIGN KEY (candidate) REFERENCES streams(id),
    FOREIGN KEY (task_id) REFERENCES tasks(id),
    CHECK (length(target_key) BETWEEN 1 AND 1024)
);

CREATE TABLE runtime_samples (
    sampled_at INTEGER NOT NULL PRIMARY KEY,
    data TEXT CHECK (json_valid(data)) NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE runtime_settings (
    section TEXT NOT NULL PRIMARY KEY,
    value TEXT NOT NULL CHECK(json_valid(value)),
    revision INTEGER NOT NULL DEFAULT 1 CHECK(revision>0),
    updated_at INTEGER NOT NULL DEFAULT(CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    is_default INTEGER NOT NULL DEFAULT 1 CHECK(is_default IN (0,1))
) STRICT, WITHOUT ROWID;

CREATE TABLE "s3_credential_grants" (
    access_key TEXT NOT NULL,
    bucket_id BLOB CHECK (bucket_id IS NULL OR length(bucket_id)=16) NOT NULL,
    actions INTEGER NOT NULL,
    PRIMARY KEY (access_key,bucket_id),
    CONSTRAINT credential_grants_actions CHECK (actions BETWEEN 0 AND 2047),
    CONSTRAINT credential_grants_credential FOREIGN KEY (access_key) REFERENCES s3_credentials(access_key_id) ON DELETE CASCADE,
    CONSTRAINT credential_grants_bucket FOREIGN KEY (bucket_id) REFERENCES buckets(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE s3_credentials (
    access_key_id TEXT NOT NULL PRIMARY KEY,
    secret_encrypted BLOB NOT NULL,
    enabled INTEGER CHECK (enabled IN (0,1)) NOT NULL DEFAULT TRUE,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    project_id BLOB CHECK (project_id IS NULL OR length(project_id)=16) NOT NULL,
    authorization_revision INTEGER NOT NULL DEFAULT 0,
    label TEXT NOT NULL DEFAULT '',
    expires_at INTEGER,
    last_used_at INTEGER,
    created_by BLOB CHECK (created_by IS NULL OR length(created_by)=16),
    CONSTRAINT s3_credentials_label CHECK (length(CAST(label AS BLOB))<=128),
    CONSTRAINT s3_credentials_project FOREIGN KEY (project_id) REFERENCES projects(id),
    CONSTRAINT s3_credentials_creator FOREIGN KEY (created_by) REFERENCES web_users(id) ON DELETE SET NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE session_refresh_tokens (
    id BLOB NOT NULL PRIMARY KEY CHECK(length(id)=16),
    session_id BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    family_id BLOB NOT NULL CHECK(length(family_id)=16),
    token_hash BLOB NOT NULL UNIQUE CHECK(length(token_hash)=32),
    created_at INTEGER NOT NULL DEFAULT(CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    last_used_at INTEGER NOT NULL DEFAULT(CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    expires_at INTEGER NOT NULL,
    revoked_at INTEGER,
    replaced_by BLOB REFERENCES session_refresh_tokens(id) ON DELETE SET NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE sessions (
    id BLOB NOT NULL PRIMARY KEY CHECK(length(id)=16),
    token_hash BLOB NOT NULL UNIQUE CHECK(length(token_hash)=32),
    user_id BLOB NOT NULL REFERENCES web_users(id) ON DELETE CASCADE,
    csrf_hash BLOB NOT NULL CHECK(length(csrf_hash)=32),
    expires_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL DEFAULT(CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    last_seen_at INTEGER NOT NULL DEFAULT(CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    reauthenticated_at INTEGER NOT NULL DEFAULT(CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    auth_revision INTEGER NOT NULL DEFAULT 0,
    user_agent TEXT NOT NULL DEFAULT '' CHECK(octet_length(user_agent)<=512)
) STRICT, WITHOUT ROWID;

CREATE TABLE setup_tokens (
    id INTEGER PRIMARY KEY CHECK(id=1),
    token_hash BLOB NOT NULL CHECK(length(token_hash)=32),
    created_at INTEGER NOT NULL DEFAULT(CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    expires_at INTEGER NOT NULL
) STRICT;

CREATE TABLE staging_objects (
    storage_id BLOB NOT NULL,
    object_key TEXT NOT NULL,
    size INTEGER NOT NULL,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)), gc_retry_at INTEGER,
    PRIMARY KEY (storage_id,object_key),
    FOREIGN KEY (storage_id) REFERENCES storages(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE storage_backup_discards (
    media_id BLOB NOT NULL,
    fragment_id BLOB NOT NULL,
    receipt TEXT NOT NULL CHECK(json_valid(receipt)),
    ready_at INTEGER NOT NULL,
    token BLOB,
    removed INTEGER NOT NULL DEFAULT FALSE,
    PRIMARY KEY(media_id,fragment_id)
) STRICT, WITHOUT ROWID;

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

CREATE TABLE storage_backup_scans (
    cluster_id BLOB NOT NULL PRIMARY KEY,
    after_id BLOB NOT NULL,
    verify_since INTEGER NOT NULL DEFAULT 0, through_id BLOB NOT NULL DEFAULT X'00000000000000000000000000000000', last_served INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT storage_backup_scan_cluster FOREIGN KEY(cluster_id) REFERENCES storage_clusters(id) ON DELETE CASCADE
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

CREATE TABLE storage_cluster_history (
    cluster_id BLOB NOT NULL REFERENCES storage_clusters(id),
    revision INTEGER NOT NULL CHECK(revision>0),
    manifest TEXT NOT NULL CHECK(json_valid(manifest)),
    digest TEXT NOT NULL CHECK(length(digest)=64),
    PRIMARY KEY(cluster_id,revision)
) STRICT, WITHOUT ROWID;

CREATE TABLE storage_cluster_lock (id INTEGER PRIMARY KEY CHECK(id=1)) STRICT;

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

CREATE TABLE storage_clusters (
    id BLOB PRIMARY KEY CHECK(length(id)=16),
    name TEXT NOT NULL UNIQUE CHECK(length(CAST(name AS BLOB)) BETWEEN 1 AND 128),
    revision INTEGER NOT NULL CHECK(revision>0),
    policy TEXT NOT NULL CHECK(json_valid(policy)),
    manifest TEXT NOT NULL CHECK(json_valid(manifest))
, allocation_group BLOB) STRICT, WITHOUT ROWID;

CREATE TABLE storage_devices (
    media_id BLOB PRIMARY KEY CHECK(length(media_id)=16),
    node_id BLOB NOT NULL UNIQUE REFERENCES nodes(id),
    cluster_id BLOB REFERENCES storage_clusters(id),
    observed_at INTEGER NOT NULL,
    announcement TEXT NOT NULL CHECK(json_valid(announcement))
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

CREATE TABLE storage_gates (
    storage_id BLOB NOT NULL,
    direction TEXT NOT NULL,
    PRIMARY KEY (storage_id,direction),
    FOREIGN KEY (storage_id) REFERENCES storages(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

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

CREATE TABLE storage_maintenance (
    storage_id BLOB NOT NULL REFERENCES storages(id) ON DELETE CASCADE,
    policy TEXT NOT NULL,
    last_scheduled_at INTEGER NOT NULL,
    PRIMARY KEY(storage_id,policy)
) STRICT;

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

CREATE TABLE storage_object_writes (
    operation BLOB NOT NULL PRIMARY KEY REFERENCES storage_payloads(operation),
    owner BLOB NOT NULL,
    condition TEXT NOT NULL CHECK(json_valid(condition)),
    previous BLOB REFERENCES storage_payloads(operation)
) STRICT, WITHOUT ROWID;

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

CREATE TABLE storage_permits (
    token BLOB NOT NULL PRIMARY KEY,
    storage_id BLOB NOT NULL,
    direction TEXT NOT NULL,
    holder BLOB NOT NULL,
    expires_at INTEGER NOT NULL,
    FOREIGN KEY (storage_id,direction) REFERENCES storage_gates(storage_id,direction) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE storage_profiles (
    storage_id BLOB CHECK (storage_id IS NULL OR length(storage_id)=16) NOT NULL PRIMARY KEY,
    revision INTEGER NOT NULL DEFAULT 1,
    connect_timeout TEXT NOT NULL DEFAULT '5s',
    request_timeout TEXT NOT NULL DEFAULT '30s',
    max_retries INTEGER NOT NULL DEFAULT 3,
    retry_timeout TEXT NOT NULL DEFAULT '120s',
    priority_aging TEXT NOT NULL DEFAULT '30s',
    min_storage_duration TEXT NOT NULL DEFAULT '0s',
    unreferenced_grace TEXT NOT NULL DEFAULT '48h',
    deleted_chunk_retention TEXT NOT NULL DEFAULT '7d',
    upload_retention TEXT NOT NULL DEFAULT '24h',
    cache_enabled INTEGER CHECK (cache_enabled IN (0,1)) NOT NULL DEFAULT FALSE,
    cache_soft_limit TEXT,
    cache_entries INTEGER,
    upload_cache INTEGER CHECK (upload_cache IN (0,1)) NOT NULL DEFAULT FALSE,
    upload_cache_size TEXT,
    compression_enabled INTEGER CHECK (compression_enabled IN (0,1)) NOT NULL DEFAULT FALSE,
    compression_strategy TEXT NOT NULL DEFAULT 'always',
    compression_level INTEGER NOT NULL DEFAULT 6,
    compression_sample_level INTEGER NOT NULL DEFAULT 3,
    compression_min_savings_percent INTEGER NOT NULL DEFAULT 2,
    compression_min_savings_bytes INTEGER NOT NULL DEFAULT 256,
    pack_enabled INTEGER CHECK (pack_enabled IN (0,1)) NOT NULL DEFAULT FALSE,
    pack_max_size TEXT NOT NULL DEFAULT '32MiB',
    pack_upload_flush_timeout TEXT NOT NULL DEFAULT '60s',
    pack_interval TEXT NOT NULL DEFAULT '1h',
    pack_reuse_interval TEXT NOT NULL DEFAULT '5m',
    pack_reclaim_interval TEXT NOT NULL DEFAULT '30m',
    pack_repack_interval TEXT NOT NULL DEFAULT '24h',
    pack_repack_cooldown TEXT NOT NULL DEFAULT '1h',
    pack_reclaim_min_savings_bytes TEXT NOT NULL DEFAULT '4MiB',
    pack_range_enabled INTEGER CHECK (pack_range_enabled IN (0,1)) NOT NULL DEFAULT FALSE,
    pack_range_interval TEXT NOT NULL DEFAULT '15m',
    pack_range_window TEXT NOT NULL DEFAULT '24h',
    pack_range_min_downloads INTEGER NOT NULL DEFAULT 8,
    pack_range_min_savings_percent INTEGER NOT NULL DEFAULT 50,
    pack_range_min_savings_bytes TEXT NOT NULL DEFAULT '64MiB',
    pack_range_repack_after TEXT NOT NULL DEFAULT '30d',
    pack_range_repack_window TEXT NOT NULL DEFAULT '7d',
    pack_range_repack_retry_interval TEXT NOT NULL DEFAULT '7d',
    pack_concurrency INTEGER NOT NULL DEFAULT 1,
    integrity_concurrency INTEGER NOT NULL DEFAULT 1,
    integrity_rps INTEGER,
    integrity_bandwidth TEXT,
    integrity_batch_timeout TEXT NOT NULL DEFAULT '30s',
    read_concurrency INTEGER,
    upload_concurrency INTEGER,
    control_concurrency INTEGER,
    pack_byte_budget TEXT,
    integrity_byte_budget TEXT,
    maintenance_concurrency INTEGER,
    maintenance_byte_budget TEXT,
    migration_concurrency INTEGER,
    migration_byte_budget TEXT,
    updated_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)), cdc_enabled INTEGER NOT NULL DEFAULT 1 CHECK (cdc_enabled IN (0,1)), deduplication_enabled INTEGER NOT NULL DEFAULT 0 CHECK (deduplication_enabled IN (0,1)), multipart_idle_timeout TEXT NOT NULL DEFAULT '24h', min_free_space TEXT, write_processing TEXT NOT NULL DEFAULT 'inline', upload_cache_overflow TEXT NOT NULL DEFAULT 'fallback' CONSTRAINT storage_upload_overflow_check CHECK (upload_cache_overflow IN ('fallback','reject')), write_durability TEXT NOT NULL DEFAULT 'durable' CHECK(write_durability IN ('durable','buffered','volatile')), write_flush_interval INTEGER NOT NULL DEFAULT 0, write_backlog_max_age INTEGER NOT NULL DEFAULT 300, background_scheduling TEXT NOT NULL DEFAULT 'balanced' CONSTRAINT storage_background_scheduling CHECK(background_scheduling IN ('balanced','foreground')), public_cache_validation TEXT NOT NULL DEFAULT 'strict' CONSTRAINT storage_public_cache_validation CHECK(public_cache_validation IN ('strict','background')), public_cache_refresh_interval TEXT NOT NULL DEFAULT '1s', public_cache_max_age TEXT NOT NULL DEFAULT '5s', read_source_validation TEXT NOT NULL DEFAULT 'strict' CONSTRAINT storage_source_validation CHECK(read_source_validation IN ('strict','background')), source_validation_max_age TEXT NOT NULL DEFAULT '5s', read_integrity TEXT NOT NULL DEFAULT 'inline' CONSTRAINT storage_read_integrity CHECK(read_integrity IN ('inline','background','off')), file_delivery TEXT NOT NULL DEFAULT 'application' CONSTRAINT storage_file_delivery CHECK(file_delivery IN ('application','x_accel_redirect','x_sendfile')), file_delivery_prefix TEXT CONSTRAINT storage_delivery_prefix CHECK((file_delivery='application' AND file_delivery_prefix IS NULL) OR (file_delivery<>'application' AND file_delivery_prefix IS NOT NULL)), cors_cache_enabled INTEGER NOT NULL DEFAULT 0 CHECK (cors_cache_enabled IN (0, 1)), http_compression_enabled INTEGER NOT NULL DEFAULT 1 CHECK (http_compression_enabled IN (0, 1)), relay_region TEXT,
    CONSTRAINT storage_profiles_storage FOREIGN KEY (storage_id) REFERENCES storages(id) ON DELETE CASCADE,
    CONSTRAINT storage_profiles_revision CHECK (revision>0),
    CONSTRAINT storage_profiles_max_retries CHECK (max_retries BETWEEN 0 AND 100),
    CONSTRAINT storage_profiles_cache_entries CHECK (cache_entries IS NULL OR cache_entries>0),
    CONSTRAINT storage_profiles_compression_strategy CHECK (compression_strategy IN ('never','always','sample')),
    CONSTRAINT storage_profiles_compression_percent CHECK (compression_min_savings_percent BETWEEN 0 AND 100),
    CONSTRAINT storage_profiles_compression_bytes CHECK (compression_min_savings_bytes>=0),
    CONSTRAINT storage_profiles_pack_concurrency CHECK (pack_concurrency>0),
    CONSTRAINT storage_profiles_pack_downloads CHECK (pack_range_min_downloads>0),
    CONSTRAINT storage_profiles_pack_percent CHECK (pack_range_min_savings_percent BETWEEN 1 AND 100),
    CONSTRAINT storage_profiles_integrity_concurrency CHECK (integrity_concurrency>0),
    CONSTRAINT storage_profiles_integrity_rps CHECK (integrity_rps IS NULL OR integrity_rps>0),
    CONSTRAINT storage_profiles_read CHECK (read_concurrency IS NULL OR read_concurrency>0),
    CONSTRAINT storage_profiles_upload CHECK (upload_concurrency IS NULL OR upload_concurrency>0),
    CONSTRAINT storage_profiles_control CHECK (control_concurrency IS NULL OR control_concurrency>0),
    CONSTRAINT storage_profiles_maintenance CHECK (maintenance_concurrency IS NULL OR maintenance_concurrency>0),
    CONSTRAINT storage_profiles_migration CHECK (migration_concurrency IS NULL OR migration_concurrency>0)
) STRICT, WITHOUT ROWID;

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

CREATE TABLE storage_run_snapshots (
    run_id BLOB NOT NULL,
    storage_id BLOB NOT NULL,
    snapshot_id BLOB NOT NULL,
    PRIMARY KEY(run_id,storage_id),
    CONSTRAINT storage_run_snapshot_job FOREIGN KEY(run_id) REFERENCES storage_cluster_runs(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE "storages" (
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
    updated_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)), gc_next_kind INTEGER NOT NULL DEFAULT 0,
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

CREATE TABLE streams (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    bucket_id BLOB CHECK (bucket_id IS NULL OR length(bucket_id)=16) NOT NULL,
    object_key BLOB NOT NULL,
    stream_type TEXT NOT NULL,
    state TEXT NOT NULL,
    size INTEGER NOT NULL DEFAULT 0,
    etag TEXT NOT NULL DEFAULT '',
    metadata TEXT CHECK (json_valid(metadata)) NOT NULL DEFAULT (JSON_OBJECT()),
    public_read INTEGER CHECK (public_read IN (0,1)) NOT NULL DEFAULT FALSE,
    checksums TEXT CHECK (json_valid(checksums)) NOT NULL DEFAULT (JSON_OBJECT()),
    upload_cache_bypass INTEGER CHECK (upload_cache_bypass IN (0,1)) NOT NULL DEFAULT FALSE,
    write_authorization TEXT CHECK (json_valid(write_authorization)) NOT NULL,
    owner_task_id BLOB CHECK (owner_task_id IS NULL OR length(owner_task_id)=16),
    owner_execution_token BLOB CHECK (owner_execution_token IS NULL OR length(owner_execution_token)=16),
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    touched_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)), http_compression TEXT CHECK (json_valid(http_compression)) NOT NULL DEFAULT '{}', payload_type TEXT NOT NULL DEFAULT 'chunks' CHECK (payload_type IN ('chunks','raw')), payload_revision INTEGER NOT NULL DEFAULT 1 CHECK (payload_revision>0), publication_id BLOB REFERENCES replica_publications(id),
    CONSTRAINT streams_bucket FOREIGN KEY (bucket_id) REFERENCES buckets(id),
    CONSTRAINT streams_owner FOREIGN KEY (owner_task_id) REFERENCES tasks(id) ON DELETE SET NULL,
    CONSTRAINT streams_key CHECK (length(CAST(object_key AS BLOB)) BETWEEN 1 AND 1024),
    CONSTRAINT streams_type CHECK (stream_type IN ('object','part')),
    CONSTRAINT streams_state CHECK (state IN ('writing','ready','retired','abandoned')),
    CONSTRAINT streams_size CHECK (size>=0)
) STRICT;

CREATE TABLE tasks (
    id BLOB CHECK (id IS NULL OR length(id)=16) NOT NULL PRIMARY KEY,
    task_type TEXT NOT NULL,
    bucket_id BLOB CHECK (bucket_id IS NULL OR length(bucket_id)=16),
    state TEXT NOT NULL,
    progress_cursor TEXT,
    processed INTEGER NOT NULL DEFAULT 0,
    detail TEXT CHECK (json_valid(detail)) NOT NULL DEFAULT (JSON_OBJECT()),
    policy TEXT GENERATED ALWAYS AS (COALESCE(NULLIF(json_extract(detail,'$.policy'),'null'),task_type)) VIRTUAL,
    error TEXT,
    created_by_label TEXT NOT NULL DEFAULT 'Unknown',
    source TEXT NOT NULL DEFAULT 'unknown',
    execution_token BLOB CHECK (execution_token IS NULL OR length(execution_token)=16),
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    updated_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    started_at INTEGER, source_node BLOB,
    CONSTRAINT tasks_bucket FOREIGN KEY (bucket_id) REFERENCES buckets(id) ON DELETE SET NULL,
    CONSTRAINT tasks_state CHECK (state IN ('queued','running','paused','completed','failed')),
    CONSTRAINT tasks_type CHECK (task_type IN ('purge','sweep','integrity','pack','unpack','upload','cache_flush','gc','cleanup','storage_migration','rewrite','usage')),
    CONSTRAINT tasks_processed CHECK (processed>=0)
) STRICT, WITHOUT ROWID;

CREATE TABLE tier_locations (
    unit SMALLINT NOT NULL,
    physical_id BLOB NOT NULL,
    home_storage BLOB NOT NULL,
    storage_id BLOB NOT NULL,
    address BLOB NOT NULL UNIQUE,
    generation BIGINT NOT NULL,
    material TEXT NOT NULL,
    block_key_id BLOB,
    stored_bytes BIGINT NOT NULL,
    activated_at BIGINT NOT NULL,
    pressure_seconds BIGINT NOT NULL,
    pressure_since BIGINT NOT NULL DEFAULT 0,
    origin_reads BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (unit,physical_id),
    CONSTRAINT tier_location_unit CHECK (unit BETWEEN 0 AND 2),
    CONSTRAINT tier_location_generation CHECK (generation > 0),
    CONSTRAINT tier_location_size CHECK (stored_bytes >= 0),
    CONSTRAINT tier_location_pressure CHECK (pressure_seconds > 0 AND origin_reads >= 0),
    FOREIGN KEY (home_storage) REFERENCES storages(id),
    FOREIGN KEY (storage_id) REFERENCES storages(id),
    FOREIGN KEY (block_key_id) REFERENCES managed_keys(id)
);

CREATE TABLE tier_moves (
    id BLOB NOT NULL PRIMARY KEY,
    bucket_id BLOB NOT NULL,
    unit SMALLINT NOT NULL,
    physical_id BLOB NOT NULL,
    policy_revision BIGINT NOT NULL,
    source_generation BIGINT NOT NULL,
    source_storage BLOB NOT NULL,
    source_address BLOB NOT NULL,
    source_material TEXT NOT NULL,
    source_stamp BLOB NOT NULL,
    source_key BLOB,
    source_bytes BIGINT NOT NULL,
    target_storage BLOB NOT NULL,
    target_address BLOB NOT NULL UNIQUE,
    target_material TEXT,
    target_key BLOB,
    target_bytes BIGINT,
    receipt BLOB,
    checkpoint TEXT,
    phase VARCHAR(12) NOT NULL,
    queued_at BIGINT NOT NULL,
    retire_after BIGINT NOT NULL DEFAULT 0,
    UNIQUE (unit,physical_id),
    CONSTRAINT tier_move_unit CHECK (unit BETWEEN 0 AND 2),
    CONSTRAINT tier_move_generation CHECK (source_generation >= 0 AND policy_revision > 0),
    CONSTRAINT tier_move_size CHECK (source_bytes >= 0 AND (target_bytes IS NULL OR target_bytes >= 0)),
    CONSTRAINT tier_move_phase CHECK (phase IN ('copying','verified','retiring','discarding')),
    CONSTRAINT tier_move_distinct CHECK (source_storage <> target_storage AND source_address <> target_address),
    FOREIGN KEY (id) REFERENCES tasks(id),
    FOREIGN KEY (bucket_id) REFERENCES buckets(id),
    FOREIGN KEY (source_storage) REFERENCES storages(id),
    FOREIGN KEY (target_storage) REFERENCES storages(id),
    FOREIGN KEY (source_key) REFERENCES managed_keys(id),
    FOREIGN KEY (target_key) REFERENCES managed_keys(id)
);

CREATE TABLE tier_scans (
    bucket_id BLOB NOT NULL PRIMARY KEY,
    revision BIGINT NOT NULL,
    unit SMALLINT NOT NULL,
    after_id BLOB NOT NULL,
    next_scan BIGINT NOT NULL,
    CONSTRAINT tier_scan_unit CHECK (unit BETWEEN 0 AND 2),
    CONSTRAINT tier_scan_revision CHECK (revision > 0),
    FOREIGN KEY (bucket_id) REFERENCES buckets(id) ON DELETE CASCADE
);

CREATE TABLE time_restore_items (
    plan_id BLOB NOT NULL,
    object_key BLOB NOT NULL,
    target_key BLOB NOT NULL,
    source_stream INTEGER,
    target_changed INTEGER NOT NULL DEFAULT 0,
    expected_stream INTEGER,
    item_state TEXT NOT NULL CHECK(item_state IN ('add','replace','remove','skip','missing','done','conflict')), failed_attempts INTEGER NOT NULL DEFAULT 0, failure_code TEXT,
    PRIMARY KEY(plan_id,object_key),
    FOREIGN KEY(plan_id) REFERENCES time_restore_plans(id) ON DELETE CASCADE,
    FOREIGN KEY(source_stream) REFERENCES streams(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE time_restore_plans (
    id BLOB NOT NULL PRIMARY KEY,
    source_bucket BLOB NOT NULL,
    target_bucket BLOB NOT NULL,
    worker_token BLOB,
    lease_until_us INTEGER NOT NULL DEFAULT 0,
    request_json TEXT NOT NULL,
    owner_json TEXT NOT NULL,
    digest TEXT NOT NULL,
    cut_seq INTEGER NOT NULL,
    at_us INTEGER NOT NULL,
    expires_us INTEGER NOT NULL,
    phase TEXT NOT NULL CHECK(phase IN ('preview','running','done','expired')),
    FOREIGN KEY(source_bucket) REFERENCES buckets(id) ON DELETE CASCADE,
    FOREIGN KEY(target_bucket) REFERENCES buckets(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE time_retained_streams (
    bucket_id BLOB NOT NULL,
    stream_id INTEGER NOT NULL,
    bytes INTEGER NOT NULL,
    PRIMARY KEY(bucket_id,stream_id),
    FOREIGN KEY(bucket_id) REFERENCES buckets(id),
    FOREIGN KEY(stream_id) REFERENCES streams(id)
) STRICT, WITHOUT ROWID;

CREATE TABLE "token_bucket_grants" (
    token_id BLOB CHECK (token_id IS NULL OR length(token_id)=16) NOT NULL,
    bucket_id BLOB CHECK (bucket_id IS NULL OR length(bucket_id)=16) NOT NULL,
    actions INTEGER NOT NULL,
    PRIMARY KEY (token_id,bucket_id),
    CONSTRAINT token_grants_actions CHECK (actions BETWEEN 0 AND 2047),
    CONSTRAINT token_grants_token FOREIGN KEY (token_id) REFERENCES api_tokens(id) ON DELETE CASCADE,
    CONSTRAINT token_grants_bucket FOREIGN KEY (bucket_id) REFERENCES buckets(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE "token_external_grants" (
    token_id BLOB NOT NULL REFERENCES api_tokens(id) ON DELETE CASCADE CHECK (length(token_id)=16),
    bucket_id BLOB NOT NULL REFERENCES external_buckets(id) ON DELETE CASCADE CHECK (length(bucket_id)=16),
    actions INTEGER NOT NULL CHECK (actions BETWEEN 0 AND 31),
    PRIMARY KEY (token_id,bucket_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE transfer_changes (
    task_id BLOB NOT NULL REFERENCES transfer_subscriptions(task_id) ON DELETE CASCADE,
    object_key TEXT NOT NULL CHECK (length(CAST(object_key AS BLOB)) BETWEEN 1 AND 1024),
    source_version INTEGER REFERENCES streams(id),
    snapshot TEXT,
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision>0), reconcile INTEGER NOT NULL DEFAULT 0 CHECK (reconcile IN (0,1)),
    PRIMARY KEY (task_id,object_key),
    CHECK ((source_version IS NULL)=(snapshot IS NULL))
);

CREATE TABLE transfer_connections (
    task_id BLOB NOT NULL,
    external_id BLOB NOT NULL,
    revision BIGINT NOT NULL CHECK (revision>0),
    encrypted BLOB NOT NULL,
    PRIMARY KEY (task_id,external_id),
    FOREIGN KEY (task_id) REFERENCES transfer_runs(task_id) ON DELETE CASCADE,
    FOREIGN KEY (external_id) REFERENCES external_buckets(id)
);

CREATE TABLE transfer_external_items (
    item_id INTEGER PRIMARY KEY,
    state TEXT NOT NULL,
    FOREIGN KEY (item_id) REFERENCES transfer_items(id) ON DELETE CASCADE
);

CREATE TABLE transfer_external_parts (
    item_id INTEGER NOT NULL,
    part_number INTEGER NOT NULL CHECK (part_number BETWEEN 1 AND 10000),
    size_bytes BIGINT NOT NULL CHECK (size_bytes>=0 AND size_bytes<=5368709120),
    etag TEXT NOT NULL,
    digest BLOB NOT NULL CHECK (length(digest)=32),
    PRIMARY KEY (item_id,part_number),
    FOREIGN KEY (item_id) REFERENCES transfer_external_items(item_id) ON DELETE CASCADE
);

CREATE TABLE transfer_imports (
    item_id INTEGER PRIMARY KEY REFERENCES transfer_items(id) ON DELETE CASCADE,
    part_stream INTEGER REFERENCES streams(id),
    node_id BLOB CHECK (node_id IS NULL OR length(node_id)=16),
    operation_id BLOB CHECK (operation_id IS NULL OR length(operation_id)=16),
    CHECK ((node_id IS NULL)=(operation_id IS NULL))
);

CREATE TABLE transfer_items (
    id INTEGER PRIMARY KEY,
    task_id BLOB NOT NULL REFERENCES transfer_runs(task_id) ON DELETE CASCADE,
    source_key TEXT NOT NULL,
    target_key TEXT NOT NULL,
    source_version INTEGER,
    source_pin INTEGER REFERENCES streams(id),
    target_version INTEGER,
    candidate INTEGER REFERENCES streams(id),
    output_version INTEGER,
    snapshot TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'planning',
    position_bytes BIGINT NOT NULL DEFAULT 0 CHECK (position_bytes>=0),
    error TEXT, reuse_target INTEGER NOT NULL DEFAULT 0 CHECK (reuse_target IN (0,1)), confirmation TEXT,
    CHECK (state IN ('planning','planned','copying','completed','skipped','conflict','cancelled'))
);

CREATE TABLE transfer_members (
    unit_id INTEGER NOT NULL REFERENCES transfer_sources(id) ON DELETE CASCADE,
    task_id BLOB NOT NULL REFERENCES transfer_runs(task_id) ON DELETE CASCADE,
    source_chunk INTEGER NOT NULL REFERENCES chunks(id),
    source_offset BIGINT NOT NULL CHECK (source_offset>=0),
    length INT NOT NULL CHECK (length>0), decoded_offset BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (task_id,source_chunk),
    UNIQUE (unit_id,source_offset)
);

CREATE TABLE transfer_parts (
    unit_id INTEGER NOT NULL REFERENCES transfer_sources(id) ON DELETE CASCADE,
    number INT NOT NULL CHECK (number BETWEEN 1 AND 10000),
    source_offset BIGINT NOT NULL CHECK (source_offset>=0),
    length BIGINT NOT NULL CHECK (length>0),
    digest BLOB NOT NULL CHECK (length(digest)=16),
    etag TEXT,
    PRIMARY KEY (unit_id,number)
);

CREATE TABLE transfer_runs (
    task_id BLOB PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    created_by BLOB,
    options TEXT NOT NULL,
    authority TEXT NOT NULL,
    generation BIGINT NOT NULL DEFAULT 1 CHECK (generation>0),
    phase TEXT NOT NULL DEFAULT 'scan',
    cursor_key TEXT,
    progress TEXT NOT NULL, storage_id BLOB, source_storage_id BLOB, profile_revision BIGINT, scanned BOOLEAN NOT NULL DEFAULT FALSE, captured BOOLEAN NOT NULL DEFAULT FALSE, sealed BOOLEAN NOT NULL DEFAULT FALSE, scan_end TEXT, redundancy_id BLOB CHECK (redundancy_id IS NULL OR redundancy_id=task_id),
    CHECK (phase IN ('scan','plan','verify','publish','cancel','complete','cancelled'))
);

CREATE TABLE "transfer_sources" (
    id INTEGER PRIMARY KEY,
    task_id BLOB NOT NULL REFERENCES transfer_runs(task_id) ON DELETE CASCADE,
    source_type TEXT NOT NULL CHECK (source_type IN ('raw','chunk','pack')),
    source_id INTEGER NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0 CHECK (generation>=0),
    snapshot TEXT,
    input TEXT,
    output TEXT,
    candidate INTEGER REFERENCES streams(id),
    state TEXT NOT NULL DEFAULT 'selected'
        CHECK (state IN ('selected','scanning','copying','verifying','ready')),
    scanned_bytes BIGINT NOT NULL DEFAULT 0 CHECK (scanned_bytes>=0),
    written_bytes BIGINT NOT NULL DEFAULT 0 CHECK (written_bytes>=0),
    checksum TEXT,
    upload_id TEXT,
    source_encoding INTEGER REFERENCES chunk_encodings(encoding_id),
    source_pack INTEGER REFERENCES packs(id),
    source_raw INTEGER REFERENCES raw_sources(id),
    batch_no BIGINT NOT NULL DEFAULT 0,
    UNIQUE (task_id,source_type,source_id,batch_no)
);

CREATE TABLE transfer_spans (
    id INTEGER PRIMARY KEY,
    unit_id INTEGER NOT NULL REFERENCES transfer_sources(id) ON DELETE CASCADE,
    source_offset BIGINT NOT NULL CHECK (source_offset>=0),
    length INT NOT NULL CHECK (length>0),
    hash BLOB NOT NULL CHECK (length(hash)=32),
    UNIQUE (unit_id,source_offset)
);

CREATE TABLE transfer_subscriptions (
    task_id BLOB PRIMARY KEY REFERENCES transfer_runs(task_id) ON DELETE CASCADE,
    bucket_id BLOB NOT NULL REFERENCES buckets(id),
    scope TEXT NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE upload_staging (
    upload_id BLOB NOT NULL PRIMARY KEY REFERENCES uploads(id) ON DELETE CASCADE,
    storage_id BLOB REFERENCES storages(id),
    policy_revision INTEGER NOT NULL CHECK(policy_revision>0),
    tail_upload TEXT NOT NULL CHECK(tail_upload IN ('immediate','on_demand_timeout','on_demand')),
    tail_wait_seconds INTEGER NOT NULL CHECK(tail_wait_seconds>0)
) STRICT, WITHOUT ROWID;

CREATE TABLE uploads (
    id BLOB CHECK (id IS NULL OR length(id)=16) NOT NULL PRIMARY KEY,
    bucket_id BLOB CHECK (bucket_id IS NULL OR length(bucket_id)=16) NOT NULL,
    object_key BLOB NOT NULL,
    access_key TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'active',
    metadata TEXT CHECK (json_valid(metadata)) NOT NULL DEFAULT (JSON_OBJECT()),
    public_read INTEGER CHECK (public_read IN (0,1)) NOT NULL DEFAULT FALSE,
    checksum_algorithm TEXT,
    checksum_type TEXT,
    manifest_hash TEXT,
    result TEXT CHECK (json_valid(result)),
    output_stream INTEGER,
    created_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    touched_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    durable_at INTEGER, completion_token BLOB, completion_expires_at INTEGER,
    CONSTRAINT uploads_bucket FOREIGN KEY (bucket_id) REFERENCES buckets(id),
    CONSTRAINT uploads_output FOREIGN KEY (output_stream) REFERENCES streams(id),
    CONSTRAINT uploads_key CHECK (length(CAST(object_key AS BLOB)) BETWEEN 1 AND 1024),
    CONSTRAINT uploads_state CHECK (state IN ('active','completing','completed','aborted'))
) STRICT, WITHOUT ROWID;

CREATE TABLE usage_buckets (
    scope_id TEXT NOT NULL,
    bucket_id BLOB CHECK (bucket_id IS NULL OR length(bucket_id)=16) NOT NULL,
    PRIMARY KEY (scope_id,bucket_id),
    CONSTRAINT usage_buckets_scope FOREIGN KEY (scope_id) REFERENCES usage_summary(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE usage_history (
    scope_id TEXT NOT NULL,
    snapshot_at INTEGER NOT NULL,
    data TEXT CHECK (json_valid(data)) NOT NULL,
    PRIMARY KEY (scope_id,snapshot_at),
    CONSTRAINT usage_history_scope FOREIGN KEY (scope_id) REFERENCES usage_summary(id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;

CREATE TABLE usage_summary (
    id TEXT NOT NULL PRIMARY KEY,
    requested_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    as_of INTEGER,
    data TEXT CHECK (json_valid(data))
) STRICT, WITHOUT ROWID;

CREATE TABLE web_uploads (
    upload_id BLOB CHECK (upload_id IS NULL OR length(upload_id)=16) NOT NULL PRIMARY KEY,
    user_id BLOB CHECK (user_id IS NULL OR length(user_id)=16),
    client_id BLOB CHECK (client_id IS NULL OR length(client_id)=16) NOT NULL,
    request_hash BLOB CHECK (request_hash IS NULL OR length(request_hash)=32) NOT NULL,
    file_name TEXT NOT NULL,
    expected_size INTEGER NOT NULL,
    part_size INTEGER NOT NULL,
    modified_at INTEGER,
    expected_stream_id INTEGER,
    CONSTRAINT web_uploads_upload FOREIGN KEY (upload_id) REFERENCES uploads(id) ON DELETE CASCADE,
    CONSTRAINT web_uploads_user FOREIGN KEY (user_id) REFERENCES web_users(id) ON DELETE SET NULL,
    CONSTRAINT web_uploads_size CHECK (expected_size BETWEEN 0 AND 53687091200000),
    CONSTRAINT web_uploads_part_size CHECK (part_size BETWEEN 5242880 AND 5368709120),
    CONSTRAINT web_uploads_name CHECK (length(CAST(file_name AS BLOB)) BETWEEN 1 AND 1024),
    CONSTRAINT web_uploads_modified CHECK (modified_at IS NULL OR modified_at>=0)
) STRICT, WITHOUT ROWID;

CREATE TABLE web_users (
    id BLOB NOT NULL PRIMARY KEY CHECK(length(id)=16),
    username TEXT NOT NULL UNIQUE CHECK(octet_length(username) BETWEEN 1 AND 64),
    password_hash TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0,1)),
    created_at INTEGER NOT NULL DEFAULT(CAST(unixepoch('subsec')*1000000 AS INTEGER)),
    display_name TEXT NOT NULL DEFAULT '' CHECK(octet_length(display_name)<=240),
    locale TEXT CHECK(locale IN ('en','zh-CN','ja')),
    theme TEXT CHECK(theme IN ('auto','light','dark')),
    avatar_email TEXT NOT NULL DEFAULT '' CHECK(octet_length(avatar_email)<=320),
    avatar_enabled INTEGER NOT NULL DEFAULT 0 CHECK(avatar_enabled IN (0,1)),
    auth_revision INTEGER NOT NULL DEFAULT 0,
    role TEXT NOT NULL DEFAULT 'member' CHECK(role IN ('admin','member')),
    authorization_revision INTEGER NOT NULL DEFAULT 0,
    must_change_password INTEGER NOT NULL DEFAULT 0 CHECK(must_change_password IN (0,1))
) STRICT, WITHOUT ROWID;

INSERT INTO "access_state" ("id", "coverage_since", "flushed_at") VALUES (1, CAST(unixepoch('subsec')*1000000 AS INTEGER), CAST(unixepoch('subsec')*1000000 AS INTEGER));
INSERT INTO "maintenance_controls" ("policy", "paused", "last_scheduled_at", "updated_at") VALUES ('cleanup', 0, CAST(unixepoch('subsec')*1000000 AS INTEGER), CAST(unixepoch('subsec')*1000000 AS INTEGER));
INSERT INTO "maintenance_controls" ("policy", "paused", "last_scheduled_at", "updated_at") VALUES ('gc', 0, CAST(unixepoch('subsec')*1000000 AS INTEGER), CAST(unixepoch('subsec')*1000000 AS INTEGER));
INSERT INTO "maintenance_controls" ("policy", "paused", "last_scheduled_at", "updated_at") VALUES ('pack', 0, CAST(unixepoch('subsec')*1000000 AS INTEGER), CAST(unixepoch('subsec')*1000000 AS INTEGER));
INSERT INTO "maintenance_controls" ("policy", "paused", "last_scheduled_at", "updated_at") VALUES ('reclaim', 0, CAST(unixepoch('subsec')*1000000 AS INTEGER), CAST(unixepoch('subsec')*1000000 AS INTEGER));
INSERT INTO "maintenance_controls" ("policy", "paused", "last_scheduled_at", "updated_at") VALUES ('repack', 0, CAST(unixepoch('subsec')*1000000 AS INTEGER), CAST(unixepoch('subsec')*1000000 AS INTEGER));
INSERT INTO "projects" ("id", "name", "description", "builtin", "allow_bucket_create", "created_at") VALUES (X'00000000000000000000000000000001', 'Default', '', 1, 0, CAST(unixepoch('subsec')*1000000 AS INTEGER));
INSERT INTO "quota_scopes" ("scope", "scope_id", "used_bytes", "reserved_bytes", "inflight_bytes", "object_count", "bucket_count", "logical_bytes_limit", "inflight_bytes_limit", "bucket_count_limit") VALUES ('project', X'00000000000000000000000000000001', 0, 0, 0, 0, 0, NULL, NULL, NULL);
INSERT INTO "redundancy_catalog" ("singleton") VALUES (1);
INSERT INTO "storage_cluster_lock" ("id") VALUES (1);
INSERT INTO "usage_summary" ("id", "requested_at", "as_of", "data") VALUES ('global', CAST(unixepoch('subsec')*1000000 AS INTEGER), NULL, NULL);

CREATE INDEX api_tokens_user ON api_tokens(user_id);

CREATE INDEX audit_actor ON audit_events(actor_id,id);

CREATE INDEX audit_created ON audit_events(created_at,id);

CREATE INDEX audit_security ON audit_events(actor_id,action,outcome,created_at);

CREATE INDEX bucket_domains_bucket_id_fk ON bucket_domains(bucket_id);

CREATE INDEX bucket_tiering_cold ON bucket_tiering(cold_storage,bucket_id);

CREATE INDEX bucket_tiering_hot ON bucket_tiering(hot_storage,bucket_id);

CREATE INDEX buckets_project ON buckets(project_id);

CREATE INDEX buckets_restore_job ON buckets(restore_job) WHERE restore_job IS NOT NULL;

CREATE INDEX buckets_storage ON buckets(storage_id);

CREATE INDEX cache_pins_owner ON cache_pins(owner_id,chunk_id);

CREATE INDEX chunk_access_expiry ON chunk_access_windows(window_start);

CREATE INDEX chunk_encodings_block_key_id_fk ON chunk_encodings(block_key_id);

CREATE INDEX chunk_encodings_owner_task_fk ON chunk_encodings(owner_task);

CREATE INDEX chunks_block_key_id_fk ON chunks(block_key_id);

CREATE UNIQUE INDEX chunks_dedup ON chunks(storage_id,hash,raw_size) WHERE state IN ('preparing','uploading','ready');

CREATE INDEX chunks_deleted ON chunks(state,deleted_at,id);

CREATE INDEX chunks_gc ON chunks(storage_id,state,unreferenced_at,id);

CREATE INDEX chunks_owner_stream_fk ON chunks(owner_stream);

CREATE INDEX chunks_pack_id ON chunks(pack_id);

CREATE INDEX chunks_pending_key ON chunks(block_key_id) WHERE state IN ('preparing','uploading');

CREATE INDEX chunks_repack ON chunks(repack_after,id);

CREATE UNIQUE INDEX chunks_storage_id ON chunks(storage_id,id);

CREATE INDEX credential_grants_bucket ON s3_credential_grants(bucket_id);

CREATE INDEX encodings_chunk_id ON chunk_encodings(chunk_id);

CREATE INDEX encodings_gc ON chunk_encodings(state,unreferenced_at,encoding_id);

CREATE INDEX encodings_owner_stream ON chunk_encodings(owner_stream) WHERE owner_stream IS NOT NULL;

CREATE INDEX encodings_quarantined ON chunk_encodings (storage_id,encoding_id) WHERE quarantined_at IS NOT NULL;

CREATE UNIQUE INDEX encodings_ready ON chunk_encodings(chunk_id) WHERE state='ready';

CREATE INDEX encodings_recovery ON chunk_encodings(storage_id,unreferenced_at,encoding_id) WHERE recovery_pending;

CREATE INDEX encodings_sync ON chunk_encodings(chunk_id) WHERE sync_pending AND state IN ('ready','uploading') AND quarantined_at IS NULL;

CREATE INDEX extents_chunk_id_fk ON extents(chunk_id);

CREATE INDEX extents_fragment_id_fk ON extents(fragment_id);

CREATE INDEX external_tests_bucket ON external_tests(external_id,created_at DESC,id DESC);

CREATE INDEX fragments_cleanup ON fragments(created_at,id);

CREATE INDEX fragments_file ON fragments(file_id,file_offset) WHERE file_id IS NOT NULL;

CREATE INDEX fragments_owner_stream_fk ON fragments(owner_stream);

CREATE INDEX fragments_staging ON fragments(staging_storage_id,staging_object_key);

CREATE INDEX integrity_issues_code ON integrity_issues(task_id,code,id);

CREATE INDEX integrity_issues_page ON integrity_issues(task_id,id);

CREATE UNIQUE INDEX integrity_issues_subject ON integrity_issues(task_id,subject,code);

CREATE INDEX integrity_packs_pack_id_fk ON integrity_packs(pack_id);

CREATE INDEX journal_buckets_scan ON journal_buckets(scanning,bucket_id);

CREATE INDEX journal_buckets_storage ON journal_buckets(storage_id,bucket_id);

CREATE INDEX journal_complete_draft ON journal_drafts(bucket_id,seq,final_page);

CREATE INDEX journal_draft_queue ON journal_drafts(assigned,bucket_id,seq,page);

CREATE INDEX journal_entries_stream ON journal_entries(stream_id);

CREATE INDEX journal_file_entry ON journal_file_entries(bucket_id,seq);

CREATE INDEX journal_files_state ON journal_files(storage_id,state,first_seq);

CREATE INDEX journal_held_address ON journal_holds(storage_id,unit,address);

CREATE INDEX journal_held_identity ON journal_holds(address,unit);

CREATE INDEX journal_held_key ON journal_holds(block_key);

CREATE INDEX journal_recoveries_source ON journal_recoveries(source_storage,state);

CREATE INDEX journal_recoveries_work ON journal_recoveries(state,created_at);

CREATE INDEX journal_restore_addresses ON journal_restore_materials(address);

CREATE INDEX journal_snapshot_family ON journal_snapshot_pages(owner,family);

CREATE INDEX journal_snapshot_gc_due ON journal_snapshot_gc(storage_id,reclaim_at);

CREATE INDEX journal_snapshot_hold_address ON journal_snapshot_holds(address,unit);

CREATE INDEX journal_snapshot_member_key ON journal_snapshot_members(bucket_id,object_key,seq);

CREATE INDEX journal_snapshot_queue ON journal_snapshots(storage_id,state,planned_at);

CREATE INDEX journal_snapshot_ref_owner ON journal_snapshot_refs(owner,page_no);

CREATE INDEX key_replacements_expiry ON key_replacements(expires_at);

CREATE INDEX maintenance_previews_expiry ON maintenance_previews(expires_at);

CREATE INDEX maintenance_previews_owner ON maintenance_previews(actor_id,token_id,action,task_id);

CREATE INDEX maintenance_previews_task_id_fk ON maintenance_previews(task_id);

CREATE INDEX maintenance_previews_token_id_fk ON maintenance_previews(token_id);

CREATE UNIQUE INDEX managed_keys_fingerprint ON managed_keys(fingerprint);

CREATE INDEX media_operations_cleanup ON media_operations(created_at,id);

CREATE UNIQUE INDEX media_operations_token_client ON media_operations(user_id,token_id,client_id) WHERE token_id IS NOT NULL;

CREATE UNIQUE INDEX media_operations_user_client ON media_operations(user_id,client_id) WHERE token_id IS NULL;

CREATE INDEX media_operations_user_id_fk ON media_operations(user_id);

CREATE INDEX member_external_bucket ON member_external_grants(bucket_id);

CREATE INDEX member_external_membership ON member_external_grants(user_id,project_id);

CREATE INDEX member_grants_bucket ON member_bucket_grants(bucket_id,project_id);

CREATE INDEX member_grants_member ON member_bucket_grants(user_id,project_id);

CREATE UNIQUE INDEX mirroring_keys_task_idx ON mirroring_keys(task_id);

CREATE INDEX multipart_carriers_storage ON multipart_carriers(storage_id,created_at);

CREATE INDEX multipart_carriers_stream ON multipart_carriers(stream_id);

CREATE INDEX multipart_files_node ON multipart_files(node_id,state,id);

CREATE UNIQUE INDEX multipart_files_part ON multipart_files(part_stream);

CREATE INDEX multipart_files_reclaim ON multipart_files(storage_id,id) WHERE reclaim_pending;

CREATE INDEX multipart_files_upload ON multipart_files(upload_id,state);

CREATE INDEX multipart_tails_owner ON multipart_tails(node_id,requested,retry_at,created_at);

CREATE INDEX multipart_tails_upload ON multipart_tails(upload_id);

CREATE INDEX native_part_reads_expiry ON native_part_reads(expires_at);

CREATE INDEX native_part_reads_stream ON native_part_reads(stream_id,expires_at);

CREATE INDEX native_parts_due ON native_parts(node_id,retry_at,expires_at);

CREATE INDEX node_completion_parts_stream ON node_completion_parts(stream_id);

CREATE INDEX node_native_work_due ON node_native_work(node_id,expires_at);

CREATE INDEX node_native_work_expiry ON node_native_work(expires_at);

CREATE INDEX node_read_locations ON node_read_sources(source_type,location_id);

CREATE INDEX node_read_permits_read ON node_read_permits(read_id);

CREATE INDEX node_reads_expiry ON node_reads(expires_at);

CREATE INDEX node_reads_stream ON node_reads(stream_id,expires_at);

CREATE INDEX node_receipts_expiry ON node_receipts(created_at);

CREATE INDEX node_runtime_sample_time ON node_runtime_samples(received_at);

CREATE INDEX node_work_expiry ON node_work(expires_at);

CREATE INDEX node_work_task ON node_work(task_id) WHERE task_id IS NOT NULL;

CREATE INDEX node_write_permits_operation ON node_write_permits(node_id,operation_id);

CREATE INDEX node_writes_expiry ON node_writes(phase,expires_at);

CREATE INDEX node_writes_retention ON node_writes(phase,updated_at);

CREATE UNIQUE INDEX nodes_active_control ON nodes(role) WHERE role='control';

CREATE INDEX nodes_data_region ON nodes(data_region);

CREATE INDEX object_versions_stream ON object_versions(stream_id);

CREATE INDEX objects_catalog_modified ON objects(bucket_id,catalog_modified,object_key);

CREATE INDEX objects_catalog_size ON objects(bucket_id,catalog_size,object_key);

CREATE INDEX objects_stream_id_fk ON objects(stream_id);

CREATE INDEX pack_access_expiry ON pack_access_windows(window_start);

CREATE INDEX pack_changes_due ON pack_changes(reason,next_check_at,pack_id);

CREATE UNIQUE INDEX pack_inputs_chunk ON pack_inputs(chunk_id);

CREATE INDEX pack_maintenance_due ON pack_maintenance(reason,next_check_at,stream_id);

CREATE INDEX pack_member_access_expiry ON pack_member_access_windows(window_start);

CREATE INDEX pack_member_access_windows_chunk_id_fk ON pack_member_access_windows(chunk_id);

CREATE UNIQUE INDEX pack_members_chunk ON pack_members(pack_id,chunk_id);

CREATE INDEX pack_members_chunk_id_fk ON pack_members(chunk_id);

CREATE INDEX pack_members_key ON pack_members(block_key_id) WHERE block_key_id IS NOT NULL;

CREATE INDEX pack_repack_priority ON pack_repack_queue(task_id,saved_gets DESC,stream_id);

CREATE INDEX pack_shapes_expiry ON pack_read_shapes(observed_hour);

CREATE INDEX packs_block_key_id_fk ON packs(block_key_id);

CREATE INDEX packs_gc ON packs(state,unreferenced_at,id);

CREATE INDEX packs_owner_task_fk ON packs(owner_task);

CREATE INDEX packs_quarantined ON packs (storage_id,id) WHERE quarantined_at IS NOT NULL;

CREATE UNIQUE INDEX packs_storage_id ON packs(storage_id,id);

CREATE INDEX parts_stream_id_fk ON parts(stream_id);

CREATE INDEX pending_cache_key ON pending_uploads(cache_key);

CREATE INDEX pending_due ON pending_uploads(owner_task,next_retry_at,chunk_id);

CREATE INDEX pending_stream_offset ON pending_uploads(stream_id,offset_bytes);

CREATE INDEX pending_uploads_node ON pending_uploads(node_id,chunk_id);

CREATE INDEX pending_uploads_source_pack_id_fk ON pending_uploads(source_pack_id);

CREATE INDEX physical_demand_expiry ON physical_demand_windows(hour_start,unit,physical_id);

CREATE INDEX physical_demand_recent ON physical_demand(last_read,unit,physical_id);

CREATE INDEX project_members_project ON project_members(project_id);

CREATE INDEX quota_writes_reservation_id_fk ON quota_writes(reservation_id);

CREATE INDEX raw_processing_due ON raw_processing(next_attempt_at,stream_id);

CREATE INDEX raw_ranges_source ON raw_ranges(source_id);

CREATE INDEX raw_sources_cleanup ON raw_sources(storage_id,state,unreferenced_at,id);

CREATE UNIQUE INDEX raw_sources_content ON raw_sources(storage_id,content_hash,size);

CREATE INDEX raw_sources_owner ON raw_sources(owner_stream) WHERE owner_stream IS NOT NULL;

CREATE INDEX raw_sources_processing ON raw_sources(processing_task);

CREATE INDEX raw_sources_sync ON raw_sources(id) WHERE durability IN ('buffered','volatile') AND state='ready' AND quarantine_code IS NULL;

CREATE INDEX raw_uploads_due ON raw_uploads(next_attempt_at,source_id);

CREATE INDEX raw_uploads_node ON raw_uploads(node_id,next_attempt_at,source_id);

CREATE INDEX redundancy_links_admission ON redundancy_links(source_bucket,synchronous,state,id);

CREATE UNIQUE INDEX redundancy_links_destination ON redundancy_links(source_bucket,target_domain);

CREATE INDEX redundancy_links_due ON redundancy_links(state,next_reconcile_at,id);

CREATE INDEX redundancy_links_external ON redundancy_links(external_bucket);

CREATE INDEX redundancy_links_source ON redundancy_links(source_bucket,id);

CREATE INDEX redundancy_links_source_domain ON redundancy_links(source_domain);

CREATE INDEX redundancy_links_target ON redundancy_links(target_bucket);

CREATE INDEX redundancy_links_target_domain ON redundancy_links(target_domain);

CREATE UNIQUE INDEX refresh_active ON session_refresh_tokens(session_id) WHERE revoked_at IS NULL;

CREATE INDEX refresh_expiry ON session_refresh_tokens(revoked_at,expires_at);

CREATE INDEX refresh_session ON session_refresh_tokens(session_id);

CREATE INDEX refresh_successor ON session_refresh_tokens(replaced_by) WHERE replaced_by IS NOT NULL;

CREATE INDEX replica_publications_pin ON replica_publications(source_pin);

CREATE INDEX replica_publications_recovery ON replica_publications(phase,updated_at,id);

CREATE INDEX replica_targets_candidate ON replica_targets(candidate);

CREATE INDEX replica_targets_link ON replica_targets(link_id,phase,publication_id);

CREATE UNIQUE INDEX replica_targets_task ON replica_targets(task_id);

CREATE INDEX reservations_replaced ON quota_reservations(bucket_id,object_key,replaced_stream_id);

CREATE INDEX restore_item_origin ON journal_restore_items(job,source_bucket,origin_stream);

CREATE INDEX s3_credentials_creator ON s3_credentials(created_by);

CREATE INDEX s3_credentials_project ON s3_credentials(project_id);

CREATE INDEX sessions_expiry ON sessions(expires_at);

CREATE INDEX sessions_user_created ON sessions(user_id,created_at DESC,id DESC);

CREATE INDEX staging_objects_age ON staging_objects(created_at);

CREATE INDEX storage_backup_debt ON storage_backups(verified_at,created_at,id);

CREATE INDEX storage_backup_discard_due ON storage_backup_discards(removed,ready_at,media_id,fragment_id);

CREATE INDEX storage_backup_location ON storage_backup_files(media_id,backup_id);

CREATE INDEX storage_backup_move_witness ON storage_backup_moves(backup_id,sequence,shard) WHERE removed;

CREATE INDEX storage_backup_recheck ON storage_backup_files(backup_id,verified_at,sequence,shard);

CREATE INDEX storage_backup_scan_due ON storage_backup_scans(last_served,cluster_id);

CREATE INDEX storage_backup_scan_payload ON storage_payloads(cluster_id,state,operation);

CREATE INDEX storage_backup_scan_window ON storage_payloads(cluster_id,operation);

CREATE INDEX storage_fragment_media ON storage_fragments(media_id,operation);

CREATE INDEX storage_fragment_reclaim ON storage_fragments(operation,deleted,id);

CREATE INDEX storage_journal_pending ON storage_journal_sources(namespace_id,allocated_revision,revision,operation);

CREATE INDEX storage_move_due ON storage_member_moves(state,checked_at,id);

CREATE INDEX storage_move_handoff ON storage_member_moves(handoff_operation,state);

CREATE INDEX storage_move_source ON storage_member_moves(cluster_id,source_media,state);

CREATE INDEX storage_move_target ON storage_member_moves(cluster_id,target_media,state);

CREATE INDEX storage_objects_listing ON storage_objects(namespace_id,path) WHERE head IS NOT NULL;

CREATE INDEX storage_payload_collection ON storage_payloads(namespace_id,state,collect_after,operation);

CREATE INDEX storage_permit_usage ON storage_permits(storage_id,direction,expires_at);

CREATE INDEX storage_recovery_entry_owner ON storage_recovery_entries(catalog,category,owner_id,id,position);

CREATE INDEX storage_recovery_file_path ON storage_recovery_files(catalog,path_hash,publication_revision);

CREATE INDEX storage_repair_operation ON storage_repairs(operation,state,id);

CREATE INDEX storage_reservation_settlement ON storage_reservations(media_id,complete,accounting_boot,accounting_revision);

CREATE INDEX storage_reservation_totals ON storage_reservations(cluster_id,media_id);

CREATE INDEX storage_run_cluster ON storage_cluster_runs(cluster_id,state);

CREATE INDEX storage_run_due ON storage_cluster_runs(state,lease_until,id);

CREATE INDEX storages_block_key ON storages(block_key_id);

CREATE INDEX storages_cluster ON storages(cluster_id);

CREATE INDEX streams_cleanup ON streams(state,touched_at,id);

CREATE INDEX streams_owner_task_id_fk ON streams(owner_task_id);

CREATE INDEX streams_publication ON streams(publication_id) WHERE publication_id IS NOT NULL;

CREATE INDEX streams_writing ON streams(bucket_id,object_key,state);

CREATE INDEX tasks_bucket_id_fk ON tasks(bucket_id);

CREATE INDEX tasks_list ON tasks(created_at DESC,id DESC);

CREATE INDEX tasks_policy_recent ON tasks(policy,created_at DESC,id DESC);

CREATE INDEX tasks_source_node ON tasks(source_node,state,task_type);

CREATE INDEX tasks_state_list ON tasks(state,created_at DESC,id DESC);

CREATE INDEX tasks_work ON tasks(state,updated_at,id);

CREATE INDEX tier_locations_storage ON tier_locations(storage_id,unit,physical_id);

CREATE INDEX tier_moves_owner ON tier_moves(bucket_id,phase,id);

CREATE INDEX tier_moves_source ON tier_moves(source_address,phase);

CREATE INDEX tier_scans_due ON tier_scans(next_scan,bucket_id);

CREATE INDEX time_item_next ON time_restore_items(plan_id,failed_attempts,item_state,object_key);

CREATE INDEX time_item_stream ON time_restore_items(source_stream);

CREATE INDEX time_item_target ON time_restore_items(target_key,plan_id);

CREATE INDEX time_plan_expiry ON time_restore_plans(phase,expires_us);

CREATE INDEX time_plan_target ON time_restore_plans(target_bucket,phase,id);

CREATE INDEX time_points_clock ON object_time_points(bucket_id,seen_us,seq);

CREATE INDEX time_points_stream ON object_time_points(stream_id);

CREATE INDEX token_external_bucket ON token_external_grants(bucket_id);

CREATE INDEX token_grants_bucket ON token_bucket_grants(bucket_id);

CREATE INDEX transfer_changes_source ON transfer_changes(source_version);

CREATE INDEX transfer_connections_external ON transfer_connections(external_id);

CREATE INDEX transfer_imports_part ON transfer_imports(part_stream);

CREATE INDEX transfer_items_candidate ON transfer_items(candidate);

CREATE INDEX transfer_items_receipt ON transfer_items(source_version,output_version) WHERE output_version IS NOT NULL AND error IS NULL AND state IN ('completed','skipped');

CREATE INDEX transfer_items_source_key ON transfer_items(task_id,source_key);

CREATE INDEX transfer_items_source_pin ON transfer_items(source_pin);

CREATE INDEX transfer_items_work ON transfer_items(task_id,state,id);

CREATE INDEX transfer_members_chunk ON transfer_members(source_chunk);

CREATE INDEX transfer_runs_creator ON transfer_runs(created_by,task_id);

CREATE INDEX transfer_sources_candidate ON transfer_sources(candidate);

CREATE INDEX transfer_sources_encoding ON transfer_sources(source_encoding);

CREATE INDEX transfer_sources_pack ON transfer_sources(source_pack);

CREATE INDEX transfer_sources_protection ON transfer_sources(source_type,source_id,task_id);

CREATE INDEX transfer_sources_raw ON transfer_sources(source_raw);

CREATE INDEX transfer_sources_work ON transfer_sources(task_id,state,source_type,source_id,batch_no) WHERE state<>'ready';

CREATE INDEX transfer_subscriptions_bucket ON transfer_subscriptions(bucket_id) WHERE active;

CREATE INDEX upload_staging_storage ON upload_staging(storage_id);

CREATE INDEX uploads_cleanup ON uploads(state,touched_at,id);

CREATE INDEX uploads_listing ON uploads(bucket_id,object_key,id);

CREATE INDEX uploads_output_stream_fk ON uploads(output_stream);

CREATE INDEX usage_history_expiry ON usage_history(snapshot_at);

CREATE INDEX usage_requested ON usage_summary(requested_at,id);

CREATE UNIQUE INDEX web_uploads_client ON web_uploads(user_id,client_id);

CREATE VIEW journal_protected_addresses AS
SELECT address,unit FROM journal_holds
UNION ALL
SELECT address,unit FROM journal_snapshot_holds
UNION ALL
SELECT m.address,m.unit FROM journal_restore_materials m JOIN journal_recoveries j ON j.id=m.job
WHERE j.state NOT IN ('completed','cancelled');

CREATE VIEW notice_changes(scope,resource_id,object_key) AS SELECT scope,resource_id,object_key FROM node_notices WHERE FALSE;

CREATE VIEW published_buckets AS SELECT * FROM buckets WHERE restore_job IS NULL;

CREATE VIEW token_bucket_access AS
SELECT t.id AS token_id,g.bucket_id,
    g.actions & IIF(u.role='admin',2047,COALESCE(a.actions,0)) AS actions
FROM api_tokens t JOIN web_users u ON u.id=t.user_id
JOIN token_bucket_grants g ON g.token_id=t.id
LEFT JOIN user_bucket_access a ON a.user_id=t.user_id AND a.bucket_id=g.bucket_id;

CREATE VIEW token_external_access AS
SELECT t.id AS token_id,g.bucket_id,
    g.actions & IIF(u.role='admin',31,COALESCE(a.actions,0)) AS actions
FROM api_tokens t JOIN web_users u ON u.id=t.user_id
JOIN token_external_grants g ON g.token_id=t.id
LEFT JOIN user_external_access a ON a.user_id=t.user_id AND a.bucket_id=g.bucket_id;

CREATE VIEW user_bucket_access AS
SELECT m.user_id,b.id AS bucket_id,
    (CASE m.role WHEN 'reader' THEN 67 WHEN 'writer' THEN 479 WHEN 'maintainer' THEN 2047 ELSE 0 END)
    & IIF(m.scope='all',2047,COALESCE(g.actions,0)) AS actions
FROM project_members m JOIN published_buckets b ON b.project_id=m.project_id
LEFT JOIN member_bucket_grants g ON g.user_id=m.user_id AND g.bucket_id=b.id;

CREATE VIEW user_external_access AS
SELECT m.user_id,b.id AS bucket_id,
    (CASE m.role WHEN 'reader' THEN 3 WHEN 'writer' THEN 31 WHEN 'maintainer' THEN 31 ELSE 0 END)
    & IIF(m.scope='all',31,COALESCE(g.actions,0)) AS actions
FROM project_members m JOIN external_buckets b ON b.project_id=m.project_id
LEFT JOIN member_external_grants g ON g.user_id=m.user_id AND g.bucket_id=b.id;

CREATE TRIGGER bucket_domains_notice_delete AFTER DELETE ON bucket_domains
BEGIN
    INSERT INTO notice_changes VALUES('bucket',OLD.bucket_id,X'');
END;

CREATE TRIGGER bucket_domains_notice_insert AFTER INSERT ON bucket_domains
BEGIN
    INSERT INTO notice_changes VALUES('bucket',NEW.bucket_id,X'');
END;

CREATE TRIGGER bucket_domains_notice_update AFTER UPDATE ON bucket_domains
BEGIN
    INSERT INTO notice_changes VALUES('bucket',OLD.bucket_id,X'');
END;

CREATE TRIGGER bucket_domains_notice_update_destination AFTER UPDATE ON bucket_domains
WHEN OLD.bucket_id IS NOT NEW.bucket_id
BEGIN
    INSERT INTO notice_changes VALUES('bucket',NEW.bucket_id,X'');
END;

CREATE TRIGGER buckets_change_gate AFTER INSERT ON buckets BEGIN
    INSERT INTO bucket_change_gates(bucket_id) VALUES(NEW.id);
END;

CREATE TRIGGER buckets_notice_delete AFTER DELETE ON buckets
BEGIN
    INSERT INTO notice_changes VALUES('bucket',OLD.id,X'');
END;

CREATE TRIGGER buckets_notice_update AFTER UPDATE ON buckets
BEGIN
    INSERT INTO notice_changes VALUES('bucket',NEW.id,X'');
END;

CREATE TRIGGER charge_time_stream_delete AFTER DELETE ON time_retained_streams
BEGIN
    UPDATE quota_scopes SET used_bytes=used_bytes-OLD.bytes WHERE (scope='bucket' AND scope_id=OLD.bucket_id) OR (scope='project' AND scope_id=(SELECT project_id FROM buckets WHERE id=OLD.bucket_id));
END;

CREATE TRIGGER charge_time_stream_insert AFTER INSERT ON time_retained_streams
BEGIN
    UPDATE quota_scopes SET used_bytes=used_bytes+NEW.bytes WHERE (scope='bucket' AND scope_id=NEW.bucket_id) OR (scope='project' AND scope_id=(SELECT project_id FROM buckets WHERE id=NEW.bucket_id));
END;

CREATE TRIGGER chunk_encodings_nonce_insert BEFORE INSERT ON chunk_encodings WHEN NOT ((NEW.encryption_algorithm='none' AND NEW.nonce_id IS NULL AND NEW.nonce IS NULL AND NEW.block_key_id IS NULL) OR (NEW.encryption_algorithm<>'none' AND NEW.block_key_id IS NOT NULL AND ((NEW.nonce IS NULL AND NEW.nonce_id IS NULL AND NEW.state<>'ready') OR (NEW.nonce IS NOT NULL AND NEW.nonce_id IS NOT NULL AND NEW.nonce_id>0)))) BEGIN SELECT RAISE(ABORT,'invalid nonce metadata'); END;

CREATE TRIGGER chunk_encodings_nonce_update BEFORE UPDATE ON chunk_encodings WHEN NOT ((NEW.encryption_algorithm='none' AND NEW.nonce_id IS NULL AND NEW.nonce IS NULL AND NEW.block_key_id IS NULL) OR (NEW.encryption_algorithm<>'none' AND NEW.block_key_id IS NOT NULL AND ((NEW.nonce IS NULL AND NEW.nonce_id IS NULL AND NEW.state<>'ready') OR (NEW.nonce IS NOT NULL AND NEW.nonce_id IS NOT NULL AND NEW.nonce_id>0)))) BEGIN SELECT RAISE(ABORT,'invalid nonce metadata'); END;

CREATE TRIGGER chunk_encodings_notice_update AFTER UPDATE ON chunk_encodings
WHEN (OLD.quarantine_code IS NOT NEW.quarantine_code OR OLD.quarantine_revision IS NOT NEW.quarantine_revision)
BEGIN
    INSERT INTO notice_changes VALUES('storage',NEW.storage_id,X'');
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

CREATE TRIGGER journal_drop BEFORE DELETE ON buckets
WHEN (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.id)>0
BEGIN
    UPDATE journal_buckets SET last_seq=last_seq+1,scanning=FALSE,scan_after=NULL,scan_until=NULL WHERE bucket_id=OLD.id;
    INSERT INTO journal_entries(encrypt_frames,bucket_id,generation,seq,operation)
        SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=journal_buckets.storage_id),bucket_id,generation,last_seq,'drop' FROM journal_buckets WHERE bucket_id=OLD.id;
END;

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

CREATE TRIGGER journal_time_insert AFTER INSERT ON object_time_points WHEN (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)>0
BEGIN
    UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=1;
    INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'put',CAST(('~t/' || NEW.seq || '/' || NEW.object_key) AS BLOB),NEW.stream_id,s.payload_revision,json_object('size',COALESCE(s.size,0),'etag',COALESCE(s.etag,''),'metadata',json(COALESCE(s.metadata,'{}')),'checksums',json(COALESCE(s.checksums,'{}')),'payload',COALESCE(s.payload_type,'chunks'),'modified_us',NEW.seen_us,'history',json_object('tick',NEW.seq,'time',NEW.seen_us,'marker',CASE WHEN NEW.stream_id IS NULL THEN 1 ELSE 0 END)),TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id LEFT JOIN streams s ON s.id=NEW.stream_id WHERE j.bucket_id=NEW.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=1;
    UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=2;
END;

CREATE TRIGGER journal_time_remove AFTER DELETE ON object_time_points WHEN (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id)>0
BEGIN
    UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=OLD.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id)=1;
    INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'delete',CAST(('~t/' || OLD.seq || '/' || OLD.object_key) AS BLOB),NULL,NULL,NULL,TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id WHERE j.bucket_id=OLD.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id)=1;
    UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=OLD.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id)=2;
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

CREATE TRIGGER journal_version_insert AFTER INSERT ON object_versions WHEN (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)>0
BEGIN
    UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=1;
    INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'put',CAST(('~h/' || NEW.version_id || '/' || NEW.object_key) AS BLOB),NEW.stream_id,s.payload_revision,json_object('size',COALESCE(s.size,0),'etag',COALESCE(s.etag,''),'metadata',json(COALESCE(s.metadata,'{}')),'checksums',json(COALESCE(s.checksums,'{}')),'payload',COALESCE(s.payload_type,'chunks'),'modified_us',NEW.modified_us,'history',json_object('order',NEW.seq,'time',NEW.modified_us,'marker',CASE WHEN NEW.stream_id IS NULL THEN 1 ELSE 0 END)),TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id LEFT JOIN streams s ON s.id=NEW.stream_id WHERE j.bucket_id=NEW.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=1;
    UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id)=2;
END;

CREATE TRIGGER journal_version_mode AFTER UPDATE ON buckets WHEN (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.id)>0 AND OLD.version_mode<>NEW.version_mode
BEGIN
    UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=NEW.id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.id)=1;
    INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'put',CAST('~m' AS BLOB),NULL,NULL,json_object('size',0,'etag','','metadata',json_object(),'checksums',json_object(),'payload','chunks','modified_us',0,'history',json_object('mode',NEW.version_mode)),TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id WHERE j.bucket_id=NEW.id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.id)=1;
    UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=NEW.id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=NEW.id)=2;
END;

CREATE TRIGGER journal_version_remove AFTER DELETE ON object_versions WHEN (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id)>0
BEGIN
    UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=OLD.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id)=1;
    INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes,history_subject) SELECT st.block_key_id IS NOT NULL,j.bucket_id,j.last_seq,j.generation,'delete',CAST(('~h/' || OLD.version_id || '/' || OLD.object_key) AS BLOB),NULL,NULL,NULL,TRUE FROM journal_buckets j JOIN storages st ON st.id=j.storage_id WHERE j.bucket_id=OLD.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id)=1;
    UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=OLD.bucket_id AND (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id)=2;
END;

CREATE TRIGGER node_directory_handoff_delete AFTER DELETE ON node_handoffs WHEN OLD.state='offline_ready' BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;

CREATE TRIGGER node_directory_handoff_insert AFTER INSERT ON node_handoffs WHEN NEW.state='offline_ready' BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;

CREATE TRIGGER node_directory_handoff_update AFTER UPDATE ON node_handoffs WHEN ((OLD.state='offline_ready')<>(NEW.state='offline_ready')) BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;

CREATE TRIGGER node_directory_rotation_delete AFTER DELETE ON node_key_rotations WHEN OLD.phase='fencing' BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;

CREATE TRIGGER node_directory_rotation_insert AFTER INSERT ON node_key_rotations WHEN NEW.phase='fencing' BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;

CREATE TRIGGER node_directory_rotation_update AFTER UPDATE ON node_key_rotations WHEN ((OLD.phase='fencing')<>(NEW.phase='fencing')) BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;

CREATE TRIGGER nodes_directory_delete AFTER DELETE ON nodes WHEN OLD.node_endpoint IS NOT NULL BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;

CREATE TRIGGER nodes_directory_update AFTER UPDATE OF node_endpoint,enabled,credential_generation,endpoint_generation ON nodes
WHEN (OLD.node_endpoint IS NOT NULL OR NEW.node_endpoint IS NOT NULL) AND (OLD.node_endpoint IS NOT NEW.node_endpoint OR OLD.enabled<>NEW.enabled OR OLD.credential_generation<>NEW.credential_generation OR OLD.endpoint_generation IS NOT NEW.endpoint_generation)
BEGIN
    UPDATE mokyu_meta SET node_directory_revision=node_directory_revision+1 WHERE id=1;
END;

CREATE TRIGGER notice_publish INSTEAD OF INSERT ON notice_changes
WHEN (SELECT deployment_mode FROM mokyu_meta WHERE id=1)='single_control'
BEGIN
    INSERT INTO node_notices(node_id,slot,generation,event_id,scope,resource_id,object_key)
    SELECT c.node_id,(
        instr('0123456789ABCDEF',substr(hex(NEW.resource_id),-1))*61 +
        instr('0123456789ABCDEF',substr(hex(NEW.resource_id),-2,1))*17 +
        length(NEW.object_key)*31 + coalesce(unicode(substr(CAST(NEW.object_key AS TEXT),-1)),0)*7 +
        coalesce(unicode(substr(CAST(NEW.object_key AS TEXT),-3,1)),0)*53 +
        coalesce(unicode(substr(CAST(NEW.object_key AS TEXT),1+length(CAST(NEW.object_key AS TEXT))/2,1)),0)
    ) & 1023,c.generation,randomblob(16),NEW.scope,NEW.resource_id,NEW.object_key
    FROM notification_consumers c WHERE c.expires_at>CAST(unixepoch('subsec')*1000000 AS INTEGER)
        AND (NEW.scope='storage' OR c.role<>'worker')
    ON CONFLICT (node_id,slot) DO UPDATE SET scope=CASE WHEN node_notices.generation<>excluded.generation THEN excluded.scope
        WHEN node_notices.scope=excluded.scope AND node_notices.resource_id=excluded.resource_id AND node_notices.object_key=excluded.object_key THEN excluded.scope
        WHEN node_notices.scope IN ('object','bucket') AND excluded.scope IN ('object','bucket') AND node_notices.resource_id=excluded.resource_id THEN 'bucket'
        ELSE 'reset' END,
        generation=excluded.generation,event_id=excluded.event_id,resource_id=excluded.resource_id,object_key=excluded.object_key,retry_at=NULL;
END;

CREATE TRIGGER object_version_quota_delete AFTER DELETE ON object_versions WHEN OLD.stream_id IS NOT NULL AND (SELECT version_mode FROM buckets WHERE id=OLD.bucket_id)>0
BEGIN
    UPDATE quota_scopes SET used_bytes=used_bytes-(SELECT size FROM streams WHERE id=OLD.stream_id) WHERE ((scope='bucket' AND scope_id=OLD.bucket_id) OR (scope='project' AND scope_id=(SELECT project_id FROM buckets WHERE id=OLD.bucket_id)));
END;

CREATE TRIGGER object_version_quota_insert AFTER INSERT ON object_versions WHEN NEW.stream_id IS NOT NULL AND (SELECT version_mode FROM buckets WHERE id=NEW.bucket_id)>0
BEGIN
    SELECT RAISE(ABORT,'version_quota_exceeded') WHERE EXISTS(SELECT 1 FROM quota_scopes WHERE ((scope='bucket' AND scope_id=NEW.bucket_id) OR (scope='project' AND scope_id=(SELECT project_id FROM buckets WHERE id=NEW.bucket_id))) AND logical_bytes_limit IS NOT NULL AND used_bytes+reserved_bytes+(SELECT size FROM streams WHERE id=NEW.stream_id)>logical_bytes_limit AND (SELECT size FROM streams WHERE id=NEW.stream_id)>0);
    UPDATE quota_scopes SET used_bytes=used_bytes+(SELECT size FROM streams WHERE id=NEW.stream_id) WHERE ((scope='bucket' AND scope_id=NEW.bucket_id) OR (scope='project' AND scope_id=(SELECT project_id FROM buckets WHERE id=NEW.bucket_id)));
END;

CREATE TRIGGER object_versions_insert AFTER INSERT ON objects
WHEN NEW.stream_id IS NOT NULL AND (SELECT version_mode FROM buckets WHERE id=NEW.bucket_id)>0
BEGIN
    UPDATE object_version_clocks SET version_seq=version_seq+1 WHERE bucket_id=NEW.bucket_id;
    DELETE FROM object_versions WHERE bucket_id=NEW.bucket_id AND object_key=NEW.object_key AND version_id='null' AND (SELECT version_mode FROM buckets WHERE id=NEW.bucket_id)=2;
    INSERT INTO object_versions(bucket_id,object_key,seq,version_id,stream_id,modified_us)
        SELECT bucket_id,NEW.object_key,version_seq,CASE WHEN version_mode=1 THEN lower(hex(randomblob(16))) ELSE 'null' END,NEW.stream_id,CAST(unixepoch('subsec')*1000000 AS INTEGER) FROM object_version_clocks JOIN buckets ON buckets.id=object_version_clocks.bucket_id WHERE bucket_id=NEW.bucket_id;
END;

CREATE TRIGGER object_versions_update AFTER UPDATE OF stream_id ON objects
WHEN OLD.stream_id IS NOT NEW.stream_id AND OLD.version_switch=NEW.version_switch AND (SELECT version_mode FROM buckets WHERE id=NEW.bucket_id)>0
BEGIN
    UPDATE object_version_clocks SET version_seq=version_seq+1 WHERE bucket_id=NEW.bucket_id;
    DELETE FROM object_versions WHERE bucket_id=NEW.bucket_id AND object_key=NEW.object_key AND version_id='null' AND (SELECT version_mode FROM buckets WHERE id=NEW.bucket_id)=2;
    INSERT INTO object_versions(bucket_id,object_key,seq,version_id,stream_id,modified_us)
        SELECT bucket_id,NEW.object_key,version_seq,CASE WHEN version_mode=1 THEN lower(hex(randomblob(16))) ELSE 'null' END,NEW.stream_id,CAST(unixepoch('subsec')*1000000 AS INTEGER) FROM object_version_clocks JOIN buckets ON buckets.id=object_version_clocks.bucket_id WHERE bucket_id=NEW.bucket_id;
END;

CREATE TRIGGER objects_capture_delete AFTER DELETE ON objects
WHEN OLD.stream_id IS NOT NULL AND EXISTS(SELECT 1 FROM bucket_change_gates WHERE bucket_id=OLD.bucket_id AND subscribers>0)
BEGIN
    INSERT INTO transfer_changes(task_id,object_key,source_version,snapshot)
        SELECT task_id,CAST(OLD.object_key AS TEXT),NULL,NULL FROM transfer_subscriptions
        WHERE bucket_id=OLD.bucket_id AND active AND (
            scope->>'selection'='all'
            OR scope->>'selection'='prefix' AND substr(CAST(OLD.object_key AS TEXT),1,length(scope->>'prefix'))=scope->>'prefix'
            OR scope->>'selection'='objects' AND EXISTS(SELECT 1 FROM json_each(scope,'$.keys') WHERE value=CAST(OLD.object_key AS TEXT)))
        ON CONFLICT(task_id,object_key) DO UPDATE SET source_version=NULL,snapshot=NULL,revision=transfer_changes.revision+1;
END;

CREATE TRIGGER objects_capture_insert AFTER INSERT ON objects
WHEN NEW.stream_id IS NOT NULL AND EXISTS(SELECT 1 FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id AND subscribers>0)
BEGIN
    INSERT INTO transfer_changes(task_id,object_key,source_version,snapshot)
        SELECT t.task_id,CAST(NEW.object_key AS TEXT),s.id,
            json_object('metadata',json(s.metadata),'checksums',json(s.checksums),'public',json(CASE WHEN s.public_read THEN 'true' ELSE 'false' END),
                'size',s.size,'etag',s.etag,'payload',s.payload_type)
        FROM transfer_subscriptions t JOIN streams s ON s.id=NEW.stream_id
        WHERE t.bucket_id=NEW.bucket_id AND t.active AND (
            t.scope->>'selection'='all'
            OR t.scope->>'selection'='prefix' AND substr(CAST(NEW.object_key AS TEXT),1,length(t.scope->>'prefix'))=t.scope->>'prefix'
            OR t.scope->>'selection'='objects' AND EXISTS(SELECT 1 FROM json_each(t.scope,'$.keys') WHERE value=CAST(NEW.object_key AS TEXT)))
        ON CONFLICT(task_id,object_key) DO UPDATE SET source_version=excluded.source_version,
            snapshot=excluded.snapshot,revision=transfer_changes.revision+1;
END;

CREATE TRIGGER objects_capture_update AFTER UPDATE OF stream_id ON objects
WHEN OLD.stream_id IS NOT NEW.stream_id AND EXISTS(SELECT 1 FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id AND subscribers>0)
BEGIN
    INSERT INTO transfer_changes(task_id,object_key,source_version,snapshot)
        SELECT t.task_id,CAST(NEW.object_key AS TEXT),s.id,
            CASE WHEN s.id IS NOT NULL THEN json_object('metadata',json(s.metadata),'checksums',json(s.checksums),
                'public',json(CASE WHEN s.public_read THEN 'true' ELSE 'false' END),'size',s.size,'etag',s.etag,'payload',s.payload_type) END
        FROM transfer_subscriptions t LEFT JOIN streams s ON s.id=NEW.stream_id
        WHERE t.bucket_id=NEW.bucket_id AND t.active AND (
            t.scope->>'selection'='all'
            OR t.scope->>'selection'='prefix' AND substr(CAST(NEW.object_key AS TEXT),1,length(t.scope->>'prefix'))=t.scope->>'prefix'
            OR t.scope->>'selection'='objects' AND EXISTS(SELECT 1 FROM json_each(t.scope,'$.keys') WHERE value=CAST(NEW.object_key AS TEXT)))
        ON CONFLICT(task_id,object_key) DO UPDATE SET source_version=excluded.source_version,
            snapshot=excluded.snapshot,revision=transfer_changes.revision+1;
END;

CREATE TRIGGER objects_notice_delete AFTER DELETE ON objects
WHEN OLD.stream_id IS NOT NULL AND EXISTS (SELECT 1 FROM published_buckets WHERE id=OLD.bucket_id)
BEGIN
    INSERT INTO notice_changes VALUES('object',OLD.bucket_id,OLD.object_key);
END;

CREATE TRIGGER objects_notice_insert AFTER INSERT ON objects
WHEN NEW.stream_id IS NOT NULL AND EXISTS (SELECT 1 FROM published_buckets WHERE id=NEW.bucket_id)
BEGIN
    INSERT INTO notice_changes VALUES('object',NEW.bucket_id,NEW.object_key);
END;

CREATE TRIGGER objects_notice_update AFTER UPDATE ON objects
WHEN OLD.stream_id IS NOT NEW.stream_id
BEGIN
    INSERT INTO notice_changes VALUES('object',NEW.bucket_id,NEW.object_key);
END;

CREATE TRIGGER packs_nonce_insert BEFORE INSERT ON packs WHEN NOT ((NEW.encryption_algorithm='none' AND NEW.nonce_id IS NULL AND NEW.nonce IS NULL AND NEW.block_key_id IS NULL) OR (NEW.encryption_algorithm<>'none' AND NEW.block_key_id IS NOT NULL AND ((NEW.nonce IS NULL AND NEW.nonce_id IS NULL AND NEW.state<>'ready') OR (NEW.nonce IS NOT NULL AND NEW.nonce_id IS NOT NULL AND NEW.nonce_id>0)))) BEGIN SELECT RAISE(ABORT,'invalid nonce metadata'); END;

CREATE TRIGGER packs_nonce_update BEFORE UPDATE ON packs WHEN NOT ((NEW.encryption_algorithm='none' AND NEW.nonce_id IS NULL AND NEW.nonce IS NULL AND NEW.block_key_id IS NULL) OR (NEW.encryption_algorithm<>'none' AND NEW.block_key_id IS NOT NULL AND ((NEW.nonce IS NULL AND NEW.nonce_id IS NULL AND NEW.state<>'ready') OR (NEW.nonce IS NOT NULL AND NEW.nonce_id IS NOT NULL AND NEW.nonce_id>0)))) BEGIN SELECT RAISE(ABORT,'invalid nonce metadata'); END;

CREATE TRIGGER packs_notice_update AFTER UPDATE ON packs
WHEN (OLD.quarantine_code IS NOT NEW.quarantine_code OR OLD.quarantine_revision IS NOT NEW.quarantine_revision)
BEGIN
    INSERT INTO notice_changes VALUES('storage',NEW.storage_id,X'');
END;

CREATE TRIGGER raw_sources_notice_update AFTER UPDATE ON raw_sources
WHEN OLD.quarantine_code IS NOT NEW.quarantine_code
BEGIN
    INSERT INTO notice_changes VALUES('storage',NEW.storage_id,X'');
END;

CREATE TRIGGER redundancy_required_delete AFTER DELETE ON redundancy_links WHEN OLD.synchronous AND OLD.state NOT IN ('pausing','paused','removing')
BEGIN
    UPDATE bucket_change_gates SET required_targets=required_targets-1 WHERE bucket_id=OLD.source_bucket;
END;

CREATE TRIGGER redundancy_required_insert AFTER INSERT ON redundancy_links WHEN NEW.synchronous AND NEW.state NOT IN ('pausing','paused','removing')
BEGIN
    UPDATE bucket_change_gates SET required_targets=required_targets+1 WHERE bucket_id=NEW.source_bucket;
END;

CREATE TRIGGER redundancy_required_update AFTER UPDATE OF synchronous,state ON redundancy_links WHEN (NEW.synchronous AND NEW.state NOT IN ('pausing','paused','removing')) <> (OLD.synchronous AND OLD.state NOT IN ('pausing','paused','removing'))
BEGIN
    UPDATE bucket_change_gates SET required_targets=required_targets+CASE WHEN NEW.synchronous AND NEW.state NOT IN ('pausing','paused','removing') THEN 1 ELSE -1 END WHERE bucket_id=NEW.source_bucket;
END;

CREATE TRIGGER storage_profiles_notice_delete AFTER DELETE ON storage_profiles
BEGIN
    INSERT INTO notice_changes VALUES('storage',OLD.storage_id,X'');
END;

CREATE TRIGGER storage_profiles_notice_update AFTER UPDATE ON storage_profiles
BEGIN
    INSERT INTO notice_changes VALUES('storage',NEW.storage_id,X'');
END;

CREATE TRIGGER storages_notice_delete AFTER DELETE ON storages
BEGIN
    INSERT INTO notice_changes VALUES('storage',OLD.id,X'');
END;

CREATE TRIGGER storages_notice_update AFTER UPDATE ON storages
BEGIN
    INSERT INTO notice_changes VALUES('storage',NEW.id,X'');
END;

CREATE TRIGGER streams_capture AFTER UPDATE OF public_read,metadata,checksums,etag,size,payload_type ON streams
WHEN NEW.state='ready' AND NEW.stream_type='object'
    AND (OLD.public_read IS NOT NEW.public_read OR OLD.metadata IS NOT NEW.metadata OR OLD.checksums IS NOT NEW.checksums
        OR OLD.etag IS NOT NEW.etag OR OLD.size IS NOT NEW.size OR OLD.payload_type IS NOT NEW.payload_type)
    AND EXISTS(SELECT 1 FROM bucket_change_gates WHERE bucket_id=NEW.bucket_id AND subscribers>0)
    AND EXISTS(SELECT 1 FROM objects WHERE bucket_id=NEW.bucket_id AND object_key=NEW.object_key AND stream_id=NEW.id)
BEGIN
    INSERT INTO transfer_changes(task_id,object_key,source_version,snapshot)
        SELECT task_id,CAST(NEW.object_key AS TEXT),NEW.id,
            json_object('metadata',json(NEW.metadata),'checksums',json(NEW.checksums),'public',json(CASE WHEN NEW.public_read THEN 'true' ELSE 'false' END),
                'size',NEW.size,'etag',NEW.etag,'payload',NEW.payload_type)
        FROM transfer_subscriptions WHERE bucket_id=NEW.bucket_id AND active AND (
            scope->>'selection'='all'
            OR scope->>'selection'='prefix' AND substr(CAST(NEW.object_key AS TEXT),1,length(scope->>'prefix'))=scope->>'prefix'
            OR scope->>'selection'='objects' AND EXISTS(SELECT 1 FROM json_each(scope,'$.keys') WHERE value=CAST(NEW.object_key AS TEXT)))
        ON CONFLICT(task_id,object_key) DO UPDATE SET source_version=excluded.source_version,
            snapshot=excluded.snapshot,revision=transfer_changes.revision+1;
END;

CREATE TRIGGER streams_notice_update AFTER UPDATE ON streams
WHEN NEW.stream_type='object' AND NEW.state='ready' AND (OLD.public_read IS NOT NEW.public_read OR OLD.etag IS NOT NEW.etag OR OLD.size IS NOT NEW.size OR OLD.metadata IS NOT NEW.metadata OR OLD.payload_revision IS NOT NEW.payload_revision) AND EXISTS(SELECT 1 FROM objects o WHERE o.bucket_id=NEW.bucket_id AND o.object_key=NEW.object_key AND o.stream_id=NEW.id)
BEGIN
    INSERT INTO notice_changes VALUES('object',NEW.bucket_id,NEW.object_key);
END;

CREATE TRIGGER tier_locations_notice_delete AFTER DELETE ON tier_locations
BEGIN
    INSERT INTO notice_changes VALUES('storage',OLD.home_storage,X'');
END;

CREATE TRIGGER tier_locations_notice_insert AFTER INSERT ON tier_locations
BEGIN
    INSERT INTO notice_changes VALUES('storage',NEW.home_storage,X'');
END;

CREATE TRIGGER tier_locations_notice_update AFTER UPDATE ON tier_locations
WHEN OLD.generation IS NOT NEW.generation
BEGIN
    INSERT INTO notice_changes VALUES('storage',NEW.home_storage,X'');
END;

CREATE TRIGGER time_capture_insert AFTER INSERT ON objects WHEN NEW.stream_id IS NOT NULL AND EXISTS(SELECT 1 FROM bucket_time_windows WHERE bucket_id=NEW.bucket_id)
BEGIN
    UPDATE bucket_time_windows SET last_us=MAX(last_us+1,CAST(unixepoch('subsec')*1000000 AS INTEGER)),seq=seq+1 WHERE bucket_id=NEW.bucket_id;
    INSERT INTO object_time_points(bucket_id,object_key,seq,seen_us,stream_id) SELECT bucket_id,NEW.object_key,seq,last_us,NEW.stream_id FROM bucket_time_windows WHERE bucket_id=NEW.bucket_id;
END;

CREATE TRIGGER time_capture_update AFTER UPDATE ON objects WHEN OLD.stream_id IS NOT NEW.stream_id AND EXISTS(SELECT 1 FROM bucket_time_windows WHERE bucket_id=NEW.bucket_id)
BEGIN
    UPDATE bucket_time_windows SET last_us=MAX(last_us+1,CAST(unixepoch('subsec')*1000000 AS INTEGER)),seq=seq+1 WHERE bucket_id=NEW.bucket_id;
    INSERT INTO object_time_points(bucket_id,object_key,seq,seen_us,stream_id) SELECT bucket_id,NEW.object_key,seq,last_us,NEW.stream_id FROM bucket_time_windows WHERE bucket_id=NEW.bucket_id;
END;

CREATE TRIGGER time_guard_insert AFTER INSERT ON objects WHEN NEW.stream_id IS NOT NULL
BEGIN
    UPDATE time_restore_items SET target_changed=TRUE WHERE target_key=NEW.object_key AND item_state IN ('add','replace','remove') AND plan_id IN (SELECT id FROM time_restore_plans WHERE target_bucket=NEW.bucket_id AND phase IN ('preview','running'));
END;

CREATE TRIGGER time_guard_update AFTER UPDATE OF stream_id ON objects WHEN OLD.stream_id IS NOT NEW.stream_id
BEGIN
    UPDATE time_restore_items SET target_changed=TRUE WHERE target_key=NEW.object_key AND item_state IN ('add','replace','remove') AND plan_id IN (SELECT id FROM time_restore_plans WHERE target_bucket=NEW.bucket_id AND phase IN ('preview','running'));
END;

CREATE TRIGGER time_old_head AFTER UPDATE ON objects WHEN OLD.stream_id IS NOT NULL AND OLD.stream_id IS NOT NEW.stream_id
BEGIN
    INSERT OR IGNORE INTO time_retained_streams(bucket_id,stream_id,bytes) SELECT OLD.bucket_id,OLD.stream_id,s.size FROM streams s WHERE s.id=OLD.stream_id AND OLD.stream_id IS NOT NULL AND (SELECT version_mode FROM buckets WHERE id=OLD.bucket_id)=0 AND EXISTS(SELECT 1 FROM object_time_points t WHERE t.bucket_id=OLD.bucket_id AND t.stream_id=OLD.stream_id);
END;

CREATE TRIGGER time_old_version AFTER DELETE ON object_versions WHEN OLD.stream_id IS NOT NULL
BEGIN
    INSERT OR IGNORE INTO time_retained_streams(bucket_id,stream_id,bytes) SELECT OLD.bucket_id,OLD.stream_id,s.size FROM streams s WHERE s.id=OLD.stream_id AND OLD.stream_id IS NOT NULL AND (SELECT version_mode FROM buckets WHERE id=OLD.bucket_id)>0 AND EXISTS(SELECT 1 FROM object_time_points t WHERE t.bucket_id=OLD.bucket_id AND t.stream_id=OLD.stream_id) AND NOT EXISTS(SELECT 1 FROM object_versions v WHERE v.bucket_id=OLD.bucket_id AND v.stream_id=OLD.stream_id);
END;

CREATE TRIGGER transfer_changes_backlog_delete AFTER DELETE ON transfer_changes FOR EACH ROW
BEGIN
    UPDATE redundancy_backlogs SET queued_keys=queued_keys-1 WHERE id=OLD.task_id;
END;

CREATE TRIGGER transfer_changes_backlog_insert AFTER INSERT ON transfer_changes FOR EACH ROW
BEGIN
    UPDATE redundancy_backlogs SET queued_keys=queued_keys+1 WHERE id=NEW.task_id;
END;

CREATE TRIGGER version_write_receipt AFTER INSERT ON object_versions WHEN NEW.seq>0 AND NEW.stream_id IS NOT NULL BEGIN
    INSERT INTO object_write_receipts(stream_id,version_id) VALUES(NEW.stream_id,NEW.version_id) ON CONFLICT(stream_id) DO NOTHING;
END;

DELETE FROM sqlite_sequence;
INSERT INTO sqlite_sequence(name,seq) VALUES('audit_events',0);
INSERT INTO sqlite_sequence(name,seq) VALUES('integrity_issues',0);
INSERT INTO sqlite_sequence(name,seq) VALUES('raw_sources',0);
