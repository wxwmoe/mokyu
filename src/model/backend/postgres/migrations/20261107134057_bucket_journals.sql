ALTER TABLE bucket_change_gates ADD COLUMN journal_mode SMALLINT NOT NULL DEFAULT 0 CHECK (journal_mode IN (0,1,2));

CREATE TABLE journal_buckets (
    bucket_id UUID PRIMARY KEY,
    storage_id UUID NOT NULL REFERENCES storages(id),
    bucket_name TEXT NOT NULL,
    generation BIGINT NOT NULL DEFAULT 1 CHECK (generation > 0),
    last_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
    published_seq BIGINT NOT NULL DEFAULT 0 CHECK (published_seq >= 0 AND published_seq <= last_seq),
    scanning BOOLEAN NOT NULL DEFAULT TRUE,
    scan_after TEXT,
    scan_until TEXT,
    dirty BOOLEAN NOT NULL DEFAULT FALSE,
    prepared_generation BIGINT NOT NULL DEFAULT 0 CHECK (prepared_generation>=0),
    prepare_error TEXT,
    flush_seq BIGINT NOT NULL DEFAULT 0 CHECK (flush_seq>=0),
    confirmed_log_bytes BIGINT NOT NULL DEFAULT 0
);
CREATE INDEX journal_buckets_storage ON journal_buckets(storage_id,bucket_id);
CREATE INDEX journal_buckets_scan ON journal_buckets(scanning,bucket_id);

CREATE TABLE journal_entries (
    encrypt_frames BOOLEAN NOT NULL DEFAULT FALSE,
    bucket_id UUID NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    generation BIGINT NOT NULL CHECK (generation > 0),
    operation TEXT NOT NULL CHECK (operation IN ('start','ready','put','delete','pause','resume','drop')),
    object_key TEXT,
    stream_id UUID,
    payload_revision BIGINT,
    attributes JSONB,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT (clock_timestamp()),
    PRIMARY KEY (bucket_id,seq),
    FOREIGN KEY (bucket_id) REFERENCES journal_buckets(bucket_id),
    FOREIGN KEY (stream_id) REFERENCES streams(id)
);
CREATE INDEX journal_entries_stream ON journal_entries(stream_id);

CREATE FUNCTION journal_capture(p_bucket UUID, p_key TEXT, p_stream UUID) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    mode smallint;
    n bigint;
    gen bigint;
BEGIN
    SELECT journal_mode INTO mode FROM bucket_change_gates WHERE bucket_id=p_bucket FOR SHARE;
    IF mode=2 THEN
        UPDATE journal_buckets SET dirty=TRUE WHERE bucket_id=p_bucket AND NOT dirty;
    ELSIF mode=1 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1 WHERE bucket_id=p_bucket
            RETURNING last_seq,generation INTO STRICT n,gen;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,seq,generation,operation,object_key,stream_id,payload_revision,attributes)
        SELECT (SELECT s.block_key_id IS NOT NULL FROM journal_buckets b JOIN storages s ON s.id=b.storage_id WHERE b.bucket_id=p_bucket),p_bucket,n,gen,CASE WHEN p_stream IS NULL THEN 'delete' ELSE 'put' END,p_key,p_stream,
            s.payload_revision,CASE WHEN p_stream IS NOT NULL THEN jsonb_build_object('size',s.size,'etag',s.etag,'metadata',s.metadata,'checksums',s.checksums,'payload',s.payload_type,'modified_us',(extract(epoch FROM s.touched_at)*1000000)::bigint) END
        FROM (SELECT 1) AS one LEFT JOIN streams s ON s.id=p_stream;
    END IF;
END
$$;

CREATE FUNCTION journal_object_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        PERFORM journal_capture(OLD.bucket_id,OLD.object_key,NULL);
    ELSE
        PERFORM journal_capture(NEW.bucket_id,NEW.object_key,NEW.stream_id);
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION journal_stream_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (OLD.payload_revision,OLD.metadata,OLD.checksums,OLD.etag,OLD.size)
        IS DISTINCT FROM (NEW.payload_revision,NEW.metadata,NEW.checksums,NEW.etag,NEW.size)
        AND EXISTS (SELECT 1 FROM objects WHERE bucket_id=NEW.bucket_id AND object_key=NEW.object_key AND stream_id=NEW.id) THEN
        PERFORM journal_capture(NEW.bucket_id,NEW.object_key,NEW.id);
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER journal_insert AFTER INSERT ON objects FOR EACH ROW
WHEN (NEW.stream_id IS NOT NULL) EXECUTE FUNCTION journal_object_change();

CREATE TRIGGER journal_update AFTER UPDATE ON objects FOR EACH ROW
WHEN (OLD.stream_id IS DISTINCT FROM NEW.stream_id) EXECUTE FUNCTION journal_object_change();

CREATE TRIGGER journal_delete AFTER DELETE ON objects FOR EACH ROW
WHEN (OLD.stream_id IS NOT NULL) EXECUTE FUNCTION journal_object_change();

CREATE TRIGGER journal_stream AFTER UPDATE OF payload_revision,metadata,checksums,etag,size ON streams
FOR EACH ROW EXECUTE FUNCTION journal_stream_change();

CREATE FUNCTION journal_bucket_drop() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (SELECT journal_mode FROM bucket_change_gates WHERE bucket_id=OLD.id FOR UPDATE)>0 THEN
        UPDATE journal_buckets SET last_seq=last_seq+1,scanning=FALSE,scan_after=NULL,scan_until=NULL WHERE bucket_id=OLD.id;
        INSERT INTO journal_entries(encrypt_frames,bucket_id,generation,seq,operation)
            SELECT (SELECT st.block_key_id IS NOT NULL FROM storages st WHERE st.id=journal_buckets.storage_id),bucket_id,generation,last_seq,'drop' FROM journal_buckets WHERE bucket_id=OLD.id;
    END IF;
    RETURN OLD;
END
$$;

CREATE TRIGGER journal_drop BEFORE DELETE ON buckets FOR EACH ROW EXECUTE FUNCTION journal_bucket_drop();

CREATE TABLE journal_stores (
    storage_id UUID NOT NULL PRIMARY KEY,
    policy JSONB NOT NULL,
    pending_policy JSONB,
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision > 0),
    descriptor JSONB,
    marker_installed BOOLEAN NOT NULL DEFAULT FALSE,
    emitted_seq BIGINT NOT NULL DEFAULT 0 CHECK (emitted_seq >= 0),
    seal_digest BYTEA,
    allocated_seq BIGINT NOT NULL DEFAULT 0 CHECK (allocated_seq >= 0),
    allocated_digest BYTEA,
    open_file UUID,
    last_bucket UUID,
    lease_token UUID,
    lease_until TIMESTAMPTZ,
    flush_requested BOOLEAN NOT NULL DEFAULT FALSE,
    confirmed_at TIMESTAMPTZ,
    last_error TEXT,
    snapshot_id UUID,
    snapshot_revision BIGINT NOT NULL DEFAULT 0,
    snapshot_log_bytes BIGINT NOT NULL DEFAULT 0,
    snapshot_auto_due BOOLEAN NOT NULL DEFAULT FALSE,
    snapshot_delete_bytes BIGINT NOT NULL DEFAULT 0,
    snapshot_invalid_bytes BIGINT NOT NULL DEFAULT 0,
    snapshot_token UUID,
    snapshot_lease_until TIMESTAMPTZ,
    snapshot_gc_error TEXT,
    FOREIGN KEY (storage_id) REFERENCES storages(id)
);

CREATE TABLE journal_files (
    encrypt_frames BOOLEAN NOT NULL DEFAULT FALSE,
    id UUID NOT NULL PRIMARY KEY,
    storage_id UUID NOT NULL,
    epoch UUID NOT NULL,
    first_seq BIGINT NOT NULL CHECK (first_seq > 0),
    last_seq BIGINT NOT NULL,
    previous_digest BYTEA NOT NULL,
    digest BYTEA NOT NULL,
    byte_count BIGINT NOT NULL DEFAULT 0 CHECK (byte_count >= 0),
    oldest_at TIMESTAMPTZ NOT NULL,
    part_cut BIGINT NOT NULL DEFAULT 0 CHECK (part_cut>=0),
    part_since_us BIGINT,
    upload_opened_at TIMESTAMPTZ,
    mode TEXT NOT NULL CHECK (mode IN ('put','multipart')),
    state TEXT NOT NULL CHECK (state IN ('open','sealed','published','gc','gone')),
    opened_at TIMESTAMPTZ NOT NULL DEFAULT (clock_timestamp()),
    upload_id TEXT,
    etag TEXT,
    object_version TEXT,
    confirmed_at TIMESTAMPTZ,
    FOREIGN KEY (storage_id) REFERENCES journal_stores(storage_id),
    UNIQUE (storage_id,epoch,first_seq)
);
CREATE INDEX journal_files_state ON journal_files(storage_id,state,first_seq);

CREATE TABLE journal_file_frames (
    file_id UUID NOT NULL,
    byte_offset BIGINT NOT NULL,
    encoded BYTEA NOT NULL,
    PRIMARY KEY (file_id,byte_offset),
    FOREIGN KEY (file_id) REFERENCES journal_files(id)
);

CREATE TABLE journal_file_entries (
    file_id UUID NOT NULL,
    bucket_id UUID NOT NULL,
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
    file_id UUID NOT NULL,
    number INTEGER NOT NULL CHECK (number BETWEEN 1 AND 10000),
    byte_offset BIGINT NOT NULL CHECK (byte_offset >= 0),
    byte_count BIGINT NOT NULL CHECK (byte_count > 0),
    digest BYTEA NOT NULL,
    etag TEXT,
    PRIMARY KEY (file_id,number),
    FOREIGN KEY (file_id) REFERENCES journal_files(id)
);

CREATE TABLE journal_dictionary (
    storage_id UUID NOT NULL,
    epoch UUID NOT NULL,
    identity_hash BYTEA NOT NULL,
    content_hash BYTEA NOT NULL,
    first_file UUID NOT NULL,
    PRIMARY KEY (storage_id,epoch,identity_hash),
    FOREIGN KEY (first_file) REFERENCES journal_files(id)
);

CREATE TABLE journal_drafts (
    bucket_id UUID NOT NULL,
    seq BIGINT NOT NULL,
    page INTEGER NOT NULL,
    end_offset BIGINT NOT NULL,
    range_count BIGINT NOT NULL,
    range_digest BYTEA NOT NULL,
    source_revision BIGINT,
    final_page BOOLEAN NOT NULL,
    ready_at TIMESTAMPTZ NOT NULL DEFAULT (clock_timestamp()),
    assigned BOOLEAN NOT NULL DEFAULT FALSE,
    encrypted BYTEA NOT NULL,
    PRIMARY KEY (bucket_id,seq,page),
    FOREIGN KEY (bucket_id,seq) REFERENCES journal_entries(bucket_id,seq)
);

CREATE INDEX journal_draft_queue ON journal_drafts(assigned,bucket_id,seq,page);
CREATE INDEX journal_complete_draft ON journal_drafts(bucket_id,seq,final_page);

CREATE TABLE journal_holds (
    bucket_id UUID NOT NULL,
    seq BIGINT NOT NULL,
    storage_id UUID NOT NULL,
    unit TEXT NOT NULL CHECK (unit IN ('chunk','pack','raw','fragment')),
    address UUID NOT NULL,
    block_key UUID,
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
    id UUID NOT NULL PRIMARY KEY,
    state TEXT NOT NULL CHECK (state IN ('locked','preview','queued','verifying','importing','claiming','completed','failed','cancelled')),
    source BYTEA NOT NULL,
    selection JSONB,
    progress JSONB NOT NULL,
    error_detail TEXT,
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision>0),
    source_storage UUID NOT NULL,
    target_storage UUID,
    lease_token UUID,
    lease_until TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT (clock_timestamp()),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT (clock_timestamp())
);
CREATE INDEX journal_recoveries_work ON journal_recoveries(state,created_at);
CREATE INDEX journal_recoveries_source ON journal_recoveries(source_storage,state);

CREATE TABLE journal_restore_buckets (
    job UUID NOT NULL,
    source_bucket UUID NOT NULL,
    target_bucket UUID NOT NULL UNIQUE,
    target_name TEXT NOT NULL,
    generation BIGINT NOT NULL,
    watermark BIGINT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('planned','building','published')),
    next_key TEXT,
    restored_objects BIGINT NOT NULL DEFAULT 0,
    restored_bytes BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (job,source_bucket),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
);

CREATE TABLE journal_restore_materials (
    job UUID NOT NULL,
    identity_hash BYTEA NOT NULL,
    unit TEXT NOT NULL,
    address UUID NOT NULL,
    native_id UUID NOT NULL,
    content_hash BYTEA NOT NULL,
    PRIMARY KEY (job,identity_hash),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
);

CREATE INDEX journal_restore_addresses ON journal_restore_materials(address);

CREATE TABLE journal_restore_items (
    job UUID NOT NULL,
    source_bucket UUID NOT NULL,
    object_key TEXT NOT NULL,
    size BIGINT NOT NULL,
    etag TEXT NOT NULL,
    metadata JSONB NOT NULL,
    checksums JSONB NOT NULL,
    payload TEXT NOT NULL,
    modified_us BIGINT NOT NULL,
    content_type TEXT NOT NULL,
    category TEXT NOT NULL,
    PRIMARY KEY (job,source_bucket,object_key),
    FOREIGN KEY (job,source_bucket) REFERENCES journal_restore_buckets(job,source_bucket)
);

CREATE TABLE journal_restore_ranges (
    job UUID NOT NULL,
    source_bucket UUID NOT NULL,
    object_key TEXT COLLATE "C" NOT NULL,
    offset_bytes BIGINT NOT NULL,
    length BIGINT NOT NULL,
    source_offset BIGINT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('raw','chunk','fragment')),
    native_id UUID NOT NULL,
    PRIMARY KEY (job,source_bucket,object_key,offset_bytes),
    FOREIGN KEY (job,source_bucket,object_key) REFERENCES journal_restore_items(job,source_bucket,object_key) ON DELETE CASCADE
);

CREATE TABLE journal_restore_scopes (
    storage_id UUID NOT NULL,
    job UUID NOT NULL,
    protect_unknown BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (storage_id,job),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
);

CREATE TABLE journal_restore_orphans (
    job UUID NOT NULL,
    address UUID NOT NULL,
    file_path TEXT NOT NULL,
    byte_count BIGINT NOT NULL CHECK (byte_count>=0),
    PRIMARY KEY (job,address),
    FOREIGN KEY (job) REFERENCES journal_recoveries(id)
);

CREATE TABLE journal_snapshots (
    encrypt_frames BOOLEAN NOT NULL DEFAULT FALSE,
    id UUID PRIMARY KEY NOT NULL,
    storage_id UUID NOT NULL REFERENCES journal_stores(storage_id),
    kind TEXT NOT NULL CHECK (kind IN ('append','compact','new')),
    state TEXT NOT NULL CHECK (state IN ('queued','building','prepared','current','retained','failed','gone')),
    parent UUID,
    revision BIGINT NOT NULL DEFAULT 0,
    sequence_no BIGINT NOT NULL DEFAULT 0,
    digest BYTEA,
    epoch UUID,
    page_limit BIGINT NOT NULL DEFAULT 0,
    covered_bytes BIGINT NOT NULL DEFAULT 0,
    manifest BYTEA,
    root_index BYTEA,
    manifest_etag TEXT,
    manifest_version TEXT,
    index_etag TEXT,
    checkpoint_etag TEXT,
    checkpoint_version TEXT,
    manifest_size BIGINT NOT NULL DEFAULT 0,
    index_size BIGINT NOT NULL DEFAULT 0,
    planned_at TIMESTAMPTZ NOT NULL DEFAULT (clock_timestamp()),
    confirmed_at TIMESTAMPTZ,
    gc_after TIMESTAMPTZ,
    lease_token UUID,
    lease_until TIMESTAMPTZ,
    attempts BIGINT NOT NULL DEFAULT 0,
    retry_after TIMESTAMPTZ,
    error_detail TEXT,
    UNIQUE (storage_id,id)
);
CREATE INDEX journal_snapshot_queue ON journal_snapshots(storage_id,state,planned_at);

CREATE TABLE journal_snapshot_buckets (
    snapshot_id UUID NOT NULL REFERENCES journal_snapshots(id),
    bucket_id UUID NOT NULL,
    bucket_name TEXT NOT NULL,
    generation BIGINT NOT NULL,
    watermark BIGINT NOT NULL,
    included BOOLEAN NOT NULL,
    mode_revision BIGINT NOT NULL,
    PRIMARY KEY (snapshot_id,bucket_id)
);

CREATE TABLE journal_snapshot_pages (
    owner UUID NOT NULL REFERENCES journal_snapshots(id),
    page_no BIGINT NOT NULL,
    family BIGINT NOT NULL,
    bucket_id UUID NOT NULL,
    description JSONB NOT NULL,
    encrypted BYTEA,
    byte_count BIGINT NOT NULL,
    etag TEXT,
    remote_version TEXT,
    gc_state TEXT NOT NULL DEFAULT 'live' CHECK (gc_state IN ('live','pending','gone')),
    PRIMARY KEY (owner,page_no)
);
CREATE INDEX journal_snapshot_family ON journal_snapshot_pages(owner,family);
CREATE TABLE journal_snapshot_refs (
    snapshot_id UUID NOT NULL REFERENCES journal_snapshots(id),
    position_no BIGINT NOT NULL,
    owner UUID NOT NULL,
    page_no BIGINT NOT NULL,
    PRIMARY KEY (snapshot_id,position_no),
    UNIQUE (snapshot_id,owner,page_no),
    FOREIGN KEY (owner,page_no) REFERENCES journal_snapshot_pages(owner,page_no)
);
CREATE INDEX journal_snapshot_ref_owner ON journal_snapshot_refs(owner,page_no);

CREATE TABLE journal_snapshot_members (
    owner UUID NOT NULL,
    family BIGINT NOT NULL,
    bucket_id UUID NOT NULL,
    generation BIGINT NOT NULL,
    seq BIGINT NOT NULL,
    object_key TEXT COLLATE "C" NOT NULL,
    deleted BOOLEAN NOT NULL,
    encoded_bytes BIGINT NOT NULL,
    PRIMARY KEY (owner,family,bucket_id,seq),
    FOREIGN KEY (owner,family) REFERENCES journal_snapshot_pages(owner,page_no)
);
CREATE INDEX journal_snapshot_member_key ON journal_snapshot_members(bucket_id,object_key,seq);

CREATE TABLE journal_snapshot_current (
    storage_id UUID NOT NULL,
    bucket_id UUID NOT NULL,
    object_key TEXT COLLATE "C" NOT NULL,
    generation BIGINT NOT NULL,
    seq BIGINT NOT NULL,
    deleted BOOLEAN NOT NULL,
    PRIMARY KEY (storage_id,bucket_id,object_key)
);

CREATE TABLE journal_snapshot_usage (
    storage_id UUID NOT NULL,
    bucket_id UUID NOT NULL,
    page_bytes BIGINT NOT NULL,
    invalid_bytes BIGINT NOT NULL,
    PRIMARY KEY (storage_id,bucket_id)
);

CREATE TABLE journal_snapshot_work (
    snapshot_id UUID NOT NULL REFERENCES journal_snapshots(id),
    bucket_id UUID NOT NULL,
    object_key TEXT COLLATE "C" NOT NULL,
    generation BIGINT NOT NULL,
    seq BIGINT NOT NULL,
    deleted BOOLEAN NOT NULL,
    output_row BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (snapshot_id,bucket_id,object_key)
);

CREATE TABLE journal_snapshot_inputs (
    bucket_id UUID NOT NULL,
    seq BIGINT NOT NULL,
    page INT NOT NULL,
    encrypted BYTEA NOT NULL,
    PRIMARY KEY (bucket_id,seq,page)
);

CREATE TABLE journal_snapshot_holds (
    bucket_id UUID NOT NULL,
    seq BIGINT NOT NULL,
    storage_id UUID NOT NULL,
    unit TEXT NOT NULL,
    address UUID NOT NULL,
    block_key UUID,
    PRIMARY KEY (bucket_id,seq,storage_id,unit,address)
);
CREATE INDEX journal_snapshot_hold_address ON journal_snapshot_holds(address,unit);

CREATE TABLE journal_snapshot_gc (
    storage_id UUID NOT NULL,
    object_id UUID NOT NULL,
    page_no BIGINT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('segment','page','manifest','checkpoint')),
    file_path TEXT NOT NULL,
    etag TEXT NOT NULL,
    remote_version TEXT,
    byte_count BIGINT NOT NULL,
    reclaim_at TIMESTAMPTZ NOT NULL,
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

UPDATE mokyu_meta SET schema_version=20261107134057 WHERE singleton;
